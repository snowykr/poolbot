package bot

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/config"
	"poolbot/internal/models"
)

func TestInactiveSaturatedGatewayActivityFencesDisgoTransport(t *testing.T) {
	const guild, channel, heldChannel, refusedChannel, holderSibling snowflake.ID = 101, 201, 202, 203, 204
	for _, tt := range []struct {
		name                   string
		totalLimit, guildLimit int
		holderGuild            snowflake.ID
		pauseAt                int
		postActivity           bool
		omitActivityGuild      bool
		preReadySaturation     bool
	}{
		{name: "guild quota before bulk send", totalLimit: 2, guildLimit: 1, holderGuild: guild, pauseAt: 1, postActivity: true},
		{name: "total quota during Disgo 429 retry", totalLimit: 1, guildLimit: 2, holderGuild: 102, pauseAt: 2, postActivity: true},
		{name: "omitted guild during Disgo 429 retry", totalLimit: 1, guildLimit: 2, holderGuild: 102, pauseAt: 2, postActivity: true, omitActivityGuild: true},
		{name: "unchanged channel permits Disgo 429 retry", totalLimit: 1, guildLimit: 2, holderGuild: 102, pauseAt: 2},
		{name: "other guild's startup saturation permits Disgo 429 retry", totalLimit: 2, guildLimit: 1, holderGuild: 102, pauseAt: 2, preReadySaturation: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lifecycle, cancel := context.WithCancel(t.Context())
				runCtx, cancelRun := context.WithCancel(lifecycle)
				defer cancelRun()
				now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
				armedAt := now.Add(-10 * time.Minute)
				ids := []string{snowflakeID(armedAt.Add(-time.Second)), snowflakeID(armedAt.Add(-2 * time.Second))}
				page := fmt.Sprintf(`[{"id":%q},{"id":%q}]`, ids[0], ids[1])
				messagesPath := "/channels/" + channel.String() + "/messages"
				releaseBulk, unparkBulk := musicCapacityBarrier(t)
				limiter := &inactiveSaturatedTransportLimiter{bulkPath: messagesPath + "/bulk-delete", pauseAt: tt.pauseAt, release: releaseBulk}
				var requests []string
				var bulkRequests int
				transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
					requests = append(requests, req.Method+" "+req.URL.Path)
					if req.Context() != runCtx {
						t.Error("Disgo transport did not receive the cleanup context")
					}
					switch {
					case req.Method == http.MethodGet && req.URL.Path == messagesPath:
						return inactiveGatewayChannelResponse(http.StatusOK, page), nil
					case req.Method == http.MethodPost && req.URL.Path == limiter.bulkPath:
						var payload struct {
							Messages []string `json:"messages"`
						}
						if err := json.NewDecoder(req.Body).Decode(&payload); err != nil || !slices.Equal(payload.Messages, ids) {
							t.Errorf("bulk request messages = %v, err = %v; want %v", payload.Messages, err, ids)
						}
						bulkRequests++
						if tt.pauseAt == 2 && bulkRequests == 1 {
							response := inactiveGatewayChannelResponse(http.StatusTooManyRequests, `{}`)
							response.Header = http.Header{"Retry-After": {"0"}}
							return response, nil
						}
						return inactiveGatewayChannelResponse(http.StatusNoContent, ""), nil
					default:
						return nil, fmt.Errorf("unexpected REST request: %s %s", req.Method, req.URL)
					}
				})
				events := &stubDisgoEventManager{}
				bundle := newDisgoBackendBundle(&disgobot.Client{EventManager: events, Rest: disgorest.New(disgorest.NewClient("test-token",
					disgorest.WithURL("https://inactive-saturated.invalid"), disgorest.WithRateLimiter(limiter),
					disgorest.WithHTTPClient(&http.Client{Transport: transport})))})
				b := newBotWithBackend(lifecycle, cancel, &config.Config{}, nil, time.UTC, bundle.backend)
				defer b.Stop()
				defer unparkBulk()
				bundle.bindHandlers(b)
				post := inactiveGatewayListenerDispatch(t, events)
				routed := recordInactiveGatewayRouting(b)
				b.cleanupNowFn = func() time.Time { return now }
				fence := b.inactiveActivity
				if fence == nil {
					t.Fatal("production constructor did not install the activity fence")
				}
				// Narrow the real admission limits before any work starts. Only the
				// bound MESSAGE listener, not the test, reserves the held receipt.
				fence.totalLimit, fence.guildLimit = tt.totalLimit, tt.guildLimit
				target := cleanupChannelTarget{GuildID: guild.String(), ID: channel.String(), Name: "due"}
				if !fence.register(target.GuildID, target.ID) {
					t.Fatal("failed to seed the due policy")
				}
				if tt.preReadySaturation {
					if !fence.register(tt.holderGuild.String(), holderSibling.String()) {
						t.Fatal("failed to seed the other guild's policy")
					}
				} else {
					fence.finishRegistration()
				}
				live := models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive,
					Interval: 300, LastActivity: &armedAt, ConfigGeneration: 5, PolicyRevision: 7}
				var heldReads, denials, clears int
				b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, guildID, channelID string) (*models.Channel, error) {
					switch {
					case guildID == tt.holderGuild.String() && channelID == heldChannel.String():
						heldReads++
						<-ctx.Done() // Keep the real credit until shutdown, including during recovery wakes.
						return nil, ctx.Err()
					case ctx == runCtx && guildID == target.GuildID && channelID == target.ID:
						snapshot := live
						return &snapshot, nil
					default:
						t.Errorf("unexpected activity policy read: %s:%s", guildID, channelID)
						return nil, nil
					}
				}
				b.recordCleanupPermissionDenialFn = func(context.Context, string, string, int64, int, time.Time) (*models.Channel, error) {
					denials++
					return nil, fmt.Errorf("unexpected permission denial write")
				}
				b.clearInactiveActivityIfCurrentFn = func(ctx context.Context, expected models.Channel) (bool, error) {
					clears++
					if ctx != runCtx || !sameInactiveActivityArm(expected, live) {
						return false, fmt.Errorf("clear did not use the current arm and cleanup context")
					}
					live.LastActivity = nil
					return true, nil
				}
				releaseFirstWait := make(chan struct{})
				var delays []time.Duration
				b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
					if ctx != runCtx {
						t.Error("unexpected wait outside the due cleanup runtime")
						return false
					}
					delays = append(delays, delay)
					if len(delays) == 1 {
						select {
						case <-releaseFirstWait:
							return true
						case <-ctx.Done():
							return false
						}
					}
					<-ctx.Done()
					return false
				}

				holderReturned := post(tt.holderGuild, heldChannel, 987, 113, true, "held receipt")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, holderReturned)
				if pending := fence.snapshot(heldChannel.String()).pending; heldReads != 1 || pending != 1 {
					t.Fatalf("holder reads = %d, pending credits = %d; want one of each", heldReads, pending)
				}
				if tt.preReadySaturation {
					returned := post(tt.holderGuild, refusedChannel, 988, 112, false, "refused after startup seed and before READY")
					synctest.Wait()
					requireOrdinaryPanelGatewayReturned(t, returned)
					if s := fence.snapshot(refusedChannel.String()); s.cell != nil {
						t.Fatalf("refused startup message was admitted: %+v", s)
					}
					if s := fence.snapshot(holderSibling.String()); s.ready || !s.overflow.humanAt.Equal(now) || !s.overflow.repair {
						t.Fatalf("seeded guild lost its human and timer evidence before READY: %+v", s)
					}
					fence.finishRegistration()
				}
				task := newInactiveCleanupTaskFromConfig(target.ID, &live, cancelRun)
				b.cleanupTasksMux.Lock()
				b.cleanupTasks[target.taskKey()] = task
				b.cleanupTasksMux.Unlock()
				if !b.launchInactiveCleanupRuntimeTarget(runCtx, target, target.taskKey(), task) {
					t.Fatal("failed to launch due cleanup")
				}
				synctest.Wait()
				before := fence.snapshot(target.ID)
				wantRequests := []string{"GET " + messagesPath}
				var wantUnlocks []int
				if tt.pauseAt == 2 {
					wantRequests = append(wantRequests, "POST "+limiter.bulkPath)
					wantUnlocks = append(wantUnlocks, http.StatusTooManyRequests)
				}
				if !before.clean() || limiter.bulkWaits != tt.pauseAt || !slices.Equal(limiter.bulkUnlocks, wantUnlocks) || !slices.Equal(requests, wantRequests) {
					t.Fatalf("bulk is not parked on a clean channel: requests=%v waits=%d unlocks=%v snapshot=%+v", requests, limiter.bulkWaits, limiter.bulkUnlocks, before)
				}
				requireDirty := func() {
					t.Helper()
					s := fence.snapshot(target.ID)
					if s.cell != before.cell || s.epoch == before.epoch || s.pending != 0 || !s.exact.humanAt.Equal(now) || !s.exact.repair || !s.overflow.clean() {
						t.Errorf("refused MESSAGE did not retain exact human and timer evidence: %+v", s)
					}
				}
				if tt.postActivity {
					activityGuild := guild
					if tt.omitActivityGuild {
						activityGuild = 0
					}
					returned := post(activityGuild, channel, 988, 112, false, "https://youtu.be/activity")
					synctest.Wait()
					requireOrdinaryPanelGatewayReturned(t, returned)
					requireDirty()
				}
				unparkBulk()
				synctest.Wait()

				if tt.postActivity {
					// Re-enter one round while capacity is still occupied. Both
					// local deferrals must use the base delay, not transport backoff.
					close(releaseFirstWait)
					synctest.Wait()
					wantUnlocks = append(wantUnlocks, 0) // Disgo rejected the check before RoundTrip.
					requireDirty()
					if !slices.Equal(delays, []time.Duration{timerRetryBaseDelay, timerRetryBaseDelay}) || clears != 0 ||
						!timestampsEqual(live.LastActivity, &armedAt) || !b.isCleanupTaskCurrent(target.taskKey(), task) {
						t.Errorf("local refusal changed the cleanup arm/owner or charged transport backoff: delays=%v clears=%d arm=%v", delays, clears, live.LastActivity)
					}
				} else {
					wantRequests = append(wantRequests, "POST "+limiter.bulkPath)
					wantUnlocks = append(wantUnlocks, http.StatusNoContent)
					if len(delays) != 0 || clears != 1 || live.LastActivity != nil || b.currentCleanupTask(target.taskKey()) != nil || !fence.snapshot(target.ID).clean() {
						t.Errorf("original-state control did not clear and retire after the real retry: delays=%v clears=%d arm=%v", delays, clears, live.LastActivity)
					}
				}
				if !slices.Equal(requests, wantRequests) || !slices.Equal(limiter.bulkUnlocks, wantUnlocks) || limiter.bulkWaits != tt.pauseAt || denials != 0 {
					t.Errorf("requests=%v want %v; bulk unlocks=%v want %v; bulk waits=%d want %d; denial writes=%d want 0",
						requests, wantRequests, limiter.bulkUnlocks, wantUnlocks, limiter.bulkWaits, tt.pauseAt, denials)
				}
				var wantRoutes []string
				switch {
				case tt.postActivity && !tt.omitActivityGuild:
					wantRoutes = []string{"url:101", "tts:101"}
				case tt.preReadySaturation:
					wantRoutes = []string{"panel:102", "tts:102"}
				}
				requireInactiveGatewayRoutes(t, routed, wantRoutes)
			})
		})
	}
}

// Park just the chosen limiter wait; the real Disgo client owns both the
// request checks and 429 retry. No background limiter ticker enters synctest.
type inactiveSaturatedTransportLimiter struct {
	inactiveGatewayTestLimiter
	bulkPath    string
	pauseAt     int
	release     <-chan struct{}
	bulkWaits   int
	bulkUnlocks []int
}

func (*inactiveSaturatedTransportLimiter) MaxRetries() int { return 2 }

func (l *inactiveSaturatedTransportLimiter) Wait(ctx context.Context, endpoint *disgorest.CompiledEndpoint) error {
	if endpoint.URL == l.bulkPath && endpoint.Endpoint.Method == http.MethodPost {
		l.bulkWaits++
		if l.bulkWaits == l.pauseAt {
			select {
			case <-l.release:
			case <-ctx.Done():
			}
		}
	}
	return ctx.Err()
}

func (l *inactiveSaturatedTransportLimiter) Unlock(endpoint *disgorest.CompiledEndpoint, response *http.Response) error {
	if endpoint.URL == l.bulkPath && endpoint.Endpoint.Method == http.MethodPost {
		status := 0
		if response != nil {
			status = response.StatusCode
		}
		l.bulkUnlocks = append(l.bulkUnlocks, status)
	}
	return nil
}
