package bot

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"

	"poolbot/internal/config"
	"poolbot/internal/models"
)

func TestInactiveGatewayActivityAbandonsRoutingWithoutDroppingReceipt(t *testing.T) {
	for _, tc := range []struct {
		name, firstContent string
		failureRead        int32 // Zero means the timer ensure fails.
	}{
		{"ordinary-preflight", "ordinary text", 1},
		{"url-preflight", "https://youtu.be/first", 1},
		{"inactive-persistence", "https://youtu.be/first", 2},
		{"timer-ensure", "https://youtu.be/first", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(4, 4)
				b.inactiveActivity = fence
				fence.register("321", "654")
				fence.finishRegistration()
				post := inactiveGatewayTestDispatch(t, b)
				blocked, release := musicCapacityBarrier(t)
				defer release()
				retry, releaseRetry := musicCapacityBarrier(t)
				defer releaseRetry()
				timer := &models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeTimer,
					Interval: 60, PolicyRevision: 7, ConfigGeneration: 3}
				var firstReads atomic.Int32
				readsBeforeRetry := max(int32(1), tc.failureRead)
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, _, channel string) (*models.Channel, error) {
					if channel == "654" {
						attempt := firstReads.Add(1)
						if attempt == tc.failureRead {
							<-blocked
							return nil, errors.New("temporary policy read failure")
						}
						if tc.failureRead == 2 && attempt == 1 {
							inactive := *timer
							inactive.Option = CleanupModeInactive
							return &inactive, nil
						}
						if attempt > readsBeforeRetry {
							<-retry
						}
						return timer, nil
					}
					return nil, nil
				}
				exactIDs := make(chan string, 4)
				b.ensureTimerRecoveryExpiryFn = func(_ context.Context, expiry *models.MessageExpiry, _ int, _ timerQueueRecoveryScope) (bool, error) {
					exactIDs <- expiry.MessageID
					if tc.failureRead == 0 && firstReads.Load() == 1 {
						<-blocked
						return false, errors.New("temporary timer ensure failure")
					}
					return true, nil
				}
				routed := recordInactiveGatewayRouting(b)
				urlFirst := tc.firstContent != "ordinary text"

				first := post(321, 654, 987, 111, false, tc.firstContent)
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, first)
				if firstReads.Load() != readsBeforeRetry || fence.snapshot("654").pending != 1 {
					t.Fatal("the first gateway receipt did not remain pending during its policy read")
				}
				if urlFirst {
					requireMusicCapacity(t, b, 1, 0, 1)
				}
				second := post(321, 655, 988, 111, false, "https://youtu.be/second")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, second)
				if urlFirst {
					requireInactiveGatewayRoutes(t, routed, nil)
				} else {
					// Ordinary A has no music lane slot, but still blocks B's TTS.
					requireInactiveGatewayRoutes(t, routed, []string{"url:321"})
				}
				followup := post(321, 657, 989, 111, false, "after URL")
				other := post(322, 656, 990, 111, false, "other guild")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, followup)
				requireOrdinaryPanelGatewayReturned(t, other)
				requireInactiveGatewayRoutes(t, routed, []string{"panel:322", "tts:322"})

				release()
				synctest.Wait()
				if firstReads.Load() != readsBeforeRetry || fence.snapshot("654").pending != 1 {
					t.Fatal("a transient SQL failure released the receipt before retry")
				}
				wantSame := []string{"tts:321", "panel:321", "tts:321"}
				if urlFirst {
					wantSame = append([]string{"url:321"}, wantSame...)
				}
				requireInactiveGatewayRoutes(t, routed, wantSame)
				requireMusicCapacity(t, b, 0, 0, 0)

				time.Sleep(computeTimerRetryDelay(0))
				synctest.Wait()
				if firstReads.Load() != readsBeforeRetry+1 || fence.snapshot("654").pending != 1 {
					t.Fatal("the original receipt did not remain actionable after skipping routing")
				}
				releaseRetry()
				synctest.Wait()
				requireInactiveGatewayRoutes(t, routed, nil)
				wantAttempts := 1
				if tc.failureRead == 0 {
					wantAttempts++
				}
				if len(exactIDs) != wantAttempts || firstReads.Load() != readsBeforeRetry+2 || !fence.snapshot("654").clean() {
					t.Fatal("the retry did not settle the original receipt")
				}
				for range wantAttempts {
					if id := <-exactIDs; id != "987" {
						t.Fatalf("timer ensure used message %s, want original 987", id)
					}
				}
				requireInactiveGatewayQueueIdle(t, b)
				requireMusicCapacity(t, b, 0, 0, 0)
			})
		})
	}
}

func TestInactiveGatewayActivityConvergesThenSettlesDistinctTimerReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		b.readyBotUserID = "111"
		fence := newInactiveActivityFence(4, 4)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		routed := recordInactiveGatewayRouting(b)
		blocked, release := musicCapacityBarrier(t)
		defer release()

		at := normalizeTimestamp(time.Now())
		b.cleanupNowFn = func() time.Time { return at }
		inactive := models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeInactive,
			Interval: 60, LastActivity: &at, PolicyRevision: 7, ConfigGeneration: 3}
		timer := models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeTimer,
			Interval: 120, PolicyRevision: 8, ConfigGeneration: 4}
		replacement := timer
		replacement.PolicyRevision = 9
		var current atomic.Pointer[models.Channel]
		current.Store(&inactive)
		var reads atomic.Int32
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, _, channel string) (*models.Channel, error) {
			if channel != "654" {
				return nil, nil
			}
			if reads.Add(1) == 3 { // The inactive activity is already covered; only runtime is unresolved.
				<-blocked
				return nil, errors.New("runtime policy read failed")
			}
			return current.Load(), nil
		}
		repairs := make(chan string, 4)
		b.launchTimerStartupRestoreFn = func(guild, channel string, _ time.Duration) {
			repairs <- guild + ":" + channel
		}
		type timerAttempt struct {
			expiry   models.MessageExpiry
			interval int
			scope    timerQueueRecoveryScope
		}
		observedAttempts := make(chan timerAttempt, 8)
		var attempts []timerAttempt
		collectAttempts := func() {
			for len(observedAttempts) != 0 {
				attempts = append(attempts, <-observedAttempts)
			}
		}
		var attemptNumber int
		b.ensureTimerRecoveryExpiryFn = func(ctx context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
			if ctx != b.backgroundContext() || ctx.Err() != nil {
				t.Errorf("timer ensure did not use the live lifecycle context: %v", ctx.Err())
			}
			observedAttempts <- timerAttempt{*expiry, interval, scope}
			attemptNumber++
			switch attemptNumber {
			case 1:
				current.Store(&replacement) // Change scope between ensure and revalidation.
				return true, nil
			case 2:
				return false, errors.New("timer ensure acknowledgement lost")
			default:
				return false, nil // Already-current expiry still requires revalidation.
			}
		}
		wantAttempt := func(id snowflake.ID, policy models.Channel) timerAttempt {
			createdAt := normalizeTimestamp(id.Time())
			expiresAt := createdAt.Add(time.Duration(policy.Interval) * time.Second)
			return timerAttempt{models.MessageExpiry{
				GuildID: "321", ChannelID: "654", MessageID: id.String(), Source: models.MessageExpirySourceUserMessage,
				CreatedAt: createdAt, ExpiresAt: expiresAt, AvailableAt: expiresAt, ConfigGeneration: policy.ConfigGeneration,
			}, policy.Interval, timerQueueRecoveryScope{policyRevision: policy.PolicyRevision, configGeneration: policy.ConfigGeneration}}
		}

		const firstID, botID, selfID snowflake.ID = 1359539814493429760, 1359539814493429761, 1359539814493429762
		first := post(321, 654, firstID, 112, false, "https://youtu.be/first")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		if reads.Load() != 3 || fence.snapshot("654").pending != 1 {
			t.Fatal("the first receipt did not enter runtime convergence")
		}
		requireInactiveGatewayRoutes(t, routed, []string{"url:321", "tts:321"})
		second := post(321, 655, 988, 112, false, "https://youtu.be/independent")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, second)
		requireInactiveGatewayRoutes(t, routed, []string{"url:321", "tts:321"})
		requireMusicCapacity(t, b, 0, 0, 0)

		thirdParty := post(321, 654, botID, 113, true, "other bot")
		self := post(321, 654, selfID, 111, true, "own bot")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, thirdParty)
		requireOrdinaryPanelGatewayReturned(t, self)
		if fence.snapshot("654").pending != 2 || len(observedAttempts) != 0 {
			t.Fatal("only the third-party bot should queue behind the live human receipt")
		}
		current.Store(&timer)
		release()
		synctest.Wait()
		time.Sleep(computeTimerRetryDelay(0))
		synctest.Wait()
		oldAttempt := wantAttempt(firstID, timer)
		newAttempt := wantAttempt(firstID, replacement)
		collectAttempts()
		requireInactiveGatewayRoutes(t, repairs, []string{"321:654"})
		if !slices.Equal(attempts, []timerAttempt{oldAttempt}) || fence.snapshot("654").pending != 2 {
			t.Fatalf("scope change lost the pending exact timer receipt: attempts=%+v", attempts)
		}

		time.Sleep(computeTimerRetryDelay(0))
		synctest.Wait()
		collectAttempts()
		if !slices.Equal(attempts, []timerAttempt{oldAttempt, newAttempt}) || fence.snapshot("654").pending != 2 {
			t.Fatalf("ensure failure did not retain the original timer ID: attempts=%+v", attempts)
		}
		time.Sleep(computeTimerRetryDelay(1))
		synctest.Wait()
		collectAttempts()
		want := []timerAttempt{oldAttempt, newAttempt, newAttempt, wantAttempt(botID, replacement)}
		if !slices.Equal(attempts, want) || !fence.snapshot("654").clean() {
			t.Fatalf("timer settlement attempts = %+v, want %+v and no pending receipt", attempts, want)
		}
		requireInactiveGatewayRoutes(t, routed, nil)
		requireInactiveGatewayQueueIdle(t, b)
	})
}

func TestInactiveGatewayActivityStopCancelsReadAndAbandonsQueuedRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(2, 2)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		blocked, release := musicCapacityBarrier(t)
		defer release()
		var reads int
		var canceled bool
		b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
			reads++
			<-ctx.Done()
			canceled = true
			<-blocked
			return nil, ctx.Err()
		}
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			t.Error("abandoned message reached the music panel")
			return nil, nil
		}
		b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
			t.Error("abandoned message reached TTS")
			return nil, nil
		}
		first := post(321, 654, 987, 111, false, "active")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		queued := post(321, 654, 988, 111, false, "https://youtu.be/queued")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, queued)
		if reads != 1 || fence.snapshot("654").pending != 2 {
			t.Fatal("both receipts should be pending behind the first policy read")
		}
		requireMusicCapacity(t, b, 1, 0, 1)

		stopped := make(chan struct{})
		go func() {
			b.Stop()
			close(stopped)
		}()
		synctest.Wait()
		if !canceled || fence.snapshot("654").pending != 2 {
			t.Fatal("Stop did not cancel the active read or settled work before the read returned")
		}
		release()
		<-stopped
		synctest.Wait()
		snapshot := fence.snapshot("654")
		if reads != 1 || snapshot.pending != 0 || len(b.messageRouting.owners) != 0 {
			t.Fatal("Stop ran queued cleanup or failed to release credits and routing")
		}
		if snapshot.exact.humanAt.IsZero() || !snapshot.exact.repair {
			t.Fatal("abandonment erased unresolved receipt evidence")
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireInactiveActivityQueueTestIdle(t, b, &b.inactiveActivityQueue)
	})
}

func TestInactiveGatewayActivityPanicRetainsEvidenceAndReleasesRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(2, 2)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, _, channel string) (*models.Channel, error) {
			if channel == "654" {
				panic("policy read panic")
			}
			return nil, nil
		}
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			t.Error("abandoned URL reached music classification")
			return nil, nil
		}
		b.getMusicPanelConfigContextFn = func(context.Context, string) (*models.MusicChannel, error) { return nil, nil }
		routed := make(chan string, 2)
		b.getTTSChannelConfigFn = func(guild string) (*models.TTSChannel, error) {
			routed <- guild
			return nil, nil
		}

		first := post(321, 654, 987, 111, false, "https://youtu.be/first")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		routedAfter := post(321, 655, 988, 111, false, "after panic")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, routedAfter)
		requireInactiveGatewayRoutes(t, routed, []string{"321"})
		snapshot := fence.snapshot("654")
		if snapshot.pending != 0 || snapshot.exact.humanAt.IsZero() || !snapshot.exact.repair {
			t.Fatalf("panic did not retain dirty receipt evidence: %+v", snapshot)
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireInactiveGatewayQueueIdle(t, b)
	})
}

func TestInactiveGatewayActivityKeepsScopedOverflowWithoutRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		b.readyBotUserID = "111"
		fence := newInactiveActivityFence(1, 1)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.register("321", "655")
		fence.register("322", "656")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		blocked, release := musicCapacityBarrier(t)
		defer release()
		b.getChannelFn = func(string) (*discordChannel, error) {
			t.Error("guild-less gateway receipt used Discord I/O")
			return nil, nil
		}
		b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
			t.Error("refused or guild-less receipt acquired routing")
			return nil, nil
		}
		var reads []string
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
			reads = append(reads, guild+":"+channel)
			<-blocked
			return nil, nil
		}

		self := post(321, 654, 987, 111, true, "own bot")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, self)
		if len(reads) != 0 || !fence.snapshot("654").clean() {
			t.Fatal("the bot's own message was not a no-op")
		}
		guildless := post(0, 654, 988, 112, false, "registered channel")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, guildless)
		if !slices.Equal(reads, []string{"321:654"}) || fence.snapshot("654").pending != 1 {
			t.Fatalf("guild-less exact policy reads = %v", reads)
		}
		botMsg := post(321, 654, 989, 113, true, "other bot")
		exact := post(321, 655, 990, 112, false, "exact overflow")
		overflow := post(321, 657, 991, 112, false, "guild overflow")
		synctest.Wait()
		for _, returned := range []<-chan struct{}{botMsg, exact, overflow} {
			requireOrdinaryPanelGatewayReturned(t, returned)
		}
		a, sibling, unrelated := fence.snapshot("654"), fence.snapshot("655"), fence.snapshot("656")
		if len(reads) != 1 || a.pending != 1 || !a.exact.repair || !a.exact.humanAt.IsZero() ||
			sibling.exact.humanAt.IsZero() || !sibling.exact.repair || sibling.overflow.humanAt.IsZero() || !sibling.overflow.repair || !unrelated.clean() {
			t.Fatalf("incorrect pending overflow: reads=%v first=%+v sibling=%+v other=%+v", reads, a, sibling, unrelated)
		}
		release()
		synctest.Wait()
		if len(reads) != 3 || !slices.Contains(reads[1:], "321:654") || !slices.Contains(reads[1:], "321:655") ||
			!fence.snapshot("654").clean() || !fence.snapshot("655").clean() || !fence.snapshot("656").clean() {
			t.Fatalf("irrelevant overflow did not reconcile only the affected guild after capacity return: reads=%v", reads)
		}
	})
}

func TestInactiveGatewayActivityResolvesGuildlessChannelForCleanupOnly(t *testing.T) {
	for _, configured := range []bool{false, true} {
		name := "no policy"
		if configured {
			name = "durable inactive policy"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(2, 2)
				b.inactiveActivity = fence
				fence.finishRegistration()
				post := inactiveGatewayTestDispatch(t, b)
				b.getChannelFn = func(string) (*discordChannel, error) {
					t.Error("guild-less cleanup used the legacy channel lookup")
					return nil, nil
				}
				forbidInactiveGatewayRouting(t, b)
				var requests atomic.Int32
				useInactiveGatewayChannelTransport(b, func(req *http.Request) (*http.Response, error) {
					if req.Method != http.MethodGet || req.URL.Path != "/channels/654" {
						t.Errorf("unexpected guild resolution request: %s %s", req.Method, req.URL.Path)
					}
					if requests.Add(1) == 1 {
						// An untyped 404 is not an exact Discord deletion witness.
						return inactiveGatewayChannelResponse(http.StatusNotFound, `{}`), nil
					}
					return inactiveGatewayChannelResponse(http.StatusOK, `{"id":"654","guild_id":"321","type":0}`), nil
				})
				blocked, release := musicCapacityBarrier(t)
				defer release()
				at := normalizeTimestamp(time.Now())
				b.cleanupNowFn = func() time.Time { return at }
				var policy *models.Channel
				if configured {
					policy = &models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeInactive,
						Interval: 60, LastActivity: &at, PermissionSuspendedAt: &at, PolicyRevision: 7, ConfigGeneration: 3}
				}
				reads := make(chan string, 4)
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
					reads <- guild + ":" + channel
					<-blocked
					return policy, nil
				}

				returned := post(0, 654, 987, 111, false, "https://youtu.be/cleanup-only")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				before := fence.snapshot("654")
				if requests.Load() != 1 || len(reads) != 0 || before.registered || before.pending != 1 {
					t.Fatalf("transient lookup lost its receipt: requests=%d reads=%d snapshot=%+v", requests.Load(), len(reads), before)
				}
				time.Sleep(computeTimerRetryDelay(0))
				synctest.Wait()
				bound := fence.snapshot("654")
				if requests.Load() != 2 || bound.cell != before.cell ||
					bound.guildID != "321" || bound.registered || bound.pending != 1 {
					t.Fatalf("resolution did not bind only the admitted cell: requests=%d reads=%d snapshot=%+v", requests.Load(), len(reads), bound)
				}
				requireInactiveGatewayRoutes(t, reads, []string{"321:654"})
				release()
				synctest.Wait()
				settled := fence.snapshot("654")
				if configured {
					// Classification, covered-receipt persistence, and held-runtime convergence.
					requireInactiveGatewayRoutes(t, reads, []string{"321:654", "321:654"})
					if !settled.clean() || settled.cell != before.cell {
						t.Fatalf("configured receipt did not settle against the adopted policy: reads=%v snapshot=%+v", reads, settled)
					}
				} else if len(reads) != 0 || settled.cell != nil {
					t.Fatalf("absence of a policy retained a provisional cell: reads=%v snapshot=%+v", reads, settled)
				}
				requireMusicCapacity(t, b, 0, 0, 0)
				requireInactiveGatewayQueueIdle(t, b)
			})
		})
	}
}

func TestInactiveGatewayActivitySettlesExactlyIrrelevantGuildlessChannels(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{name: "unknown channel", status: http.StatusNotFound, body: `{"code":10003,"message":"Unknown Channel"}`},
		{name: "direct message", status: http.StatusOK, body: `{"id":"654","type":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(1, 1)
				b.inactiveActivity = fence
				fence.finishRegistration()
				post := inactiveGatewayTestDispatch(t, b)
				forbidInactiveGatewayRouting(t, b)
				b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
					t.Error("an irrelevant channel reached policy classification")
					return nil, nil
				}
				var requests atomic.Int32
				useInactiveGatewayChannelTransport(b, func(*http.Request) (*http.Response, error) {
					requests.Add(1)
					return inactiveGatewayChannelResponse(tc.status, tc.body), nil
				})
				returned := post(0, 654, 987, 111, false, "ordinary text")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				if requests.Load() != 1 || fence.snapshot("654").cell != nil {
					t.Fatal("exactly irrelevant receipt failed to settle without registration")
				}
				requireInactiveGatewayQueueIdle(t, b)
			})
		})
	}
}

func TestInactiveGatewayActivityStopCancelsGuildlessChannelREST(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(2, 2)
		b.inactiveActivity = fence
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		blocked, release := musicCapacityBarrier(t)
		defer release()
		forbidInactiveGatewayRouting(t, b)
		b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
			t.Error("a cancelled lookup reached cleanup policy classification")
			return nil, nil
		}
		var requests atomic.Int32
		canceled := make(chan error, 1)
		useInactiveGatewayChannelTransport(b, func(req *http.Request) (*http.Response, error) {
			requests.Add(1)
			if req.Method != http.MethodGet || req.URL.Path != "/channels/654" {
				t.Errorf("unexpected guild resolution request: %s %s", req.Method, req.URL.Path)
			}
			select {
			case <-req.Context().Done():
				err := req.Context().Err()
				canceled <- err
				<-blocked // Stop must still track the worker until transport unwinds.
				return nil, err
			case <-blocked:
				return nil, errors.New("test released an uncancelled channel request")
			}
		})

		first := post(0, 654, 987, 111, false, "https://youtu.be/cancelled")
		queued := post(0, 654, 988, 111, false, "queued")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		requireOrdinaryPanelGatewayReturned(t, queued)
		if requests.Load() != 1 || fence.snapshot("654").pending != 2 {
			t.Fatal("the pending channel request did not hold both receipts")
		}
		stopped := make(chan struct{})
		go func() {
			b.Stop()
			close(stopped)
		}()
		synctest.Wait()
		select {
		case err := <-canceled:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("channel request cancellation = %v", err)
			}
		default:
			t.Fatal("Stop did not cancel the channel request")
		}
		if fence.snapshot("654").pending != 2 {
			t.Fatal("Stop lost transport cancellation or settled work before transport returned")
		}
		select {
		case <-stopped:
			t.Fatal("Stop returned while the transport still held the gateway worker")
		default:
		}
		release()
		<-stopped
		synctest.Wait()
		if requests.Load() != 1 || fence.snapshot("654").cell != nil || len(b.messageRouting.owners) != 0 {
			t.Fatal("shutdown ran queued work or leaked a provisional cell or routing owner")
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireInactiveActivityQueueTestIdle(t, b, &b.inactiveActivityQueue)
	})
}

func useInactiveGatewayChannelTransport(b *Bot, transport cleanupProofTransport) {
	b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
		disgorest.WithURL("https://inactive-gateway.invalid"), disgorest.WithRateLimiter(inactiveGatewayTestLimiter{}),
		disgorest.WithHTTPClient(&http.Client{Transport: transport})))})
}

// The Disgo default limiter starts a perpetual cleanup ticker. These fixtures
// test context propagation through REST, not rate-limit scheduling.
type inactiveGatewayTestLimiter struct{}

func (inactiveGatewayTestLimiter) MaxRetries() int       { return 0 }
func (inactiveGatewayTestLimiter) Close(context.Context) {}
func (inactiveGatewayTestLimiter) Reset()                {}
func (inactiveGatewayTestLimiter) Wait(ctx context.Context, _ *disgorest.CompiledEndpoint) error {
	return ctx.Err()
}
func (inactiveGatewayTestLimiter) Unlock(*disgorest.CompiledEndpoint, *http.Response) error {
	return nil
}

func inactiveGatewayChannelResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Status: http.StatusText(status), Body: io.NopCloser(strings.NewReader(body))}
}

func forbidInactiveGatewayRouting(t *testing.T, b *Bot) {
	t.Helper()
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		t.Error("guild-less cleanup reached music URL routing")
		return nil, nil
	}
	b.getMusicPanelConfigContextFn = func(context.Context, string) (*models.MusicChannel, error) {
		t.Error("guild-less cleanup reached music panel routing")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Error("guild-less cleanup reached TTS routing")
		return nil, nil
	}
}

func requireInactiveGatewayQueueIdle(t *testing.T, b *Bot) {
	t.Helper()
	b.inactiveActivityQueue.mu.Lock()
	defer b.inactiveActivityQueue.mu.Unlock()
	if owners := len(b.inactiveActivityQueue.channels); owners != 0 {
		t.Fatalf("gateway queue did not retire: %d channel owners", owners)
	}
}

func TestInactiveGatewayActivityProductionConstructorBindsFencedListener(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := &stubDisgoEventManager{}
		original := newDisgoClientFn
		defer func() { newDisgoClientFn = original }()
		newDisgoClientFn = func(string, string, voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
			return &disgobot.Client{EventManager: events, Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithRateLimiter(inactiveGatewayTestLimiter{})))}, nil
		}
		b, err := New(&config.Config{DiscordToken: "test-token", Timezone: "UTC"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Stop()
		if b.inactiveActivity == nil {
			t.Fatal("the production constructor left the fence disabled")
		}
		entered := make(chan struct{})
		b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, guildID, channelID string) (*models.Channel, error) {
			if guildID != "321" || channelID != "654" {
				t.Errorf("unexpected policy read %s:%s", guildID, channelID)
			}
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		post := inactiveGatewayListenerDispatch(t, events)
		returned := post(321, 654, 987, 112, false, "early message")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, returned)
		select {
		case <-entered:
		default:
			t.Fatal("the bound constructor listener did not start the cleanup worker")
		}
		if pending := b.inactiveActivity.snapshot("654").pending; pending != 1 {
			t.Fatalf("early message held %d credits, want one", pending)
		}
		b.Stop()
		if b.inactiveActivity.snapshot("654").cell != nil {
			t.Fatal("shutdown did not settle the canceled early receipt")
		}
	})
}

func inactiveGatewayTestDispatch(t *testing.T, b *Bot) func(guild, channel, message, author snowflake.ID, bot bool, content string) <-chan struct{} {
	t.Helper()
	events := &stubDisgoEventManager{}
	bindDisgoBotHandlers(&disgobot.Client{EventManager: events}, b)
	return inactiveGatewayListenerDispatch(t, events)
}

func inactiveGatewayListenerDispatch(t *testing.T, events *stubDisgoEventManager) func(guild, channel, message, author snowflake.ID, bot bool, content string) <-chan struct{} {
	t.Helper()
	if len(events.listeners) != 1 {
		t.Fatalf("listener registrations = %d, want 1", len(events.listeners))
	}
	listener, ok := events.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok || listener.OnGuildMessageCreate == nil {
		t.Fatalf("missing guild message create listener: %T", events.listeners[0])
	}
	return func(guild, channel, message, author snowflake.ID, bot bool, content string) <-chan struct{} {
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			listener.OnGuildMessageCreate(&disgoevents.GuildMessageCreate{GenericGuildMessage: &disgoevents.GenericGuildMessage{
				GuildID: guild, ChannelID: channel, MessageID: message,
				Message: disgodiscord.Message{Content: content, Type: disgodiscord.MessageTypeDefault, Author: disgodiscord.User{ID: author, Bot: bot}},
			}})
		}()
		return returned
	}
}

func recordInactiveGatewayRouting(b *Bot) <-chan string {
	routed := make(chan string, 16)
	b.getMusicPanelConfigFn = func(guild string) (*models.MusicChannel, error) {
		routed <- "url:" + guild
		return nil, nil
	}
	b.getMusicPanelConfigContextFn = func(_ context.Context, guild string) (*models.MusicChannel, error) {
		routed <- "panel:" + guild
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guild string) (*models.TTSChannel, error) {
		routed <- "tts:" + guild
		return nil, nil
	}
	return routed
}

func requireInactiveGatewayRoutes(t *testing.T, routed <-chan string, want []string) {
	t.Helper()
	var got []string
	for len(routed) > 0 {
		got = append(got, <-routed)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("routing effects = %v, want %v", got, want)
	}
}
