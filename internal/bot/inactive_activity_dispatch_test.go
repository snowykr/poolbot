package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgorest "github.com/disgoorg/disgo/rest"
	"poolbot/internal/models"
)

func newInactiveActivityDispatchFixture(t *testing.T, now time.Time) (*Bot, inactiveCleanupRun, models.Channel) {
	t.Helper()
	channel := cleanupChannelTarget{GuildID: "101", ID: "201", Name: "room"}
	armedAt := now.Add(-10 * time.Minute)
	config := models.Channel{
		GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive,
		Interval: 300, LastActivity: &armedAt, ConfigGeneration: 5, PolicyRevision: 7,
	}
	task := newInactiveCleanupTask(channel.ID, config.Interval, &armedAt, config.ConfigGeneration, nil)
	b := &Bot{
		cleanupTasks:     map[string]*CleanupTask{channel.taskKey(): task},
		inactiveActivity: newInactiveActivityFence(1, 1),
		cleanupNowFn:     func() time.Time { return now },
	}
	if !b.inactiveActivity.register(channel.GuildID, channel.ID) {
		t.Fatal("could not register fixture channel")
	}
	b.inactiveActivity.finishRegistration()
	// Observe completion wakes without starting an unrelated recovery worker.
	b.inactiveActivityRecovery.once.Do(func() { b.inactiveActivityRecovery.wake = make(chan struct{}, 1) })
	return b, inactiveCleanupRun{channel: channel, taskKey: channel.taskKey(), task: task, policyRevision: config.PolicyRevision}, config
}

func TestInactiveActivityDispatchRejectsCrossedPolicyRead(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name         string
		crossAtWait  int
		finalization bool
		rateLimited  bool
		priorDenial  bool
		wantBefore   []string
	}{
		{name: "page", crossAtWait: 1},
		{name: "bulk delete", crossAtWait: 2, wantBefore: []string{http.MethodGet}},
		{name: "bulk 429 retry", crossAtWait: 3, rateLimited: true, wantBefore: []string{http.MethodGet, http.MethodPost}},
		{name: "final clear", finalization: true, wantBefore: []string{http.MethodGet, http.MethodPost}},
		{name: "prior genuine denial", crossAtWait: 3, priorDenial: true, wantBefore: []string{http.MethodGet, http.MethodDelete}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			b, run, live := newInactiveActivityDispatchFixture(t, now)
			armedAt := *live.LastActivity
			var waits, retries, clears, denials int
			var requests []string
			var crossed, bulkDeleted bool
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter(), afterWait: func() { waits++ }}
			b.getInactiveCleanupChannelConfigFn = func(readCtx context.Context, _, _ string) (*models.Channel, error) {
				if readCtx != ctx {
					t.Fatal("policy read did not use worker context")
				}
				snapshot := live
				crossThisRead := limiter.locked && waits == tt.crossAtWait
				if tt.finalization {
					crossThisRead = bulkDeleted && !limiter.locked
				}
				if crossed || !crossThisRead {
					return &snapshot, nil
				}
				if !b.cleanupTasksMux.TryLock() {
					t.Fatal("policy read held cleanup task lock")
				}
				b.cleanupTasksMux.Unlock()
				fence := b.inactiveActivity
				if fence.unregister(run.channel.GuildID, run.channel.ID) {
					t.Fatal("policy read did not pin the clean activity cell")
				}
				credit := fence.admit(run.channel.GuildID, run.channel.ID, armedAt, false)
				// Even admission followed by settlement before the read returns must
				// invalidate the captured witness; no durable policy has changed here.
				if credit == nil || credit.crossed != nil || !fence.settle(credit) || !fence.snapshot(run.channel.ID).clean() {
					t.Fatal("activity must settle without installing a finalization token")
				}
				crossed = true
				return &snapshot, nil
			}
			b.cleanupWaitFn = func(waitCtx context.Context, delay time.Duration) bool {
				retries++
				if waitCtx != ctx || delay != timerRetryBaseDelay || limiter.locked || !crossed || retries != 1 || tt.priorDenial ||
					clears != 0 || denials != 0 || !slices.Equal(requests, tt.wantBefore) || !b.isCleanupTaskCurrent(run.taskKey, run.task) {
					t.Fatalf("retry: delay=%v limiter locked=%t crossed=%t retries=%d clears=%d denials=%d requests=%v", delay, limiter.locked, crossed, retries, clears, denials, requests)
				}
				return true
			}
			b.clearInactiveActivityIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
				clears++
				if !crossed || retries != 1 || limiter.locked || tt.priorDenial {
					t.Fatal("clear must only run after a fresh authorized retry")
				}
				live.LastActivity = nil
				return true, nil
			}
			b.recordCleanupPermissionDenialFn = func(writeCtx context.Context, guildID, channelID string, revision int64, attempts int, _ time.Time) (*models.Channel, error) {
				denials++
				if !tt.priorDenial || !crossed || limiter.locked || !slices.Equal(requests, tt.wantBefore) || writeCtx != ctx ||
					guildID != live.GuildID || channelID != live.ChannelID || revision != live.PolicyRevision || attempts != live.DeniedAttempts {
					t.Fatal("local refusal cannot synthesize a denial or obscure the prior typed Discord denial")
				}
				live.DeniedAttempts++
				live.PermissionSuspendedAt = &now
				return &live, nil
			}

			firstID, secondID := snowflakeID(armedAt.Add(-time.Second)), snowflakeID(armedAt.Add(-2*time.Second))
			page := fmt.Sprintf(`[{"id":%q},{"id":%q}]`, firstID, secondID)
			if tt.priorDenial {
				b.rememberReadyBotUserID("401")
				old := now.Add(-15 * 24 * time.Hour)
				page = fmt.Sprintf(`[{"id":%q,"author":{"id":"301"}},{"id":%q,"author":{"id":"401","bot":true}}]`, snowflakeID(old), snowflakeID(old.Add(-time.Second)))
			}
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				requests = append(requests, req.Method)
				if !limiter.locked || req.Context() != ctx {
					t.Fatal("request did not use the guarded REST path and worker context")
				}
				status, body := http.StatusNoContent, ""
				headers := make(http.Header)
				switch req.Method {
				case http.MethodGet:
					status, body = http.StatusOK, page
					if bulkDeleted {
						body = `[]`
					}
				case http.MethodPost:
					if tt.rateLimited && !crossed {
						status, body = http.StatusTooManyRequests, `{}`
						headers.Set("X-RateLimit-Bucket", "inactive-activity-test")
						headers.Set("Retry-After", "0")
						headers.Set("Via", "1.1 discord")
					} else {
						bulkDeleted = true
					}
				case http.MethodDelete:
					status, body = http.StatusForbidden, `{"code":50013,"message":"Missing Permissions"}`
				}
				return &http.Response{StatusCode: status, Header: headers, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithURL("https://inactive-cleanup.invalid"), disgorest.WithRateLimiter(limiter),
				disgorest.WithHTTPClient(&http.Client{Transport: transport})))})

			b.runInactivePurgeUntilSettled(ctx, run, armedAt, live.DeniedAttempts)
			if !crossed || limiter.locked {
				t.Fatalf("policy crossed=%t limiter locked=%t", crossed, limiter.locked)
			}
			if tt.priorDenial {
				if retries != 0 || clears != 0 || denials != 1 || live.DeniedAttempts != 1 || !slices.Equal(requests, tt.wantBefore) {
					t.Fatalf("retries=%d clears=%d denials=%d persisted attempts=%d requests=%v", retries, clears, denials, live.DeniedAttempts, requests)
				}
				return
			}
			wantRequests := append(slices.Clone(tt.wantBefore), http.MethodGet)
			if !tt.finalization {
				wantRequests = append(wantRequests, http.MethodPost)
			}
			if retries != 1 || clears != 1 || denials != 0 || b.isCleanupTaskCurrent(run.taskKey, run.task) || !slices.Equal(requests, wantRequests) {
				t.Fatalf("retries=%d clears=%d denials=%d requests=%v, want %v and retired owner", retries, clears, denials, requests, wantRequests)
			}
		})
	}
}

func TestInactiveActivityDispatchRetainsOnlyUnresolvedBulkDenial(t *testing.T) {
	for _, tt := range []struct {
		name        string
		refuseAt    int
		wantDeletes int
		localStale  bool
		nonDenial   bool
		wantRecord  bool
		wantRetry   bool
	}{
		{name: "first fallback refused", refuseAt: 3, wantRecord: true},
		{name: "second fallback refused", refuseAt: 4, wantDeletes: 1, wantRecord: true},
		{name: "fallback completes", wantDeletes: 2},
		{name: "unrelated single refused after fallback", refuseAt: 5, wantDeletes: 2, wantRetry: true},
		{name: "revalidation rejects replaced revision", refuseAt: 3, localStale: true},
		{name: "fallback from nonpermission error refused", refuseAt: 3, nonDenial: true, wantRetry: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
			b, run, live := newInactiveActivityDispatchFixture(t, now)
			armedAt := *live.LastActivity
			var waits, retries, clears, denials, denialReads int
			var refused bool
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter(), afterWait: func() { waits++ }}
			b.getInactiveCleanupChannelConfigFn = func(readCtx context.Context, guildID, channelID string) (*models.Channel, error) {
				if readCtx != ctx || guildID != live.GuildID || channelID != live.ChannelID {
					t.Fatal("bulk fallback policy read used the wrong scope")
				}
				if refused && !limiter.locked && retries == 0 {
					denialReads++
				}
				if !refused && limiter.locked && waits == tt.refuseAt {
					refused = true
					if tt.localStale {
						live.PolicyRevision++
					} else {
						credit := b.inactiveActivity.admit(guildID, channelID, armedAt, false)
						if credit == nil || !b.inactiveActivity.settle(credit) {
							t.Fatal("could not cross the guard with settled activity")
						}
					}
				}
				snapshot := live
				return &snapshot, nil
			}
			b.cleanupWaitFn = func(waitCtx context.Context, delay time.Duration) bool {
				if waitCtx != ctx || delay != timerRetryBaseDelay || !tt.wantRetry || !refused || limiter.locked || retries != 0 || denials != 0 {
					t.Fatalf("unexpected fallback retry: delay=%v refused=%t retries=%d denials=%d", delay, refused, retries, denials)
				}
				retries++
				return true
			}
			b.recordCleanupPermissionDenialFn = func(writeCtx context.Context, guildID, channelID string, revision int64, attempts int, _ time.Time) (*models.Channel, error) {
				if !tt.wantRecord || !refused || limiter.locked || denialReads != 1 || denials != 0 || writeCtx != ctx ||
					guildID != live.GuildID || channelID != live.ChannelID || revision != live.PolicyRevision || attempts != 0 {
					t.Fatal("fallback denial was not the one genuine, freshly revalidated Discord observation")
				}
				denials++
				live.DeniedAttempts++
				live.PermissionSuspendedAt = &now
				return &live, nil
			}
			b.clearInactiveActivityIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
				if tt.wantRecord || tt.localStale || limiter.locked || clears != 0 || (tt.wantRetry && retries != 1) {
					t.Fatal("fallback cleared before its outcome settled")
				}
				clears++
				live.LastActivity = nil
				return true, nil
			}

			ids := []string{snowflakeID(armedAt.Add(-time.Second)), snowflakeID(armedAt.Add(-2 * time.Second))}
			if tt.refuseAt == 5 {
				ids = append(ids, snowflakeID(now.Add(-15*24*time.Hour)))
			}
			messages := make([]string, len(ids))
			for i, id := range ids {
				messages[i] = fmt.Sprintf(`{"id":%q,"author":{"id":"401","bot":true}}`, id)
			}
			b.rememberReadyBotUserID("401")
			page := "[" + strings.Join(messages, ",") + "]"
			messagesPath := "/channels/" + run.channel.ID + "/messages"
			wantRequests := []string{"GET " + messagesPath, "POST " + messagesPath + "/bulk-delete"}
			for _, id := range ids[:tt.wantDeletes] {
				wantRequests = append(wantRequests, "DELETE "+messagesPath+"/"+id)
			}
			if tt.wantRetry {
				wantRequests = append(wantRequests, "GET "+messagesPath)
			}
			var requests []string
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				request := req.Method + " " + req.URL.Path
				i := len(requests)
				if !limiter.locked || req.Context() != ctx || i >= len(wantRequests) || request != wantRequests[i] {
					t.Fatalf("unexpected request %q after %v; want %v", request, requests, wantRequests)
				}
				requests = append(requests, request)
				status, body := http.StatusNoContent, ""
				switch req.Method {
				case http.MethodGet:
					status, body = http.StatusOK, page
					if retries != 0 {
						body = `[]`
					}
				case http.MethodPost:
					status, body = http.StatusForbidden, `{"code":50013,"message":"Missing Permissions"}`
					if tt.nonDenial {
						status, body = http.StatusBadRequest, `{"code":50034,"message":"Message too old to bulk delete"}`
					}
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithURL("https://inactive-cleanup.invalid"), disgorest.WithRateLimiter(limiter),
				disgorest.WithHTTPClient(&http.Client{Transport: transport})))})

			func() {
				defer b.discardCurrentCleanupTask(run.taskKey, run.task)
				b.runInactivePurgeUntilSettled(ctx, run, armedAt, live.DeniedAttempts)
			}()
			wantDenialReads := 0
			if tt.wantRecord || tt.localStale {
				wantDenialReads = 1
			}
			wantClear := !tt.wantRecord && !tt.localStale
			if !slices.Equal(requests, wantRequests) || limiter.locked || refused != (tt.refuseAt != 0) || denialReads != wantDenialReads ||
				(denials == 1) != tt.wantRecord || (clears == 1) != wantClear || (retries == 1) != tt.wantRetry || b.currentCleanupTask(run.taskKey) != nil {
				t.Fatalf("requests=%v refused=%t denial reads=%d denials=%d clears=%d retries=%d", requests, refused, denialReads, denials, clears, retries)
			}
		})
	}
}

func TestInactiveActivityClearMissRevalidatesOwner(t *testing.T) {
	for _, tt := range []struct {
		name        string
		wantClears  int
		wantFetches int
		wantWaits   []time.Duration
	}{
		{name: "retry deadline changed", wantClears: 2, wantFetches: 2, wantWaits: []time.Duration{timerRetryBaseDelay, 90*time.Second - timerRetryBaseDelay}},
		{name: "denial attempts changed", wantClears: 2, wantFetches: 3, wantWaits: []time.Duration{timerRetryBaseDelay}},
		{name: "repeated miss", wantClears: 3, wantFetches: 3, wantWaits: []time.Duration{timerRetryBaseDelay, 2 * timerRetryBaseDelay}},
		{name: "permission hold", wantClears: 1, wantFetches: 1},
		{name: "stale revision", wantClears: 1, wantFetches: 1},
		{name: "superseded owner", wantClears: 1, wantFetches: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
			b, run, live := newInactiveActivityDispatchFixture(t, now)
			b.cleanupNowFn = func() time.Time { return now }
			clearCutoff := now
			var clears, fetches, postMissReads int
			var waits []time.Duration
			var replacement *CleanupTask
			b.getInactiveCleanupChannelConfigFn = func(readCtx context.Context, guildID, channelID string) (*models.Channel, error) {
				if readCtx != ctx || guildID != live.GuildID || channelID != live.ChannelID {
					t.Fatal("clear miss revalidation was not scoped to the worker and channel")
				}
				if clears == 1 && len(waits) == 0 {
					postMissReads++
				}
				snapshot := live
				return &snapshot, nil
			}
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches++
				if fetches > tt.wantFetches {
					t.Fatal("unexpected additional fetch after clear miss")
				}
				return nil, nil
			}
			b.clearInactiveActivityIfCurrentFn = func(writeCtx context.Context, expected models.Channel) (bool, error) {
				clears++
				if writeCtx != ctx || clears > tt.wantClears || !b.isCleanupTaskCurrent(run.taskKey, run.task) ||
					expected.DeniedAttempts != live.DeniedAttempts || !timestampsEqual(expected.DeniedRetryAt, live.DeniedRetryAt) ||
					(live.DeniedRetryAt != nil && now.Before(*live.DeniedRetryAt)) {
					t.Fatal("clear retry did not retain the owner and use the newly eligible row")
				}
				if clears > 1 && clears == tt.wantClears {
					live.LastActivity = nil
					return true, nil
				}
				switch tt.name {
				case "retry deadline changed":
					retryAt := now.Add(90 * time.Second)
					live.DeniedRetryAt = &retryAt
				case "denial attempts changed":
					live.DeniedAttempts++
				case "permission hold":
					live.PermissionSuspendedAt = &now
				case "stale revision":
					live.PolicyRevision++
				case "superseded owner":
					replacement = newInactiveCleanupTask(run.channel.ID, live.Interval, live.LastActivity, live.ConfigGeneration+1, nil)
					b.cleanupTasksMux.Lock()
					b.cleanupTasks[run.taskKey] = replacement
					b.cleanupTasksMux.Unlock()
				}
				return false, nil
			}
			b.cleanupWaitFn = func(waitCtx context.Context, delay time.Duration) bool {
				i := len(waits)
				if waitCtx != ctx || i >= len(tt.wantWaits) || delay != tt.wantWaits[i] ||
					postMissReads != 1 || !b.isCleanupTaskCurrent(run.taskKey, run.task) || b.inactiveActivity.snapshot(run.channel.ID).finalizing != nil {
					t.Fatalf("unexpected miss wait: delay=%v waits=%v fresh reads=%d", delay, waits, postMissReads)
				}
				waits = append(waits, delay)
				now = now.Add(delay)
				return true
			}
			b.recordCleanupPermissionDenialFn = func(context.Context, string, string, int64, int, time.Time) (*models.Channel, error) {
				t.Fatal("clear miss cannot be charged as a Discord denial")
				return nil, nil
			}

			func() {
				defer b.discardCurrentCleanupTask(run.taskKey, run.task) // The runtime's exit disposition.
				b.runInactivePurgeUntilSettled(ctx, run, clearCutoff, live.DeniedAttempts)
			}()
			wantReads := 1
			if replacement != nil {
				wantReads = 0
			}
			if clears != tt.wantClears || fetches != tt.wantFetches || postMissReads != wantReads || !slices.Equal(waits, tt.wantWaits) ||
				b.currentCleanupTask(run.taskKey) != replacement || (live.LastActivity == nil) != (tt.wantClears > 1) {
				t.Fatalf("clears=%d fetches=%d post-miss reads=%d waits=%v owner=%p replacement=%p armed=%t",
					clears, fetches, postMissReads, waits, b.currentCleanupTask(run.taskKey), replacement, live.LastActivity != nil)
			}
		})
	}
}

func TestInactiveActivityDispatchFinalizationHandoff(t *testing.T) {
	casErr := errors.New("ambiguous clear")
	panicValue := errors.New("panicking clear")
	for _, tt := range []struct {
		name     string
		cleared  bool
		replaced bool
		err      error
		panics   bool
	}{
		{name: "success", cleared: true},
		{name: "success after owner replacement", cleared: true, replaced: true},
		{name: "miss"},
		{name: "error", err: casErr},
		{name: "canceled", err: context.Canceled},
		{name: "panic", panics: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
			b, run, live := newInactiveActivityDispatchFixture(t, now)
			observed := live
			fence := b.inactiveActivity
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
				config := live
				return &config, nil
			}
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				live.UpdatedAt = now // Final authorization must use the newer row, not observed.
				return nil, nil
			}

			var token *inactiveActivityFinalization
			var credit *inactiveActivityCredit
			var replacement *CleanupTask
			var retired bool
			run.task.cancel = func() {
				retired = true
				if b.currentCleanupTask(run.taskKey) != nil {
					t.Fatal("retirement did not remove the old owner")
				}
				select {
				case <-token.done:
					t.Fatal("successful handoff woke the crossing receipt before retiring the old owner")
				default:
				}
			}
			b.clearInactiveActivityIfCurrentFn = func(writeCtx context.Context, expected models.Channel) (bool, error) {
				if !b.cleanupTasksMux.TryLock() {
					t.Fatal("clear held cleanup task lock")
				}
				b.cleanupTasksMux.Unlock()
				if !fence.mu.TryLock() {
					t.Fatal("clear held the activity registry lock")
				}
				fence.mu.Unlock()
				if writeCtx != ctx || expected.LastActivity == nil || expected.LastActivity == live.LastActivity || *expected.LastActivity != *live.LastActivity {
					t.Fatal("clear did not receive the worker context and a copied exact arm")
				}
				expected.LastActivity = live.LastActivity
				if expected != live {
					t.Fatalf("clear row=%+v, want %+v", expected, live)
				}
				token = fence.snapshot(run.channel.ID).finalizing
				// Publish a receipt equal to the armed timestamp. This proves the
				// registry handoff, not replay or persistence by the gateway worker.
				credit = fence.admit(run.channel.GuildID, run.channel.ID, *live.LastActivity, false)
				if token == nil || credit == nil || credit.crossed != token {
					t.Fatal("equal-time receipt did not capture the in-flight clear token")
				}
				select {
				case <-token.done:
					t.Fatal("token completed before clear returned")
				default:
				}
				if tt.replaced {
					replacement = newInactiveCleanupTask(run.channel.ID, live.Interval, live.LastActivity, live.ConfigGeneration+1, nil)
					b.cleanupTasksMux.Lock()
					b.cleanupTasks[run.taskKey] = replacement
					b.cleanupTasksMux.Unlock()
				}
				if tt.panics {
					panic(panicValue)
				}
				if tt.err == context.Canceled {
					cancel()
					return false, writeCtx.Err()
				}
				return tt.cleared, tt.err
			}

			var err error
			func() {
				defer func() {
					if got := recover(); (tt.panics && got != panicValue) || (!tt.panics && got != nil) {
						t.Fatalf("unexpected panic: %v", got)
					}
				}()
				err = b.executeInactiveCleanupTarget(ctx, run, now, &observed)
			}()
			wantErr := tt.err
			if !tt.cleared && !tt.panics && tt.err == nil {
				wantErr = errInactiveCleanupClearMiss
			}
			if token == nil || credit == nil || !errors.Is(err, wantErr) || retired != (tt.cleared && !tt.replaced) {
				t.Fatalf("token=%v credit=%v clear err=%v (want %v) retired=%t", token != nil, credit != nil, err, wantErr, retired)
			}
			wantOwner := replacement
			if !tt.cleared {
				wantOwner = run.task
			}
			if b.currentCleanupTask(run.taskKey) != wantOwner {
				t.Fatal("clear completion changed the wrong task owner")
			}
			select {
			case <-token.done:
			default:
				t.Fatal("clear result did not complete the finalization token")
			}
			wantTokenErr := tt.err
			if tt.panics {
				wantTokenErr = errInactiveCleanupClearInterrupted
			}
			if token.cleared != tt.cleared || token.err != wantTokenErr {
				t.Fatalf("token result=%t, %v; want %t, %v", token.cleared, token.err, tt.cleared, wantTokenErr)
			}
			if snapshot := fence.snapshot(run.channel.ID); snapshot.finalizing != nil || snapshot.pending != 1 || !fence.settle(credit) {
				t.Fatal("completion did not leave the crossing receipt pending for its worker")
			}
			select {
			case <-b.inactiveActivityRecovery.wake:
			default:
				t.Fatal("completion did not wake recovery")
			}
		})
	}
}
