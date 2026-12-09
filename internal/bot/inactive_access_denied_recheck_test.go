package bot

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

func missingAccessError() error {
	return disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")
}

func (p *persistedInactiveConfig) disable() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.config.Enabled = false
}

func (p *persistedInactiveConfig) recordCleanupPermissionDenial(ctx context.Context, guildID, channelID string, policyRevision int64, observedAttempts int, retryAt time.Time) (*models.Channel, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	row := &p.config
	if !row.Enabled || row.GuildID != guildID || row.ChannelID != channelID || row.PolicyRevision != policyRevision || row.DeniedAttempts != observedAttempts || row.PermissionSuspendedAt != nil {
		return nil, nil
	}
	row.DeniedAttempts++
	if row.DeniedAttempts == models.CleanupPermissionDenialLimit {
		suspendedAt := retryAt.Add(-computeTimerRetryDelay(observedAttempts))
		row.PermissionSuspendedAt = &suspendedAt
		row.DeniedRetryAt = nil
	} else {
		row.DeniedRetryAt = &retryAt
	}
	committed := *row
	return &committed, nil
}

type inactivePermissionClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *inactivePermissionClock) current() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *inactivePermissionClock) advance(delay time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(delay)
}

func bindInactivePurgePermissionState(h *inactivePurgeHarness, persisted *persistedInactiveConfig, clock *inactivePermissionClock) {
	h.armedAt = *persisted.snapshot().LastActivity
	b := h.bot
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return persisted.snapshot(), nil
	}
	b.recordCleanupPermissionDenialFn = persisted.recordCleanupPermissionDenial
	b.cleanupNowFn = clock.current
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case h.retryDelays <- delay:
			clock.advance(delay)
			return ctx.Err() == nil
		case <-ctx.Done():
			return false
		}
	}
}

func newInactivePurgePermissionHarness(t *testing.T) (*inactivePurgeHarness, *persistedInactiveConfig, *inactivePermissionClock) {
	t.Helper()
	h := newInactivePurgeHarness(t)
	now := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)
	armedAt := now.Add(-10 * time.Minute)
	persisted := &persistedInactiveConfig{config: models.Channel{
		GuildID: h.channel.GuildID, ChannelID: h.channel.ID, Option: CleanupModeInactive, Enabled: true,
		Interval: 300, ConfigGeneration: defaultTimerGeneration, PolicyRevision: 7, LastActivity: &armedAt,
	}}
	clock := &inactivePermissionClock{now: now}
	bindInactivePurgePermissionState(h, persisted, clock)
	return h, persisted, clock
}

func TestInactivePurgeRecoversOnAScheduledRecheckAfterAccessReturns(t *testing.T) {
	const deniedAttempts = 2

	harness, persisted, clock := newInactivePurgePermissionHarness(t)
	b := harness.bot
	postedAfterCutoff := snowflakeID(clock.current().Add(time.Second))
	firstOldID := snowflakeID(harness.armedAt.Add(time.Minute))
	secondOldID := snowflakeID(harness.armedAt)
	var fetches atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		if fetches.Add(1) <= deniedAttempts {
			return nil, missingAccessError()
		}
		otherBot := &discordUser{ID: "bot-2", Bot: true}
		return []*discordMessage{{ID: postedAfterCutoff, Author: otherBot}, {ID: firstOldID, Author: otherBot}, {ID: secondOldID, Author: otherBot}}, nil
	}
	purged := make(chan []string, 1)
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		lastActivity := clock.current()
		_, _ = persisted.advanceLastActivity(&lastActivity)
		purged <- append([]string(nil), messageIDs...)
		return len(messageIDs)
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		t.Error("a permission error must not retire the persisted config")
		return false, nil
	}
	harness.start(t)

	select {
	case <-harness.runtimeEnded:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the purge to run on a scheduled recheck once access returned")
	}

	select {
	case messageIDs := <-purged:
		if want := []string{firstOldID, secondOldID}; !reflect.DeepEqual(messageIDs, want) {
			t.Fatalf("purged messages = %v, want %v so the message posted after the cutoff survives", messageIDs, want)
		}
	default:
		t.Fatal("expected the recovered purge to delete the expired messages")
	}
	if row := persisted.snapshot(); row.DeniedAttempts != deniedAttempts || row.PermissionSuspendedAt != nil {
		t.Fatalf("successful recovery must not reset the denial budget, got %+v", row)
	}
	if rechecks := len(harness.retryDelays); rechecks != deniedAttempts {
		t.Fatalf("scheduled rechecks = %d, want %d", rechecks, deniedAttempts)
	}
	for attempt := 0; attempt < deniedAttempts; attempt++ {
		if delay, want := <-harness.retryDelays, computeTimerRetryDelay(attempt); delay != want {
			t.Fatalf("recheck %d delay = %v, want %v", attempt, delay, want)
		}
	}
}

func TestInactivePurgeAdoptsHumanActivityMissedWhileAccessWasDeniedInsteadOfPurgingIt(t *testing.T) {
	harness, persisted, _ := newInactivePurgePermissionHarness(t)
	b := harness.bot
	missedMessageAt := normalizeTimestamp(harness.armedAt.Add(6 * time.Minute).Truncate(time.Millisecond))
	var fetches atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		if fetches.Add(1) == 1 {
			return nil, missingAccessError()
		}
		return []*discordMessage{
			{ID: snowflakeID(missedMessageAt), Author: &discordUser{ID: "user-1"}},
			{ID: snowflakeID(harness.armedAt), Author: &discordUser{ID: "user-1"}},
		}, nil
	}
	b.refreshInactiveLastActivityFn = func(_, _ string, lastActivity *time.Time) error {
		_, err := persisted.advanceLastActivity(lastActivity)
		return err
	}
	rearmed := make(chan time.Time, 1)
	b.launchInactiveStartupRestoreFn = func(_, _ string, _ int, lastActivity *time.Time) {
		rearmed <- *lastActivity
	}
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		t.Errorf("a message posted while access was denied must not be purged early, got deletes for %v", messageIDs)
		return 0
	}

	harness.start(t)

	select {
	case armedFrom := <-rearmed:
		if !armedFrom.Equal(missedMessageAt) {
			t.Fatalf("runtime re-armed from %v, want %v", armedFrom, missedMessageAt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the runtime to be re-armed from the missed activity")
	}

	row := persisted.snapshot()
	if row.LastActivity == nil || !row.LastActivity.Equal(missedMessageAt) || row.ConfigGeneration != defaultTimerGeneration+1 || row.DeniedAttempts != 1 {
		t.Fatalf("missed activity must rearm the same policy without replenishing its denials, got %+v", row)
	}
	select {
	case <-harness.runtimeEnded:
	default:
		t.Fatal("expected the stale runtime to end before the runtime was re-armed")
	}
}

func TestInactivePurgeSuspendsWhenThePermissionDenialBudgetIsExhausted(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: missingAccessError()},
		{name: "missing permissions", err: missingPermissionsError()},
		{name: "forbidden without a discord code", err: disgoRESTError(http.StatusForbidden, 0, "")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness, persisted, clock := newInactivePurgePermissionHarness(t)
			b := harness.bot
			var fetches atomic.Int32
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches.Add(1)
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
				t.Error("a permission error must not retire the persisted config")
				return false, nil
			}

			harness.start(t)

			awaitInactivePurgeEnd(t, harness)
			if got := fetches.Load(); got != models.CleanupPermissionDenialLimit {
				t.Fatalf("history fetches = %d, want %d logical rounds", got, models.CleanupPermissionDenialLimit)
			}
			if got := len(harness.retryDelays); got != models.CleanupPermissionDenialLimit-1 {
				t.Fatalf("nonterminal delays = %d, want %d", got, models.CleanupPermissionDenialLimit-1)
			}
			for attempt := 0; attempt < models.CleanupPermissionDenialLimit-1; attempt++ {
				if delay, want := <-harness.retryDelays, computeTimerRetryDelay(attempt); delay != want {
					t.Fatalf("recheck %d delay = %v, want %v", attempt, delay, want)
				}
			}
			row := persisted.snapshot()
			if !row.Enabled || row.Option != CleanupModeInactive || row.Interval != 300 || !timestampsEqual(row.LastActivity, &harness.armedAt) || row.DeniedAttempts != models.CleanupPermissionDenialLimit || row.DeniedRetryAt != nil || row.PermissionSuspendedAt == nil || !row.PermissionSuspendedAt.Equal(clock.current()) {
				t.Fatalf("want terminal suspension retaining the cleanup policy, got %+v", row)
			}
		})
	}
}

func TestInactivePurgeRecordsOneDenialAndPreservesItsOwnMessageDelete(t *testing.T) {
	harness, persisted, clock := newInactivePurgePermissionHarness(t)
	b := harness.bot
	batch := newMixedAuthorBatch(harness.armedAt)
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return batch.messages, nil
	}
	recorded := batch.recordDeletesWithoutManageMessages(b)
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		harness.retryDelays <- delay
		return false
	}

	harness.start(t)
	awaitInactivePurgeEnd(t, harness)
	batch.assertOnlyOwnMessageWasTriedAfterTheDenial(t, recorded)
	row := persisted.snapshot()
	if row.DeniedAttempts != 1 || row.DeniedRetryAt == nil || !row.DeniedRetryAt.Equal(clock.current().Add(computeTimerRetryDelay(0))) || !timestampsEqual(row.LastActivity, &harness.armedAt) {
		t.Fatalf("want one committed denial and the original enrollment still armed after partial success, got %+v", row)
	}
}

func TestInactivePurgeRecordsBareForbiddenBulkDeleteWithoutFallingBack(t *testing.T) {
	harness, persisted, _ := newInactivePurgePermissionHarness(t)
	batch := newMixedAuthorBatch(harness.armedAt)
	b := harness.bot
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return batch.messages, nil
	}
	recorded := recordMessageDeletes(b, disgoRESTError(http.StatusForbidden, 0, ""), nil)
	b.cleanupWaitFn = func(context.Context, time.Duration) bool { return false }

	harness.start(t)
	awaitInactivePurgeEnd(t, harness)
	if len(recorded.bulk) != 1 || len(recorded.singles) != 0 || persisted.snapshot().DeniedAttempts != 1 {
		t.Fatalf("bulk = %v; singles = %v; row = %+v; want one failed bulk round and no single deletes", recorded.bulk, recorded.singles, persisted.snapshot())
	}
}

func awaitInactivePurgeEnd(t *testing.T, h *inactivePurgeHarness) {
	t.Helper()
	select {
	case <-h.runtimeEnded:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the inactive purge runtime to finish")
	}
	if h.runtimeRegistered() {
		t.Fatal("finished inactive purge still owns the runtime")
	}
}

func TestInactivePurgeResumesThePersistedDelayAndBudgetAfterRestart(t *testing.T) {
	first, persisted, clock := newInactivePurgePermissionHarness(t)
	var fetches atomic.Int32
	fetchDenied := func(string, string) ([]*discordMessage, error) {
		fetches.Add(1)
		return nil, missingAccessError()
	}
	first.bot.fetchChannelMessagesPageFn = fetchDenied
	first.bot.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		clock.advance(delay / 2)
		first.retryDelays <- delay
		<-ctx.Done()
		return false
	}
	first.start(t)
	var firstDelay time.Duration
	select {
	case firstDelay = <-first.retryDelays:
		if want := computeTimerRetryDelay(0); firstDelay != want {
			t.Fatalf("initial delay = %v, want %v", firstDelay, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the initial denial to commit a hold")
	}
	first.bot.Stop()
	awaitInactivePurgeEnd(t, first)
	if row := persisted.snapshot(); row.DeniedAttempts != 1 || row.DeniedRetryAt == nil || row.DeniedRetryAt.Sub(clock.current()) != firstDelay/2 {
		t.Fatalf("expected a half-elapsed persisted hold after Stop, got %+v", row)
	}

	restarted := newInactivePurgeHarness(t)
	bindInactivePurgePermissionState(restarted, persisted, clock)
	restarted.bot.fetchChannelMessagesPageFn = fetchDenied
	if !restarted.bot.restoreInactiveCleanupRuntimeIfMissingTarget(context.Background(), restarted.channel, 300, &restarted.armedAt, defaultTimerGeneration) {
		t.Fatal("expected the restarted receiver to own the eligible future retry")
	}
	awaitInactivePurgeEnd(t, restarted)
	if got := len(restarted.retryDelays); got != 2 {
		t.Fatalf("restart waits = %d, want remaining first hold and one new hold", got)
	}
	if got := <-restarted.retryDelays; got != firstDelay/2 {
		t.Fatalf("resumed delay = %v, want only %v remaining", got, firstDelay/2)
	}
	if got, want := <-restarted.retryDelays, computeTimerRetryDelay(1); got != want {
		t.Fatalf("next delay = %v, want %v", got, want)
	}

	suspended := newInactivePurgeHarness(t)
	bindInactivePurgePermissionState(suspended, persisted, clock)
	suspended.bot.fetchChannelMessagesPageFn = fetchDenied
	if suspended.bot.restoreInactiveCleanupRuntimeIfMissingTarget(context.Background(), suspended.channel, 300, &suspended.armedAt, defaultTimerGeneration) {
		t.Fatal("a fresh receiver must not install a suspended runtime")
	}
	if got := fetches.Load(); got != models.CleanupPermissionDenialLimit {
		t.Fatalf("history fetches across receivers = %d, want %d", got, models.CleanupPermissionDenialLimit)
	}
}

func TestInactivePurgeRetriesTheSameDenialWriteWithoutRepeatingDiscord(t *testing.T) {
	harness, persisted, _ := newInactivePurgePermissionHarness(t)
	b := harness.bot
	var fetches, writes atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches.Add(1)
		return nil, missingAccessError()
	}
	b.recordCleanupPermissionDenialFn = func(ctx context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
		if fetches.Load() != 1 || revision != 7 || attempts != 0 {
			t.Errorf("write for revision %d, attempts %d after %d fetches; want retry of the first observation", revision, attempts, fetches.Load())
		}
		if writes.Add(1) <= 2 {
			return nil, errors.New("temporary denial write failure")
		}
		return persisted.recordCleanupPermissionDenial(ctx, guildID, channelID, revision, attempts, retryAt)
	}
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		if writes.Load() == 3 {
			return false
		}
		return ctx.Err() == nil
	}

	harness.start(t)
	awaitInactivePurgeEnd(t, harness)
	if fetches.Load() != 1 || writes.Load() != 3 || persisted.snapshot().DeniedAttempts != 1 {
		t.Fatalf("fetches = %d; writes = %d; row = %+v; want one fetch, two failed writes, and the original commit", fetches.Load(), writes.Load(), persisted.snapshot())
	}
}

func TestInactivePurgeStaleDenialCASDoesNotDebitReplacementPolicy(t *testing.T) {
	harness, persisted, _ := newInactivePurgePermissionHarness(t)
	b := harness.bot
	var fetches, writes atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches.Add(1)
		return nil, missingAccessError()
	}
	b.recordCleanupPermissionDenialFn = func(ctx context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
		if writes.Add(1) == 1 {
			persisted.mu.Lock()
			persisted.config.PolicyRevision++ // Simulate replacement with identical generation and activity after delete/recreate.
			persisted.mu.Unlock()
		}
		return persisted.recordCleanupPermissionDenial(ctx, guildID, channelID, revision, attempts, retryAt)
	}

	harness.start(t)
	awaitInactivePurgeEnd(t, harness)
	row := persisted.snapshot()
	if fetches.Load() != 1 || writes.Load() != 1 || row.PolicyRevision != 8 || row.DeniedAttempts != 0 || row.DeniedRetryAt != nil || row.PermissionSuspendedAt != nil {
		t.Fatalf("fetches = %d; writes = %d; replacement = %+v; want the old denial discarded and replacement untouched", fetches.Load(), writes.Load(), row)
	}
}

func TestInactivePurgeRecheckExitsWithoutActingWhenTheConfigIsGone(t *testing.T) {
	harness, persisted, _ := newInactivePurgePermissionHarness(t)
	b := harness.bot
	var fetches atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches.Add(1)
		return nil, missingAccessError()
	}
	var configDeleted atomic.Bool
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if configDeleted.Load() {
			return nil, nil
		}
		return persisted.snapshot(), nil
	}
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		t.Errorf("a recheck without a config must not delete messages, got %v", messageIDs)
		return 0
	}
	var rechecks atomic.Int32
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		rechecks.Add(1)
		configDeleted.Store(true)
		return ctx.Err() == nil
	}

	harness.start(t)

	select {
	case <-harness.runtimeEnded:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the recheck owner to exit once the config was gone")
	}
	if got := rechecks.Load(); got != 1 {
		t.Fatalf("scheduled rechecks = %d, want 1", got)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetch attempts = %d, want 1", got)
	}
	if harness.runtimeRegistered() {
		t.Fatal("expected the runtime to be unregistered once the config was gone")
	}
}

func TestInactivePurgeKeepsOneRecheckOwnerUntilStop(t *testing.T) {
	harness, _, _ := newInactivePurgePermissionHarness(t)
	b := harness.bot
	var fetches atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches.Add(1)
		return nil, missingAccessError()
	}
	var waiting atomic.Int32
	backingOff := make(chan struct{}, 8)
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		waiting.Add(1)
		defer waiting.Add(-1)
		backingOff <- struct{}{}
		<-ctx.Done()
		return false
	}

	harness.start(t)

	select {
	case <-backingOff:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the denied purge to back off")
	}
	for relaunch := 0; relaunch < 3; relaunch++ {
		b.runInactiveStartupRestore(context.Background(), harness.channel.GuildID, harness.channel.ID, 300, &harness.armedAt, defaultTimerGeneration)
	}
	if got := waiting.Load(); got != 1 {
		t.Fatalf("in-flight recheck waits = %d, want 1", got)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetch attempts = %d, want 1", got)
	}

	b.Stop()

	select {
	case <-harness.runtimeEnded:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the recheck owner to exit on Stop")
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetch attempts after Stop = %d, want 1", got)
	}
}

func bindInactiveRestorePermissionState(h *inactiveRestoreHarness, now time.Time) *inactivePermissionClock {
	h.persisted.mu.Lock()
	h.persisted.config.PolicyRevision = 7
	h.persisted.mu.Unlock()

	clock := &inactivePermissionClock{now: now}
	h.bot.cleanupNowFn = clock.current
	h.bot.recordCleanupPermissionDenialFn = h.persisted.recordCleanupPermissionDenial
	return clock
}

func TestInactiveStartupChannelLookupDenialsSuspendWithoutRepeatingInitialAttempt(t *testing.T) {
	now := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)
	lastActivity := now.Add(-time.Hour)
	h := newInactiveRestoreHarness(t, now, 300, &lastActivity, nil, nil)
	clock := bindInactiveRestorePermissionState(h, now)
	b := h.bot
	var lookups atomic.Int32
	b.getCachedChannelFn = func(string) (*discordChannel, error) { return nil, nil }
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookups.Add(1)
		return nil, missingAccessError()
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		clock.advance(delay)
		return ctx.Err() == nil
	}
	suspended := make(chan struct{}, 1)
	b.recordCleanupPermissionDenialFn = func(ctx context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
		if got := lookups.Load(); int(got) != attempts+1 {
			t.Errorf("denial with observed budget %d followed %d lookup attempts, want %d", attempts, got, attempts+1)
		}
		updated, err := h.persisted.recordCleanupPermissionDenial(ctx, guildID, channelID, revision, attempts, retryAt)
		if updated != nil && updated.PermissionSuspendedAt != nil {
			suspended <- struct{}{}
		}
		return updated, err
	}
	if err := b.loadPersistentData(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-suspended:
	case <-time.After(2 * time.Second):
		t.Fatal("expected startup lookup failures to suspend the policy")
	}
	if got := lookups.Load(); got != 3 {
		t.Fatalf("startup made %d attempts, want 3", got)
	}

	restarted := newTestBot()
	defer restarted.Stop()
	restarted.getAllEnabledChannelsFn = b.getAllEnabledChannelsFn
	restarted.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Error("restarted bot attempted a lookup for a suspended policy")
		return nil, missingAccessError()
	}
	restarted.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		t.Error("restarted bot scheduled a restore for a suspended policy")
	}
	if err := restarted.loadPersistentData(); err != nil {
		t.Fatal(err)
	}
}

func TestInactiveStartupRestoreArmsOnAScheduledRecheckAfterAccessReturns(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	yesterdayNoon := now.Add(-24*time.Hour + time.Minute)
	downtimeMessageAt := now.Add(-4 * time.Minute)

	tests := []struct {
		name         string
		lastActivity *time.Time
	}{
		{name: "armed row", lastActivity: &yesterdayNoon},
		{name: "suspended row"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, day, test.lastActivity, nil, nil)
			clock := bindInactiveRestorePermissionState(harness, now)
			b := harness.bot
			history := &pagedChannelHistory{pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
				if fetchIndex == 0 {
					return nil, missingAccessError()
				}
				return []*discordMessage{{ID: snowflakeID(downtimeMessageAt), Author: &discordUser{ID: "user-1"}}}, nil
			}}
			b.fetchChannelMessagesPageFn = history.fetch
			b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
				t.Error("a permission error must not retire the persisted config")
				return false, nil
			}
			var rechecks sync.Mutex
			var recheckDelays []time.Duration
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				rechecks.Lock()
				recheckDelays = append(recheckDelays, delay)
				rechecks.Unlock()
				clock.advance(delay)
				return ctx.Err() == nil
			}

			harness.loadPersistentDataWithoutWaitingForDiscord(t)

			select {
			case armed := <-harness.armed:
				if !armed.armedAt.Equal(downtimeMessageAt) {
					t.Fatalf("runtime armed at %v, want %v", armed.armedAt, downtimeMessageAt)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expected the runtime to be armed on a scheduled recheck once access returned")
			}

			rechecks.Lock()
			defer rechecks.Unlock()
			if want := []time.Duration{computeTimerRetryDelay(0)}; !reflect.DeepEqual(recheckDelays, want) {
				t.Fatalf("recheck delays = %v, want %v", recheckDelays, want)
			}
		})
	}
}

func TestInactiveStartupRestoreRecheckExitsWithoutActingWhenTheConfigIsGone(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	yesterdayNoon := now.Add(-24*time.Hour + time.Minute)

	t.Run("armed row", func(t *testing.T) {
		harness := newInactiveRestoreHarness(t, now, day, &yesterdayNoon, nil, nil)
		bindInactiveRestorePermissionState(harness, now)
		b := harness.bot
		history := &pagedChannelHistory{pageFor: func(int, string) ([]*discordMessage, error) {
			return nil, missingAccessError()
		}}
		b.fetchChannelMessagesPageFn = history.fetch
		ended := make(chan struct{})
		var endOnce sync.Once
		b.afterConditionalCleanupTaskSetFn = func(_ string, task *CleanupTask) {
			cancel := task.cancel
			task.cancel = func() {
				cancel()
				endOnce.Do(func() { close(ended) })
			}
		}
		var rechecks atomic.Int32
		b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
			rechecks.Add(1)
			harness.persisted.disable()
			return ctx.Err() == nil
		}

		harness.loadPersistentDataWithoutWaitingForDiscord(t)

		select {
		case <-ended:
		case armed := <-harness.armed:
			t.Fatalf("expected no purge to be armed without a config, got %+v", armed)
		case <-time.After(2 * time.Second):
			t.Fatal("expected the recheck owner to exit once the config was gone")
		}
		if got := rechecks.Load(); got != 1 {
			t.Fatalf("scheduled rechecks = %d, want 1", got)
		}
		if fetches := len(history.fetchedCursors()); fetches != 1 {
			t.Fatalf("fetch attempts = %d, want 1", fetches)
		}
	})

	t.Run("suspended row", func(t *testing.T) {
		harness := newInactiveRestoreHarness(t, now, day, nil, nil, nil)
		bindInactiveRestorePermissionState(harness, now)
		b := harness.bot
		history := &pagedChannelHistory{pageFor: func(int, string) ([]*discordMessage, error) {
			return nil, missingAccessError()
		}}
		b.fetchChannelMessagesPageFn = history.fetch
		rechecks := 0
		b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
			rechecks++
			harness.persisted.disable()
			return ctx.Err() == nil
		}

		b.armSuspendedInactiveCleanupFromMissedActivity(context.Background(), "guild-1", "channel-1", day, 3)

		if rechecks != 1 {
			t.Fatalf("scheduled rechecks = %d, want 1", rechecks)
		}
		if fetches := len(history.fetchedCursors()); fetches != 1 {
			t.Fatalf("fetch attempts = %d, want 1", fetches)
		}
		if b.currentCleanupTask("guild-1:channel-1") != nil {
			t.Fatal("expected no runtime to be armed without a config")
		}
	})
}
