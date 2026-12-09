package bot

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

func (p *persistedInactiveConfig) replace(config *models.ChannelConfig, now time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	lastActivity := normalizeTimestamp(now)
	p.config.Enabled = true
	p.config.Option = config.Option
	p.config.Interval = config.Interval
	p.config.LastActivity = &lastActivity
	p.config.ConfigGeneration++
	p.config.PolicyRevision++
	p.config.DeniedAttempts = 0
	p.config.DeniedRetryAt = nil
	p.config.PermissionSuspendedAt = nil
	generation := p.config.ConfigGeneration
	config.ConfigGeneration = &generation
	return nil
}

type heldBackoffs struct {
	started  chan context.Context
	released chan struct{}
	delays   chan time.Duration
	inFlight atomic.Int32
}

func newHeldBackoffs() *heldBackoffs {
	return &heldBackoffs{started: make(chan context.Context, 8), released: make(chan struct{}, 8), delays: make(chan time.Duration, 8)}
}

func (h *heldBackoffs) wait(ctx context.Context, delay time.Duration) bool {
	if delay == PageSleep {
		return ctx.Err() == nil
	}
	h.inFlight.Add(1)
	h.delays <- delay
	h.started <- ctx
	<-ctx.Done()
	h.inFlight.Add(-1)
	h.released <- struct{}{}
	return false
}

func (h *heldBackoffs) awaitStart(t *testing.T) context.Context {
	t.Helper()

	select {
	case waitCtx := <-h.started:
		return waitCtx
	case <-time.After(2 * time.Second):
		t.Fatal("expected the access-denied owner to back off")
		return nil
	}
}

func (h *heldBackoffs) awaitRelease(t *testing.T) {
	t.Helper()

	select {
	case <-h.released:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the backoff wait to end without its delay elapsing")
	}
}

func TestSuspendedInactiveRestoreInBackoffYieldsToASupersedingRestore(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	humanAt := now.Add(-time.Minute)

	harness := newInactiveRestoreHarness(t, now, day, nil, nil, nil)
	clock := bindInactiveRestorePermissionState(harness, now)
	b := harness.bot
	var accessReturned atomic.Bool
	history := &pagedChannelHistory{pageFor: func(int, string) ([]*discordMessage, error) {
		if !accessReturned.Load() {
			return nil, missingAccessError()
		}
		return []*discordMessage{{ID: snowflakeID(humanAt), Author: &discordUser{ID: "user-1"}}}, nil
	}}
	b.fetchChannelMessagesPageFn = history.fetch
	var activityWrites atomic.Int32
	b.updateInactiveLastActivityIfCurrentFn = func(_, _ string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
		activityWrites.Add(1)
		return harness.persisted.advanceLastActivity(lastActivity)
	}
	backoffs := newHeldBackoffs()
	b.cleanupWaitFn = backoffs.wait

	harness.loadPersistentDataWithoutWaitingForDiscord(t)
	backoffs.awaitStart(t)

	rearmed, err := harness.persisted.advanceLastActivity(&humanAt)
	if err != nil || rearmed == nil {
		t.Fatalf("expected the persisted row to accept the newer activity, got %+v, %v", rearmed, err)
	}
	current := harness.persisted.snapshot()
	if current.DeniedRetryAt == nil {
		t.Fatal("persisted activity changed without retaining the permission retry deadline")
	}
	clock.advance(current.DeniedRetryAt.Sub(clock.current()))
	accessReturned.Store(true)
	b.launchInactiveStartupRestoreWithGeneration("guild-1", "channel-1", day, &humanAt, rearmed.ConfigGeneration)

	select {
	case armed := <-harness.armed:
		if !armed.armedAt.Equal(humanAt) {
			t.Fatalf("runtime armed at %v, want the superseding activity %v", armed.armedAt, humanAt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the superseding restore to arm without waiting for the superseded backoff")
	}
	backoffs.awaitRelease(t)
	if fetches := len(history.fetchedCursors()); fetches != 2 {
		t.Fatalf("fetch attempts = %d, want the denied one and the superseding restore's", fetches)
	}
	if got := activityWrites.Load(); got != 0 {
		t.Fatalf("last activity writes = %d, want none from the superseded owner", got)
	}
}

func TestInactiveRuntimeInstalledByARestoreOutlivesTheRestoreContext(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	lastActivity := now.Add(-time.Hour)

	harness := newInactiveRestoreHarness(t, now, day, &lastActivity, nil, missingAccessError())
	bindInactiveRestorePermissionState(harness, now)
	b := harness.bot
	backoffs := newHeldBackoffs()
	b.cleanupWaitFn = backoffs.wait

	restoreCtx, endRestore := context.WithCancel(context.Background())
	b.runInactiveStartupRestore(restoreCtx, "guild-1", "channel-1", day, &lastActivity, 3)
	endRestore()
	close(harness.releaseFetch)

	if runtimeWait := backoffs.awaitStart(t); runtimeWait.Err() != nil {
		t.Fatal("expected the installed runtime to keep running after its restore ended")
	}
}

func TestInactiveOwnerInBackoffExitsWhenTheConfigIsReplacedOrStopped(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	const taskKey = "guild-1:channel-1"
	yesterdayNoon := now.Add(-24*time.Hour + time.Minute)
	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "inactive-room"}

	rows := []struct {
		name         string
		lastActivity *time.Time
	}{
		{name: "suspended row", lastActivity: nil},
		{name: "armed row", lastActivity: &yesterdayNoon},
	}
	supersessions := []struct {
		name           string
		supersede      func(b *Bot) error
		wantGeneration int64
	}{
		{
			name: "config command re-run",
			supersede: func(b *Bot) error {
				return b.applyAutoCleanupConfigTarget(t.Context(), target, CleanupModeInactive, 2*day)
			},
			wantGeneration: 4,
		},
		{
			name: "cleanup stopped",
			supersede: func(b *Bot) error {
				return b.stopCleanupTask(target.GuildID, target.ID)
			},
		},
	}

	for _, row := range rows {
		for _, supersession := range supersessions {
			t.Run(row.name+"/"+supersession.name, func(t *testing.T) {
				harness := newInactiveRestoreHarness(t, now, day, row.lastActivity, nil, nil)
				bindInactiveRestorePermissionState(harness, now)
				b := harness.bot
				history := &pagedChannelHistory{pageFor: func(int, string) ([]*discordMessage, error) {
					return nil, missingAccessError()
				}}
				b.fetchChannelMessagesPageFn = history.fetch
				var activityWrites atomic.Int32
				b.updateInactiveLastActivityIfCurrentFn = func(_, _ string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
					activityWrites.Add(1)
					return harness.persisted.advanceLastActivity(lastActivity)
				}
				b.replaceChannelConfigFn = harness.persisted.replace
				b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
					harness.persisted.disable()
					return true, nil
				}
				backoffs := newHeldBackoffs()
				b.cleanupWaitFn = backoffs.wait

				harness.loadPersistentDataWithoutWaitingForDiscord(t)
				backoffs.awaitStart(t)

				if err := supersession.supersede(b); err != nil {
					t.Fatalf("superseding command returned error: %v", err)
				}

				backoffs.awaitRelease(t)
				if fetches := len(history.fetchedCursors()); fetches != 1 {
					t.Fatalf("fetch attempts = %d, want only the denied one", fetches)
				}
				if got := activityWrites.Load(); got != 0 {
					t.Fatalf("last activity writes = %d, want none from the superseded owner", got)
				}
				current := b.currentCleanupTask(taskKey)
				if supersession.wantGeneration == 0 {
					if current != nil {
						t.Fatalf("expected no runtime after the stop, got %+v", current)
					}
					return
				}
				if current == nil || inactiveCleanupTaskGeneration(current) != supersession.wantGeneration {
					t.Fatalf("current runtime = %+v, want the one for generation %d", current, supersession.wantGeneration)
				}
			})
		}
	}
}

func TestSupersededInactiveOwnerDoesNotRecordActivityFoundByAFetchInFlight(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	yesterdayNoon := now.Add(-24*time.Hour + time.Minute)
	humanAt := now.Add(-time.Minute)
	channel := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "inactive-room"}

	tests := []struct {
		name         string
		lastActivity *time.Time
		runOwner     func(ctx context.Context, b *Bot, row *models.Channel)
	}{
		{
			name: "suspended row restore",
			runOwner: func(ctx context.Context, b *Bot, row *models.Channel) {
				b.armSuspendedInactiveCleanupFromMissedActivity(ctx, channel.GuildID, channel.ID, row.Interval, row.ConfigGeneration)
			},
		},
		{
			name:         "armed runtime",
			lastActivity: &yesterdayNoon,
			runOwner: func(ctx context.Context, b *Bot, row *models.Channel) {
				task := newInactiveCleanupTask(channel.ID, row.Interval, row.LastActivity, row.ConfigGeneration, func() {})
				b.cleanupTasks[channel.taskKey()] = task
				run := inactiveCleanupRun{channel: channel, taskKey: channel.taskKey(), task: task, policyRevision: row.PolicyRevision}
				failures := 0
				if b.persistedActivityIsStillNewest(ctx, run, &failures) != nil {
					t.Error("expected a superseded runtime not to go on to arm its purge")
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, day, test.lastActivity, nil, nil)
			bindInactiveRestorePermissionState(harness, now)
			b := harness.bot
			ownerCtx, supersede := context.WithCancel(context.Background())
			defer supersede()
			fetches := 0
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches++
				supersede()
				return []*discordMessage{{ID: snowflakeID(humanAt), Author: &discordUser{ID: "user-1"}}}, nil
			}
			activityWrites := 0
			b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
				activityWrites++
				return nil, nil
			}

			b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
				activityWrites++
				return nil
			}

			test.runOwner(ownerCtx, b, harness.persisted.snapshot())

			if fetches != 1 {
				t.Fatalf("fetches = %d, want one in-flight fetch before cancellation", fetches)
			}
			if activityWrites != 0 {
				t.Fatalf("last activity writes = %d, want none from the superseded owner", activityWrites)
			}
		})
	}
}

type replaceableTimerConfig struct {
	mu     sync.Mutex
	config *models.Channel
}

func (c *replaceableTimerConfig) current(string, string) (*models.Channel, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.config == nil {
		return nil, nil
	}
	current := *c.config
	return &current, nil
}

func (c *replaceableTimerConfig) replace(config *models.ChannelConfig) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	generation := c.config.ConfigGeneration + 1
	policyRevision := c.config.PolicyRevision + 1
	c.config = &models.Channel{GuildID: config.GuildID, ChannelID: config.ChannelID, Enabled: true, Option: config.Option, Interval: config.Interval, ConfigGeneration: generation, PolicyRevision: policyRevision}
	config.ConfigGeneration = &generation
	return nil
}

func (c *replaceableTimerConfig) recordDenial(_ context.Context, guildID, channelID string, policyRevision int64, observedAttempts int, retryAt time.Time) (*models.Channel, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	config := c.config
	if config == nil || !config.Enabled || config.GuildID != guildID || config.ChannelID != channelID ||
		config.PolicyRevision != policyRevision || config.DeniedAttempts != observedAttempts || config.PermissionSuspendedAt != nil {
		return nil, nil
	}
	config.DeniedAttempts++
	if config.DeniedAttempts == models.CleanupPermissionDenialLimit {
		suspendedAt := retryAt.Add(-computeTimerRetryDelay(observedAttempts))
		config.PermissionSuspendedAt = &suspendedAt
		config.DeniedRetryAt = nil
	} else {
		config.DeniedRetryAt = &retryAt
	}
	updated := *config
	return &updated, nil
}

func (c *replaceableTimerConfig) remove(string, string, int, int64) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.config = nil
	return true, nil
}

type timerConfigScan struct {
	interval   int
	generation int64
}

type timerBackoffSupersessionHarness struct {
	bot           *Bot
	config        *replaceableTimerConfig
	backoffs      *heldBackoffs
	deniedFetches int32
	fetches       atomic.Int32
	scanned       chan timerConfigScan
}

func newTimerBackoffSupersessionHarness(t *testing.T, deniedErr error, duringDeniedFetch func(b *Bot)) *timerBackoffSupersessionHarness {
	t.Helper()

	harness := &timerBackoffSupersessionHarness{
		bot:           newTestBot(),
		config:        &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")},
		backoffs:      newHeldBackoffs(),
		deniedFetches: 1,
		scanned:       make(chan timerConfigScan, 8),
	}
	b := harness.bot
	t.Cleanup(b.Stop)
	now := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = harness.config.current
	b.recordCleanupPermissionDenialFn = harness.config.recordDenial
	b.replaceTimerConfigAndRequeueMessageExpiriesFn = harness.config.replace
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = harness.config.remove
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		if harness.fetches.Add(1) <= harness.deniedFetches {
			if duringDeniedFetch != nil {
				duringDeniedFetch(b)
			}
			return nil, deniedErr
		}
		return []*discordMessage{{ID: snowflakeID(now), Author: &discordUser{ID: "user-1"}}}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(_ *models.MessageExpiry, interval int, generation int64) (bool, error) {
		harness.scanned <- timerConfigScan{interval: interval, generation: generation}
		return true, nil
	}
	b.cleanupWaitFn = harness.backoffs.wait

	return harness
}

func (h *timerBackoffSupersessionHarness) awaitScan(t *testing.T) timerConfigScan {
	t.Helper()

	select {
	case scan := <-h.scanned:
		return scan
	case <-time.After(2 * time.Second):
		t.Fatal("expected the queue recovery to rescan without waiting for the superseded backoff")
		return timerConfigScan{}
	}
}

func TestTimerQueueRecoveryInBackoffRescansAtOnceUnderAReplacedConfig(t *testing.T) {
	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "timer-room"}
	wantScan := timerConfigScan{interval: 300, generation: 5}

	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: missingAccessError()},
		{name: "missing permissions", err: missingPermissionsError()},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newTimerBackoffSupersessionHarness(t, test.err, nil)
			b := harness.bot

			b.launchTimerStartupRestore(target.GuildID, target.ID, 0)
			harness.backoffs.awaitStart(t)

			if err := b.applyAutoCleanupConfigTarget(t.Context(), target, CleanupModeTimer, wantScan.interval); err != nil {
				t.Fatalf("applyAutoCleanupConfigTarget returned error: %v", err)
			}

			if scan := harness.awaitScan(t); scan != wantScan {
				t.Fatalf("rescan ran under %+v, want the replaced config %+v", scan, wantScan)
			}
			harness.backoffs.awaitRelease(t)
			if got := harness.fetches.Load(); got != 2 {
				t.Fatalf("fetch attempts = %d, want the denied one and one rescan", got)
			}
		})
	}
}

func TestTimerQueueRecoverySkipsTheBackoffWhenTheConfigIsReplacedDuringTheDeniedAttempt(t *testing.T) {
	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "timer-room"}
	wantScan := timerConfigScan{interval: 300, generation: 5}
	harness := newTimerBackoffSupersessionHarness(t, missingAccessError(), func(b *Bot) {
		if err := b.applyAutoCleanupConfigTarget(t.Context(), target, CleanupModeTimer, wantScan.interval); err != nil {
			t.Errorf("applyAutoCleanupConfigTarget returned error: %v", err)
		}
	})

	harness.bot.launchTimerStartupRestore(target.GuildID, target.ID, 0)

	if scan := harness.awaitScan(t); scan != wantScan {
		t.Fatalf("rescan ran under %+v, want the replaced config %+v", scan, wantScan)
	}
	if got := harness.fetches.Load(); got != 2 {
		t.Fatalf("fetch attempts = %d, want the denied one and one rescan", got)
	}
	current, _ := harness.config.current(target.GuildID, target.ID)
	if current.DeniedAttempts != 0 {
		t.Fatalf("new policy was charged for an old denial: %+v", current)
	}
}

func TestTimerQueueRecoveryDiscardsAnUnrecordedDenialAfterConfigReplacement(t *testing.T) {
	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "timer-room"}
	wantScan := timerConfigScan{interval: 300, generation: 5}
	harness := newTimerBackoffSupersessionHarness(t, missingAccessError(), nil)
	b := harness.bot
	var recordCalls atomic.Int32
	b.recordCleanupPermissionDenialFn = func(context.Context, string, string, int64, int, time.Time) (*models.Channel, error) {
		recordCalls.Add(1)
		return nil, errors.New("database unavailable")
	}

	b.launchTimerStartupRestore(target.GuildID, target.ID, 0)
	harness.backoffs.awaitStart(t)
	if err := b.applyAutoCleanupConfigTarget(t.Context(), target, CleanupModeTimer, wantScan.interval); err != nil {
		t.Fatalf("applyAutoCleanupConfigTarget returned error: %v", err)
	}
	if scan := harness.awaitScan(t); scan != wantScan {
		t.Fatalf("rescan ran under %+v, want the replaced config %+v", scan, wantScan)
	}
	if got := recordCalls.Load(); got != 1 {
		t.Fatalf("denial persistence calls = %d, want only the original policy's attempt", got)
	}
}

func TestTimerQueueRecoveryInBackoffExitsWithoutScanningWhenCleanupIsStopped(t *testing.T) {
	harness := newTimerBackoffSupersessionHarness(t, missingAccessError(), nil)
	b := harness.bot

	b.launchTimerStartupRestore("guild-1", "channel-1", 0)
	harness.backoffs.awaitStart(t)

	if err := b.stopCleanupTask("guild-1", "channel-1"); err != nil {
		t.Fatalf("stopCleanupTask returned error: %v", err)
	}

	harness.backoffs.awaitRelease(t)
	if got := harness.fetches.Load(); got != 1 {
		t.Fatalf("fetch attempts = %d, want only the denied one", got)
	}
}

func TestTimerQueueRecoveryKeepsOneBackoffOwnerAcrossRepeatedConfigReplacements(t *testing.T) {
	const replacements = 3
	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "timer-room"}
	harness := newTimerBackoffSupersessionHarness(t, missingAccessError(), nil)
	harness.deniedFetches = replacements + 1
	b := harness.bot

	b.launchTimerStartupRestore(target.GuildID, target.ID, 0)
	harness.backoffs.awaitStart(t)

	for replacement := 1; replacement <= replacements; replacement++ {
		if err := b.applyAutoCleanupConfigTarget(t.Context(), target, CleanupModeTimer, 300+60*replacement); err != nil {
			t.Fatalf("applyAutoCleanupConfigTarget returned error: %v", err)
		}

		harness.backoffs.awaitRelease(t)
		harness.backoffs.awaitStart(t)
		if got := harness.backoffs.inFlight.Load(); got != 1 {
			t.Fatalf("backoff waits in flight after replacement %d = %d, want 1", replacement, got)
		}
	}

	if got := harness.fetches.Load(); got != replacements+1 {
		t.Fatalf("fetch attempts = %d, want one per config", got)
	}
	for wait := 0; wait <= replacements; wait++ {
		if delay := <-harness.backoffs.delays; delay != computeTimerRetryDelay(0) {
			t.Fatalf("backoff %d = %v, want each config to start a fresh streak at %v", wait, delay, computeTimerRetryDelay(0))
		}
	}
}
