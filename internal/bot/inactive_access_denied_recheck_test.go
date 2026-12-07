package bot

import (
	"context"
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

func TestInactivePurgeRecoversOnAScheduledRecheckAfterAccessReturns(t *testing.T) {
	const deniedAttempts = 2

	harness := newInactivePurgeHarness(t)
	b := harness.bot
	postedAfterCutoff := snowflakeID(time.Now().Add(time.Hour))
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
	var activityAfterPurge atomic.Bool
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lastActivity := harness.armedAt
		if activityAfterPurge.Load() {
			lastActivity = lastActivity.Add(time.Hour)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	purged := make(chan []string, 1)
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		activityAfterPurge.Store(true)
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
	harness := newInactivePurgeHarness(t)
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
	var adopted atomic.Pointer[time.Time]
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lastActivity := harness.armedAt
		if latest := adopted.Load(); latest != nil {
			lastActivity = *latest
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.refreshInactiveLastActivityFn = func(_, _ string, lastActivity *time.Time) error {
		adopted.Store(lastActivity)
		return nil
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

	if latest := adopted.Load(); latest == nil || !latest.Equal(missedMessageAt) {
		t.Fatalf("adopted last_activity = %v, want %v", latest, missedMessageAt)
	}
	select {
	case <-harness.runtimeEnded:
	default:
		t.Fatal("expected the stale runtime to end before the runtime was re-armed")
	}
}

func TestInactivePurgeKeepsRecheckingWithCappedBackoffWhileAccessIsDenied(t *testing.T) {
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
			harness := newInactivePurgeHarness(t)
			b := harness.bot
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
				t.Error("a permission error must not retire the persisted config")
				return false, nil
			}

			harness.start(t)

			const observedRechecks = 8
			for attempt := 0; attempt < observedRechecks; attempt++ {
				select {
				case delay := <-harness.retryDelays:
					if want := computeTimerRetryDelay(attempt); delay != want {
						t.Fatalf("recheck %d delay = %v, want %v", attempt, delay, want)
					}
					if delay > maxTimerRetryDelay {
						t.Fatalf("recheck %d delay = %v exceeds the cap %v", attempt, delay, maxTimerRetryDelay)
					}
				case <-harness.runtimeEnded:
					t.Fatalf("expected the runtime to keep rechecking a denied channel, stopped after %d rechecks", attempt)
				case <-time.After(2 * time.Second):
					t.Fatalf("expected recheck %d to be scheduled", attempt)
				}
			}
			if !harness.runtimeRegistered() {
				t.Fatal("expected the runtime to stay registered while it rechecks")
			}
		})
	}
}

func TestInactivePurgeRecheckExitsWithoutActingWhenTheConfigIsGone(t *testing.T) {
	harness := newInactivePurgeHarness(t)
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
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &harness.armedAt}, nil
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
	harness := newInactivePurgeHarness(t)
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
