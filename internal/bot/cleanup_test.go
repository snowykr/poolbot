package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgorest "github.com/disgoorg/disgo/rest"

	"poolbot/internal/logger"
	"poolbot/internal/models"
)

const discordEpochMillis = 1420070400000

func TestRunCutoffPurgeContinuesPastPostCutoffPage(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	newerTime := cutoff.Add(2 * time.Second)
	olderTime := cutoff.Add(-2 * time.Second)

	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		firstPage = append(firstPage, &discordMessage{ID: snowflakeID(newerTime.Add(time.Duration(i) * time.Millisecond))})
	}

	secondPage := []*discordMessage{
		{ID: snowflakeID(olderTime)},
		{ID: snowflakeID(olderTime.Add(-time.Second))},
	}

	fetchCalls := 0
	var deletedIDs []string

	deleted, err := runCutoffPurge(
		func(beforeID string) ([]cleanupMessageSnapshot, error) {
			fetchCalls++
			switch fetchCalls {
			case 1:
				if beforeID != "" {
					return nil, fmt.Errorf("expected empty beforeID on first fetch")
				}
				return cleanupMessageSnapshotsFromMessages(firstPage), nil
			case 2:
				if beforeID != firstPage[len(firstPage)-1].ID {
					return nil, fmt.Errorf("unexpected beforeID: %s", beforeID)
				}
				return cleanupMessageSnapshotsFromMessages(secondPage), nil
			default:
				return nil, fmt.Errorf("unexpected fetch call %d", fetchCalls)
			}
		},
		func(messageIDs []string) int {
			deletedIDs = append(deletedIDs, messageIDs...)
			return len(messageIDs)
		},
		func() (bool, error) { return true, nil },
		cutoff,
		func(time.Duration) {},
	)
	if err != nil {
		t.Fatalf("runCutoffPurge returned error: %v", err)
	}
	if deleted != len(secondPage) {
		t.Fatalf("expected %d deletions, got %d", len(secondPage), deleted)
	}
	if fetchCalls != 2 {
		t.Fatalf("expected 2 fetch calls, got %d", fetchCalls)
	}
	if len(deletedIDs) != len(secondPage) {
		t.Fatalf("expected %d deleted IDs, got %d", len(secondPage), len(deletedIDs))
	}
	for i, msg := range secondPage {
		if deletedIDs[i] != msg.ID {
			t.Fatalf("expected deleted ID %s at index %d, got %s", msg.ID, i, deletedIDs[i])
		}
	}
}

func TestDeleteMessagesDetailedDoesNotWarnForUnknownMessageOutcome(t *testing.T) {
	tempDir := t.TempDir()
	previousWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	if err := os.Chdir(tempDir); err != nil {
		t.Fatalf("failed to change working directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(previousWD); err != nil {
			t.Fatalf("failed to restore working directory: %v", err)
		}
		if err := logger.Close(); err != nil {
			t.Fatalf("failed to close logger: %v", err)
		}
	})

	logger.Init("debug")
	b := newTestBot()
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		return terminalChannelLookupError(404, 10008, "Unknown Message")
	}

	results := b.deleteMessagesDetailedTarget(cleanupChannelTarget{ID: "channel-1"}, []string{"message-1"})
	if len(results) != 1 {
		t.Fatalf("expected 1 delete result, got %d", len(results))
	}
	if results[0].outcome != messageDeleteOutcomeUnknown {
		t.Fatalf("expected unknown-message delete outcome, got %+v", results[0])
	}

	logBytes, err := os.ReadFile(filepath.Join(tempDir, "logs", "poolbot.log"))
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		t.Fatalf("failed to read log file: %v", err)
	}
	if strings.Contains(string(logBytes), "Failed to delete message") {
		t.Fatalf("expected semantically successful unknown-message delete not to log warn, got %q", string(logBytes))
	}
}

func TestRunCutoffPurgeStopsOnPartialDelete(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	page := []*discordMessage{
		{ID: snowflakeID(cutoff.Add(-time.Second))},
		{ID: snowflakeID(cutoff.Add(-2 * time.Second))},
	}

	fetchCalls := 0
	deleted, err := runCutoffPurge(
		func(beforeID string) ([]cleanupMessageSnapshot, error) {
			fetchCalls++
			if beforeID != "" {
				return nil, fmt.Errorf("unexpected beforeID: %s", beforeID)
			}
			return cleanupMessageSnapshotsFromMessages(page), nil
		},
		func(messageIDs []string) int {
			if len(messageIDs) != len(page) {
				t.Fatalf("expected %d message IDs, got %d", len(page), len(messageIDs))
			}
			return len(messageIDs) - 1
		},
		func() (bool, error) { return true, nil },
		cutoff,
		func(time.Duration) {},
	)
	if err == nil {
		t.Fatal("expected partial delete error, got nil")
	}
	if !stdErrors.Is(err, errPartialDelete) {
		t.Fatalf("expected partial delete sentinel error, got %v", err)
	}
	if deleted != len(page)-1 {
		t.Fatalf("expected %d reported deletions, got %d", len(page)-1, deleted)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 fetch call, got %d", fetchCalls)
	}
}

func TestRunCutoffPurgeDeletesEligibleBacklogAcrossMultiplePages(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	secondPage := make([]*discordMessage, 0, 50)

	for i := 0; i < MessageFetchBatchSize; i++ {
		firstPage = append(firstPage, &discordMessage{ID: snowflakeID(cutoff.Add(-time.Duration(i+1) * time.Second))})
	}
	for i := 0; i < 50; i++ {
		secondPage = append(secondPage, &discordMessage{ID: snowflakeID(cutoff.Add(-time.Duration(i+101) * time.Second))})
	}

	fetchCalls := 0
	deleteCalls := 0
	deleted, err := runCutoffPurge(
		func(beforeID string) ([]cleanupMessageSnapshot, error) {
			fetchCalls++
			switch fetchCalls {
			case 1:
				if beforeID != "" {
					return nil, fmt.Errorf("expected empty beforeID on first fetch")
				}
				return cleanupMessageSnapshotsFromMessages(firstPage), nil
			case 2:
				if beforeID != firstPage[len(firstPage)-1].ID {
					return nil, fmt.Errorf("unexpected beforeID: %s", beforeID)
				}
				return cleanupMessageSnapshotsFromMessages(secondPage), nil
			default:
				return nil, fmt.Errorf("unexpected fetch call %d", fetchCalls)
			}
		},
		func(messageIDs []string) int {
			deleteCalls++
			return len(messageIDs)
		},
		func() (bool, error) { return true, nil },
		cutoff,
		func(time.Duration) {},
	)
	if err != nil {
		t.Fatalf("runCutoffPurge returned error: %v", err)
	}
	if deleted != 150 {
		t.Fatalf("expected 150 deletions, got %d", deleted)
	}
	if fetchCalls != 2 {
		t.Fatalf("expected 2 fetch calls, got %d", fetchCalls)
	}
	if deleteCalls != 2 {
		t.Fatalf("expected 2 delete calls, got %d", deleteCalls)
	}
}

func TestRunCutoffPurgeStopsWhenRunIsCancelledBetweenPages(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		firstPage = append(firstPage, &discordMessage{ID: snowflakeID(cutoff.Add(-time.Duration(i+1) * time.Second))})
	}

	fetchCalls := 0
	continueChecks := 0

	deleted, err := runCutoffPurge(
		func(beforeID string) ([]cleanupMessageSnapshot, error) {
			fetchCalls++
			if fetchCalls > 1 {
				return nil, fmt.Errorf("unexpected fetch call %d", fetchCalls)
			}
			return cleanupMessageSnapshotsFromMessages(firstPage), nil
		},
		func(messageIDs []string) int {
			return len(messageIDs)
		},
		func() (bool, error) {
			continueChecks++
			return continueChecks < 3, nil
		},
		cutoff,
		func(time.Duration) {},
	)
	if err != nil {
		t.Fatalf("runCutoffPurge returned error: %v", err)
	}
	if deleted != len(firstPage) {
		t.Fatalf("expected %d deletions, got %d", len(firstPage), deleted)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 fetch call, got %d", fetchCalls)
	}
}

func TestRunCutoffPurgeSkipsDeleteWhenRunStopsAfterFetch(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	page := []*discordMessage{{ID: snowflakeID(cutoff.Add(-time.Second))}}
	shouldRun := true
	fetchCalls := 0
	deleteCalls := 0

	deleted, err := runCutoffPurge(
		func(beforeID string) ([]cleanupMessageSnapshot, error) {
			fetchCalls++
			if beforeID != "" {
				return nil, fmt.Errorf("unexpected beforeID: %s", beforeID)
			}
			shouldRun = false
			return cleanupMessageSnapshotsFromMessages(page), nil
		},
		func(messageIDs []string) int {
			deleteCalls++
			return len(messageIDs)
		},
		func() (bool, error) {
			return shouldRun, nil
		},
		cutoff,
		func(time.Duration) {},
	)
	if err != nil {
		t.Fatalf("runCutoffPurge returned error: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("expected 0 deletions, got %d", deleted)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 fetch call, got %d", fetchCalls)
	}
	if deleteCalls != 0 {
		t.Fatalf("expected deletePage not to be called, got %d calls", deleteCalls)
	}
}

func TestFilterMessageIDsBeforeCutoff(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	older := snowflakeID(cutoff.Add(-time.Second))
	equal := snowflakeID(cutoff)
	newer := snowflakeID(cutoff.Add(time.Second))
	invalid := "not-a-snowflake"

	ids := filterMessageIDsBeforeCutoff(cleanupMessageSnapshotsFromMessages([]*discordMessage{
		{ID: older},
		{ID: equal},
		{ID: newer},
		{ID: invalid},
	}), cutoff)

	if len(ids) != 1 {
		t.Fatalf("expected 1 ID, got %d", len(ids))
	}
	if ids[0] != older {
		t.Fatalf("unexpected filtered IDs: %v", ids)
	}
}

func TestFilterMessageIDsBeforeCutoffExcludesSameMillisecondMessages(t *testing.T) {
	start := time.Date(2026, time.March, 11, 16, 0, 0, 123456789, time.UTC)
	cutoff := start.Truncate(time.Millisecond)
	beforeSameMillisecond := snowflakeID(time.Date(2026, time.March, 11, 16, 0, 0, 123100000, time.UTC))
	afterSameMillisecond := snowflakeID(time.Date(2026, time.March, 11, 16, 0, 0, 123900000, time.UTC))
	older := snowflakeID(time.Date(2026, time.March, 11, 16, 0, 0, 122999000, time.UTC))

	ids := filterMessageIDsBeforeCutoff(cleanupMessageSnapshotsFromMessages([]*discordMessage{
		{ID: beforeSameMillisecond},
		{ID: afterSameMillisecond},
		{ID: older},
	}), cutoff)

	if len(ids) != 1 || ids[0] != older {
		t.Fatalf("expected only older message to remain eligible, got %v", ids)
	}
}

func TestRunCutoffPurgePropagatesContinueErrors(t *testing.T) {
	expectedErr := fmt.Errorf("db read failed")

	deleted, err := runCutoffPurge(
		func(beforeID string) ([]cleanupMessageSnapshot, error) {
			return nil, fmt.Errorf("fetch should not be called")
		},
		func(messageIDs []string) int {
			return len(messageIDs)
		},
		func() (bool, error) {
			return false, expectedErr
		},
		time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC),
		func(time.Duration) {},
	)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err.Error() != expectedErr.Error() {
		t.Fatalf("expected error %q, got %q", expectedErr.Error(), err.Error())
	}
	if deleted != 0 {
		t.Fatalf("expected 0 deletions, got %d", deleted)
	}
}

func TestTimestampsEqualNormalizesPrecision(t *testing.T) {
	t1 := time.Date(2026, time.March, 11, 16, 0, 0, 123456789, time.UTC)
	t2 := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)

	if !timestampsEqual(&t1, &t2) {
		t.Fatal("expected timestampsEqual to treat DB-truncated precision as equal")
	}
}

func TestWaitForCleanupRetry(t *testing.T) {
	t.Run("returns true after delay", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		if !waitForCleanupRetry(ctx, time.Millisecond) {
			t.Fatal("expected retry wait to complete")
		}
	})

	t.Run("returns false when cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if waitForCleanupRetry(ctx, time.Second) {
			t.Fatal("expected retry wait to stop on cancellation")
		}
	})
}

func TestComputeTimerSweepInterval(t *testing.T) {
	tests := []struct {
		name string
		ttl  time.Duration
		want time.Duration
	}{
		{name: "minimum cadence is one minute", ttl: 60 * time.Second, want: time.Minute},
		{name: "uses ttl divided by ten when in range", ttl: 10 * time.Minute, want: time.Minute},
		{name: "caps cadence at five minutes", ttl: 2 * time.Hour, want: 5 * time.Minute},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := computeTimerSweepInterval(test.ttl); got != test.want {
				t.Fatalf("expected %v, got %v", test.want, got)
			}
		})
	}
}

func TestTimerWorkerRunsCatchUpSweep(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	defer b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
	delays := make(chan time.Duration, 2)
	fetchStarted := make(chan struct{})
	secondWait := make(chan struct{})
	cancellationObserved := make(chan struct{})
	waitCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		delays <- delay
		if waitCalls == 1 {
			return true
		}
		close(secondWait)
		<-ctx.Done()
		close(cancellationObserved)
		return false
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		select {
		case <-fetchStarted:
		default:
			close(fetchStarted)
		}
		return nil, nil
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	if delay := <-delays; delay != 0 {
		t.Fatalf("expected immediate first sweep, got delay %v", delay)
	}

	select {
	case <-fetchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected catch-up sweep to run immediately")
	}

	select {
	case <-secondWait:
	case <-time.After(time.Second):
		t.Fatal("expected worker to reach the next wait before cancellation")
	}
	if delay := <-delays; delay != computeTimerSweepInterval(600*time.Second) {
		t.Fatalf("expected normal sweep cadence after catch-up, got %v", delay)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
	select {
	case <-cancellationObserved:
	case <-time.After(time.Second):
		t.Fatal("expected next wait to stop on cancellation")
	}
}

func TestTimerWorkerUsesCutoffBasedTTL(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	now := time.Date(2026, time.March, 11, 16, 0, 0, 987654321, time.UTC)
	ttl := 10 * time.Minute
	cutoff := computeTimerCutoff(now, ttl)
	older := snowflakeID(cutoff.Add(-time.Millisecond))
	equal := snowflakeID(cutoff)
	newer := snowflakeID(cutoff.Add(time.Millisecond))
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	task := &CleanupTask{ChannelID: channel.ID, Interval: int(ttl / time.Second), Mode: CleanupModeTimer}
	b.cleanupTasks[taskKey] = task

	var deletedIDs []string
	b.timerNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: int(ttl / time.Second)}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if beforeID != "" {
			return nil, fmt.Errorf("unexpected beforeID %q", beforeID)
		}
		return []*discordMessage{{ID: newer}, {ID: equal}, {ID: older}}, nil
	}
	b.deleteChannelMessagesFn = func(channelID string, messageIDs []string) int {
		deletedIDs = append(deletedIDs, messageIDs...)
		return len(messageIDs)
	}

	keepRunning, err := b.runTimerCleanupSweepTarget(context.Background(), newCleanupChannelTarget(channel), taskKey, task, ttl)
	if err != nil {
		t.Fatalf("runTimerCleanupSweep returned error: %v", err)
	}
	if !keepRunning {
		t.Fatal("expected timer worker to stay active after a successful sweep")
	}
	if len(deletedIDs) != 1 || deletedIDs[0] != older {
		t.Fatalf("expected only pre-cutoff message to be deleted, got %v", deletedIDs)
	}
}

func TestRunTimerCleanupSweepSkipsDeleteWhenDisabledAfterFetch(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	now := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	ttl := 10 * time.Minute
	cutoff := computeTimerCutoff(now, ttl)
	older := snowflakeID(cutoff.Add(-time.Second))
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	task := &CleanupTask{ChannelID: channel.ID, Interval: int(ttl / time.Second), Mode: CleanupModeTimer}
	b.cleanupTasks[taskKey] = task
	enabled := true
	var deletedIDs []string

	b.timerNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: enabled, Option: CleanupModeTimer, Interval: int(ttl / time.Second)}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if beforeID != "" {
			return nil, fmt.Errorf("unexpected beforeID %q", beforeID)
		}
		enabled = false
		return []*discordMessage{{ID: older}}, nil
	}
	b.deleteChannelMessagesFn = func(channelID string, messageIDs []string) int {
		deletedIDs = append(deletedIDs, messageIDs...)
		return len(messageIDs)
	}

	keepRunning, err := b.runTimerCleanupSweepTarget(context.Background(), newCleanupChannelTarget(channel), taskKey, task, ttl)
	if err != nil {
		t.Fatalf("runTimerCleanupSweep returned error: %v", err)
	}
	if keepRunning {
		t.Fatal("expected timer worker to stop after config becomes disabled")
	}
	if len(deletedIDs) != 0 {
		t.Fatalf("expected no deletions after disablement, got %v", deletedIDs)
	}
}

func TestTimerWorkerStopsOnCancel(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	fetchStarted := make(chan struct{})
	done := make(chan struct{})
	waitCalls := 0
	fetchCalls := 0
	ctx, cancel := context.WithCancel(context.Background())
	task := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel:    cancel,
	}

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls == 1 {
			return true
		}
		<-ctx.Done()
		return false
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if fetchCalls == 1 {
			close(fetchStarted)
		}
		return nil, nil
	}

	b.cleanupTasksMux.Lock()
	b.setCleanupTaskLocked(taskKey, task)
	b.cleanupTasksMux.Unlock()

	go func() {
		defer close(done)
		b.runTimerCleanupLoopTarget(ctx, newCleanupChannelTarget(channel), taskKey, task, 600*time.Second, 0, time.Minute)
	}()

	select {
	case <-fetchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first timer sweep to start")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to stop after cancellation")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected cancelled timer task to be removed from registry")
	}
	if fetchCalls != 1 {
		t.Fatalf("expected exactly one sweep before cancellation, got %d", fetchCalls)
	}
}

func TestModeSwitchReplacesExistingCleanupTask(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	cancelled := 0

	oldTask := &CleanupTask{ChannelID: channel.ID, Interval: 300, Mode: CleanupModeInactive, cancel: func() { cancelled++ }}
	b.cleanupTasks[taskKey] = oldTask
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeTimer {
			t.Fatalf("expected timer mode to be persisted, got %s", config.Option)
		}
		if config.Interval != 600 {
			t.Fatalf("expected timer interval 600, got %d", config.Interval)
		}
		return nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected prior task to be cancelled once, got %d", cancelled)
	}

	currentTask, exists := b.cleanupTasks[taskKey]
	if exists || currentTask != nil {
		t.Fatalf("expected timer mode switch to leave no discord cleanup task, got %+v", currentTask)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
	if _, exists := b.cleanupTasks[taskKey]; exists {
		t.Fatal("expected cancellation to remove the replacement task from the registry")
	}
}

func TestRestartInactiveCleanupRuntimeIfCurrentSkipsNewerTimerTask(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	cancelled := 0
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}
	replacementTask := &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.cleanupTasks[taskKey] = replacementTask

	started, err := b.restartInactiveCleanupRuntimeIfCurrentTarget(newCleanupChannelTarget(channel), 300, nil, defaultTimerGeneration, observedTask)
	if err != nil {
		t.Fatalf("restartInactiveCleanupRuntimeIfCurrent returned error: %v", err)
	}
	if started {
		t.Fatal("expected restart to be skipped when a newer timer task owns the slot")
	}
	if cancelled != 0 {
		t.Fatalf("expected observed task not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != replacementTask {
		t.Fatalf("expected replacement timer task to remain registered, got %p", task)
	}
}

func TestRestartInactiveCleanupRuntimeIfCurrentRejectsStaleGenerationAfterConfigAdvances(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	lastActivity := normalizeTimestamp(time.Date(2026, time.March, 13, 10, 0, 0, 0, time.UTC))
	const staleGeneration int64 = 2
	const advancedGeneration int64 = 3

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}, nil
	}

	started, err := b.restartInactiveCleanupRuntimeIfCurrentTarget(newCleanupChannelTarget(channel), 300, &lastActivity, staleGeneration, nil)
	if err != nil {
		t.Fatalf("restartInactiveCleanupRuntimeIfCurrent returned error: %v", err)
	}
	if started {
		t.Fatal("expected stale-generation inactive restart to stop when live config generation advanced")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected stale-generation inactive restart not to install a runtime")
	}
}

func TestRestartInactiveCleanupRuntimeIfCurrentTreatsEqualGenerationDuplicateAsNoOp(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Date(2026, time.March, 13, 10, 0, 0, 0, time.UTC))
	const generation int64 = 4
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&lastActivity),
		generation: generation,
		cancel: func() {
			cancelled++
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: generation}, nil
	}

	started, err := b.restartInactiveCleanupRuntimeIfCurrentTarget(newCleanupChannelTarget(channel), 300, &lastActivity, generation, existingTask)
	if err != nil {
		t.Fatalf("restartInactiveCleanupRuntimeIfCurrent returned error: %v", err)
	}
	if started {
		t.Fatal("expected equal-generation duplicate inactive restart to be a no-op")
	}
	if cancelled != 0 {
		t.Fatalf("expected equal-generation duplicate inactive restart not to cancel the current runtime, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != existingTask {
		t.Fatalf("expected equal-generation inactive runtime %p to remain registered, got %p", existingTask, task)
	}
	if got := inactiveCleanupTaskGeneration(existingTask); got != generation {
		t.Fatalf("expected existing inactive runtime generation %d to remain unchanged, got %d", generation, got)
	}
}

func TestStartInactiveCleanupRuntimeDoesNotClobberNewerTimerTask(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	newerCancelled := 0
	newerTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			newerCancelled++
		},
	}
	b.cleanupTasks[taskKey] = newerTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}

	armedAt := normalizeTimestamp(time.Now().UTC())
	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	if newerCancelled != 0 {
		t.Fatalf("expected newer timer task not to be cancelled, got %d cancellations", newerCancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != newerTask {
		t.Fatalf("expected newer timer task to remain registered, got %p", task)
	}
}

func TestStartTimerCleanupTaskDoesNotClobberNewerRuntime(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	newerCancelled := 0
	newerTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			newerCancelled++
		},
	}
	b.cleanupTasks[taskKey] = newerTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, time.Hour, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	if newerCancelled != 0 {
		t.Fatalf("expected newer timer task not to be cancelled, got %d cancellations", newerCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != newerTask {
		t.Fatalf("expected newer runtime to remain registered, got %p", task)
	}
}

func TestStartInactiveCleanupRuntimeKeepsCurrentOwnerOnValidationFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	currentCancelled := 0
	currentTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			currentCancelled++
		},
	}
	b.cleanupTasks[taskKey] = currentTask
	lookupCalls := 0
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls++
		return nil, fmt.Errorf("temporary db error")
	}

	armedAt := normalizeTimestamp(time.Now().UTC())
	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	if lookupCalls != 1 {
		t.Fatalf("expected 1 validation lookup, got %d", lookupCalls)
	}
	if currentCancelled != 0 {
		t.Fatalf("expected current owner not to be cancelled, got %d cancellations", currentCancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != currentTask {
		t.Fatalf("expected current owner to remain registered, got %p", task)
	}
}

func TestStartTimerCleanupTaskKeepsCurrentOwnerOnValidationFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	currentCancelled := 0
	currentTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			currentCancelled++
		},
	}
	b.cleanupTasks[taskKey] = currentTask
	lookupCalls := 0
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls++
		return nil, fmt.Errorf("temporary db error")
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, time.Hour, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	if lookupCalls != 1 {
		t.Fatalf("expected 1 validation lookup, got %d", lookupCalls)
	}
	if currentCancelled != 0 {
		t.Fatalf("expected current owner not to be cancelled, got %d cancellations", currentCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != currentTask {
		t.Fatalf("expected current owner to remain registered, got %p", task)
	}
}

func TestStartTimerCleanupTaskDoesNotReplaceOnConfigMismatch(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC())
	currentCancelled := 0
	currentTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&armedAt),
		cancel: func() {
			currentCancelled++
		},
	}
	b.cleanupTasks[taskKey] = currentTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		armedAt := normalizeTimestamp(time.Now().UTC())
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &armedAt}, nil
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, time.Hour, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	if currentCancelled != 0 {
		t.Fatalf("expected mismatched timer start not to cancel current owner, got %d cancellations", currentCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != currentTask {
		t.Fatalf("expected current owner to remain registered, got %p", task)
	}
}

func TestStartTimerCleanupTaskInstallsIntoEmptySlotOnTransientConfigReadFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lookupCalls := 0
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls++
		return nil, fmt.Errorf("temporary db error")
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, time.Hour, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	if lookupCalls != 1 {
		t.Fatalf("expected 1 transient validation lookup, got %d", lookupCalls)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected timer fallback to install a runtime into the empty slot")
	}
	if task.Mode != CleanupModeTimer {
		t.Fatalf("expected timer fallback task mode %q, got %q", CleanupModeTimer, task.Mode)
	}
	if task.Interval != 600 {
		t.Fatalf("expected timer fallback interval 600, got %d", task.Interval)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestStartInactiveCleanupRuntimeInstallsIntoEmptySlotOnTransientConfigReadFailureWhenArmed(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lookupCalls := 0
	retryObserved := make(chan struct{}, 1)
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls++
		return nil, fmt.Errorf("temporary db error")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != PageSleep {
			t.Fatalf("expected startup retry delay %v, got %v", PageSleep, delay)
		}
		select {
		case retryObserved <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	armedAt := normalizeTimestamp(time.Now().UTC())
	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	select {
	case <-retryObserved:
	case <-time.After(time.Second):
		t.Fatal("expected fallback inactive runtime to reach startup retry wait")
	}

	if lookupCalls != 2 {
		t.Fatalf("expected direct start and startup validation lookups, got %d", lookupCalls)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected armed inactive fallback to install a runtime into the empty slot")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected inactive fallback task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected inactive fallback interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &armedAt) {
		t.Fatalf("expected inactive fallback to preserve armedAt %v, got %v", armedAt, task.armedAt)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestStartInactiveCleanupRuntimeDoesNotInstallSuspendedSnapshotOnTransientConfigReadFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	lookupCalls := 0
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls++
		return nil, fmt.Errorf("temporary db error")
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, nil, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	if lookupCalls != 0 {
		t.Fatalf("expected suspended snapshot to skip live lookup, got %d calls", lookupCalls)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected suspended inactive fallback not to install a runtime")
	}
}

func TestStartTimerCleanupTaskTreatsEquivalentCurrentOwnerAsSuccess(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	validated := make(chan struct{}, 2)
	waitStarted := make(chan struct{}, 2)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		select {
		case validated <- struct{}{}:
		default:
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != time.Hour {
			t.Fatalf("expected first sweep delay %v, got %v", time.Hour, delay)
		}
		waitStarted <- struct{}{}
		<-ctx.Done()
		return false
	}

	b.cleanupTasksMux.Lock()
	errCh := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			errCh <- b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, time.Hour, nil, defaultTimerGeneration)
		}()
	}

	for i := 0; i < 2; i++ {
		select {
		case <-validated:
		case <-time.After(time.Second):
			b.cleanupTasksMux.Unlock()
			t.Fatal("expected both timer starters to validate the same live snapshot")
		}
	}
	b.cleanupTasksMux.Unlock()

	for i := 0; i < 2; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("startTimerCleanupTask returned error: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("expected both timer starters to return")
		}
	}

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected one equivalent timer runtime to launch")
	}

	select {
	case <-waitStarted:
		t.Fatal("expected CAS loss to equivalent owner not to launch a second timer runtime")
	case <-time.After(100 * time.Millisecond):
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected equivalent timer owner to remain registered")
	}
	if task.Mode != CleanupModeTimer {
		t.Fatalf("expected timer task mode %q, got %q", CleanupModeTimer, task.Mode)
	}
	if task.Interval != 600 {
		t.Fatalf("expected timer task interval 600, got %d", task.Interval)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestStartTimerCleanupTaskReplacesSameIntervalOwnerWhenGenerationChanges(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	staleGeneration := int64(1)
	reappliedGeneration := int64(2)
	currentCancelled := 0
	replacementWaitStarted := make(chan struct{}, 1)
	currentTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			currentCancelled++
		},
	}
	b.cleanupTasks[taskKey] = currentTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: reappliedGeneration,
		}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != time.Hour {
			t.Fatalf("expected first sweep delay %v, got %v", time.Hour, delay)
		}
		select {
		case replacementWaitStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, time.Hour, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	if currentCancelled != 1 {
		t.Fatalf("expected same-interval timer owner for generation %d to be cancelled when live config generation advanced to %d, got %d cancellations", staleGeneration, reappliedGeneration, currentCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected re-applied timer runtime to remain registered")
	}
	if task == currentTask {
		t.Fatalf("expected same-interval timer runtime for generation %d to be replaced after reapply generation %d", staleGeneration, reappliedGeneration)
	}
	if task.Mode != CleanupModeTimer {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeTimer, task.Mode)
	}
	if task.Interval != 600 {
		t.Fatalf("expected replacement task interval 600, got %d", task.Interval)
	}

	select {
	case <-replacementWaitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected replacement same-interval timer runtime to launch")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestInactiveGenerationHelperDistinguishesStaleEqualAndFresh(t *testing.T) {
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 12, 15, 4, 5, 0, time.UTC))
	task := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&armedAt),
		generation: 2,
	}

	if got := inactiveCleanupTaskGenerationState(task, 300, &armedAt, 3); got != inactiveCleanupTaskGenerationStale {
		t.Fatalf("expected generation helper to mark task stale, got %v", got)
	}
	if got := inactiveCleanupTaskGenerationState(task, 300, &armedAt, 2); got != inactiveCleanupTaskGenerationEqual {
		t.Fatalf("expected generation helper to mark task equal, got %v", got)
	}
	if got := inactiveCleanupTaskGenerationState(task, 300, &armedAt, 1); got != inactiveCleanupTaskGenerationFresh {
		t.Fatalf("expected generation helper to mark task fresh, got %v", got)
	}

	updatedArmedAt := armedAt.Add(time.Second)
	if got := inactiveCleanupTaskGenerationState(task, 300, &updatedArmedAt, 2); got != inactiveCleanupTaskGenerationDifferentIdentity {
		t.Fatalf("expected different armedAt to break identity, got %v", got)
	}
}

func TestInactiveGenerationHelperStartupSnapshotUsesGenerationIdentity(t *testing.T) {
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 12, 15, 4, 5, 0, time.UTC))
	stale := newInactiveStartupRestoreSnapshotWithGeneration(300, &armedAt, 1)
	equal := newInactiveStartupRestoreSnapshotWithGeneration(300, &armedAt, 1)
	fresh := newInactiveStartupRestoreSnapshotWithGeneration(300, &armedAt, 2)

	if !stale.equal(equal) {
		t.Fatal("expected equal startup snapshots to include matching generation")
	}
	if stale.equal(fresh) {
		t.Fatal("expected startup snapshot generation to participate in equality")
	}
	if !fresh.supersedes(stale) {
		t.Fatal("expected newer startup snapshot generation to supersede stale snapshot")
	}
	if stale.supersedes(fresh) {
		t.Fatal("expected stale startup snapshot generation not to supersede newer snapshot")
	}
}

func TestInactiveMatchUsesGenerationIdentity(t *testing.T) {
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 12, 15, 4, 5, 0, time.UTC))
	task := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&armedAt),
		generation: 2,
	}

	if !matchesInactiveCleanupTask(task, 300, &armedAt, 2) {
		t.Fatal("expected equal inactive generation to match")
	}
	if matchesInactiveCleanupTask(task, 300, &armedAt, 1) {
		t.Fatal("expected fresher inactive runtime generation to reject older match")
	}
	if matchesInactiveCleanupTask(task, 300, &armedAt, 3) {
		t.Fatal("expected stale inactive runtime generation to reject newer match")
	}

	updatedArmedAt := armedAt.Add(time.Second)
	if matchesInactiveCleanupTask(task, 300, &updatedArmedAt, 2) {
		t.Fatal("expected changed armedAt to reject inactive match")
	}
}

func TestStartInactiveCleanupRuntimeMatchTreatsEqualGenerationAsIdempotentNoOp(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC())
	generation := int64(2)
	currentCancelled := 0
	currentTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&armedAt),
		generation: generation,
		cancel: func() {
			currentCancelled++
		},
	}
	b.cleanupTasks[taskKey] = currentTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, ConfigGeneration: generation, LastActivity: &armedAt}, nil
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	if currentCancelled != 0 {
		t.Fatalf("expected equal-generation inactive duplicate to be a no-op, got %d cancellations", currentCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != currentTask {
		t.Fatalf("expected equal-generation inactive owner to remain registered, got %p", task)
	}
}

func TestStartInactiveCleanupRuntimeMatchReplacesStaleGenerationOwner(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 12, 15, 4, 5, 0, time.UTC))
	staleGeneration := int64(1)
	reappliedGeneration := int64(2)
	currentCancelled := 0
	replacementStarted := make(chan time.Duration, 1)
	currentTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&armedAt),
		generation: staleGeneration,
		cancel: func() {
			currentCancelled++
		},
	}
	b.cleanupTasks[taskKey] = currentTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, ConfigGeneration: reappliedGeneration, LastActivity: &armedAt}, nil
	}
	b.cleanupNowFn = func() time.Time { return armedAt }
	b.afterInactiveStartupDelayComputedFn = func(taskKey string, task *CleanupTask, delay time.Duration) {
		select {
		case replacementStarted <- delay:
		default:
		}
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	if currentCancelled != 1 {
		t.Fatalf("expected stale inactive generation %d to be replaced by generation %d, got %d cancellations", staleGeneration, reappliedGeneration, currentCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive runtime to remain registered")
	}
	if task == currentTask {
		t.Fatalf("expected stale inactive runtime generation %d to be replaced", staleGeneration)
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if got := inactiveCleanupTaskGeneration(task); got != reappliedGeneration {
		t.Fatalf("expected replacement inactive runtime generation %d, got %d", reappliedGeneration, got)
	}

	select {
	case delay := <-replacementStarted:
		if delay != 300*time.Second {
			t.Fatalf("expected inactive delay %v, got %v", 300*time.Second, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected replacement inactive runtime to launch")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestStartInactiveCleanupRuntimeTreatsEquivalentCurrentOwnerAsSuccess(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC())
	entered := make(chan struct{}, 2)
	allow := make(chan struct{})
	release := sync.OnceFunc(func() { close(allow) })
	defer release()
	var reads, installs atomic.Int32
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if reads.Add(1) <= 2 {
			entered <- struct{}{}
			<-allow
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &armedAt, PolicyRevision: 3}, nil
	}
	b.afterConditionalCleanupTaskSetFn = func(string, *CleanupTask) { installs.Add(1) }
	started := make(chan struct{}, 2)
	b.afterInactiveStartupDelayComputedFn = func(string, *CleanupTask, time.Duration) {
		started <- struct{}{}
	}
	errCh := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			errCh <- b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration)
		}()
	}

	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("expected both inactive starters to enter the same live policy read")
		}
	}
	release()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("expected one equivalent inactive runtime to launch startup validation")
	}

	for i := 0; i < 2; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("expected both inactive starters to return")
		}
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil || installs.Load() != 1 {
		t.Fatalf("expected one equivalent owner to remain registered, got task=%+v installs=%d", task, installs.Load())
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected inactive task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected inactive task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &armedAt) {
		t.Fatalf("expected inactive task armedAt %v, got %v", armedAt, task.armedAt)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestStartInactiveCleanupRuntimeFallbackDiscardsWhenLiveRowResolvesSuspended(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("expected fallback inactive runtime to discard on first successful mismatching read")
		return false
	}

	armedAt := normalizeTimestamp(time.Now().UTC())
	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		_, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if !exists {
			return
		}
		select {
		case <-deadline:
			t.Fatal("expected fallback inactive runtime to self-discard once live row resolved suspended")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestConditionalReplaceKeepsPreviousOwnerWhenNewContextCancels(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	previousCancelled := 0
	previousTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			previousCancelled++
		},
	}
	b.cleanupTasks[taskKey] = previousTask

	parent, cancel := context.WithCancel(context.Background())
	setObserved := make(chan struct{}, 1)
	releaseSet := make(chan struct{})
	b.afterConditionalCleanupTaskSetFn = func(taskKey string, task *CleanupTask) {
		select {
		case setObserved <- struct{}{}:
		default:
		}
		<-releaseSet
	}

	resultCh := make(chan struct {
		ctx       context.Context
		task      *CleanupTask
		installed bool
	}, 1)
	go func() {
		ctx, task, installed := b.installCleanupTaskConditionally(parent, taskKey, cleanupTaskReplaceIfCurrent, previousTask, func(cancel context.CancelFunc) *CleanupTask {
			return &CleanupTask{ChannelID: "channel-1", Interval: 600, Mode: CleanupModeTimer, cancel: cancel}
		})
		resultCh <- struct {
			ctx       context.Context
			task      *CleanupTask
			installed bool
		}{ctx: ctx, task: task, installed: installed}
	}()

	select {
	case <-setObserved:
	case <-time.After(time.Second):
		t.Fatal("expected replacement helper to reach post-install rollback branch")
	}
	cancel()
	close(releaseSet)

	result := <-resultCh
	if result.installed {
		t.Fatal("expected cancelled replacement attempt not to install a new runtime")
	}
	if result.ctx != nil || result.task != nil {
		t.Fatal("expected cancelled replacement attempt not to return a launched task context")
	}
	if previousCancelled != 0 {
		t.Fatalf("expected previous owner not to be cancelled, got %d cancellations", previousCancelled)
	}
	b.cleanupTasksMux.RLock()
	currentTask := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if currentTask != previousTask {
		t.Fatalf("expected previous owner to remain registered, got %p", currentTask)
	}
}

func TestConditionalInstallRemovesTaskWhenNewContextCancels(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	parent, cancel := context.WithCancel(context.Background())
	setObserved := make(chan struct{}, 1)
	releaseSet := make(chan struct{})
	b.afterConditionalCleanupTaskSetFn = func(taskKey string, task *CleanupTask) {
		select {
		case setObserved <- struct{}{}:
		default:
		}
		<-releaseSet
	}

	resultCh := make(chan struct {
		ctx       context.Context
		task      *CleanupTask
		installed bool
	}, 1)
	go func() {
		ctx, task, installed := b.installCleanupTaskConditionally(parent, taskKey, cleanupTaskInstallIfEmpty, nil, func(cancel context.CancelFunc) *CleanupTask {
			return &CleanupTask{ChannelID: "channel-1", Interval: 600, Mode: CleanupModeTimer, cancel: cancel}
		})
		resultCh <- struct {
			ctx       context.Context
			task      *CleanupTask
			installed bool
		}{ctx: ctx, task: task, installed: installed}
	}()

	select {
	case <-setObserved:
	case <-time.After(time.Second):
		t.Fatal("expected install-if-empty helper to reach post-install rollback branch")
	}
	cancel()
	close(releaseSet)

	result := <-resultCh
	if result.installed {
		t.Fatal("expected cancelled install-if-empty attempt not to keep a new runtime")
	}
	if result.ctx != nil || result.task != nil {
		t.Fatal("expected cancelled install-if-empty attempt not to return a launched task context")
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected rollback-on-cancel to remove the provisional task from an empty slot")
	}
}

func TestStopCleanupTaskObservesTaskInstalledAfterStopGuardBegins(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC())
	const generation int64 = 4
	var cancelled int32
	insertedTask := newInactiveCleanupTask(channel.ID, 300, &armedAt, generation, func() {
		atomic.AddInt32(&cancelled, 1)
	})
	removedCalls := 0

	b.afterBeginCleanupStopFn = func(gotTaskKey string) {
		if gotTaskKey != taskKey {
			t.Fatalf("unexpected cleanup stop task key %s", gotTaskKey)
		}
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = insertedTask
		b.cleanupTasksMux.Unlock()
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}

		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &armedAt,
			ConfigGeneration: generation,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removedCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected guarded delete armedAt %v, got %v", armedAt, expectedLastActivity)
		}

		return true, nil
	}

	if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
		t.Fatalf("stopCleanupTask returned error: %v", err)
	}
	if removedCalls != 1 {
		t.Fatalf("expected 1 guarded delete call, got %d", removedCalls)
	}
	if atomic.LoadInt32(&cancelled) != 1 {
		t.Fatalf("expected inserted runtime to be cancelled once, got %d cancellations", atomic.LoadInt32(&cancelled))
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected stopCleanupTask to remove a runtime installed after the stop guard began")
	}
}

func TestShouldContinueCleanupRunStopsAfterModeChange(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	armedAt := time.Date(2026, time.March, 12, 0, 0, 0, 123456000, time.UTC)
	task := &CleanupTask{ChannelID: "channel-1", Interval: 300, Mode: CleanupModeInactive}
	b.cleanupTasks[taskKey] = task
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}

	shouldContinue, err := b.shouldContinueCleanupRun(context.Background(), "guild-1", "channel-1", taskKey, task, &armedAt)
	if err != nil {
		t.Fatalf("shouldContinueCleanupRun returned error: %v", err)
	}
	if shouldContinue {
		t.Fatal("expected inactive worker to stop after mode change")
	}
}

func TestInactiveGenerationContinueStopsAfterConfigGenerationAdvances(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 12, 0, 0, 0, 123456000, time.UTC))
	const taskGeneration int64 = 4
	const advancedGeneration int64 = 5
	task := newInactiveCleanupTask("channel-1", 300, &armedAt, taskGeneration, nil)
	b.cleanupTasks[taskKey] = task
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &armedAt,
			ConfigGeneration: advancedGeneration,
		}, nil
	}

	shouldContinue, err := b.shouldContinueCleanupRun(context.Background(), "guild-1", "channel-1", taskKey, task, &armedAt)
	if err != nil {
		t.Fatalf("shouldContinueCleanupRun returned error: %v", err)
	}
	if shouldContinue {
		t.Fatal("expected inactive worker to stop when persisted config generation advances")
	}
}

func TestStopCleanupTaskKeepsRuntimeWhenPersistenceFails(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC())
	cancelled := 0
	deleteErr := stdErrors.New("db unavailable")
	discordDeleteUsed := make(chan struct{}, 1)
	restoredStarted := make(chan *CleanupTask, 1)
	existingTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&armedAt),
		cancel: func() {
			cancelled++
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:      guildID,
			ChannelID:    channelID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &armedAt,
		}, nil
	}
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		if guildID != channel.GuildID || channelID != channel.ID {
			return fmt.Errorf("unexpected discord remove args: %s/%s", guildID, channelID)
		}
		select {
		case discordDeleteUsed <- struct{}{}:
		default:
		}
		return fmt.Errorf("unexpected discord remove path")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected guarded delete armedAt %v, got %v", armedAt, expectedLastActivity)
		}

		return false, deleteErr
	}
	b.afterInactiveStartupDelayComputedFn = func(taskKey string, task *CleanupTask, delay time.Duration) {
		select {
		case restoredStarted <- task:
		default:
		}
	}

	err := b.stopCleanupTask(channel.GuildID, channel.ID)
	if !stdErrors.Is(err, deleteErr) {
		t.Fatalf("expected stopCleanupTask to return persistence error %v, got %v", deleteErr, err)
	}

	select {
	case <-discordDeleteUsed:
		t.Fatal("expected stopCleanupTask to use guarded conditional delete path")
	default:
	}

	select {
	case restoredTask := <-restoredStarted:
		t.Fatalf("expected persistence failure to keep the original runtime, but a replacement runtime launched: %p", restoredTask)
	default:
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected original runtime to remain registered after persistence failure, got exists=%v task=%p", exists, currentTask)
	}
	if currentTask.Mode != CleanupModeInactive {
		t.Fatalf("expected current runtime mode %q, got %q", CleanupModeInactive, currentTask.Mode)
	}
	if currentTask.Interval != 300 {
		t.Fatalf("expected current runtime interval 300, got %d", currentTask.Interval)
	}
	if !timestampsEqual(currentTask.armedAt, &armedAt) {
		t.Fatalf("expected current runtime armedAt %v, got %v", armedAt, currentTask.armedAt)
	}
	if currentTask.cancel == nil {
		t.Fatal("expected current runtime to remain cancellable")
	}

	if cancelled != 0 {
		t.Fatalf("expected original runtime not to be cancelled on persistence failure, got %d cancellations", cancelled)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestStopCleanupTaskDeletesInvalidPersistedConfigByGeneration(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	var cancelled int32
	generationDeletes := 0
	discordDeletes := 0
	guardedDeletes := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  models.TimerCleanupMinimumIntervalSeconds - 1,
		Mode:      CleanupModeTimer,
		cancel: func() {
			atomic.AddInt32(&cancelled, 1)
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         models.TimerCleanupMinimumIntervalSeconds - 1,
			ConfigGeneration: 3,
		}, nil
	}
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		discordDeletes++
		return fmt.Errorf("unexpected discord remove path: %s/%s", guildID, channelID)
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		guardedDeletes++
		return false, fmt.Errorf("unexpected normalized guarded remove path: %s/%s mode=%s interval=%d", guildID, channelID, expectedMode, expectedInterval)
	}
	b.removeChannelConfigIfGenerationMatchesFn = func(guildID, channelID string, expectedConfigGeneration int64) (bool, error) {
		generationDeletes++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected generation remove args: %s/%s", guildID, channelID)
		}
		if expectedConfigGeneration != 3 {
			return false, fmt.Errorf("expected invalid-config delete generation 3, got %d", expectedConfigGeneration)
		}
		return true, nil
	}

	err := b.stopCleanupTask("guild-1", "channel-1")
	if err != nil {
		t.Fatalf("expected stopCleanupTask to delete invalid persisted config, got error: %v", err)
	}
	if generationDeletes != 1 {
		t.Fatalf("expected one generation-guarded delete, got %d", generationDeletes)
	}
	if discordDeletes != 0 {
		t.Fatalf("expected no discord deletes for invalid persisted config, got %d", discordDeletes)
	}
	if guardedDeletes != 0 {
		t.Fatalf("expected no normalized guarded deletes for invalid persisted config, got %d", guardedDeletes)
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected invalid-config stop to clear runtime slot, got %p", currentTask)
	}
	if got := atomic.LoadInt32(&cancelled); got != 1 {
		t.Fatalf("expected invalid-config stop to cancel runtime once, got %d", got)
	}
}

func TestStopCleanupTaskKeepsReplacementRuntimeWhenInvalidConfigDeleteMissesGeneration(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{}, 1)
	var existingCancelled int32
	var replacementCancelled int32
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  models.TimerCleanupMinimumIntervalSeconds - 1,
		Mode:      CleanupModeTimer,
		cancel: func() {
			atomic.AddInt32(&existingCancelled, 1)
		},
	}
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			atomic.AddInt32(&replacementCancelled, 1)
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         models.TimerCleanupMinimumIntervalSeconds - 1,
			ConfigGeneration: 2,
		}, nil
	}
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		return fmt.Errorf("unexpected discord remove path: %s/%s", guildID, channelID)
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		return false, fmt.Errorf("unexpected normalized guarded remove path: %s/%s mode=%s interval=%d", guildID, channelID, expectedMode, expectedInterval)
	}
	b.removeChannelConfigIfGenerationMatchesFn = func(guildID, channelID string, expectedConfigGeneration int64) (bool, error) {
		if expectedConfigGeneration != 2 {
			return false, fmt.Errorf("expected invalid-config delete generation 2, got %d", expectedConfigGeneration)
		}
		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn
		return false, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.stopCleanupTask("guild-1", "channel-1")
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected invalid-config stop to begin generation-guarded delete")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks[taskKey] = replacementTask
	b.cleanupTasksMux.Unlock()
	allowDeleteReturn <- struct{}{}

	select {
	case err := <-errCh:
		if !stdErrors.Is(err, errCleanupConfigSurvivedStop) {
			t.Fatalf("expected invalid-config stop to report the surviving replacement config when delete misses its generation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected invalid-config stop to return after generation-guarded delete completes")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != replacementTask {
		t.Fatalf("expected replacement runtime to remain registered after invalid-config delete miss, got exists=%v task=%p", exists, currentTask)
	}
	if got := atomic.LoadInt32(&existingCancelled); got != 0 {
		t.Fatalf("expected existing runtime not to be cancelled when invalid-config delete misses current generation, got %d", got)
	}
	if got := atomic.LoadInt32(&replacementCancelled); got != 0 {
		t.Fatalf("expected replacement runtime not to be cancelled, got %d", got)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestStopCleanupTaskCancelsObservedRuntimeWhenInvalidConfigDeleteMissesAndPersistedConfigIsTerminal(t *testing.T) {
	tests := []struct {
		name               string
		currentConfigAfter *models.Channel
	}{
		{
			name:               "missing config",
			currentConfigAfter: nil,
		},
		{
			name: "disabled config",
			currentConfigAfter: &models.Channel{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				Enabled:          false,
				Option:           CleanupModeTimer,
				Interval:         models.TimerCleanupMinimumIntervalSeconds - 1,
				ConfigGeneration: 3,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			taskKey := "guild-1:channel-1"
			deleteStarted := make(chan struct{})
			allowDeleteReturn := make(chan struct{}, 1)
			var cancelled int32
			existingTask := &CleanupTask{
				ChannelID: "channel-1",
				Interval:  models.TimerCleanupMinimumIntervalSeconds - 1,
				Mode:      CleanupModeTimer,
				cancel: func() {
					atomic.AddInt32(&cancelled, 1)
				},
			}
			b.cleanupTasks[taskKey] = existingTask

			lookupCalls := 0
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				lookupCalls++
				if guildID != "guild-1" || channelID != "channel-1" {
					return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
				}
				if lookupCalls == 1 {
					return &models.Channel{
						GuildID:          guildID,
						ChannelID:        channelID,
						Enabled:          true,
						Option:           CleanupModeTimer,
						Interval:         models.TimerCleanupMinimumIntervalSeconds - 1,
						ConfigGeneration: 2,
					}, nil
				}

				return test.currentConfigAfter, nil
			}
			b.removeChannelConfigFn = func(guildID, channelID string) error {
				return fmt.Errorf("unexpected discord remove path: %s/%s", guildID, channelID)
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				return false, fmt.Errorf("unexpected normalized guarded remove path: %s/%s mode=%s interval=%d", guildID, channelID, expectedMode, expectedInterval)
			}
			b.removeChannelConfigIfGenerationMatchesFn = func(guildID, channelID string, expectedConfigGeneration int64) (bool, error) {
				if expectedConfigGeneration != 2 {
					return false, fmt.Errorf("expected invalid-config delete generation 2, got %d", expectedConfigGeneration)
				}
				select {
				case <-deleteStarted:
				default:
					close(deleteStarted)
				}
				<-allowDeleteReturn
				return false, nil
			}

			errCh := make(chan error, 1)
			go func() {
				errCh <- b.stopCleanupTask("guild-1", "channel-1")
			}()

			select {
			case <-deleteStarted:
			case <-time.After(time.Second):
				t.Fatal("expected invalid-config stop to begin generation-guarded delete")
			}

			allowDeleteReturn <- struct{}{}

			select {
			case err := <-errCh:
				if err != nil {
					t.Fatalf("expected invalid-config stop to return nil for terminal persisted state, got %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("expected invalid-config stop to finish after generation-guarded delete miss")
			}

			b.cleanupTasksMux.RLock()
			currentTask, exists := b.cleanupTasks[taskKey]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatalf("expected terminal persisted state to clear observed runtime, got %p", currentTask)
			}
			if got := atomic.LoadInt32(&cancelled); got != 1 {
				t.Fatalf("expected observed runtime to be cancelled once, got %d", got)
			}
			if lookupCalls != 2 {
				t.Fatalf("expected invalid-config stop to re-check persisted state after delete miss, got %d lookups", lookupCalls)
			}
		})
	}
}

func TestStopCleanupTaskWithoutSnapshotKeepsRuntimeWhenConfigDeleteFails(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	deleteErr := stdErrors.New("db unavailable")
	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{}, 1)
	var cancelled int32
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			atomic.AddInt32(&cancelled, 1)
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn
		return deleteErr
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.stopCleanupTaskWithoutSnapshot("guild-1", "channel-1", taskKey, existingTask)
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTaskWithoutSnapshot to begin config delete")
	}

	allowDeleteReturn <- struct{}{}

	select {
	case err := <-errCh:
		if !stdErrors.Is(err, deleteErr) {
			t.Fatalf("expected stopCleanupTaskWithoutSnapshot to return delete error %v, got %v", deleteErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTaskWithoutSnapshot to return after config delete failed")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Errorf("expected runtime to remain registered after config delete failure, got exists=%v task=%p", exists, currentTask)
	}

	if got := atomic.LoadInt32(&cancelled); got != 0 {
		t.Errorf("expected runtime to stay active when config delete fails, got %d cancellations", got)
	}
}

func TestStopCleanupTaskWithoutSnapshotKeepsTimerRuntimeWhenAtomicTeardownFails(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	atomicTeardownCalls := 0
	teardownErr := stdErrors.New("atomic teardown failed")
	var cancelled int32
	existingTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   600,
		Mode:       CleanupModeTimer,
		generation: 4,
		cancel: func() {
			atomic.AddInt32(&cancelled, 1)
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.removeChannelConfigAndInvalidateMessageExpiriesFn = func(guildID, channelID string) error {
		atomicTeardownCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return fmt.Errorf("unexpected atomic teardown target: %s/%s", guildID, channelID)
		}
		return teardownErr
	}

	err := b.stopCleanupTaskWithoutSnapshot("guild-1", "channel-1", taskKey, existingTask)
	if !stdErrors.Is(err, teardownErr) {
		t.Fatalf("expected stopCleanupTaskWithoutSnapshot to return atomic teardown error %v, got %v", teardownErr, err)
	}
	if atomicTeardownCalls != 1 {
		t.Fatalf("expected 1 atomic teardown call, got %d", atomicTeardownCalls)
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected timer runtime to remain registered after atomic teardown failure, got exists=%v task=%p", exists, currentTask)
	}
	if got := atomic.LoadInt32(&cancelled); got != 0 {
		t.Fatalf("expected timer runtime to stay active when atomic teardown fails, got %d cancellations", got)
	}
}

func TestStopCleanupTaskCancelsRuntimeBeforeBlockedConfigDeleteReturns(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{}, 1)
	cancelObserved := make(chan struct{})
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
			select {
			case <-cancelObserved:
			default:
				close(cancelObserved)
			}
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn
		return nil
	}

	errCh := make(chan error, 1)
	defer close(allowDeleteReturn)
	go func() {
		errCh <- b.stopCleanupTask("guild-1", "channel-1")
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin config delete")
	}

	select {
	case err := <-errCh:
		t.Fatalf("expected stopCleanupTask to remain blocked until config delete returns, got %v", err)
	default:
	}

	select {
	case <-cancelObserved:
		t.Fatal("expected runtime to remain active until blocked config delete returns")
	default:
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected runtime to remain registered until blocked config delete returns, got exists=%v task=%p", exists, currentTask)
	}

	allowDeleteReturn <- struct{}{}

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected stopCleanupTask to return nil after config delete resumed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to return after config delete resumed")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists = b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected runtime to be removed from slot after config delete succeeded, got %p", currentTask)
	}

	if cancelled != 1 {
		t.Fatalf("expected runtime to be cancelled exactly once, got %d cancellations", cancelled)
	}
}

func TestStopCleanupTaskDoesNotCancelReplacementTask(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := "guild-1:channel-1"
	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{}, 1)
	discordDeleteUsed := make(chan struct{}, 1)
	continueResultCh := make(chan struct {
		shouldContinue bool
		err            error
	}, 1)
	var existingCancelled int32
	var replacementCancelled int32
	replacementClaimed := make(chan struct{})
	armedAt := normalizeTimestamp(time.Now().UTC())
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&armedAt),
		cancel: func() {
			atomic.AddInt32(&existingCancelled, 1)
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		select {
		case <-replacementClaimed:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 2}, nil
		default:
		}
		return &models.Channel{
			GuildID:      guildID,
			ChannelID:    channelID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &armedAt,
		}, nil
	}
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		if guildID != channel.GuildID || channelID != channel.ID {
			return fmt.Errorf("unexpected discord remove args: %s/%s", guildID, channelID)
		}
		select {
		case discordDeleteUsed <- struct{}{}:
		default:
		}
		return fmt.Errorf("unexpected discord remove path")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected guarded delete armedAt %v, got %v", armedAt, expectedLastActivity)
		}

		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn
		select {
		case <-replacementClaimed:
			return false, nil
		default:
			return true, nil
		}
	}

	_, replacementCancel := context.WithCancel(context.Background())
	defer replacementCancel()
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			atomic.AddInt32(&replacementCancelled, 1)
			replacementCancel()
		},
	}

	errCh := make(chan error, 1)
	defer close(allowDeleteReturn)
	go func() {
		errCh <- b.stopCleanupTask("guild-1", "channel-1")
	}()

	select {
	case <-deleteStarted:
	case <-discordDeleteUsed:
		t.Fatal("expected stopCleanupTask to use guarded conditional delete path")
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin config delete")
	}

	select {
	case err := <-errCh:
		t.Fatalf("expected stopCleanupTask to remain blocked until config delete returns, got %v", err)
	default:
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected original runtime to remain registered while config delete is blocked, got %p", currentTask)
	}
	if atomic.LoadInt32(&existingCancelled) != 0 {
		t.Fatalf("expected original runtime not to be cancelled while config delete is blocked, got %d cancellations", atomic.LoadInt32(&existingCancelled))
	}

	if atomic.LoadInt32(&replacementCancelled) != 0 {
		t.Fatalf("expected replacement runtime to remain untouched before installation, got %d cancellations", atomic.LoadInt32(&replacementCancelled))
	}

	go func() {
		shouldContinue, err := b.shouldContinueCleanupRun(context.Background(), channel.GuildID, channel.ID, taskKey, existingTask, &armedAt)
		continueResultCh <- struct {
			shouldContinue bool
			err            error
		}{shouldContinue: shouldContinue, err: err}
	}()

	select {
	case result := <-continueResultCh:
		t.Fatalf("expected cleanup run to stay blocked until guarded delete resolves, got shouldContinue=%v err=%v", result.shouldContinue, result.err)
	default:
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks[taskKey] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(replacementClaimed)
	existingTask.cancel()

	if atomic.LoadInt32(&existingCancelled) != 1 {
		t.Fatalf("expected replacement claim to retire original runtime exactly once before stale stop resumes, got %d cancellations", atomic.LoadInt32(&existingCancelled))
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists = b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != replacementTask {
		t.Fatalf("expected replacement runtime to claim slot before guarded delete returns, got %p", currentTask)
	}

	allowDeleteReturn <- struct{}{}

	select {
	case err := <-errCh:
		if !stdErrors.Is(err, errCleanupConfigSurvivedStop) {
			t.Fatalf("expected stopCleanupTask to report the surviving replacement config after config delete resumed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to return after config delete resumed")
	}

	select {
	case result := <-continueResultCh:
		if result.err != nil {
			t.Fatalf("expected blocked cleanup run to stop cleanly after replacement claim, got err=%v", result.err)
		}
		if result.shouldContinue {
			t.Fatal("expected stale cleanup run not to continue after replacement claimed ownership")
		}
	case <-time.After(time.Second):
		t.Fatal("expected blocked cleanup run to resolve after guarded delete resumed")
	}

	if atomic.LoadInt32(&existingCancelled) != 1 {
		t.Fatalf("expected stale stop not to cancel original runtime again after replacement claimed slot, got %d cancellations", atomic.LoadInt32(&existingCancelled))
	}

	if atomic.LoadInt32(&replacementCancelled) != 0 {
		t.Fatalf("expected replacement runtime not to be cancelled after stale stop completed, got %d cancellations", atomic.LoadInt32(&replacementCancelled))
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists = b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != replacementTask {
		t.Fatalf("expected replacement runtime to remain current slot owner after stale stop completed, got %p", currentTask)
	}
}

func TestStopCleanupTaskKeepsRuntimeWhenConditionalDeleteFailsAndConfigIsUnchanged(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC())
	deleteErr := stdErrors.New("conditional delete failed")
	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{})
	cancelObserved := make(chan struct{})
	restoredStarted := make(chan *CleanupTask, 1)
	discordDeleteUsed := make(chan struct{}, 1)
	stopReturned := make(chan struct{})
	errCh := make(chan error, 1)
	continueResultCh := make(chan struct {
		shouldContinue bool
		err            error
	}, 1)
	cancelled := 0

	existingTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&armedAt),
		cancel: func() {
			cancelled++
			select {
			case <-cancelObserved:
			default:
				close(cancelObserved)
			}
		},
	}
	b.cleanupTasks[taskKey] = existingTask

	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:      guildID,
			ChannelID:    channelID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &armedAt,
		}, nil
	}
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		if guildID != channel.GuildID || channelID != channel.ID {
			return fmt.Errorf("unexpected discord remove args: %s/%s", guildID, channelID)
		}
		select {
		case discordDeleteUsed <- struct{}{}:
		default:
		}
		return deleteErr
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected guarded delete armedAt %v, got %v", armedAt, expectedLastActivity)
		}

		b.cleanupTasksMux.RLock()
		currentTask, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if !exists || currentTask != existingTask {
			return false, fmt.Errorf("expected original runtime to remain in slot before guarded delete returns, got exists=%v task=%p", exists, currentTask)
		}

		select {
		case <-cancelObserved:
			return false, fmt.Errorf("expected original task to remain active before guarded delete returns")
		default:
		}

		select {
		case <-stopReturned:
			return false, fmt.Errorf("expected stopCleanupTask not to return before guarded delete resumes")
		default:
		}

		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}

		<-allowDeleteReturn
		return false, deleteErr
	}
	b.afterInactiveStartupDelayComputedFn = func(taskKey string, task *CleanupTask, delay time.Duration) {
		select {
		case restoredStarted <- task:
		default:
		}
	}

	go func() {
		errCh <- b.stopCleanupTask(channel.GuildID, channel.ID)
		close(stopReturned)
	}()

	select {
	case <-deleteStarted:
	case <-discordDeleteUsed:
		t.Fatal("expected stopCleanupTask to use guarded conditional delete path")
	case <-stopReturned:
		t.Fatalf("expected stopCleanupTask to block in guarded conditional delete, returned early with %v", <-errCh)
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin guarded conditional delete")
	}

	go func() {
		shouldContinue, err := b.shouldContinueCleanupRun(context.Background(), channel.GuildID, channel.ID, taskKey, existingTask, &armedAt)
		continueResultCh <- struct {
			shouldContinue bool
			err            error
		}{shouldContinue: shouldContinue, err: err}
	}()

	select {
	case result := <-continueResultCh:
		t.Fatalf("expected cleanup run to wait while guarded delete is blocked, got shouldContinue=%v err=%v", result.shouldContinue, result.err)
	default:
	}

	close(allowDeleteReturn)

	select {
	case <-stopReturned:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to return after guarded delete resumed")
	}

	if err := <-errCh; !stdErrors.Is(err, deleteErr) {
		t.Fatalf("expected stopCleanupTask to return delete error %v, got %v", deleteErr, err)
	}

	select {
	case result := <-continueResultCh:
		if result.err != nil {
			t.Fatalf("expected blocked cleanup run to resume cleanly after stop failure, got err=%v", result.err)
		}
		if !result.shouldContinue {
			t.Fatal("expected cleanup run to continue after guarded delete failure left runtime enabled")
		}
	case <-time.After(time.Second):
		t.Fatal("expected blocked cleanup run to resume after guarded delete failure")
	}

	select {
	case restoredTask := <-restoredStarted:
		t.Fatalf("expected unchanged inactive config to keep the original runtime, but a replacement runtime launched: %p", restoredTask)
	default:
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected original runtime to remain registered after guarded delete failure, got exists=%v task=%p", exists, currentTask)
	}
	if currentTask.Mode != CleanupModeInactive {
		t.Fatalf("expected current task mode %q, got %q", CleanupModeInactive, currentTask.Mode)
	}
	if currentTask.Interval != 300 {
		t.Fatalf("expected current task interval 300, got %d", currentTask.Interval)
	}
	if !timestampsEqual(currentTask.armedAt, &armedAt) {
		t.Fatalf("expected current task armedAt %v, got %v", armedAt, currentTask.armedAt)
	}
	if cancelled != 0 {
		t.Fatalf("expected original runtime not to be cancelled on guarded delete failure, got %d cancellations", cancelled)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestStopCleanupTaskBlocksFreshInstallWhileConditionalDeletePending(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC())
	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{})
	errCh := make(chan error, 1)

	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:      guildID,
			ChannelID:    channelID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &armedAt,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected guarded delete armedAt %v, got %v", armedAt, expectedLastActivity)
		}
		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn
		return true, nil
	}

	go func() {
		errCh <- b.stopCleanupTask(channel.GuildID, channel.ID)
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin guarded conditional delete")
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("expected fresh install attempt during stop to return nil, got %v", err)
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected no fresh runtime install while stop is pending, got %p", currentTask)
	}

	close(allowDeleteReturn)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected stopCleanupTask to return nil after guarded delete resumed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to return after guarded delete resumed")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists = b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected no runtime to remain after successful stop completed, got %p", currentTask)
	}
}

func TestStopCleanupTaskBlocksTimerRestoreWhileConditionalDeletePending(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{})
	errCh := make(chan error, 1)

	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			return false, fmt.Errorf("expected nil last activity for timer delete, got %v", expectedLastActivity)
		}
		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn
		return true, nil
	}

	go func() {
		errCh <- b.stopCleanupTask(channel.GuildID, channel.ID)
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin guarded conditional delete for timer cleanup")
	}

	if restored := b.restoreTimerCleanupRuntimeIfMissingTarget(context.Background(), newCleanupChannelTarget(channel), 600, 0, defaultTimerGeneration); restored {
		t.Fatal("expected timer restore not to install while stop is pending")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected no timer runtime install while stop is pending, got %p", currentTask)
	}

	close(allowDeleteReturn)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected timer stop to return nil after guarded delete resumed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected timer stop to return after guarded delete resumed")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists = b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected no timer runtime to remain after successful stop completed, got %p", currentTask)
	}
}

func TestStopCleanupTaskBlocksTimerRestoreDuringSnapshotLookup(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshotLookupStarted := make(chan struct{})
	allowSnapshotLookup := make(chan struct{})
	errCh := make(chan error, 1)
	lookupCalls := 0

	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		lookupCalls++
		if lookupCalls == 1 {
			select {
			case <-snapshotLookupStarted:
			default:
				close(snapshotLookupStarted)
			}
			<-allowSnapshotLookup
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			return false, fmt.Errorf("expected nil timer last activity, got %v", expectedLastActivity)
		}
		return true, nil
	}

	go func() {
		errCh <- b.stopCleanupTask(channel.GuildID, channel.ID)
	}()

	select {
	case <-snapshotLookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin snapshot lookup")
	}

	if restored := b.restoreTimerCleanupRuntimeIfMissingTarget(context.Background(), newCleanupChannelTarget(channel), 600, 0, defaultTimerGeneration); restored {
		t.Fatal("expected timer restore not to install while stop is pending during snapshot lookup")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected no timer runtime install during snapshot lookup stop window, got %p", currentTask)
	}

	close(allowSnapshotLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected stopCleanupTask to return nil after snapshot lookup resumed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to return after snapshot lookup resumed")
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists = b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatalf("expected no timer runtime to remain after successful stop completed, got %p", currentTask)
	}
}

func TestExecuteInactiveCleanupRemovesStaleTaskWhenModeChanges(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	armedAt := time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC)
	task := newInactiveCleanupTask("channel-1", 300, &armedAt, defaultTimerGeneration, nil)
	b.cleanupTasks[taskKey] = task
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}

	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "room"}
	observed := &models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &armedAt, ConfigGeneration: defaultTimerGeneration}
	err := b.executeInactiveCleanupTarget(context.Background(), inactiveCleanupRun{channel: target, taskKey: taskKey, task: task}, armedAt, observed)
	if err != nil {
		t.Fatalf("executeInactiveCleanup returned error: %v", err)
	}
	if _, exists := b.cleanupTasks[taskKey]; exists {
		t.Fatal("expected stale inactive task to be removed after mode change")
	}
}

func TestInactiveGenerationFinalizeSkipsLastActivityClearWhenGenerationAdvancesAfterPurgeStarts(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC))
	const taskGeneration int64 = 7
	const advancedGeneration int64 = 8
	task := newInactiveCleanupTask(channel.ID, 300, &armedAt, taskGeneration, nil)
	b.cleanupTasks[taskKey] = task

	generation := taskGeneration
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &armedAt,
			ConfigGeneration: generation,
		}, nil
	}

	fetchCalls := 0
	deleteCalls := 0
	messageTime := armedAt.Add(-time.Second)
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if fetchCalls > 1 {
			return nil, fmt.Errorf("unexpected fetch call %d", fetchCalls)
		}
		if beforeID != "" {
			return nil, fmt.Errorf("unexpected beforeID %q", beforeID)
		}
		return []*discordMessage{{ID: snowflakeID(messageTime)}}, nil
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		deleteCalls++
		generation = advancedGeneration // Replace the arm at the same timestamp as the admitted delete completes.
		return nil
	}
	b.clearInactiveActivityIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
		t.Fatal("the completed delete does not allow clearing a replacement arm")
		return false, nil
	}

	target := newCleanupChannelTarget(channel)
	observed := &models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &armedAt, ConfigGeneration: taskGeneration}
	err := b.executeInactiveCleanupTarget(context.Background(), inactiveCleanupRun{channel: target, taskKey: taskKey, task: task}, armedAt, observed)
	if err != nil {
		t.Fatalf("executeInactiveCleanup returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 purge fetch before finalization recheck, got %d", fetchCalls)
	}
	if deleteCalls != 1 {
		t.Fatalf("expected purge to delete 1 eligible message before generation advanced, got %d", deleteCalls)
	}
	if _, exists := b.cleanupTasks[taskKey]; exists {
		t.Fatal("expected stale inactive runtime to exit without finalizing after generation advance")
	}
}

func TestInactiveCleanupFencesDisgoDispatchAfterRateLimitWait(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	armedAt := now.Add(-10 * time.Minute)
	channel := cleanupChannelTarget{GuildID: "101", ID: "201", Name: "room"}
	messagesPath := "/channels/" + channel.ID + "/messages"
	firstID := snowflakeID(armedAt.Add(-time.Second))
	secondID := snowflakeID(armedAt.Add(-2 * time.Second))
	getPage := "GET " + messagesPath
	bulk := "POST " + messagesPath + "/bulk-delete"
	firstSingle := "DELETE " + messagesPath + "/" + firstID
	secondSingle := "DELETE " + messagesPath + "/" + secondID
	oldFirstID := snowflakeID(now.Add(-15 * 24 * time.Hour))
	oldSecondID := snowflakeID(now.Add(-16 * 24 * time.Hour))
	oldFirstSingle := "DELETE " + messagesPath + "/" + oldFirstID

	for _, tt := range []struct {
		name              string
		singleton         bool
		mixedSingles      bool
		firstDeleteStatus int
		changeOnWait      int
		change            string
		wantWaits         int
		wantRequests      []string
		wantClear         bool
		wantDenial        bool
		wantLocalRetry    bool
	}{
		{name: "current bulk retry", firstDeleteStatus: http.StatusTooManyRequests, wantWaits: 3, wantRequests: []string{getPage, bulk, bulk}, wantClear: true},
		{name: "current singleton", singleton: true, wantWaits: 2, wantRequests: []string{getPage, firstSingle}, wantClear: true},
		{name: "current fallback", firstDeleteStatus: http.StatusBadRequest, wantWaits: 4, wantRequests: []string{getPage, bulk, firstSingle, secondSingle}, wantClear: true},
		{name: "revision changes before history", changeOnWait: 1, change: "revision", wantWaits: 1},
		{name: "generation changes before bulk", changeOnWait: 2, change: "generation", wantWaits: 2, wantRequests: []string{getPage}},
		{name: "revision changes on bulk retry", firstDeleteStatus: http.StatusTooManyRequests, changeOnWait: 3, change: "revision", wantWaits: 3, wantRequests: []string{getPage, bulk}},
		{name: "generation changes on singleton retry", singleton: true, firstDeleteStatus: http.StatusTooManyRequests, changeOnWait: 3, change: "generation", wantWaits: 3, wantRequests: []string{getPage, firstSingle}},
		{name: "revision changes before fallback", firstDeleteStatus: http.StatusBadRequest, changeOnWait: 3, change: "revision", wantWaits: 3, wantRequests: []string{getPage, bulk}},
		{name: "denial state changes before bulk", changeOnWait: 2, change: "hold", wantWaits: 2, wantRequests: []string{getPage}},
		{name: "cancel during initial policy read", change: "initial cancel"},
		{name: "cancel during retry policy read", firstDeleteStatus: http.StatusTooManyRequests, changeOnWait: 3, change: "cancel", wantWaits: 3, wantRequests: []string{getPage, bulk}},
		{name: "local lookup error is not Discord denial", changeOnWait: 2, change: "lookup error", wantWaits: 2, wantRequests: []string{getPage}, wantLocalRetry: true},
		{name: "Discord missing access is recorded", firstDeleteStatus: http.StatusForbidden, wantWaits: 2, wantRequests: []string{getPage, bulk}, wantDenial: true},
		{name: "stop begins after bulk policy read", changeOnWait: 2, change: "post-read stop", wantWaits: 2, wantRequests: []string{getPage}, wantLocalRetry: true},
		{name: "failed stop completes during singleton policy read", singleton: true, changeOnWait: 2, change: "completed post-read stop", wantWaits: 2, wantRequests: []string{getPage}, wantLocalRetry: true},
		{name: "stop begins after finalization policy read", changeOnWait: 2, change: "finalization stop", wantWaits: 2, wantRequests: []string{getPage, bulk}, wantLocalRetry: true},
		{name: "singleton denial survives a later local refusal", mixedSingles: true, changeOnWait: 3, change: "lookup error", wantWaits: 3, wantRequests: []string{getPage, oldFirstSingle}, wantDenial: true},
		{name: "singleton denial is dropped on cancellation", mixedSingles: true, changeOnWait: 3, change: "cancel", wantWaits: 3, wantRequests: []string{getPage, oldFirstSingle}},
		{name: "singleton denial cannot charge a newer arm", mixedSingles: true, changeOnWait: 3, change: "lookup error after rearm", wantWaits: 3, wantRequests: []string{getPage, oldFirstSingle}},
		{name: "singleton denial cannot charge a replacement owner", mixedSingles: true, changeOnWait: 3, change: "replace on denial read", wantWaits: 3, wantRequests: []string{getPage, oldFirstSingle}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			initial := models.Channel{
				GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive,
				Interval: 300, LastActivity: &armedAt, ConfigGeneration: 5, PolicyRevision: 7,
			}
			live := initial
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			b.fetchChannelMessagesPageFn = nil
			task := newInactiveCleanupTask(channel.ID, initial.Interval, &armedAt, initial.ConfigGeneration, nil)
			run := inactiveCleanupRun{channel: channel, taskKey: channel.taskKey(), task: task, policyRevision: initial.PolicyRevision}
			b.cleanupTasks[run.taskKey] = task

			var waits, guardedWait, clears, denials, retries int
			var readsAfterStop, denialRechecks int
			var stopStarted, stopResolved, localRefused bool
			var finalizationSnapshot *models.Channel
			var replacement *CleanupTask
			pendingStop := tt.change == "post-read stop" || tt.change == "finalization stop"
			completedStop := tt.change == "completed post-read stop"
			stopReading, releaseStop, stopDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var notifyStopReading, releasePendingStop sync.Once
			var pendingStopErr error
			releaseAndJoinPendingStop := func() {
				releasePendingStop.Do(func() { close(releaseStop) })
				<-stopDone
			}
			defer func() {
				if pendingStop && stopStarted {
					releaseAndJoinPendingStop()
				}
			}()
			stopErr := stdErrors.New("stop snapshot unavailable")
			verifyFailedStop := func(err error) {
				if !stdErrors.Is(err, stopErr) || b.cleanupStopInProgress(run.taskKey) || !b.isCleanupTaskCurrent(run.taskKey, task) {
					t.Fatalf("failed stop must release the key without replacing the owner: %v", err)
				}
				stopResolved = true
			}
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				switch {
				case pendingStop:
					notifyStopReading.Do(func() { close(stopReading) })
					<-releaseStop
				case completedStop:
					// The durable policy advances while the stop's snapshot lookup fails.
					live.PolicyRevision++
				default:
					t.Error("unexpected unscoped config read")
				}
				return nil, stopErr
			}
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter(), afterWait: func() {
				waits++
				if waits == tt.changeOnWait {
					switch tt.change {
					case "revision":
						live.PolicyRevision++
					case "generation":
						live.ConfigGeneration++
					case "hold":
						live.PermissionSuspendedAt = &now
					}
				}
			}}
			b.getInactiveCleanupChannelConfigFn = func(readCtx context.Context, guildID, channelID string) (*models.Channel, error) {
				if guildID != channel.GuildID || channelID != channel.ID {
					t.Fatalf("policy read escaped its channel: %s/%s", guildID, channelID)
				}
				if readCtx != ctx {
					if readCtx != b.backgroundContext() || !b.cleanupStopInProgress(run.taskKey) {
						t.Fatalf("unexpected policy read context: %v", readCtx)
					}
					return b.getChannelConfigFn(guildID, channelID)
				}
				if tt.change == "initial cancel" {
					cancel()
					return nil, readCtx.Err()
				}
				if limiter.locked {
					guardedWait = waits
					if waits == tt.changeOnWait {
						switch tt.change {
						case "cancel":
							cancel()
							return nil, readCtx.Err()
						case "lookup error", "lookup error after rearm", "replace on denial read":
							localRefused = true
							if tt.change == "lookup error after rearm" {
								live.LastActivity = &now // Same revision and attempts: the arm check must reject it.
							}
							return nil, terminalChannelLookupError(http.StatusForbidden, 50001, "Missing Access")
						}
					}
				}
				snapshot := live
				if stopResolved {
					readsAfterStop++
					if limiter.locked || retries != 1 {
						t.Errorf("fresh policy read must follow an unlocked worker retry: locked=%t retries=%d", limiter.locked, retries)
					}
				}
				if tt.mixedSingles && localRefused && !limiter.locked {
					denialRechecks++
					if tt.change == "replace on denial read" {
						replacement = newInactiveCleanupTask(channel.ID, initial.Interval, &armedAt, initial.ConfigGeneration, nil)
						b.cleanupTasksMux.Lock()
						b.cleanupTasks[run.taskKey] = replacement
						b.cleanupTasksMux.Unlock()
					}
				}
				if !stopStarted && waits == tt.changeOnWait {
					switch {
					case limiter.locked && completedStop:
						// Finish a real failed stop before returning the copied old row.
						stopStarted = true
						verifyFailedStop(b.stopCleanupTask(channel.GuildID, channel.ID))
					case limiter.locked && tt.change == "post-read stop", !limiter.locked && tt.change == "finalization stop":
						// Keep the real stop pending after copying the old row.
						stopStarted = true
						go func() {
							defer close(stopDone)
							pendingStopErr = b.stopCleanupTask(channel.GuildID, channel.ID)
						}()
						select {
						case <-stopReading:
						case <-time.After(time.Second):
							t.Fatal("stop did not reach its snapshot lookup")
						}
					}
				}
				if tt.wantClear && waits > 0 && !limiter.locked {
					if finalizationSnapshot != nil {
						t.Fatal("unexpected extra config read after final reauthorization")
					}
					finalizationSnapshot = &snapshot
				}
				return &snapshot, nil
			}
			b.clearInactiveActivityIfCurrentFn = func(writeCtx context.Context, expected models.Channel) (bool, error) {
				clears++
				if writeCtx != ctx || ctx.Err() != nil || limiter.locked || finalizationSnapshot == nil ||
					expected != *finalizationSnapshot || expected.UpdatedAt.IsZero() {
					t.Fatalf("clear must use the worker context and fresh finalization row: got %+v, want %+v, locked=%t, ctxErr=%v", expected, finalizationSnapshot, limiter.locked, ctx.Err())
				}
				live.LastActivity = nil
				return true, nil
			}
			b.recordCleanupPermissionDenialFn = func(writeCtx context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
				denials++
				if writeCtx != ctx || ctx.Err() != nil || limiter.locked || guildID != channel.GuildID || channelID != channel.ID ||
					revision != initial.PolicyRevision || attempts != initial.DeniedAttempts || !retryAt.Equal(now.Add(computeTimerRetryDelay(attempts))) {
					t.Errorf("unexpected denial write: %s/%s revision=%d attempts=%d retryAt=%v locked=%t ctxErr=%v", guildID, channelID, revision, attempts, retryAt, limiter.locked, ctx.Err())
				}
				live.DeniedAttempts++
				live.PermissionSuspendedAt = &now
				snapshot := live
				return &snapshot, nil
			}
			b.cleanupWaitFn = func(waitCtx context.Context, delay time.Duration) bool {
				retries++
				if waitCtx != ctx || delay != timerRetryBaseDelay || limiter.locked || retries != 1 {
					t.Errorf("unexpected inactive retry: delay=%v locked=%t retries=%d", delay, limiter.locked, retries)
				}
				if !stopStarted || retries != 1 {
					return false
				}
				if pendingStop {
					if !b.cleanupStopInProgress(run.taskKey) || !b.isCleanupTaskCurrent(run.taskKey, task) {
						t.Fatal("transient stop must leave the owner installed until the retry")
					}
					live.PolicyRevision++
					releaseAndJoinPendingStop()
					verifyFailedStop(pendingStopErr)
				}
				return true
			}

			page := fmt.Sprintf(`[{"id":%q},{"id":%q}]`, firstID, secondID)
			if tt.singleton {
				page = fmt.Sprintf(`[{"id":%q}]`, firstID)
			}
			if tt.mixedSingles {
				b.rememberReadyBotUserID("401")
				page = fmt.Sprintf(`[{"id":%q,"author":{"id":"301"}},{"id":%q,"author":{"id":"401","bot":true}}]`, oldFirstID, oldSecondID)
			}
			var requests []string
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				request := req.Method + " " + req.URL.Path
				requests = append(requests, request)
				if !limiter.locked || guardedWait != waits || req.Context() != ctx {
					t.Errorf("request %s lacked worker context or post-wait validation: checked=%d waits=%d locked=%t", request, guardedWait, waits, limiter.locked)
				}
				status, body := http.StatusNoContent, ""
				headers := make(http.Header)
				if request == getPage {
					status, body = http.StatusOK, page
				} else if tt.mixedSingles && request == oldFirstSingle {
					status, body = http.StatusForbidden, `{"code":50013,"message":"Missing Permissions"}`
				} else if len(requests) == 2 && tt.firstDeleteStatus != 0 {
					status = tt.firstDeleteStatus
					switch status {
					case http.StatusTooManyRequests:
						body = `{}`
						headers.Set("X-RateLimit-Bucket", "inactive-test-bucket")
						headers.Set("Retry-After", "0")
						headers.Set("Via", "1.1 discord")
					case http.StatusBadRequest:
						body = `{"code":50034,"message":"message too old for bulk delete"}`
					case http.StatusForbidden:
						body = `{"code":50001,"message":"Missing Access"}`
					}
				}
				if status == http.StatusNoContent {
					// The final read must see newer row metadata than the deletion's policy check.
					live.UpdatedAt = now.Add(time.Duration(len(requests)) * time.Microsecond)
				}
				return &http.Response{StatusCode: status, Header: headers, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithURL("https://inactive-cleanup.invalid"), disgorest.WithRateLimiter(limiter),
				disgorest.WithHTTPClient(&http.Client{Transport: transport})))})

			b.runInactivePurgeUntilSettled(ctx, run, armedAt, initial.DeniedAttempts)
			if !slices.Equal(requests, tt.wantRequests) || waits != tt.wantWaits || guardedWait != waits || limiter.locked {
				t.Fatalf("requests=%v waits=%d checked=%d locked=%t; want %v, %d waits and checks, unlocked", requests, waits, guardedWait, limiter.locked, tt.wantRequests, tt.wantWaits)
			}
			wantSuspended := tt.change == "hold" || tt.wantDenial
			if clears > 1 || (clears == 1) != tt.wantClear || (live.LastActivity == nil) != tt.wantClear ||
				denials > 1 || (denials == 1) != tt.wantDenial || retries > 1 || (retries == 1) != tt.wantLocalRetry ||
				live.DeniedAttempts != initial.DeniedAttempts+denials || (live.PermissionSuspendedAt != nil) != wantSuspended {
				t.Fatalf("clears=%d activity=%v denials=%d retries=%d attempts=%d hold=%v; want clear=%t denial=%t retry=%t suspended=%t", clears, live.LastActivity, denials, retries, live.DeniedAttempts, live.PermissionSuspendedAt, tt.wantClear, tt.wantDenial, tt.wantLocalRetry, wantSuspended)
			}
			if pendingStop || completedStop {
				if !stopResolved || readsAfterStop != 1 || live.PolicyRevision != initial.PolicyRevision+1 || !timestampsEqual(live.LastActivity, &armedAt) {
					t.Fatalf("stop resolved=%t fresh reads=%d revision=%d activity=%v; want one read of the newer policy without clearing activity", stopResolved, readsAfterStop, live.PolicyRevision, live.LastActivity)
				}
			}
			if tt.mixedSingles && tt.change != "cancel" && (!localRefused || denialRechecks != 1) {
				t.Fatalf("local refused=%t denial eligibility reads=%d; want a refusal and exactly one fresh eligibility read", localRefused, denialRechecks)
			}
			if tt.change == "lookup error after rearm" && !timestampsEqual(live.LastActivity, &now) {
				t.Fatalf("new activity was not preserved: %v", live.LastActivity)
			}
			if tt.change == "replace on denial read" && (replacement == nil || !b.isCleanupTaskCurrent(run.taskKey, replacement)) {
				t.Fatal("replacement owner was not preserved")
			}
		})
	}
}

func TestInactiveCleanupRefusesStalePageDeleteHook(t *testing.T) {
	b := newTestBot()
	channel := cleanupChannelTarget{GuildID: "101", ID: "201", Name: "room"}
	armedAt := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	initial := models.Channel{
		GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive,
		Interval: 300, LastActivity: &armedAt, ConfigGeneration: 5, PolicyRevision: 7,
	}
	live := initial
	task := newInactiveCleanupTask(channel.ID, initial.Interval, &armedAt, initial.ConfigGeneration, nil)
	run := inactiveCleanupRun{channel: channel, taskKey: channel.taskKey(), task: task, policyRevision: initial.PolicyRevision}
	b.cleanupTasks[run.taskKey] = task
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return &live, nil }
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		live.PolicyRevision++
		return []*discordMessage{{ID: snowflakeID(armedAt.Add(-time.Second))}}, nil
	}
	b.deleteChannelMessagesFn = func(string, []string) int {
		t.Fatal("stale policy reached the injected page delete")
		return 0
	}
	b.clearInactiveActivityIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
		t.Fatal("stale policy reached activity clear")
		return false, nil
	}
	if err := b.executeInactiveCleanupTarget(t.Context(), run, armedAt, &initial); err != nil || b.isCleanupTaskCurrent(run.taskKey, task) {
		t.Fatalf("stale round did not settle: %v", err)
	}
}

func TestInactiveCleanupPageWaitCancellationPreservesCompletedDeletes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cutoff := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	channel := cleanupChannelTarget{GuildID: "101", ID: "201", Name: "room"}
	b := newTestBot()
	var fetches, deletes, waits int
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches++
		if fetches != 1 {
			t.Fatal("unexpected second fetch after page wait cancellation")
		}
		page := make([]*discordMessage, MessageFetchBatchSize)
		for i := range page {
			page[i] = &discordMessage{ID: snowflakeID(cutoff.Add(-time.Duration(i+1) * time.Second))}
		}
		return page, nil
	}
	b.deleteChannelMessagesFn = func(_ string, ids []string) int {
		deletes++
		return len(ids)
	}
	b.cleanupWaitFn = func(waitCtx context.Context, delay time.Duration) bool {
		waits++
		if waitCtx != ctx || delay != PageSleep || fetches != 1 || deletes != 1 {
			t.Fatalf("unexpected wait: context=%v delay=%v fetches=%d deletes=%d", waitCtx, delay, fetches, deletes)
		}
		cancel()
		return false
	}
	dispatch := &cleanupMessageDispatch{ctx: ctx, checkPolicy: func() (bool, error) { return true, nil }}
	deleted, err := b.purgeInactiveCleanupMessages(channel, cutoff, dispatch)
	if deleted != MessageFetchBatchSize || waits != 1 || !stdErrors.Is(err, context.Canceled) {
		t.Fatalf("purge deleted %d, waited %d and returned %v; want %d completed deletes and cancellation at the page wait", deleted, waits, err, MessageFetchBatchSize)
	}
}

func TestTimerWorkerRemovesTaskWhenConfigDisappears(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	delayObserved := make(chan struct{})
	lookupCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
		}
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		close(delayObserved)
		return true
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	select {
	case <-delayObserved:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to start")
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		_, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if !exists {
			return
		}
		select {
		case <-deadline:
			t.Fatal("expected stale timer task to be removed when config disappears")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestInactiveStartupValidationDoesNotDeleteReplacementTask(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	errCh := make(chan error, 1)

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}

	lastActivity := time.Now().UTC()
	go func() {
		errCh <- b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &lastActivity, nil, defaultTimerGeneration)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup validation to begin")
	}

	replacementTask := &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.cleanupTasksMux.Lock()
	b.cleanupTasks[taskKey] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected inactive direct start to return after lookup resumed")
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		task := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if task == replacementTask {
			return
		}
		select {
		case <-deadline:
			t.Fatal("expected replacement timer task to remain registered")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestInactiveStartupValidationRetriesTransientConfigLookupErrors(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now().UTC())
	retryObserved := make(chan struct{}, 1)
	validated := make(chan struct{}, 1)
	lookupCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
		}
		if lookupCalls == 2 {
			return nil, fmt.Errorf("temporary db error")
		}
		select {
		case validated <- struct{}{}:
		default:
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != PageSleep {
			t.Fatalf("expected startup retry delay %v, got %v", PageSleep, delay)
		}
		select {
		case retryObserved <- struct{}{}:
		default:
		}
		return true
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &lastActivity, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	select {
	case <-retryObserved:
	case <-time.After(time.Second):
		t.Fatal("expected startup validation retry to use cleanup wait seam")
	}

	select {
	case <-validated:
	case <-time.After(time.Second):
		t.Fatal("expected startup validation to retry config lookup")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected inactive task to remain registered after transient startup error")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestInactiveStartupValidationUsesCurrentDeadlineAfterRetry(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Date(2026, time.March, 21, 10, 0, 0, 0, time.UTC))
	currentNow := lastActivity
	computedDelay := make(chan time.Duration, 1)
	lookupCalls := 0
	waitCalls := 0
	b.cleanupNowFn = func() time.Time {
		return currentNow
	}

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		switch lookupCalls {
		case 1:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 1, LastActivity: &lastActivity}, nil
		case 2:
			return nil, fmt.Errorf("temporary db error")
		case 3:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 1, LastActivity: &lastActivity}, nil
		default:
			return nil, fmt.Errorf("unexpected extra config lookup %d", lookupCalls)
		}
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, fmt.Errorf("unexpected cleanup fetch during startup validation retry test")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls == 1 {
			if delay != PageSleep {
				t.Fatalf("expected startup retry delay %v, got %v", PageSleep, delay)
			}
			currentNow = currentNow.Add(1100 * time.Millisecond)
			return true
		}
		if delay != PageSleep {
			t.Fatalf("expected startup retry delay %v, got %v", PageSleep, delay)
		}
		<-ctx.Done()
		return false
	}
	b.afterInactiveStartupDelayComputedFn = func(taskKey string, task *CleanupTask, delay time.Duration) {
		select {
		case computedDelay <- delay:
		default:
		}
		if task.cancel != nil {
			task.cancel()
		}
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 1, &lastActivity, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	select {
	case delay := <-computedDelay:
		if delay != 0 {
			t.Fatalf("expected retry success to recompute cleanup delay to 0, got %v", delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected retry success to compute a new cleanup delay")
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		_, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if !exists {
			return
		}
		select {
		case <-deadline:
			t.Fatal("expected cancelled inactive startup validation runtime to exit before test completion")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestInactiveStartupValidationDiscardsTerminalInvalidStates(t *testing.T) {
	tests := []struct {
		name   string
		config *models.Channel
	}{
		{name: "missing config", config: nil},
		{name: "disabled config", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: false, Option: CleanupModeInactive, Interval: 300}},
		{name: "wrong mode", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
			taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
			lastActivity := time.Now().UTC().Add(-5 * time.Minute)

			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				return test.config, nil
			}

			if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &lastActivity, nil, defaultTimerGeneration); err != nil {
				t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
			}

			deadline := time.After(time.Second)
			for {
				b.cleanupTasksMux.RLock()
				_, exists := b.cleanupTasks[taskKey]
				b.cleanupTasksMux.RUnlock()
				if !exists {
					return
				}
				select {
				case <-deadline:
					t.Fatal("expected invalid startup state to discard inactive task")
				case <-time.After(10 * time.Millisecond):
				}
			}
		})
	}
}

func TestTimerWorkerRetriesWithBackoff(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	delays := make(chan time.Duration, 3)
	readyToCancel := make(chan struct{})
	stopped := make(chan struct{})
	waitCalls := 0
	fixedNow := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)

	b.timerNowFn = func() time.Time { return fixedNow }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		delays <- delay
		if waitCalls == 3 {
			close(readyToCancel)
			<-ctx.Done()
			close(stopped)
			return false
		}
		return true
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, fmt.Errorf("transient fetch failure")
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	select {
	case <-readyToCancel:
	case <-time.After(time.Second):
		t.Fatal("expected retry loop to reach backoff wait state")
	}

	gotDelays := []time.Duration{<-delays, <-delays, <-delays}
	expected := []time.Duration{0, timerRetryBaseDelay, 2 * timerRetryBaseDelay}
	for i, want := range expected {
		if gotDelays[i] != want {
			t.Fatalf("expected delay %v at index %d, got %v", want, i, gotDelays[i])
		}
	}

	if _, exists := b.cleanupTasks[fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)]; !exists {
		t.Fatal("expected timer task to stay registered after recoverable sweep errors")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to stop after cancelling retry loop")
	}
}

func TestTimerWorkerUsesSweepCadenceAfterPartialDelete(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	delays := make(chan time.Duration, 3)
	readyToCancel := make(chan struct{})
	stopped := make(chan struct{})
	waitCalls := 0
	fixedNow := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	expectedSweepEvery := computeTimerSweepInterval(10 * time.Minute)

	b.timerNowFn = func() time.Time { return fixedNow }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		delays <- delay
		if waitCalls == 3 {
			close(readyToCancel)
			<-ctx.Done()
			close(stopped)
			return false
		}
		return true
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return []*discordMessage{{ID: snowflakeID(fixedNow.Add(-11 * time.Minute))}}, nil
	}
	b.deleteChannelMessagesFn = func(channelID string, messageIDs []string) int {
		return 0
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	select {
	case <-readyToCancel:
	case <-time.After(time.Second):
		t.Fatal("expected partial-delete timer loop to reach repeated sweep cadence")
	}

	gotDelays := []time.Duration{<-delays, <-delays, <-delays}
	expected := []time.Duration{0, expectedSweepEvery, expectedSweepEvery}
	for i, want := range expected {
		if gotDelays[i] != want {
			t.Fatalf("expected delay %v at index %d, got %v", want, i, gotDelays[i])
		}
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)]
	b.cleanupTasksMux.RUnlock()
	if !exists {
		t.Fatal("expected timer task to stay registered after partial delete")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to stop after cancelling partial-delete loop")
	}
}

func TestComputeTimerRetryDelay(t *testing.T) {
	tests := []struct {
		name     string
		failures int
		want     time.Duration
	}{
		{name: "base delay for zero failures", failures: 0, want: timerRetryBaseDelay},
		{name: "first retry doubles once", failures: 1, want: 2 * timerRetryBaseDelay},
		{name: "caps at max retry delay", failures: 4, want: maxTimerRetryDelay},
		{name: "stays capped after max", failures: 10, want: maxTimerRetryDelay},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := computeTimerRetryDelay(test.failures); got != test.want {
				t.Fatalf("expected delay %v for failures=%d, got %v", test.want, test.failures, got)
			}
		})
	}
}

func TestTimerWorkerResetsRetryDelayAfterSuccessfulSweep(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	delays := make(chan time.Duration, 4)
	readyToCancel := make(chan struct{})
	stopped := make(chan struct{})
	waitCalls := 0
	fetchCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		delays <- delay
		if waitCalls == 4 {
			close(readyToCancel)
			<-ctx.Done()
			close(stopped)
			return false
		}
		return true
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		switch fetchCalls {
		case 1, 3:
			return nil, fmt.Errorf("transient fetch failure %d", fetchCalls)
		default:
			return nil, nil
		}
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	select {
	case <-readyToCancel:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to reach reset-after-success retry state")
	}

	gotDelays := []time.Duration{<-delays, <-delays, <-delays, <-delays}
	expected := []time.Duration{0, timerRetryBaseDelay, time.Minute, timerRetryBaseDelay}
	for i, want := range expected {
		if gotDelays[i] != want {
			t.Fatalf("expected delay %v at index %d, got %v", want, i, gotDelays[i])
		}
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to stop after cancellation")
	}
}

func TestTimerWorkerRetiresPersistedConfigOnTerminalUnknownChannel(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	removed := 0

	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removed++
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			return false, fmt.Errorf("expected timer retirement not to match last activity, got %v", expectedLastActivity)
		}
		return true, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != 0 {
			t.Fatalf("expected immediate first sweep, got delay %v", delay)
		}
		return true
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(404, 10003, "Unknown Channel")
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		_, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if !exists {
			break
		}
		select {
		case <-deadline:
			t.Fatal("expected terminal timer error to remove task")
		case <-time.After(10 * time.Millisecond):
		}
	}

	if removed != 1 {
		t.Fatalf("expected 1 persisted config removal, got %d", removed)
	}
}

func TestRetirePersistedTimerCleanupConfigSkipsChangedConfig(t *testing.T) {
	tests := []struct {
		name   string
		config *models.Channel
	}{
		{
			name:   "missing config",
			config: nil,
		},
		{
			name:   "disabled config",
			config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: false, Option: CleanupModeTimer, Interval: 600},
		},
		{
			name:   "mode changed",
			config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300},
		},
		{
			name:   "interval changed",
			config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 300},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			calls := 0
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				calls++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeTimer || expectedInterval != 600 {
					return false, fmt.Errorf("unexpected timer retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if expectedLastActivity != nil {
					return false, fmt.Errorf("expected timer retirement not to match last activity, got %v", expectedLastActivity)
				}
				if test.config != nil && test.config.Enabled && test.config.Option == CleanupModeTimer && test.config.Interval == 600 {
					return true, nil
				}
				return false, nil
			}

			retired, err := b.retirePersistedTimerCleanupConfig("guild-1", "channel-1", 600)
			if err != nil {
				t.Fatalf("retirePersistedTimerCleanupConfig returned error: %v", err)
			}
			if retired {
				t.Fatal("expected changed timer config not to be retired")
			}
			if calls != 1 {
				t.Fatalf("expected one conditional retirement call, got %d", calls)
			}
		})
	}
}

func TestRetirePersistedTimerCleanupConfigDoesNotDeleteSameIntervalReappliedConfig(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	staleGeneration := int64(1)
	reappliedGeneration := int64(2)
	removeCalls := 0
	retiredReappliedConfig := false
	staleTask := &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.cleanupTasks[taskKey] = staleTask

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: reappliedGeneration,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(404, 10003, "Unknown Channel")
	}

	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected timer retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			return false, fmt.Errorf("expected timer retirement not to match last activity, got %v", expectedLastActivity)
		}
		if reappliedGeneration <= staleGeneration {
			return false, fmt.Errorf("expected newer generation for same-interval reapply, got stale=%d reapplied=%d", staleGeneration, reappliedGeneration)
		}
		retiredReappliedConfig = true

		return true, nil
	}

	keepRunning, err := b.runTimerCleanupSweepTarget(context.Background(), newCleanupChannelTarget(channel), taskKey, staleTask, 10*time.Minute)
	if err != nil {
		t.Fatalf("runTimerCleanupSweep returned error: %v", err)
	}
	if keepRunning {
		t.Fatal("expected terminal stale timer sweep to stop after retirement attempt")
	}
	if retiredReappliedConfig {
		t.Fatalf("expected stale timer retirement for generation %d not to delete re-applied generation %d with same interval", staleGeneration, reappliedGeneration)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one conditional retirement attempt, got %d", removeCalls)
	}
}

func TestTimerWorkerKeepsRetryingMissingAccessFetchErrors(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	delays := make(chan time.Duration, 2)
	readyToCancel := make(chan struct{})
	stopped := make(chan struct{})
	waitCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		t.Fatal("expected retryable missing access error not to retire persisted config")
		return false, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		delays <- delay
		if waitCalls == 2 {
			close(readyToCancel)
			<-ctx.Done()
			close(stopped)
			return false
		}
		return true
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(403, 50001, "Missing Access")
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	select {
	case <-readyToCancel:
	case <-time.After(time.Second):
		t.Fatal("expected missing access fetch error to enter retry wait")
	}

	gotDelays := []time.Duration{<-delays, <-delays}
	expected := []time.Duration{0, timerRetryBaseDelay}
	for i, want := range expected {
		if gotDelays[i] != want {
			t.Fatalf("expected delay %v at index %d, got %v", want, i, gotDelays[i])
		}
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists {
		t.Fatal("expected retryable missing access error to keep timer task registered")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to stop after cancellation")
	}
}

func TestExecuteInactiveCleanupRetiresPersistedConfigOnTerminalUnknownChannel(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	removed := 0

	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removed++
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected armed last activity %v, got %v", armedAt, expectedLastActivity)
		}
		return true, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &armedAt}, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("expected terminal unknown channel not to enter retry wait")
		return false
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, fmt.Errorf("inactive fetch failed: %w", terminalChannelLookupError(404, 10003, "Unknown Channel"))
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		_, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if !exists {
			break
		}
		select {
		case <-deadline:
			t.Fatal("expected terminal inactive error to remove task")
		case <-time.After(10 * time.Millisecond):
		}
	}

	if removed != 1 {
		t.Fatalf("expected 1 persisted config removal, got %d", removed)
	}
}

func TestExecuteInactiveCleanupWaitsForPersistedMissingAccessRetryUntilCanceled(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	now := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)
	b.cleanupNowFn = func() time.Time { return now }
	armedAt := now.Add(-10 * time.Minute)
	delays := make(chan time.Duration, 1)
	readyToCancel := make(chan struct{})
	stopped := make(chan struct{})
	waitCalls := 0

	policy := &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &armedAt}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		snapshot := *policy
		return &snapshot, nil
	}
	b.recordCleanupPermissionDenialFn = func(_ context.Context, _, _ string, _ int64, _ int, retryAt time.Time) (*models.Channel, error) {
		policy.DeniedAttempts++
		policy.DeniedRetryAt = &retryAt
		snapshot := *policy
		return &snapshot, nil
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		t.Fatal("expected retryable missing access error not to retire persisted config")
		return false, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		delays <- delay
		if waitCalls == 1 {
			close(readyToCancel)
			<-ctx.Done()
			close(stopped)
			return false
		}
		return true
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, fmt.Errorf("inactive fetch failed: %w", terminalChannelLookupError(403, 50001, "Missing Access"))
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	select {
	case <-readyToCancel:
	case <-time.After(time.Second):
		t.Fatal("expected missing access inactive error to enter retry wait")
	}

	if delay, want := <-delays, computeTimerRetryDelay(0); delay != want {
		t.Fatalf("expected retry delay %v, got %v", want, delay)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists {
		t.Fatal("expected retryable missing access error to keep inactive task registered")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected inactive worker to stop after cancellation")
	}
}

func TestExecuteInactiveCleanupDiscardsTaskOnTerminalUnknownChannelWithoutRemovingChangedConfig(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	removeCalls := 0

	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected armed last activity %v, got %v", armedAt, expectedLastActivity)
		}
		return false, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &armedAt}, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("expected terminal unknown channel not to enter retry wait when config changed")
		return false
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		return nil, fmt.Errorf("inactive fetch failed: %w", terminalChannelLookupError(404, 10003, "Unknown Channel"))
	}

	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		_, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if !exists {
			if removeCalls != 1 {
				t.Fatalf("expected one conditional retirement attempt, got %d", removeCalls)
			}
			return
		}
		select {
		case <-deadline:
			t.Fatal("expected terminal inactive error to discard task even when config changed")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestTimerWorkerDoesNotOverlapSweeps(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	fetchStarted := make(chan struct{})
	releaseFetch := make(chan struct{})
	secondWait := make(chan struct{})
	stopped := make(chan struct{})
	waitCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls == 1 {
			return true
		}
		close(secondWait)
		<-ctx.Done()
		close(stopped)
		return false
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		close(fetchStarted)
		<-releaseFetch
		return nil, nil
	}

	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	select {
	case <-fetchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected timer sweep to begin")
	}

	select {
	case <-secondWait:
		t.Fatal("expected next sweep scheduling to wait for the current sweep to finish")
	default:
	}

	close(releaseFetch)

	select {
	case <-secondWait:
	case <-time.After(time.Second):
		t.Fatal("expected worker to schedule the next run after finishing the sweep")
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected timer worker to stop after cancellation")
	}
}

func TestStartTimerCleanupTaskSkipsRegistrationWhenLifecycleCancelled(t *testing.T) {
	b := newTestBot()
	b.lifecycleCancel()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}

	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	if err := b.startTimerCleanupTaskWithGenerationHintTarget(newCleanupChannelTarget(channel), 600, 0, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startTimerCleanupTask returned error: %v", err)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected canceled lifecycle not to leave a timer runtime registered")
	}
}

func TestStartInactiveCleanupRuntimeSkipsRegistrationWhenLifecycleCancelled(t *testing.T) {
	b := newTestBot()
	b.lifecycleCancel()

	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	lastActivity := normalizeTimestamp(time.Now().UTC())
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	if err := b.startInactiveCleanupRuntimeWithGenerationHintTarget(newCleanupChannelTarget(channel), 300, &lastActivity, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntime returned error: %v", err)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected canceled lifecycle not to leave an inactive runtime registered")
	}
}

func TestApplyAutoCleanupConfigDoesNotRegisterRuntimeAfterStop(t *testing.T) {
	tests := []struct {
		name     string
		mode     string
		interval int
	}{
		{name: "inactive", mode: CleanupModeInactive, interval: 300},
		{name: "timer", mode: CleanupModeTimer, interval: 600},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
				return nil
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				switch test.mode {
				case CleanupModeInactive:
					now := normalizeTimestamp(time.Now().UTC())
					return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: test.interval, LastActivity: &now}, nil
				case CleanupModeTimer:
					return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: test.interval}, nil
				default:
					return nil, fmt.Errorf("unexpected cleanup mode %s", test.mode)
				}
			}
			b.Stop()

			channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "room"}
			if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), test.mode, test.interval); err != nil {
				t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected stopped bot not to register a cleanup runtime from command path")
			}
		})
	}
}

func TestApplyAutoCleanupConfigReusesNormalizedInactiveTimestamp(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "room"}

	var persistedAt time.Time
	var armedAt *time.Time
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeInactive {
			t.Fatalf("expected inactive config option, got %s", config.Option)
		}
		persistedAt = now
		return nil
	}
	b.startInactiveCleanupRuntimeFn = func(startedChannel *discordChannel, interval int, lastActivity *time.Time) error {
		if startedChannel != channel {
			t.Fatal("expected inactive runtime to use original channel")
		}
		if interval != 300 {
			t.Fatalf("expected inactive runtime interval 300, got %d", interval)
		}
		armedAt = lastActivity
		return nil
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if armedAt == nil {
		t.Fatal("expected inactive runtime to receive a last-activity timestamp")
	}
	if !persistedAt.Equal(*armedAt) {
		t.Fatalf("expected persistence/runtime timestamps to match, got %v and %v", persistedAt, *armedAt)
	}
	if !persistedAt.Equal(normalizeTimestamp(persistedAt)) {
		t.Fatalf("expected persisted timestamp to be microsecond-normalized, got %v", persistedAt)
	}
}

func TestUpdateLastActivityDoesNotRegisterRuntimeAfterStop(t *testing.T) {
	b := newTestBot()
	b.Stop()

	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected stopped bot not to register a cleanup runtime from message path")
	}
}

func TestNormalizeCleanupMode(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{name: "periodic maps to inactive", input: "periodic", expected: CleanupModeInactive},
		{name: "inactive stays inactive", input: "inactive", expected: CleanupModeInactive},
		{name: "timer stays timer", input: "timer", expected: CleanupModeTimer},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			actual, err := NormalizeCleanupMode(test.input)
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
			if actual != test.expected {
				t.Fatalf("expected %q, got %q", test.expected, actual)
			}
		})
	}
}

func TestNormalizeCleanupModeTrimsAndLowercases(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{name: "inactive with whitespace", input: "  InAcTiVe ", expected: CleanupModeInactive},
		{name: "timer with whitespace", input: "\tTiMeR\n", expected: CleanupModeTimer},
		{name: "periodic with whitespace", input: "  PeRiOdIc ", expected: CleanupModeInactive},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			actual, err := NormalizeCleanupMode(test.input)
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
			if actual != test.expected {
				t.Fatalf("expected %q, got %q", test.expected, actual)
			}
		})
	}
}

func TestNormalizeCleanupModeRejectsUnknown(t *testing.T) {
	if _, err := NormalizeCleanupMode("unknown"); err == nil {
		t.Fatal("expected error for unknown cleanup mode")
	} else if err.Error() != `unknown cleanup mode: "unknown"` {
		t.Fatalf("expected quoted unknown cleanup mode error, got %q", err.Error())
	}
}

func TestNormalizeCleanupModeQuotesWhitespaceNormalizedUnknown(t *testing.T) {
	_, err := NormalizeCleanupMode("  Mystery Mode\t")
	if err == nil {
		t.Fatal("expected error for unknown cleanup mode")
	}

	if err.Error() != `unknown cleanup mode: "mystery mode"` {
		t.Fatalf("expected quoted normalized cleanup mode error, got %q", err.Error())
	}
}

func TestNormalizeCleanupModeRejectsEmpty(t *testing.T) {
	inputs := []string{"", " ", "\n\t"}
	for _, input := range inputs {
		if _, err := NormalizeCleanupMode(input); err == nil {
			t.Fatalf("expected error for empty cleanup mode input %q", input)
		}
	}
}

func TestMaybeRestoreCleanupRuntimeAfterStopFailureCoalescesPendingInactiveRestore(t *testing.T) {
	t.Run("coalesces duplicate inactive restore attempts", func(t *testing.T) {
		b := newTestBot()
		guildID := "guild-1"
		channelID := "channel-1"
		taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
		armedAt := normalizeTimestamp(time.Now().UTC())
		snapshot := &cleanupStopConfigSnapshot{
			mode:         CleanupModeInactive,
			interval:     300,
			lastActivity: &armedAt,
		}

		// Mock config to match
		b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
			return &models.Channel{
				GuildID:      guildID,
				ChannelID:    channelID,
				Enabled:      true,
				Option:       CleanupModeInactive,
				Interval:     300,
				LastActivity: &armedAt,
			}, nil
		}

		var launchCalls int32
		launchStarted := make(chan struct{}, 1)
		releaseLaunch := make(chan struct{})
		b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, lastActivity *time.Time) {
			atomic.AddInt32(&launchCalls, 1)
			select {
			case launchStarted <- struct{}{}:
			default:
			}
			<-releaseLaunch
		}

		removedTask := &CleanupTask{
			ChannelID: channelID,
			Interval:  300,
			Mode:      CleanupModeInactive,
		}

		firstDone := make(chan struct{})
		go func() {
			defer close(firstDone)
			b.maybeRestoreCleanupRuntimeAfterStopFailure(guildID, channelID, taskKey, removedTask, snapshot)
		}()

		select {
		case <-launchStarted:
		case <-time.After(time.Second):
			t.Fatal("expected first stop-failure restore launch to enter launcher callback")
		}

		secondDone := make(chan struct{})
		go func() {
			defer close(secondDone)
			b.maybeRestoreCleanupRuntimeAfterStopFailure(guildID, channelID, taskKey, removedTask, snapshot)
		}()

		select {
		case <-secondDone:
		case <-time.After(time.Second):
			t.Fatal("expected second stop-failure helper call to return while first launcher callback is still blocked")
		}

		if atomic.LoadInt32(&launchCalls) != 1 {
			t.Fatalf("expected 1 launch call, got %d", atomic.LoadInt32(&launchCalls))
		}

		close(releaseLaunch)
		select {
		case <-firstDone:
		case <-time.After(time.Second):
			t.Fatal("expected first stop-failure helper call to finish after launcher callback is released")
		}
	})

	t.Run("non-matching", func(t *testing.T) {
		b := newTestBot()
		guildID := "guild-1"
		channelID := "channel-1"
		taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
		armedAt := normalizeTimestamp(time.Now().UTC())
		snapshot := &cleanupStopConfigSnapshot{
			mode:         CleanupModeInactive,
			interval:     300,
			lastActivity: &armedAt,
		}

		// Mock config to mismatch (different interval)
		b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
			return &models.Channel{
				GuildID:      guildID,
				ChannelID:    channelID,
				Enabled:      true,
				Option:       CleanupModeInactive,
				Interval:     600, // different
				LastActivity: &armedAt,
			}, nil
		}

		launchCalls := 0
		b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, lastActivity *time.Time) {
			launchCalls++
		}

		// Create a dummy removedTask
		removedTask := &CleanupTask{
			ChannelID: channelID,
			Interval:  300,
			Mode:      CleanupModeInactive,
		}

		b.maybeRestoreCleanupRuntimeAfterStopFailure(guildID, channelID, taskKey, removedTask, snapshot)

		// Assert no launch
		if launchCalls != 0 {
			t.Fatalf("expected 0 launch calls, got %d", launchCalls)
		}
	})

	t.Run("skips when current task exists", func(t *testing.T) {
		b := newTestBot()
		guildID := "guild-1"
		channelID := "channel-1"
		taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
		armedAt := normalizeTimestamp(time.Now().UTC())
		snapshot := &cleanupStopConfigSnapshot{
			mode:         CleanupModeInactive,
			interval:     300,
			lastActivity: &armedAt,
		}

		// Mock config to match
		b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
			return &models.Channel{
				GuildID:      guildID,
				ChannelID:    channelID,
				Enabled:      true,
				Option:       CleanupModeInactive,
				Interval:     300,
				LastActivity: &armedAt,
			}, nil
		}

		// Add existing task
		b.cleanupTasks[taskKey] = &CleanupTask{
			ChannelID: channelID,
			Interval:  300,
			Mode:      CleanupModeInactive,
		}

		launchCalls := 0
		b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, lastActivity *time.Time) {
			launchCalls++
		}

		// Create a dummy removedTask
		removedTask := &CleanupTask{
			ChannelID: channelID,
			Interval:  300,
			Mode:      CleanupModeInactive,
		}

		b.maybeRestoreCleanupRuntimeAfterStopFailure(guildID, channelID, taskKey, removedTask, snapshot)

		// Assert no launch
		if launchCalls != 0 {
			t.Fatalf("expected 0 launch calls, got %d", launchCalls)
		}
	})
}

func TestMaybeRestoreCleanupRuntimeAfterStopFailureInactiveGenerationRestoresMatchingSnapshot(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 13, 10, 0, 0, 0, time.UTC))
	const generation int64 = 7
	snapshot := &cleanupStopConfigSnapshot{
		mode:             CleanupModeInactive,
		interval:         300,
		lastActivity:     &armedAt,
		configGeneration: generation,
	}

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &armedAt,
			ConfigGeneration: generation,
		}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.cleanupNowFn = func() time.Time { return armedAt }

	restoredStarted := make(chan *CleanupTask, 1)
	b.afterInactiveStartupDelayComputedFn = func(taskKey string, task *CleanupTask, delay time.Duration) {
		select {
		case restoredStarted <- task:
		default:
		}
	}

	removedTask := newInactiveCleanupTask(channel.ID, 300, &armedAt, generation, nil)
	b.maybeRestoreCleanupRuntimeAfterStopFailure(channel.GuildID, channel.ID, taskKey, removedTask, snapshot)

	var restoredTask *CleanupTask
	select {
	case restoredTask = <-restoredStarted:
	case <-time.After(time.Second):
		t.Fatal("expected matching inactive stop snapshot generation to restore runtime")
	}

	b.cleanupTasksMux.RLock()
	currentTask := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if currentTask != restoredTask {
		t.Fatalf("expected restored runtime %p to own slot, got %p", restoredTask, currentTask)
	}
	if got := inactiveCleanupTaskGeneration(restoredTask); got != generation {
		t.Fatalf("expected restored inactive runtime generation %d, got %d", generation, got)
	}
	if !timestampsEqual(restoredTask.armedAt, &armedAt) {
		t.Fatalf("expected restored inactive runtime armedAt %v, got %v", armedAt, restoredTask.armedAt)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestMaybeRestoreCleanupRuntimeAfterStopFailureInactiveGenerationSkipsStaleSnapshot(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 13, 10, 0, 0, 0, time.UTC))
	const snapshotGeneration int64 = 7
	const advancedGeneration int64 = 8
	snapshot := &cleanupStopConfigSnapshot{
		mode:             CleanupModeInactive,
		interval:         300,
		lastActivity:     &armedAt,
		configGeneration: snapshotGeneration,
	}

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &armedAt,
			ConfigGeneration: advancedGeneration,
		}, nil
	}

	launchCalls := 0
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, lastActivity *time.Time) {
		launchCalls++
	}

	removedTask := newInactiveCleanupTask(channel.ID, 300, &armedAt, snapshotGeneration, nil)
	b.maybeRestoreCleanupRuntimeAfterStopFailure(channel.GuildID, channel.ID, taskKey, removedTask, snapshot)

	if launchCalls != 0 {
		t.Fatalf("expected stale inactive stop snapshot generation not to relaunch runtime, got %d launches", launchCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected stale inactive stop snapshot not to restore a runtime")
	}
}

func TestMaybeRestoreCleanupRuntimeAfterStopFailureTimerGenerationDoesNotRestoreDiscordSweep(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const generation int64 = 7
	snapshot := &cleanupStopConfigSnapshot{
		mode:             CleanupModeTimer,
		interval:         600,
		configGeneration: generation,
	}

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: generation,
		}, nil
	}

	launchCalls := 0
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launchCalls++
	}

	b.maybeRestoreCleanupRuntimeAfterStopFailure(channel.GuildID, channel.ID, taskKey, nil, snapshot)

	if launchCalls != 0 {
		t.Fatalf("expected timer stop snapshot not to relaunch discord restore, got %d launches", launchCalls)
	}

	b.cleanupTasksMux.RLock()
	currentTask := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if currentTask != nil {
		t.Fatalf("expected timer stop snapshot not to restore runtime, got %+v", currentTask)
	}
}

func TestMaybeRestoreCleanupRuntimeAfterStopFailureTimerGenerationSkipsStaleSnapshot(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const snapshotGeneration int64 = 7
	const advancedGeneration int64 = 8
	snapshot := &cleanupStopConfigSnapshot{
		mode:             CleanupModeTimer,
		interval:         600,
		configGeneration: snapshotGeneration,
	}

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: advancedGeneration,
		}, nil
	}

	launchCalls := 0
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launchCalls++
	}

	b.maybeRestoreCleanupRuntimeAfterStopFailure(channel.GuildID, channel.ID, taskKey, nil, snapshot)

	if launchCalls != 0 {
		t.Fatalf("expected stale timer stop snapshot generation not to relaunch runtime, got %d launches", launchCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected stale timer stop snapshot not to restore a runtime")
	}
}

func TestStopCleanupTaskTimerStopFailureDoesNotRestoreDiscordSweep(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const generation int64 = 7
	deleteErr := stdErrors.New("conditional delete failed")

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: generation,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			return false, fmt.Errorf("expected nil timer last activity, got %v", expectedLastActivity)
		}
		return false, deleteErr
	}

	launchCalls := 0
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launchCalls++
	}

	err := b.stopCleanupTask(channel.GuildID, channel.ID)
	if !stdErrors.Is(err, deleteErr) {
		t.Fatalf("expected stopCleanupTask to return delete error %v, got %v", deleteErr, err)
	}
	if launchCalls != 0 {
		t.Fatalf("expected timer stop failure not to relaunch discord restore, got %d launches", launchCalls)
	}

	b.cleanupTasksMux.RLock()
	currentTask := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if currentTask != nil {
		t.Fatalf("expected timer stop failure not to restore runtime, got %+v", currentTask)
	}
}

func TestStopCleanupTaskTimerAtomicTeardownFailureKeepsRuntimeRegistered(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const generation int64 = 7
	teardownErr := stdErrors.New("atomic teardown failed")
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   600,
		Mode:       CleanupModeTimer,
		generation: generation,
		cancel: func() {
			cancelled++
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: generation,
		}, nil
	}
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected atomic teardown args: %s/%s", guildID, channelID)
		}
		if expectedInterval != 600 || expectedConfigGeneration != generation {
			return false, fmt.Errorf("unexpected atomic teardown snapshot: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return false, teardownErr
	}

	err := b.stopCleanupTask(channel.GuildID, channel.ID)
	if !stdErrors.Is(err, teardownErr) {
		t.Fatalf("expected stopCleanupTask to return atomic teardown error %v, got %v", teardownErr, err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer runtime not to be cancelled on atomic teardown failure, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected original timer runtime to remain registered after atomic teardown failure, got exists=%v task=%p", exists, currentTask)
	}
}

func TestStopCleanupTaskTimerAtomicTeardownGuardMissKeepsRuntimeRegistered(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const generation int64 = 7
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   600,
		Mode:       CleanupModeTimer,
		generation: generation,
		cancel: func() {
			cancelled++
		},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: generation,
		}, nil
	}
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected atomic teardown args: %s/%s", guildID, channelID)
		}
		if expectedInterval != 600 || expectedConfigGeneration != generation {
			return false, fmt.Errorf("unexpected atomic teardown snapshot: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return false, nil
	}

	err := b.stopCleanupTask(channel.GuildID, channel.ID)
	if !stdErrors.Is(err, errCleanupConfigSurvivedStop) {
		t.Fatalf("expected stopCleanupTask to report the surviving config on atomic teardown guarded miss, got %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer runtime not to be cancelled on atomic teardown guarded miss, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected original timer runtime to remain registered after atomic teardown guarded miss, got exists=%v task=%p", exists, currentTask)
	}
}

func TestStopCleanupTaskTimerSnapshotLookupFailureDoesNotRestoreDiscordSweep(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const generation int64 = 9
	lookupErr := stdErrors.New("temporary db error")
	lookupCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return nil, lookupErr
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: generation,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		t.Fatal("snapshot lookup failure should not reach guarded delete")
		return false, nil
	}

	launchCalls := 0
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launchCalls++
	}

	err := b.stopCleanupTask(channel.GuildID, channel.ID)
	if !stdErrors.Is(err, lookupErr) {
		t.Fatalf("expected stopCleanupTask to return lookup error %v, got %v", lookupErr, err)
	}
	if launchCalls != 0 {
		t.Fatalf("expected timer snapshot lookup failure not to relaunch discord restore, got %d launches", launchCalls)
	}

	b.cleanupTasksMux.RLock()
	currentTask := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if currentTask != nil {
		t.Fatalf("expected timer snapshot lookup failure not to restore runtime, got %+v", currentTask)
	}
}

func TestStopCleanupTaskInactiveStopFailureGenerationSkipsRestoreWhenConfigAdvances(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	armedAt := normalizeTimestamp(time.Date(2026, time.March, 13, 10, 0, 0, 0, time.UTC))
	const snapshotGeneration int64 = 7
	const advancedGeneration int64 = 8
	deleteErr := stdErrors.New("conditional delete failed")
	lookupCalls := 0
	discordDeleteUsed := make(chan struct{}, 1)
	cancelled := 0

	existingTask := newInactiveCleanupTask(channel.ID, 300, &armedAt, snapshotGeneration, func() {
		cancelled++
	})
	b.cleanupTasks[taskKey] = existingTask
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		generation := snapshotGeneration
		if lookupCalls >= 3 {
			generation = advancedGeneration
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &armedAt,
			ConfigGeneration: generation,
		}, nil
	}
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		select {
		case discordDeleteUsed <- struct{}{}:
		default:
		}
		return fmt.Errorf("unexpected discord remove path")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &armedAt) {
			return false, fmt.Errorf("expected guarded delete armedAt %v, got %v", armedAt, expectedLastActivity)
		}
		return false, deleteErr
	}

	launchCalls := 0
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, lastActivity *time.Time) {
		launchCalls++
	}

	err := b.stopCleanupTask(channel.GuildID, channel.ID)
	if !stdErrors.Is(err, deleteErr) {
		t.Fatalf("expected stopCleanupTask to return delete error %v, got %v", deleteErr, err)
	}
	select {
	case <-discordDeleteUsed:
		t.Fatal("expected stopCleanupTask to stay on guarded inactive delete path")
	default:
	}
	if launchCalls != 0 {
		t.Fatalf("expected advanced inactive generation to block stop-failure restore, got %d launches", launchCalls)
	}
	if cancelled != 0 {
		t.Fatalf("expected original inactive runtime to remain active on stop failure, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if !exists || currentTask != existingTask {
		t.Fatalf("expected original runtime to remain registered after stop failure despite generation advance, got exists=%v task=%p", exists, currentTask)
	}
}

func snowflakeID(ts time.Time) string {
	unixMillis := ts.UTC().UnixMilli()
	return fmt.Sprintf("%d", (unixMillis-discordEpochMillis)<<22)
}
