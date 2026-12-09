package bot

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestLoadPersistentDataRestoresInactiveRuntimeWithoutPersistenceWrite(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      channel.GuildID,
			ChannelID:    channel.ID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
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
	b.replaceChannelConfigFn = func(*models.ChannelConfig, time.Time) error {
		t.Fatal("startup restore should not request cleanup policy replacement")
		return nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
		t.Fatalf("inactive startup should not schedule timer recovery for %s/%s", guildID, channelID)
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected inactive startup restore to register a runtime")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected inactive task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected inactive task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &lastActivity) {
		t.Fatalf("expected armed timestamp %v, got %v", lastActivity, task.armedAt)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestLoadPersistentDataDefersSuspendedInactiveRuntimeToMissedActivityRestore(t *testing.T) {
	b := newTestBot()
	deferredRestores := 0
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, lastActivity *time.Time) {
		deferredRestores++
		if guildID != "guild-1" || channelID != "channel-1" || interval != 300 || lastActivity != nil {
			t.Fatalf("unexpected deferred restore %s/%s interval=%d lastActivity=%v", guildID, channelID, interval, lastActivity)
		}
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("suspended inactive startup should not re-read config")
		return nil, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive startup should not look up the channel")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive startup should not fall back to API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("suspended inactive startup should not schedule restore retries")
		return false
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
		t.Fatalf("suspended inactive startup should not schedule timer recovery for %s/%s", guildID, channelID)
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected suspended inactive startup not to register a runtime")
	}
	if deferredRestores != 1 {
		t.Fatalf("expected suspended inactive startup to defer one missed activity restore, got %d", deferredRestores)
	}
}

func TestLoadPersistentDataSkipsInactiveRestoreWhenLiveConfigDivergesFromSnapshot(t *testing.T) {
	snapshotLastActivity := normalizeTimestamp(time.Now().Add(-5 * time.Minute))
	updatedLastActivity := normalizeTimestamp(snapshotLastActivity.Add(30 * time.Second))
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	tests := []struct {
		name       string
		liveConfig *models.Channel
	}{
		{name: "disabled", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: false, Option: CleanupModeInactive, Interval: 300, LastActivity: &snapshotLastActivity}},
		{name: "interval changed", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &snapshotLastActivity}},
		{name: "mode changed", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeTimer, Interval: 600}},
		{name: "last activity changed", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &updatedLastActivity}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:      channel.GuildID,
					ChannelID:    channel.ID,
					Enabled:      true,
					Option:       CleanupModeInactive,
					Interval:     300,
					LastActivity: &snapshotLastActivity,
				}}, nil
			}
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				return test.liveConfig, nil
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
			b.launchInactiveStartupRestoreFn = func(guildID, channelID string, _ int, _ *time.Time) {
				t.Fatalf("stale inactive startup snapshot should not schedule a restore for %s/%s", guildID, channelID)
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks[taskKey]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected divergent live config to prevent inactive startup restore")
			}
		})
	}
}

func TestLoadPersistentDataSchedulesInactiveRestoreAfterTransientLookupFailure(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "inactive-restore", GuildID: "guild-1", Name: "inactive-restore"}
	lookupCalls := 0
	restoreScheduled := make(chan struct {
		guildID      string
		channelID    string
		interval     int
		lastActivity *time.Time
	}, 1)

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      channel.GuildID,
			ChannelID:    channel.ID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return nil, fmt.Errorf("temporary api failure")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		t.Fatal("loadPersistentData should only schedule inactive startup restore on recoverable lookup failure")
		return false
	}
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		select {
		case restoreScheduled <- struct {
			guildID      string
			channelID    string
			interval     int
			lastActivity *time.Time
		}{guildID: guildID, channelID: channelID, interval: interval, lastActivity: snapshotLastActivity}:
		default:
		}
	}
	b.afterConditionalCleanupTaskSetFn = func(taskKey string, _ *CleanupTask) {
		t.Errorf("inactive startup should not register a cleanup runtime for %s before a successful lookup", taskKey)
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one immediate inactive lookup attempt before deferring restore, got %d", lookupCalls)
	}

	select {
	case scheduled := <-restoreScheduled:
		if scheduled.guildID != channel.GuildID || scheduled.channelID != channel.ID {
			t.Fatalf("unexpected inactive restore schedule target: %s/%s", scheduled.guildID, scheduled.channelID)
		}
		if scheduled.interval != 300 {
			t.Fatalf("expected inactive restore interval 300, got %d", scheduled.interval)
		}
		if !timestampsEqual(scheduled.lastActivity, &lastActivity) {
			t.Fatalf("expected inactive restore snapshot %v, got %v", lastActivity, scheduled.lastActivity)
		}
	case <-time.After(time.Second):
		t.Fatal("expected loadPersistentData to defer inactive startup restore")
	}
}

func TestLoadPersistentDataRetiresTerminalInactiveLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lastActivity := normalizeTimestamp(time.Now())
			lookupCalls := 0
			removed := 0
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:      "guild-1",
					ChannelID:    "channel-1",
					Enabled:      true,
					Option:       CleanupModeInactive,
					Interval:     300,
					LastActivity: &lastActivity,
				}}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeInactive || expectedInterval != 300 {
					return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if !timestampsEqual(expectedLastActivity, &lastActivity) {
					return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
				}
				return true, nil
			}
			b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
				t.Fatal("terminal inactive lookup failure should not schedule deferred restore")
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal inactive lookup failure should not schedule startup restore retries")
				return false
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if lookupCalls != 1 {
				t.Fatalf("expected one API lookup attempt, got %d", lookupCalls)
			}
			if removed != 1 {
				t.Fatalf("expected terminal inactive lookup failure to retire config once, got %d", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal inactive lookup failure not to register a cleanup runtime")
			}
		})
	}
}

func TestLoadPersistentDataSkipsTerminalInactiveRetirementWhenGenerationAdvanced(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	const snapshotGeneration int64 = 3
	const advancedGeneration int64 = 4
	lookupCalls := 0
	configChecks := 0
	removeCalls := 0

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &lastActivity,
			ConfigGeneration: snapshotGeneration,
		}}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configChecks++
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &lastActivity,
			ConfigGeneration: advancedGeneration,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		removeCalls++
		return true, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		t.Fatal("terminal inactive lookup failure should not schedule deferred restore")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive lookup failure should not schedule startup restore retries")
		return false
	}
	b.afterConditionalCleanupTaskSetFn = func(taskKey string, _ *CleanupTask) {
		t.Errorf("terminal inactive lookup failure should not register a cleanup runtime for %s", taskKey)
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one API lookup attempt, got %d", lookupCalls)
	}
	if configChecks != 1 {
		t.Fatalf("expected generation-aware inactive retirement to re-check live config once, got %d", configChecks)
	}
	if removeCalls != 0 {
		t.Fatalf("expected advanced inactive generation not to be retired, got %d removal attempts", removeCalls)
	}
}

func TestLoadPersistentDataDoesNotRetryInactiveTerminalRetirementErrorsInline(t *testing.T) {
	b := newTestBot()
	failedLastActivity := normalizeTimestamp(time.Now())
	restoredLastActivity := normalizeTimestamp(failedLastActivity.Add(5 * time.Minute))
	restoredChannel := &discordChannel{ID: "channel-2", GuildID: "guild-1", Name: "inactive-restore"}
	removeCalls := 0

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &failedLastActivity},
			{GuildID: restoredChannel.GuildID, ChannelID: restoredChannel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &restoredLastActivity},
		}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		switch {
		case guildID == "guild-1" && channelID == "channel-1":
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &failedLastActivity}, nil
		case guildID == restoredChannel.GuildID && channelID == restoredChannel.ID:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &restoredLastActivity}, nil
		default:
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID == restoredChannel.ID {
			return restoredChannel, nil
		}
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &failedLastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", failedLastActivity, expectedLastActivity)
		}
		return false, fmt.Errorf("db unavailable")
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		t.Fatal("terminal retirement DB errors during initial inactive scan should not defer restore")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal retirement DB errors during initial inactive scan should not retry inline")
		return false
	}
	b.replaceChannelConfigFn = func(*models.ChannelConfig, time.Time) error {
		t.Fatal("startup restore should not request cleanup policy replacement")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one conditional retirement attempt, got %d", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[fmt.Sprintf("%s:%s", restoredChannel.GuildID, restoredChannel.ID)]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected later inactive channel to still restore after terminal retirement DB error")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected restored task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &restoredLastActivity) {
		t.Fatalf("expected restored task to arm at %v, got %v", restoredLastActivity, task.armedAt)
	}

	b.cancelCleanupTaskRuntime(restoredChannel.GuildID, restoredChannel.ID)
}

func TestLoadPersistentDataStopsOnInactiveTerminalRetirementMiss(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	removeCalls := 0
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      "guild-1",
			ChannelID:    "channel-1",
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		return false, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		t.Fatal("terminal inactive retirement miss should not schedule deferred restore")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive retirement miss should not schedule startup restore retries")
		return false
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("expected terminal inactive lookup miss to attempt one retirement, got %d", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected terminal inactive retirement miss not to register a cleanup runtime")
	}
}

func TestLoadPersistentDataDoesNotClobberExistingRuntimeDuringInactiveRestore(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks[taskKey] = existingTask
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      channel.GuildID,
			ChannelID:    channel.ID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected existing runtime not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != existingTask {
		t.Fatalf("expected existing runtime %p to remain registered, got %p", existingTask, task)
	}
}

func TestRunInactiveStartupRestoreRetriesUntilDifferentModeOwnerClears(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	occupiedCancelled := 0
	waitCalls := 0
	occupiedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			occupiedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = occupiedTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, nil
	}
	b.deleteChannelMessagesFn = func(string, []string) int {
		return 0
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls != 1 {
			t.Fatalf("expected exactly one retry wait before inactive restore, got %d", waitCalls)
		}
		b.cleanupTasksMux.Lock()
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		return true
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to finish after occupied timer owner clears")
	}
	if occupiedCancelled != 0 {
		t.Fatalf("expected occupied timer owner not to be cancelled directly, got %d cancellations", occupiedCancelled)
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait, got %d", waitCalls)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected inactive runtime to install after occupied timer owner clears")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected installed task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected installed task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &lastActivity) {
		t.Fatalf("expected installed task snapshot %v, got %v", lastActivity, task.armedAt)
	}
	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestRunInactiveStartupRestoreStopsWhenSnapshotChangesWhileWaitingForDifferentModeOwner(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	liveConfig := &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}
	waitCalls := 0
	b.cleanupTasks[taskKey] = &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("snapshot mismatch should stop restore before channel lookup")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("snapshot mismatch should stop restore before API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls != 1 {
			t.Fatalf("expected exactly one retry wait before snapshot mismatch stop, got %d", waitCalls)
		}
		newerActivity := lastActivity.Add(time.Minute)
		liveConfig = &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &newerActivity}
		b.cleanupTasksMux.Lock()
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		return true
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after snapshot mismatch")
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait before snapshot mismatch stop, got %d", waitCalls)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected snapshot mismatch not to install an inactive runtime")
	}
}

func TestRunInactiveStartupRestoreStopsWhenGenerationChangesWhileWaitingForDifferentModeOwner(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	const snapshotGeneration int64 = 1
	const advancedGeneration int64 = 2
	liveConfig := &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}
	waitCalls := 0
	b.cleanupTasks[taskKey] = &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("generation mismatch should stop restore before channel lookup")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("generation mismatch should stop restore before API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls != 1 {
			t.Fatalf("expected exactly one retry wait before generation mismatch stop, got %d", waitCalls)
		}
		liveConfig = &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}
		b.cleanupTasksMux.Lock()
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		return true
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after generation mismatch")
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait before generation mismatch stop, got %d", waitCalls)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected generation mismatch not to install an inactive runtime")
	}
}

func TestRunInactiveStartupRestoreRetriesConfigLookupErrors(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	waitObserved := make(chan time.Duration, 1)
	configCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configCalls++
		if configCalls == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitObserved <- delay:
		default:
		}
		return true
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.runInactiveStartupRestore(ctx, channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected config retry delay %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to back off after config lookup failure")
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		task := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if task != nil {
			if task.Mode != CleanupModeInactive {
				t.Fatalf("expected inactive task mode %q, got %q", CleanupModeInactive, task.Mode)
			}
			b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
			return
		}
		select {
		case <-deadline:
			t.Fatal("expected inactive runtime to restore after config lookup retry")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestRunInactiveStartupRestoreLeavesSuspendedInactiveSnapshotUnarmedWithoutMissedActivity(t *testing.T) {
	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive snapshot should not look up the channel")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive snapshot should not fall back to API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("suspended inactive snapshot should not wait and retry")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), "guild-1", "channel-1", 300, nil, defaultTimerGeneration)

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected suspended inactive startup restore not to register a runtime")
	}
}

func TestRunInactiveStartupRestoreRetiresTerminalLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lastActivity := normalizeTimestamp(time.Now())
			lookupCalls := 0
			removed := 0
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeInactive || expectedInterval != 300 {
					return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if !timestampsEqual(expectedLastActivity, &lastActivity) {
					return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
				}
				return true, nil
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal inactive lookup retirement should not back off and retry")
				return false
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected inactive startup restore to stop for terminal lookup error")
			}
			if lookupCalls != 1 {
				t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
			}
			if removed != 1 {
				t.Fatalf("expected terminal inactive lookup error to retire config once, got %d", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal inactive lookup error not to install a runtime")
			}
		})
	}
}

func TestRunInactiveStartupRestoreSkipsTerminalRetirementWhenGenerationAdvancesBeforeRetire(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	const snapshotGeneration int64 = 5
	const advancedGeneration int64 = 6
	lookupCalls := 0
	configChecks := 0
	removeCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configChecks++
		generation := snapshotGeneration
		if configChecks >= 3 {
			generation = advancedGeneration
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &lastActivity,
			ConfigGeneration: generation,
		}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		removeCalls++
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("generation-aware inactive retirement miss should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, snapshotGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after generation advanced before terminal retirement")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if configChecks != 3 {
		t.Fatalf("expected generation-aware retirement to revalidate config before removal, got %d config checks", configChecks)
	}
	if removeCalls != 0 {
		t.Fatalf("expected advanced inactive generation not to be retired, got %d removal attempts", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected generation-advanced terminal retirement path not to install a runtime")
	}
}

func TestRunInactiveStartupRestoreRetriesWhenTerminalLookupRetirementFails(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	lookupCalls := 0
	removeCalls := 0
	waitObserved := make(chan time.Duration, 1)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		return false, fmt.Errorf("db unavailable")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitObserved <- delay:
		default:
		}
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected retry delay %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup retirement failure to back off and retry")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after wait cancellation")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt before retry wait, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt before retry wait, got %d", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected terminal inactive retirement failure not to install a runtime")
	}
}

func TestRunInactiveStartupRestoreStopsOnInactiveTerminalRetirementMiss(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	taskKey := "guild-1:channel-1"
	removedCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			removedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask
	lookupCalls := 0
	removeCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		return false, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive retirement miss should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after retirement miss")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt for miss, got %d", removeCalls)
	}
	if removedCancelled != 1 {
		t.Fatalf("expected observed inactive task to be cancelled once, got %d", removedCancelled)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected terminal inactive retirement miss to clear the observed stale runtime")
	}
}

func TestRunInactiveStartupRestoreDoesNotDiscardNewerInactiveOwnerAfterTerminalLookupFailure(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	taskKey := "guild-1:channel-1"
	observedCancelled := 0
	newerCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			observedCancelled++
		},
	}
	newerTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			newerCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask

	lookupCalls := 0
	removeCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = newerTask
		b.cleanupTasksMux.Unlock()
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive retirement should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop for terminal lookup error")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt after terminal error, got %d", removeCalls)
	}
	if observedCancelled != 0 {
		t.Fatalf("expected observed task not to be cancelled after ownership changed, got %d cancellations", observedCancelled)
	}
	if newerCancelled != 0 {
		t.Fatalf("expected newer task not to be cancelled, got %d cancellations", newerCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != newerTask {
		t.Fatalf("expected newer inactive owner to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestRestoreInactiveCleanupRuntimeIfMissingSkipsCancelledParentContext(t *testing.T) {
	b := newTestBot()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	lastActivity := normalizeTimestamp(time.Now())

	started := b.restoreInactiveCleanupRuntimeIfMissingTarget(ctx, cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "inactive-room"}, 300, &lastActivity, defaultTimerGeneration)
	if started {
		t.Fatal("expected inactive restore helper to reject cancelled parent context")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected cancelled parent context not to leave an inactive runtime registered")
	}
}

func TestRestoreInactiveCleanupRuntimeIfMissingRejectsStaleGenerationAfterConfigAdvances(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	lastActivity := normalizeTimestamp(time.Date(2026, time.March, 13, 11, 0, 0, 0, time.UTC))
	const staleGeneration int64 = 5
	const advancedGeneration int64 = 6

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}, nil
	}

	started := b.restoreInactiveCleanupRuntimeIfMissingTarget(context.Background(), newCleanupChannelTarget(channel), 300, &lastActivity, staleGeneration)
	if started {
		t.Fatal("expected stale-generation inactive restore to stop when live config generation advanced")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected stale-generation inactive restore not to install a runtime")
	}
}

func TestRestoreInactiveCleanupRuntimeIfMissingTreatsEqualGenerationDuplicateAsNoOp(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Date(2026, time.March, 13, 11, 0, 0, 0, time.UTC))
	const generation int64 = 7
	existingTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&lastActivity),
		generation: generation,
		cancel:     func() {},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: generation}, nil
	}

	started := b.restoreInactiveCleanupRuntimeIfMissingTarget(context.Background(), newCleanupChannelTarget(channel), 300, &lastActivity, generation)
	if started {
		t.Fatal("expected equal-generation duplicate inactive restore to be a no-op")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != existingTask {
		t.Fatalf("expected equal-generation inactive runtime %p to remain registered, got %p", existingTask, task)
	}
	if got := inactiveCleanupTaskGeneration(task); got != generation {
		t.Fatalf("expected equal-generation inactive restore to preserve generation %d, got %d", generation, got)
	}
}

func TestRunInactiveStartupRestoreStopsWhenGenerationAdvancesAfterLookupBeforeInstall(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	const snapshotGeneration int64 = 1
	const advancedGeneration int64 = 2
	lastActivity := normalizeTimestamp(time.Now())
	liveConfig := &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}
	lookupCalls := 0
	hookCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(guildID, channelID string, lookedUpChannel *discordChannel) {
		hookCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected post-lookup hook target: %s/%s", guildID, channelID)
		}
		if lookedUpChannel != channel {
			t.Fatalf("expected post-lookup hook channel %p, got %p", channel, lookedUpChannel)
		}
		liveConfig = &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("generation advance after lookup should stop restore instead of retrying")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if lookupCalls != 1 {
		t.Fatalf("expected one cached channel lookup before generation advanced, got %d", lookupCalls)
	}
	if hookCalls != 1 {
		t.Fatalf("expected one post-lookup hook call before generation advanced, got %d", hookCalls)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected generation advance after lookup before install not to register an inactive runtime")
	}
}

func TestRunInactiveStartupRestoreRetriesWhenRuntimeOwnershipChangesDuringFinalInstall(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const snapshotGeneration int64 = 5
	lastActivity := normalizeTimestamp(time.Now())
	timerTask := &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	waitStarted := make(chan struct{}, 1)
	hookCalled := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(guildID, channelID string, lookedUpChannel *discordChannel) {
		hookCalled++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected post-lookup hook target: %s/%s", guildID, channelID)
		}
		if lookedUpChannel != channel {
			t.Fatalf("expected post-lookup hook channel %p, got %p", channel, lookedUpChannel)
		}
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = timerTask
		b.cleanupTasksMux.Unlock()
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if hookCalled != 1 {
		t.Fatalf("expected one post-lookup hook call before ownership changed, got %d", hookCalled)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected startup restore to retry after runtime ownership changed during final install")
	}
	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after retry handoff, got %p", task)
	}
}

func TestRunInactiveStartupRestoreStopsWhenEqualInactiveRuntimeWinsFinalInstallRace(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const snapshotGeneration int64 = 5
	lastActivity := normalizeTimestamp(time.Now())
	replacementTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&lastActivity),
		generation: snapshotGeneration,
		cancel:     func() {},
	}
	hookCalled := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(guildID, channelID string, lookedUpChannel *discordChannel) {
		hookCalled++
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = replacementTask
		b.cleanupTasksMux.Unlock()
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("equal inactive runtime winning the final install race should stop restore without retrying")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if hookCalled != 1 {
		t.Fatalf("expected one post-lookup hook call before equal runtime won, got %d", hookCalled)
	}
	if task := b.cleanupTasks[taskKey]; task != replacementTask {
		t.Fatalf("expected equal inactive runtime to remain registered, got %p", task)
	}
}

func TestRunInactiveStartupRestoreStopsWhenSnapshotChangesAfterFinalInstallMiss(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const snapshotGeneration int64 = 5
	const advancedGeneration int64 = 6
	lastActivity := normalizeTimestamp(time.Now())
	timerTask := &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	var configLookups int32

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		switch atomic.AddInt32(&configLookups, 1) {
		case 4:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}, nil
		default:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}, nil
		}
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(string, string, *discordChannel) {
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = timerTask
		b.cleanupTasksMux.Unlock()
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("snapshot change after final install miss should stop restore without retrying")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after snapshot changed, got %p", task)
	}
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannel(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	waitStarted := make(chan struct{}, 3)
	waitCompleted := make(chan struct{}, 1)
	var configLookups int32
	releaseWait := make(chan struct{})

	b := newTestBot()
	b.cleanupTasks[taskKey] = &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		atomic.AddInt32(&configLookups, 1)
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		<-releaseWait
		select {
		case waitCompleted <- struct{}{}:
		default:
		}
		return false
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("occupied startup restore should not look up the channel before retrying")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("occupied startup restore should not fall back to API lookup before retrying")
		return nil, nil
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore to enter retry wait")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case <-waitStarted:
		t.Fatal("expected duplicate inactive startup restore launch to be coalesced")
	case <-time.After(100 * time.Millisecond):
	}

	if got := atomic.LoadInt32(&configLookups); got != 1 {
		t.Fatalf("expected one config lookup for coalesced launch, got %d", got)
	}

	close(releaseWait)
	select {
	case <-waitCompleted:
	case <-time.After(time.Second):
		t.Fatal("expected wait to complete after release")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.inactiveStartupRestoresMux.Lock()
		_, exists := b.inactiveStartupRestores[taskKey]
		b.inactiveStartupRestoresMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore bookkeeping to clear after the first attempt fully completes")
	}

	releaseWait = make(chan struct{})
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to launch again after prior attempt finished")
	}

	if got := atomic.LoadInt32(&configLookups); got != 2 {
		t.Fatalf("expected second launch after completion to perform another config lookup, got %d", got)
	}

	close(releaseWait)
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannelPromotesNewerSnapshot(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	firstSnapshot := normalizeTimestamp(time.Now())
	secondSnapshot := normalizeTimestamp(firstSnapshot.Add(time.Minute))
	restoreCalls := make(chan struct {
		interval     int
		lastActivity *time.Time
	}, 3)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		restoreCalls <- struct {
			interval     int
			lastActivity *time.Time
		}{interval: interval, lastActivity: snapshotLastActivity}
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &firstSnapshot, defaultTimerGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &firstSnapshot, defaultTimerGeneration)
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &secondSnapshot, defaultTimerGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil {
		t.Fatal("expected active inactive startup restore state while first launch is still running")
	}
	if !state.active.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &firstSnapshot, defaultTimerGeneration)) {
		t.Fatalf("expected active snapshot %v, got %+v", firstSnapshot, state.active)
	}
	if state.pending == nil {
		t.Fatal("expected newer snapshot to be queued while older launch is in flight")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &secondSnapshot, defaultTimerGeneration)) {
		t.Fatalf("expected pending snapshot %v, got %+v", secondSnapshot, *state.pending)
	}

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunch := <-restoreCalls
	secondLaunch := <-restoreCalls
	if !timestampsEqual(firstLaunch.lastActivity, &firstSnapshot) {
		t.Fatalf("expected first launch snapshot %v, got %v", firstSnapshot, firstLaunch.lastActivity)
	}
	if !timestampsEqual(secondLaunch.lastActivity, &secondSnapshot) {
		t.Fatalf("expected queued relaunch snapshot %v, got %v", secondSnapshot, secondLaunch.lastActivity)
	}
	select {
	case extraLaunch := <-restoreCalls:
		t.Fatalf("expected only active launch plus one promoted relaunch, got extra launch %+v", extraLaunch)
	default:
	}

	if got := atomic.LoadInt32(&launchCalls); got != 2 {
		t.Fatalf("expected newer snapshot promotion to relaunch once after completion, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after promoted relaunch finishes")
	}
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannelPromotesNewerSnapshotGeneration(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	const firstGeneration int64 = 1
	const secondGeneration int64 = 2
	launchGenerations := make(chan int64, 3)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		b.inactiveStartupRestoresMux.Lock()
		state := b.inactiveStartupRestores[taskKey]
		activeGeneration := int64(0)
		if state != nil {
			activeGeneration = state.active.generation
		}
		b.inactiveStartupRestoresMux.Unlock()
		launchGenerations <- activeGeneration
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, secondGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil {
		t.Fatal("expected active inactive startup restore state while first launch is still running")
	}
	if !state.active.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, firstGeneration)) {
		t.Fatalf("expected active snapshot generation %d, got %+v", firstGeneration, state.active)
	}
	if state.pending == nil {
		t.Fatal("expected newer generation snapshot to be queued while older launch is in flight")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, secondGeneration)) {
		t.Fatalf("expected pending snapshot generation %d, got %+v", secondGeneration, *state.pending)
	}

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunchGeneration := <-launchGenerations
	secondLaunchGeneration := <-launchGenerations
	if firstLaunchGeneration != firstGeneration {
		t.Fatalf("expected first launch generation %d, got %d", firstGeneration, firstLaunchGeneration)
	}
	if secondLaunchGeneration != secondGeneration {
		t.Fatalf("expected promoted relaunch generation %d, got %d", secondGeneration, secondLaunchGeneration)
	}
	select {
	case extraLaunchGeneration := <-launchGenerations:
		t.Fatalf("expected only active launch plus one promoted relaunch, got extra generation %d", extraLaunchGeneration)
	default:
	}

	if got := atomic.LoadInt32(&launchCalls); got != 2 {
		t.Fatalf("expected newer generation promotion to relaunch once after completion, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after promoted relaunch finishes")
	}
}

func TestLaunchInactiveStartupRestoreSkipsPendingGenerationAfterFresherGenerationAlreadyRan(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	const firstGeneration int64 = 1
	const pendingGeneration int64 = 2
	const fresherGeneration int64 = 3
	launchGenerations := make(chan int64, 2)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		b.inactiveStartupRestoresMux.Lock()
		state := b.inactiveStartupRestores[taskKey]
		activeGeneration := int64(0)
		if state != nil {
			activeGeneration = state.active.generation
		}
		b.inactiveStartupRestoresMux.Unlock()
		launchGenerations <- activeGeneration
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, pendingGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil || state.pending == nil {
		t.Fatal("expected pending generation snapshot while first launch is still running")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, pendingGeneration)) {
		t.Fatalf("expected pending snapshot generation %d, got %+v", pendingGeneration, *state.pending)
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks[taskKey] = newInactiveCleanupTask(channel.ID, 300, &snapshot, fresherGeneration, func() {})
	b.cleanupTasksMux.Unlock()

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunchGeneration := <-launchGenerations
	if firstLaunchGeneration != firstGeneration {
		t.Fatalf("expected first launch generation %d, got %d", firstGeneration, firstLaunchGeneration)
	}
	select {
	case extraLaunchGeneration := <-launchGenerations:
		t.Fatalf("expected fresher inactive runtime to suppress pending relaunch, got generation %d", extraLaunchGeneration)
	case <-time.After(100 * time.Millisecond):
	}

	if got := atomic.LoadInt32(&launchCalls); got != 1 {
		t.Fatalf("expected fresher inactive runtime to prevent stale pending relaunch, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after skipping stale pending relaunch")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if got := inactiveCleanupTaskGeneration(task); got != fresherGeneration {
		t.Fatalf("expected fresher inactive runtime generation %d, got %d", fresherGeneration, got)
	}
	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestLaunchInactiveStartupRestorePromotedPendingSnapshotReplacesStaleInactiveRuntime(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	const firstGeneration int64 = 1
	const secondGeneration int64 = 2
	firstReadStarted := make(chan struct{})
	releaseFirstRead := make(chan struct{})
	secondInstalled := make(chan struct{}, 1)
	oldCanceled := make(chan struct{})
	var firstRead, releaseOnce sync.Once
	var configMu sync.Mutex
	liveConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeInactive,
		Interval:         300,
		LastActivity:     &snapshot,
		ConfigGeneration: firstGeneration,
	}

	b := newTestBot()
	defer b.Stop()
	defer releaseOnce.Do(func() { close(releaseFirstRead) })
	b.cleanupTasks[taskKey] = newInactiveCleanupTaskFromConfig(channel.ID, liveConfig, func() { close(oldCanceled) })
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		configMu.Lock()
		configCopy := *liveConfig
		configMu.Unlock()
		firstRead.Do(func() {
			close(firstReadStarted)
			<-releaseFirstRead
		})
		return &configCopy, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterConditionalCleanupTaskSetFn = func(installedTaskKey string, task *CleanupTask) {
		if installedTaskKey != taskKey {
			t.Errorf("unexpected installed task key: %s", installedTaskKey)
			return
		}
		if got := inactiveCleanupTaskGeneration(task); got != secondGeneration {
			t.Errorf("expected replacement runtime generation %d, got %d", secondGeneration, got)
		}
		select {
		case secondInstalled <- struct{}{}:
		default:
		}
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)
	requireSignal(t, firstReadStarted, "first restore to read its policy")

	configMu.Lock()
	liveConfig = &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeInactive,
		Interval:         300,
		LastActivity:     &snapshot,
		ConfigGeneration: secondGeneration,
	}
	configMu.Unlock()

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, secondGeneration)
	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	pending := state != nil && state.pending != nil && state.pending.generation == secondGeneration
	b.inactiveStartupRestoresMux.Unlock()
	if !pending {
		t.Fatal("replacement snapshot did not queue behind the blocked active read")
	}
	releaseOnce.Do(func() { close(releaseFirstRead) })

	select {
	case <-secondInstalled:
	case <-time.After(time.Second):
		t.Fatal("expected promoted pending startup restore to replace the stale inactive runtime")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive runtime to remain registered")
	}
	if got := inactiveCleanupTaskGeneration(task); got != secondGeneration {
		t.Fatalf("expected replacement inactive runtime generation %d, got %d", secondGeneration, got)
	}
	requireSignal(t, oldCanceled, "the displaced inactive owner to cancel")

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannelPromotesIntervalOnlySnapshotChange(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	restoreCalls := make(chan struct {
		interval     int
		lastActivity *time.Time
	}, 3)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		restoreCalls <- struct {
			interval     int
			lastActivity *time.Time
		}{interval: interval, lastActivity: snapshotLastActivity}
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, defaultTimerGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, defaultTimerGeneration)
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 600, &snapshot, defaultTimerGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil {
		t.Fatal("expected active inactive startup restore state while first launch is still running")
	}
	if !state.active.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, defaultTimerGeneration)) {
		t.Fatalf("expected active snapshot interval 300 at %v, got %+v", snapshot, state.active)
	}
	if state.pending == nil {
		t.Fatal("expected interval-only snapshot change to be queued while first launch is in flight")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(600, &snapshot, defaultTimerGeneration)) {
		t.Fatalf("expected pending interval-only snapshot %+v, got %+v", newInactiveStartupRestoreSnapshotWithGeneration(600, &snapshot, defaultTimerGeneration), *state.pending)
	}

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunch := <-restoreCalls
	secondLaunch := <-restoreCalls
	if firstLaunch.interval != 300 {
		t.Fatalf("expected first launch interval 300, got %d", firstLaunch.interval)
	}
	if secondLaunch.interval != 600 {
		t.Fatalf("expected queued interval-only relaunch interval 600, got %d", secondLaunch.interval)
	}
	if !timestampsEqual(firstLaunch.lastActivity, &snapshot) {
		t.Fatalf("expected first launch snapshot %v, got %v", snapshot, firstLaunch.lastActivity)
	}
	if !timestampsEqual(secondLaunch.lastActivity, &snapshot) {
		t.Fatalf("expected interval-only relaunch snapshot %v, got %v", snapshot, secondLaunch.lastActivity)
	}
	select {
	case extraLaunch := <-restoreCalls:
		t.Fatalf("expected only active launch plus one interval-only relaunch, got extra launch %+v", extraLaunch)
	default:
	}

	if got := atomic.LoadInt32(&launchCalls); got != 2 {
		t.Fatalf("expected interval-only snapshot promotion to relaunch once after completion, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after interval-only relaunch finishes")
	}
}
