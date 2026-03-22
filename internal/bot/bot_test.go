package bot

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/models"
)

func terminalChannelLookupError(statusCode int, code int, message string) error {
	return &discordgo.RESTError{
		Response: &http.Response{StatusCode: statusCode},
		Message:  &discordgo.APIErrorMessage{Code: code, Message: message},
	}
}

func TestLoadPersistentDataRestoresInactiveRuntimeWithoutPersistenceWrite(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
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
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		t.Fatal("startup restore should not use the persistence-writing inactive worker path")
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordgo.Channel, int, time.Duration) error {
		t.Fatal("timer worker should not start for inactive mode")
		return nil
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

func TestLoadPersistentDataSkipsSuspendedInactiveRuntime(t *testing.T) {
	b := newTestBot()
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
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("suspended inactive startup should not look up the channel")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("suspended inactive startup should not fall back to API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("suspended inactive startup should not schedule restore retries")
		return false
	}
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		t.Fatal("suspended inactive startup should not use inactive worker path")
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordgo.Channel, int, time.Duration) error {
		t.Fatal("suspended inactive startup should not use timer worker path")
		return nil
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
}

func TestLoadPersistentDataStartsTimerWorker(t *testing.T) {
	channel := &discordgo.Channel{ID: "channel-2", GuildID: "guild-1", Name: "timer-room"}

	timerStarts := 0
	inactiveStarts := 0

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   channel.GuildID,
			ChannelID: channel.ID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		inactiveStarts++
		return nil
	}
	b.startTimerCleanupWorkerFn = func(started *discordgo.Channel, interval int, firstSweepDelay time.Duration) error {
		timerStarts++
		if started != channel {
			t.Fatalf("expected timer worker channel %p, got %p", channel, started)
		}
		if interval != 600 {
			t.Fatalf("expected interval 600, got %d", interval)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected zero startup delay, got %v", firstSweepDelay)
		}
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if timerStarts != 1 {
		t.Fatalf("expected 1 timer worker start, got %d", timerStarts)
	}
	if inactiveStarts != 0 {
		t.Fatalf("expected no inactive worker starts, got %d", inactiveStarts)
	}
}

func TestLoadPersistentDataSkipsInactiveRestoreWhenLiveConfigDivergesFromSnapshot(t *testing.T) {
	snapshotLastActivity := normalizeTimestamp(time.Now().Add(-5 * time.Minute))
	updatedLastActivity := normalizeTimestamp(snapshotLastActivity.Add(30 * time.Second))
	channel := &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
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
			b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
				if channelID != channel.ID {
					return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
				}
				return channel, nil
			}
			b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
				return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
			}
			b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
				t.Fatal("stale inactive startup snapshot should not use inactive worker path")
				return nil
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

func TestLoadPersistentDataRestoresInactiveRuntimeAfterTransientLookupFailure(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordgo.Channel{ID: "inactive-restore", GuildID: "guild-1", Name: "inactive-restore"}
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
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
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
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		t.Fatal("inactive startup restore retry should not use inactive worker path")
		return nil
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
			b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordgo.Channel, error) {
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
			b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
				t.Fatal("inactive worker should not start when terminal lookup fails")
				return nil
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

func TestLoadPersistentDataDoesNotRetryInactiveTerminalRetirementErrorsInline(t *testing.T) {
	b := newTestBot()
	failedLastActivity := normalizeTimestamp(time.Now())
	restoredLastActivity := normalizeTimestamp(failedLastActivity.Add(5 * time.Minute))
	restoredChannel := &discordgo.Channel{ID: "channel-2", GuildID: "guild-1", Name: "inactive-restore"}
	removeCalls := 0

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &failedLastActivity},
			{GuildID: restoredChannel.GuildID, ChannelID: restoredChannel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &restoredLastActivity},
		}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != restoredChannel.GuildID || channelID != restoredChannel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &restoredLastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channelID == restoredChannel.ID {
			return restoredChannel, nil
		}
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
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
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		t.Fatal("inactive startup restore should not use persistence-writing worker path")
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
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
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
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		t.Fatal("inactive worker should not start when terminal lookup retirement misses")
		return nil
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
	channel := &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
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
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		t.Fatal("inactive startup restore should not use inactive worker path")
		return nil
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

func TestLoadPersistentDataSkipsUnknownMode(t *testing.T) {
	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   "guild-1",
			ChannelID: "channel-unknown",
			Enabled:   true,
			Option:    "mystery",
			Interval:  300,
		}}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("channel lookup should not happen for invalid mode %s", channelID)
		return nil, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("API fetch should not happen for invalid mode %s", channelID)
		return nil, nil
	}
	b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
		t.Fatal("inactive worker should not start for invalid mode")
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordgo.Channel, int, time.Duration) error {
		t.Fatal("timer worker should not start for invalid mode")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
}

func TestLoadPersistentDataSkipsInvalidIntervalBeforeChannelFetch(t *testing.T) {
	tests := []struct {
		name     string
		option   string
		interval int
	}{
		{name: "inactive interval must be positive", option: CleanupModeInactive, interval: 0},
		{name: "timer interval must be at least one minute", option: CleanupModeTimer, interval: models.TimerCleanupMinimumIntervalSeconds - 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-invalid",
					Enabled:   true,
					Option:    test.option,
					Interval:  test.interval,
				}}, nil
			}
			b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
				t.Fatalf("cached channel lookup should not happen for %s", channelID)
				return nil, nil
			}
			b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
				t.Fatalf("API fetch should not happen for %s", channelID)
				return nil, nil
			}
			b.startInactiveCleanupWorkerFn = func(*discordgo.Channel, int, *time.Time) error {
				t.Fatal("inactive worker should not start for invalid interval")
				return nil
			}
			b.startTimerCleanupWorkerFn = func(*discordgo.Channel, int, time.Duration) error {
				t.Fatal("timer worker should not start for invalid interval")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
		})
	}
}

func TestLoadPersistentDataRestoresMissingTimerWorkerAfterTransientLookupFailure(t *testing.T) {
	channel := &discordgo.Channel{ID: "timer-restore", GuildID: "guild-1", Name: "timer-restore"}
	var scheduledDelay time.Duration
	scheduled := false
	lookupCalls := 0

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   channel.GuildID,
			ChannelID: channel.ID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		lookupCalls++
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return nil, fmt.Errorf("temporary api failure")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		t.Fatal("loadPersistentData should only schedule timer startup restore on recoverable lookup failure")
		return false
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer restore schedule target: %s/%s", guildID, channelID)
		}
		scheduled = true
		scheduledDelay = firstSweepDelay
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one immediate timer lookup attempt before deferring restore, got %d", lookupCalls)
	}
	if !scheduled {
		t.Fatal("expected recoverable timer lookup failure to schedule deferred restore")
	}
	if scheduledDelay != 0 {
		t.Fatalf("expected deferred single timer restore to keep first sweep delay 0, got %v", scheduledDelay)
	}
}

func TestLoadPersistentDataPreservesReservedTimerStaggerForDeferredRestore(t *testing.T) {
	restoredChannel := &discordgo.Channel{ID: "timer-2", GuildID: "guild-1", Name: "timer-2"}
	immediateLookup := map[string]*discordgo.Channel{
		"timer-1": {ID: "timer-1", GuildID: "guild-1", Name: "timer-1"},
		"timer-3": {ID: "timer-3", GuildID: "guild-1", Name: "timer-3"},
	}
	channels := []*models.Channel{
		{GuildID: "guild-1", ChannelID: "timer-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: restoredChannel.ID, Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-3", Enabled: true, Option: CleanupModeTimer, Interval: 600},
	}

	immediateDelays := make([]time.Duration, 0, 2)
	var restoreLookupCalls atomic.Int32
	var deferredRestoreDelay time.Duration

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return channels, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channel, ok := immediateLookup[channelID]; ok {
			return channel, nil
		}
		if channelID == restoredChannel.ID {
			return nil, fmt.Errorf("cache miss")
		}
		return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channelID != restoredChannel.ID {
			return nil, fmt.Errorf("unexpected API lookup: %s", channelID)
		}
		if restoreLookupCalls.Add(1) < 2 {
			return nil, fmt.Errorf("temporary api failure")
		}
		return restoredChannel, nil
	}
	b.startTimerCleanupWorkerFn = func(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) error {
		if interval != 600 {
			t.Fatalf("expected timer interval 600 for %s, got %d", channel.ID, interval)
		}
		immediateDelays = append(immediateDelays, firstSweepDelay)
		return nil
	}
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		t.Fatal("loadPersistentData should only reserve deferred timer stagger, not run retry waits inline")
		return false
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != restoredChannel.GuildID || channelID != restoredChannel.ID {
			t.Fatalf("unexpected deferred timer restore target: %s/%s", guildID, channelID)
		}
		deferredRestoreDelay = firstSweepDelay
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	expectedImmediate := []time.Duration{0, 500 * time.Millisecond}
	if len(immediateDelays) != len(expectedImmediate) {
		t.Fatalf("expected %d immediate timer starts, got %d", len(expectedImmediate), len(immediateDelays))
	}
	for i, delay := range expectedImmediate {
		if immediateDelays[i] != delay {
			t.Fatalf("expected immediate delay %v at index %d, got %v", delay, i, immediateDelays[i])
		}
	}

	if deferredRestoreDelay != 250*time.Millisecond {
		t.Fatalf("expected deferred restore to keep reserved startup stagger, got %v", deferredRestoreDelay)
	}

}

func TestLoadPersistentDataRetiresTerminalTimerLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lookupCalls := 0
			removed := 0
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-1",
					Enabled:   true,
					Option:    CleanupModeTimer,
					Interval:  600,
				}}, nil
			}
			b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getChannelFn = func(string) (*discordgo.Channel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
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
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal timer lookup failure should not schedule startup restore retries")
				return false
			}
			b.startTimerCleanupWorkerFn = func(*discordgo.Channel, int, time.Duration) error {
				t.Fatal("timer worker should not start when terminal lookup fails")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if lookupCalls != 1 {
				t.Fatalf("expected one API lookup attempt, got %d", lookupCalls)
			}
			if removed != 1 {
				t.Fatalf("expected terminal timer lookup failure to retire config once, got %d", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal timer lookup failure not to register a cleanup runtime")
			}
		})
	}
}

func TestLoadPersistentDataContinuesAfterTerminalTimerRetirementFailure(t *testing.T) {
	b := newTestBot()
	started := 0
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
			{GuildID: "guild-1", ChannelID: "channel-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if channelID == "channel-1" {
			return false, fmt.Errorf("db unavailable")
		}
		return true, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channelID == "channel-1" {
			return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
		}
		if channelID == "channel-2" {
			return &discordgo.Channel{ID: "channel-2", GuildID: "guild-1", Name: "general"}, nil
		}
		return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
	}
	b.startTimerCleanupWorkerFn = func(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) error {
		started++
		if channel.ID != "channel-2" {
			return fmt.Errorf("unexpected started channel: %s", channel.ID)
		}
		if interval != 600 || firstSweepDelay != 0 {
			return fmt.Errorf("unexpected timer worker args: interval=%d delay=%v", interval, firstSweepDelay)
		}
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal retirement failure should not schedule startup restore retries during initial scan")
		return false
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if started != 1 {
		t.Fatalf("expected later timer channel to still start, got %d starts", started)
	}
}

func TestLoadPersistentDataRetriesRecoverableTimerLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: terminalChannelLookupError(http.StatusForbidden, 50001, "Missing Access")},
		{name: "forbidden without Discord code", err: &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusForbidden}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			var lookupCalls atomic.Int32
			waitObserved := make(chan time.Duration, 1)
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-1",
					Enabled:   true,
					Option:    CleanupModeTimer,
					Interval:  600,
				}}, nil
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordgo.Channel, error) {
				lookupCalls.Add(1)
				return nil, test.err
			}
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				select {
				case waitObserved <- delay:
				default:
				}
				return false
			}
			b.startTimerCleanupWorkerFn = func(*discordgo.Channel, int, time.Duration) error {
				t.Fatal("timer worker should not start while lookup remains inaccessible")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if got := lookupCalls.Load(); got < 1 {
				t.Fatalf("expected at least one immediate API lookup attempt, got %d", got)
			}

			select {
			case delay := <-waitObserved:
				if delay != timerRetryBaseDelay {
					t.Fatalf("expected retry delay %v, got %v", timerRetryBaseDelay, delay)
				}
			case <-time.After(time.Second):
				t.Fatal("expected recoverable lookup failure to schedule startup restore retry")
			}
		})
	}
}

func TestNormalizePersistedCleanupConfigRejectsSubMinuteTimerTTL(t *testing.T) {
	_, err := normalizePersistedCleanupConfig(CleanupModeTimer, models.TimerCleanupMinimumIntervalSeconds-1)
	if err == nil {
		t.Fatal("expected normalizePersistedCleanupConfig to reject sub-minute timer interval")
	}

	want := fmt.Sprintf("timer cleanup interval must be at least %d seconds: %d", models.TimerCleanupMinimumIntervalSeconds, models.TimerCleanupMinimumIntervalSeconds-1)
	if err.Error() != want {
		t.Fatalf("expected error %q, got %q", want, err.Error())
	}
}

func TestOnMessageCreateUpdatesInactiveLastActivity(t *testing.T) {
	updates := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("channel fetch should not be needed when GuildID is present for %s", channelID)
		return nil, nil
	}
	b.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
		updates++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected last activity update: %s/%s", guildID, channelID)
		}
		if lastActivity == nil {
			t.Fatal("expected last activity timestamp")
		}
		if lastActivity.Location() != time.UTC {
			t.Fatalf("expected UTC timestamp, got %s", lastActivity.Location())
		}
		if lastActivity.Nanosecond()%1000 != 0 {
			t.Fatalf("expected microsecond precision timestamp, got %d", lastActivity.Nanosecond())
		}
		return nil
	}

	b.onMessageCreate(nil, &discordgo.MessageCreate{Message: &discordgo.Message{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Author:    &discordgo.User{ID: "user-1"},
	}})

	if updates != 1 {
		t.Fatalf("expected 1 last activity update, got %d", updates)
	}
}

func TestOnMessageCreateSkipsTimerLastActivity(t *testing.T) {
	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity")
		return nil
	}

	b.onMessageCreate(nil, &discordgo.MessageCreate{Message: &discordgo.Message{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Author:    &discordgo.User{ID: "user-1"},
	}})
}

func TestOnMessageCreateDoesNotRestartTimerWorker(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not restart cleanup through last activity updates")
		return nil
	}

	b.onMessageCreate(nil, &discordgo.MessageCreate{Message: &discordgo.Message{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Author:    &discordgo.User{ID: "user-1"},
	}})

	if cancelled != 0 {
		t.Fatalf("expected timer task to stay running, got %d cancellations", cancelled)
	}
	task, exists := b.cleanupTasks["guild-1:channel-1"]
	if !exists {
		t.Fatal("expected existing timer task to remain registered")
	}
	if task != existingTask {
		t.Fatalf("expected timer task pointer %p, got %p", existingTask, task)
	}
}

func TestUpdateLastActivitySkipsRestartWhenConditionalUpdateFails(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
		if guildID != "guild-1" || channelID != "channel-1" || lastActivity == nil {
			t.Fatalf("unexpected conditional update call: %s/%s %v", guildID, channelID, lastActivity)
		}
		return nil, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("config lookup should not happen when conditional update fails")
		return nil, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("channel lookup should not happen when conditional update fails")
		return nil, nil
	}

	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer task to remain untouched, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing timer task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivitySkipsRestartWhenCurrentRuntimeIsTimer(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("channel lookup should not happen when a timer task is already running")
		return nil, nil
	}

	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer task not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing timer task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivitySkipsRestartWhenRearmDecisionInvalid(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 0}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("channel lookup should not happen for invalid rearm decision")
		return nil, nil
	}

	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected invalid rearm decision not to cancel runtime, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing inactive task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivityRearmsLegacyPeriodicDecision(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: "periodic", Interval: 300}, nil
	}
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "legacy-room"}, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected legacy periodic decision to restart inactive runtime once, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected restarted inactive task to remain registered")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected restarted task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected restarted task to arm at %v, got %v", normalizeTimestamp(now), task.armedAt)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsInactiveTaskWhenChannelLookupFails(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("api unavailable")
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected existing inactive task to be cancelled once, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == existingTask {
		t.Fatal("expected existing inactive task to be replaced")
	}
	if task.ChannelID != "channel-1" {
		t.Fatalf("expected replacement task channel ID channel-1, got %s", task.ChannelID)
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsStaleTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	staleArmedAt := now.Add(-15 * time.Minute)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&staleArmedAt),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 1 {
		t.Fatalf("expected stale inserted task to be cancelled once, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == insertedTask {
		t.Fatal("expected stale inserted task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsMatchingTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Add(123456 * time.Microsecond).Truncate(time.Microsecond)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected matching inserted task not to be cancelled, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != insertedTask {
		t.Fatalf("expected matching inserted task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivityKeepsNewerTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	newerArmedAt := now.Add(15 * time.Minute)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&newerArmedAt),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected newer inserted task not to be cancelled, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != insertedTask {
		t.Fatalf("expected newer inserted task to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsWhenObservedTaskDisappearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	delete(b.cleanupTasks, "guild-1:channel-1")
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected disappeared task not to be cancelled again, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == existingTask {
		t.Fatal("expected disappeared task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsNewerReplacementTaskDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	observedCancelled := 0
	replacementCancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	currentArmedAt := now.Add(15 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			observedCancelled++
		},
	}
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&currentArmedAt),
		cancel: func() {
			replacementCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if observedCancelled != 0 {
		t.Fatalf("expected originally observed task not to be cancelled by older caller, got %d cancellations", observedCancelled)
	}
	if replacementCancelled != 0 {
		t.Fatalf("expected newer replacement task not to be cancelled, got %d cancellations", replacementCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != replacementTask {
		t.Fatalf("expected newer replacement task to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityDoesNotReplaceNewerInactiveTaskWhenIntervalChangedDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	newerCancelled := 0
	t1 := time.Date(2026, time.March, 12, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)
	t3 := t2.Add(5 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t1),
	}
	newerTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t2),
		cancel: func() {
			newerCancelled++
		},
	}
	liveConfig := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &t1}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &t3)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = newerTask
	b.cleanupTasksMux.Unlock()
	liveConfig = &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &t2}
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if newerCancelled != 0 {
		t.Fatalf("expected newer interval-changed task not to be cancelled, got %d cancellations", newerCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != newerTask {
		t.Fatalf("expected newer interval-changed task %p to remain registered, got %p", newerTask, task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityReplacesOlderInactiveTaskWhenIntervalMatchesDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	staleCancelled := 0
	t1 := time.Date(2026, time.March, 12, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)
	t3 := t2.Add(5 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t1),
	}
	staleTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t2),
		cancel: func() {
			staleCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &t3}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &t3)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = staleTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if staleCancelled != 1 {
		t.Fatalf("expected stale same-interval task to be cancelled once, got %d cancellations", staleCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == staleTask {
		t.Fatal("expected stale same-interval task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &t3) {
		t.Fatalf("expected replacement task to arm at %v, got %v", t3, task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsStaleReplacementTaskDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	replacementCancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	observedArmedAt := now.Add(-30 * time.Minute)
	replacementArmedAt := now.Add(-15 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&observedArmedAt),
	}
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&replacementArmedAt),
		cancel: func() {
			replacementCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordgo.Channel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if replacementCancelled != 1 {
		t.Fatalf("expected stale replacement task to be cancelled once, got %d cancellations", replacementCancelled)
	}
	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		task := b.cleanupTasks["guild-1:channel-1"]
		b.cleanupTasksMux.RUnlock()
		if task != nil && task != replacementTask {
			if task.Mode != CleanupModeInactive {
				t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
			}
			if !timestampsEqual(task.armedAt, &now) {
				t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
			}
			break
		}
		select {
		case <-deadline:
			if task == nil {
				t.Fatal("expected replacement inactive task to be registered")
			}
			t.Fatal("expected stale replacement task to be replaced")
		case <-time.After(10 * time.Millisecond):
		}
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestTimerWorkerStartupStagger(t *testing.T) {
	inactiveLastActivity := normalizeTimestamp(time.Now())
	channels := []*models.Channel{
		{GuildID: "guild-1", ChannelID: "timer-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "inactive-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &inactiveLastActivity},
		{GuildID: "guild-1", ChannelID: "timer-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-3", Enabled: true, Option: CleanupModeTimer, Interval: 600},
	}

	lookup := map[string]*discordgo.Channel{
		"timer-1":    {ID: "timer-1", GuildID: "guild-1", Name: "timer-1"},
		"inactive-1": {ID: "inactive-1", GuildID: "guild-1", Name: "inactive-1"},
		"timer-2":    {ID: "timer-2", GuildID: "guild-1", Name: "timer-2"},
		"timer-3":    {ID: "timer-3", GuildID: "guild-1", Name: "timer-3"},
	}

	var timerDelays []time.Duration

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return channels, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		channel, ok := lookup[channelID]
		if !ok {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if channelID == "inactive-1" {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &inactiveLastActivity}, nil
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.startTimerCleanupWorkerFn = func(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) error {
		timerDelays = append(timerDelays, firstSweepDelay)
		if interval != 600 {
			t.Fatalf("expected timer interval 600 for %s, got %d", channel.ID, interval)
		}
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	expected := []time.Duration{0, 250 * time.Millisecond, 500 * time.Millisecond}
	if len(timerDelays) != len(expected) {
		t.Fatalf("expected %d timer starts, got %d", len(expected), len(timerDelays))
	}
	for i, delay := range expected {
		if timerDelays[i] != delay {
			t.Fatalf("expected delay %v at index %d, got %v", delay, i, timerDelays[i])
		}
	}

	if got := computeTimerStartupStagger(30); got != 5*time.Second {
		t.Fatalf("expected startup stagger to cap at 5s, got %v", got)
	}

	b.cancelCleanupTaskRuntime("guild-1", "inactive-1")
}

func TestRunTimerStartupRestoreStopsForTerminalConfigStates(t *testing.T) {
	tests := []struct {
		name   string
		config *models.Channel
	}{
		{name: "missing config", config: nil},
		{name: "disabled config", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: false, Option: CleanupModeTimer, Interval: 600}},
		{name: "wrong mode", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300}},
		{name: "invalid interval", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: models.TimerCleanupMinimumIntervalSeconds - 1}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				return test.config, nil
			}
			b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
				t.Fatal("channel lookup should not happen for terminal timer restore states")
				return nil, nil
			}
			b.getChannelFn = func(string) (*discordgo.Channel, error) {
				t.Fatal("API lookup should not happen for terminal timer restore states")
				return nil, nil
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("timer startup restore should not retry terminal config states")
				return false
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected timer startup restore to stop for terminal state")
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal timer restore state not to install a runtime")
			}
		})
	}
}

func TestRunTimerStartupRestoreStopsForTerminalLookupErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lookupCalls := 0
			removed := 0
			b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getChannelFn = func(string) (*discordgo.Channel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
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
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal lookup errors should not back off and retry")
				return false
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected timer startup restore to stop for terminal lookup error")
			}
			if lookupCalls != 1 {
				t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
			}
			if removed != 1 {
				t.Fatalf("expected terminal lookup error to retire config once, got %d", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal lookup error not to install a timer runtime")
			}
		})
	}
}

func TestRunTimerStartupRestoreRetiresTerminalLookupFailureWithCurrentGeneration(t *testing.T) {
	b := newTestBot()
	lookupCalls := 0
	removeCalls := 0
	mismatchPathUsed := 0

	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 2,
		}, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			mismatchPathUsed++
			return false, nil
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal lookup errors should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop for terminal lookup error")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt, got %d", removeCalls)
	}
	if mismatchPathUsed != 0 {
		t.Fatal("expected timer startup retirement to use the current persisted generation")
	}
}

func TestRunTimerStartupRestoreRetriesRecoverableLookupErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: terminalChannelLookupError(http.StatusForbidden, 50001, "Missing Access")},
		{name: "forbidden without Discord code", err: &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusForbidden}}},
		{name: "server error", err: &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusInternalServerError}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			var lookupCalls atomic.Int32
			waitObserved := make(chan time.Duration, 1)
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordgo.Channel, error) {
				lookupCalls.Add(1)
				return nil, test.err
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
				b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
			}()

			select {
			case delay := <-waitObserved:
				if delay != timerRetryBaseDelay {
					t.Fatalf("expected retry delay %v, got %v", timerRetryBaseDelay, delay)
				}
			case <-time.After(time.Second):
				t.Fatal("expected recoverable lookup error to enter retry wait")
			}

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected timer startup restore to exit after cleanupWaitFn returned false")
			}
			if got := lookupCalls.Load(); got != 1 {
				t.Fatalf("expected one lookup attempt before retry wait, got %d", got)
			}
		})
	}
}

func TestIsTerminalChannelLookupErrorFallsBackToHTTPStatus(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "not found without Discord code",
			err:  &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusNotFound}},
			want: true,
		},
		{
			name: "forbidden without Discord code",
			err:  &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusForbidden}},
			want: false,
		},
		{
			name: "server error remains retryable",
			err:  &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusInternalServerError}},
			want: false,
		},
		{
			name: "non-rest error remains retryable",
			err:  fmt.Errorf("temporary api failure"),
			want: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isTerminalChannelLookupError(test.err); got != test.want {
				t.Fatalf("expected %v, got %v", test.want, got)
			}
		})
	}
}

func TestRunTimerStartupRestoreStopsOnCancellation(t *testing.T) {
	b := newTestBot()
	waitObserved := make(chan time.Duration, 1)
	getConfigCalls := 0
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		getConfigCalls++
		return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("temporary cache failure")
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("temporary api failure")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitObserved <- delay:
		default:
		}
		<-ctx.Done()
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
	}()

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected timer startup restore to back off by %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to enter retry wait")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop after cancellation")
	}

	if getConfigCalls == 0 {
		t.Fatal("expected timer startup restore to read config before cancellation")
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected cancelled timer startup restore not to install a runtime")
	}
}

func TestRunTimerStartupRestoreKeepsOccupiedDifferentModeRuntime(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	occupiedCancelled := 0
	occupiedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			occupiedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = occupiedTask
	waitObserved := make(chan time.Duration, 1)
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("occupied timer startup restore should not look up the channel before retrying")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("occupied timer startup restore should not fall back to API lookup before retrying")
		return nil, nil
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
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
	}()

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected occupied-slot retry delay %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected occupied timer startup restore to enter retry wait")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop after cleanupWaitFn returned false")
	}
	if occupiedCancelled != 0 {
		t.Fatalf("expected occupied different-mode runtime not to be cancelled, got %d cancellations", occupiedCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != occupiedTask {
		t.Fatalf("expected occupied different-mode runtime to remain registered, got %p", task)
	}
}

func TestRunTimerStartupRestoreDoesNotInstallAfterStopDuringLookup(t *testing.T) {
	b := newTestBot()
	lookupStarted := make(chan struct{})
	releaseLookup := make(chan struct{})
	done := make(chan struct{})

	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-releaseLookup
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "timer-room"}, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}

	go func() {
		defer close(done)
		b.runTimerStartupRestore(b.backgroundContext(), "guild-1", "channel-1", 0)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to begin channel lookup")
	}

	b.Stop()
	close(releaseLookup)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop after shutdown")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected shutdown during restore lookup not to install a timer runtime")
	}
}

func TestRunTimerStartupRestorePreservesGenerationWhenValidationReadFailsAfterLookup(t *testing.T) {
	b := newTestBot()
	lookupCalls := 0
	waitObserved := make(chan struct{}, 1)

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		switch lookupCalls {
		case 1:
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: 2,
			}, nil
		case 2:
			return nil, fmt.Errorf("temporary db error")
		default:
			return nil, fmt.Errorf("unexpected config lookup %d", lookupCalls)
		}
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Name: "timer-room"}, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != time.Hour {
			t.Fatalf("expected restored timer runtime to preserve first sweep delay %v, got %v", time.Hour, delay)
		}
		select {
		case waitObserved <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", time.Hour)
	}()

	select {
	case <-waitObserved:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to launch a replacement runtime")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected timer startup restore to install a runtime after transient validation failure")
	}
	if got := timerCleanupTaskGeneration(task); got != 2 {
		t.Fatalf("expected restored timer runtime generation 2, got %d", got)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore goroutine to return")
	}
}

func TestRestoreTimerCleanupRuntimeIfMissingSkipsCancelledParentContext(t *testing.T) {
	b := newTestBot()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	started := b.restoreTimerCleanupRuntimeIfMissing(ctx, &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}, 600, 0, defaultTimerGeneration)
	if started {
		t.Fatal("expected restore helper to reject cancelled parent context")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected cancelled parent context not to leave a timer runtime registered")
	}
}

func TestRunInactiveStartupRestoreRetriesConfigLookupErrors(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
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
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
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
	go b.runInactiveStartupRestore(ctx, channel.GuildID, channel.ID, 300, &lastActivity)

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

func TestRunInactiveStartupRestoreSkipsSuspendedInactiveSnapshot(t *testing.T) {
	b := newTestBot()
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("suspended inactive snapshot should not re-read config")
		return nil, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("suspended inactive snapshot should not look up the channel")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
		t.Fatal("suspended inactive snapshot should not fall back to API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("suspended inactive snapshot should not wait and retry")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), "guild-1", "channel-1", 300, nil)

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
			b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordgo.Channel, error) {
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
				b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity)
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

func TestRunInactiveStartupRestoreRetriesWhenTerminalLookupRetirementFails(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	lookupCalls := 0
	removeCalls := 0
	waitObserved := make(chan time.Duration, 1)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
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
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity)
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
	lookupCalls := 0
	removeCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordgo.Channel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordgo.Channel, error) {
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
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity)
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

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected terminal inactive retirement miss not to install a runtime")
	}
}

func TestRestoreInactiveCleanupRuntimeIfMissingSkipsCancelledParentContext(t *testing.T) {
	b := newTestBot()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	lastActivity := normalizeTimestamp(time.Now())

	started := b.restoreInactiveCleanupRuntimeIfMissing(ctx, &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}, 300, &lastActivity)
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

func inactiveRearmDecision(interval int) *models.InactiveRearmDecision {
	return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: interval}
}

func newTestBot() *Bot {
	ctx, cancel := context.WithCancel(context.Background())
	return &Bot{cleanupTasks: make(map[string]*CleanupTask), lifecycleCtx: ctx, lifecycleCancel: cancel}
}
