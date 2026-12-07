package bot

import (
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestStopCleanupTaskNeverReportsSuccessWhileTheInactiveConfigSurvives(t *testing.T) {
	armedAt := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	laterActivity := armedAt.Add(5 * time.Second)
	const taskKey = "guild-1:channel-1"

	tests := []struct {
		name                 string
		raceBeforeFirstMiss  func(config *models.Channel)
		raceBeforeEveryMiss  func(config *models.Channel)
		wantErr              bool
		wantConfigRemoved    bool
		wantRuntimeCancelled bool
	}{
		{
			name: "purge clears last_activity between the snapshot and the guarded delete",
			raceBeforeFirstMiss: func(config *models.Channel) {
				config.LastActivity = nil
			},
			wantConfigRemoved:    true,
			wantRuntimeCancelled: true,
		},
		{
			name: "a new message advances last_activity between the snapshot and the guarded delete",
			raceBeforeFirstMiss: func(config *models.Channel) {
				config.LastActivity = &laterActivity
				config.ConfigGeneration++
			},
			wantConfigRemoved:    true,
			wantRuntimeCancelled: true,
		},
		{
			name: "config keeps changing under every guarded delete",
			raceBeforeEveryMiss: func(config *models.Channel) {
				advanced := config.LastActivity.Add(time.Second)
				config.LastActivity = &advanced
				config.ConfigGeneration++
			},
			wantErr: true,
		},
		{
			name: "config is replaced by a timer config under the guarded delete",
			raceBeforeFirstMiss: func(config *models.Channel) {
				config.Option = CleanupModeTimer
				config.Interval = 600
				config.LastActivity = nil
				config.ConfigGeneration++
			},
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			initialActivity := armedAt
			persisted := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, ConfigGeneration: 3, LastActivity: &initialActivity}
			cancelled := 0
			task := &CleanupTask{ChannelID: "channel-1", Interval: 300, Mode: CleanupModeInactive, armedAt: normalizeTimePtr(&armedAt), generation: 3, cancel: func() { cancelled++ }}
			b.cleanupTasks[taskKey] = task

			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				if persisted == nil {
					return nil, nil
				}
				current := *persisted
				return &current, nil
			}
			guardedDeletes := 0
			b.removeChannelConfigIfMatchesFn = func(_, _, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				guardedDeletes++
				if guardedDeletes > 16 {
					t.Fatal("expected guarded delete retries to be bounded")
				}
				if persisted == nil {
					return false, nil
				}
				if guardedDeletes == 1 && test.raceBeforeFirstMiss != nil {
					test.raceBeforeFirstMiss(persisted)
				}
				if test.raceBeforeEveryMiss != nil {
					test.raceBeforeEveryMiss(persisted)
				}
				if expectedMode != persisted.Option || expectedInterval != persisted.Interval {
					return false, nil
				}
				if expectedLastActivity != nil && !timestampsEqual(expectedLastActivity, persisted.LastActivity) {
					return false, nil
				}
				persisted = nil
				return true, nil
			}
			b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(string, string, int, int64) (bool, error) {
				t.Error("an inactive disable must not tear down a timer config that replaced it")
				return false, nil
			}
			b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {}

			err := b.stopCleanupTask("guild-1", "channel-1")

			if test.wantErr && err == nil {
				t.Fatal("expected stopCleanupTask to fail while an enabled config survives")
			}
			if !test.wantErr && err != nil {
				t.Fatalf("stopCleanupTask returned error: %v", err)
			}
			if removed := persisted == nil; removed != test.wantConfigRemoved {
				t.Fatalf("config removed = %v, want %v", removed, test.wantConfigRemoved)
			}
			if err == nil && persisted != nil && persisted.Enabled {
				t.Fatal("stopCleanupTask reported success while the config is still enabled")
			}
			if runtimeCancelled := cancelled > 0; runtimeCancelled != test.wantRuntimeCancelled {
				t.Fatalf("runtime cancelled = %v, want %v", runtimeCancelled, test.wantRuntimeCancelled)
			}
			if registered := b.currentCleanupTask(taskKey) == task; registered == test.wantRuntimeCancelled {
				t.Fatalf("runtime still registered = %v, want %v", registered, !test.wantRuntimeCancelled)
			}
		})
	}
}
