package bot

import (
	stdErrors "errors"
	"testing"

	"poolbot/internal/models"
)

func TestStopCleanupTaskReportsFailureWhenATimerOrInvalidConfigSurvivesTheGuardedDelete(t *testing.T) {
	const taskKey = "guild-1:channel-1"
	replaceConfig := func(persisted **models.Channel) {
		(*persisted).Interval = 1200
		(*persisted).ConfigGeneration++
	}
	deleteConfig := func(persisted **models.Channel) {
		*persisted = nil
	}

	tests := []struct {
		name                 string
		option               string
		taskMode             string
		raceBeforeFirstMiss  func(persisted **models.Channel)
		wantErr              bool
		wantRuntimeCancelled bool
	}{
		{
			name:                "timer config is replaced under the guarded delete",
			option:              CleanupModeTimer,
			taskMode:            CleanupModeTimer,
			raceBeforeFirstMiss: replaceConfig,
			wantErr:             true,
		},
		{
			name:                 "timer config is deleted under the guarded delete",
			option:               CleanupModeTimer,
			taskMode:             CleanupModeTimer,
			raceBeforeFirstMiss:  deleteConfig,
			wantRuntimeCancelled: true,
		},
		{
			name:                "invalid config is replaced under the guarded delete",
			option:              "unsupported",
			taskMode:            CleanupModeInactive,
			raceBeforeFirstMiss: replaceConfig,
			wantErr:             true,
		},
		{
			name:                 "invalid config is deleted under the guarded delete",
			option:               "unsupported",
			taskMode:             CleanupModeInactive,
			raceBeforeFirstMiss:  deleteConfig,
			wantRuntimeCancelled: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			persisted := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: test.option, Interval: 600, ConfigGeneration: 3}
			cancelled := 0
			task := &CleanupTask{ChannelID: "channel-1", Interval: 600, Mode: test.taskMode, generation: 3, cancel: func() { cancelled++ }}
			b.cleanupTasks[taskKey] = task

			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				if persisted == nil {
					return nil, nil
				}
				current := *persisted
				return &current, nil
			}
			guardedDeletes := 0
			guardedDelete := func(matches func(config *models.Channel) bool) (bool, error) {
				guardedDeletes++
				if guardedDeletes == 1 {
					test.raceBeforeFirstMiss(&persisted)
				}
				if persisted == nil || !matches(persisted) {
					return false, nil
				}
				persisted = nil
				return true, nil
			}
			b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(_, _ string, interval int, generation int64) (bool, error) {
				return guardedDelete(func(config *models.Channel) bool {
					return config.Interval == interval && config.ConfigGeneration == generation
				})
			}
			b.removeChannelConfigIfVersionMatchesFn = func(_, _ string, generation, revision int64) (bool, error) {
				return guardedDelete(func(config *models.Channel) bool {
					return config.ConfigGeneration == generation && config.PolicyRevision == revision
				})
			}

			err := b.stopCleanupTask("guild-1", "channel-1")

			if test.wantErr && !stdErrors.Is(err, errCleanupConfigSurvivedStop) {
				t.Fatalf("stopCleanupTask error = %v, want %v while an enabled config survives", err, errCleanupConfigSurvivedStop)
			}
			if !test.wantErr && err != nil {
				t.Fatalf("stopCleanupTask returned error: %v", err)
			}
			if guardedDeletes != 1 {
				t.Fatalf("guarded deletes = %d, want 1 so a concurrently written config is not torn down", guardedDeletes)
			}
			if survived := persisted != nil; survived != test.wantErr {
				t.Fatalf("config survived = %v, want %v", survived, test.wantErr)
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
