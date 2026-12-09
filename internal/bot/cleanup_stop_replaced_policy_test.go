package bot

import (
	stdErrors "errors"
	"testing"
	"time"

	"poolbot/internal/models"
)

func (p *persistedInactiveConfig) removeIfMatches(mode string, interval int, lastActivity *time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.config.Enabled || p.config.Option != mode || p.config.Interval != interval {
		return false
	}
	if lastActivity != nil && !timestampsEqual(lastActivity, p.config.LastActivity) {
		return false
	}
	p.config.Enabled = false
	return true
}

func TestStopCleanupTaskNeverDeletesAPolicyThatReplacedTheOneItObserved(t *testing.T) {
	armedAt := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	laterActivity := armedAt.Add(5 * time.Second)
	reconfiguredAt := armedAt.Add(10 * time.Second)
	const taskKey = "guild-1:channel-1"
	recordActivity := func(config *models.Channel) {
		config.LastActivity = &laterActivity
		config.ConfigGeneration++
	}
	reconfigure := func(interval int) func(config *models.Channel) {
		return func(config *models.Channel) {
			config.Interval = interval
			config.LastActivity = &reconfiguredAt
			config.ConfigGeneration++
			config.PolicyRevision++
		}
	}

	tests := []struct {
		name                     string
		racesBeforeGuardedDelete []func(config *models.Channel)
		wantReplacementInterval  int
		wantGuardedDeletes       int
	}{
		{
			name:                     "the interval is reconfigured before the guarded delete",
			racesBeforeGuardedDelete: []func(*models.Channel){reconfigure(600)},
			wantReplacementInterval:  600,
			wantGuardedDeletes:       1,
		},
		{
			name:                     "the same interval is configured again before the guarded delete",
			racesBeforeGuardedDelete: []func(*models.Channel){reconfigure(300)},
			wantReplacementInterval:  300,
			wantGuardedDeletes:       1,
		},
		{
			name:                     "an activity update and then a reconfiguration land before the retry",
			racesBeforeGuardedDelete: []func(*models.Channel){recordActivity, reconfigure(600)},
			wantReplacementInterval:  600,
			wantGuardedDeletes:       2,
		},
		{
			name:                     "only an activity update lands before the guarded delete",
			racesBeforeGuardedDelete: []func(*models.Channel){recordActivity},
			wantGuardedDeletes:       2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			initialActivity := armedAt
			persisted := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, ConfigGeneration: 3, PolicyRevision: 7, LastActivity: &initialActivity}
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
				if guardedDeletes < len(test.racesBeforeGuardedDelete) {
					test.racesBeforeGuardedDelete[guardedDeletes](persisted)
				}
				guardedDeletes++
				if expectedMode != persisted.Option || expectedInterval != persisted.Interval || !timestampsEqual(expectedLastActivity, persisted.LastActivity) {
					return false, nil
				}
				persisted = nil
				return true, nil
			}
			b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {}

			err := b.stopCleanupTask("guild-1", "channel-1")

			if guardedDeletes != test.wantGuardedDeletes {
				t.Fatalf("guarded deletes = %d, want %d", guardedDeletes, test.wantGuardedDeletes)
			}
			if test.wantReplacementInterval == 0 {
				if err != nil {
					t.Fatalf("stopCleanupTask returned error: %v", err)
				}
				if persisted != nil || cancelled != 1 || b.currentCleanupTask(taskKey) != nil {
					t.Fatalf("expected the observed policy and its runtime to be stopped, got config %+v, %d cancels", persisted, cancelled)
				}
				return
			}

			if !stdErrors.Is(err, errCleanupConfigSurvivedStop) {
				t.Fatalf("stopCleanupTask error = %v, want it to report the surviving replacement", err)
			}
			if persisted == nil || !persisted.Enabled || persisted.Interval != test.wantReplacementInterval || persisted.PolicyRevision != 8 {
				t.Fatalf("persisted config = %+v, want the replacement left intact", persisted)
			}
			if cancelled != 0 || b.currentCleanupTask(taskKey) != task {
				t.Fatalf("expected the stop to leave the runtime alone, got %d cancels", cancelled)
			}
		})
	}
}

func TestInactiveReconfigurationRacingAStopEndsWithTheNewerPolicyArmed(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const taskKey = "guild-1:channel-1"
	lastActivity := now.Add(-time.Minute)
	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "inactive-room"}

	tests := []struct {
		name                         string
		reconfigureBeforeStopsDelete bool
		wantStopErr                  error
	}{
		{name: "the reconfiguration is persisted before the stop's guarded delete", reconfigureBeforeStopsDelete: true, wantStopErr: errCleanupConfigSurvivedStop},
		{name: "the stop's guarded delete lands before the reconfiguration is persisted"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, 300, &lastActivity, nil, nil)
			b := harness.bot
			b.cleanupWaitFn = nil
			stoppedTask := &CleanupTask{ChannelID: target.ID, Interval: 300, Mode: CleanupModeInactive, armedAt: normalizeTimePtr(&lastActivity), generation: 3, cancel: func() {}}
			b.cleanupTasks[taskKey] = stoppedTask

			reconfigured := make(chan struct{})
			b.replaceChannelConfigFn = func(config *models.ChannelConfig, at time.Time) error {
				defer close(reconfigured)
				return harness.persisted.replace(config, at)
			}
			reconfigureErr := make(chan error, 1)
			reconfigureConcurrently := func() {
				go func() {
					reconfigureErr <- b.applyAutoCleanupConfigTarget(t.Context(), target, CleanupModeInactive, 600)
				}()
				<-reconfigured
			}
			guardedDeletes := 0
			b.removeChannelConfigIfMatchesFn = func(_, _, mode string, interval int, expectedLastActivity *time.Time) (bool, error) {
				guardedDeletes++
				if guardedDeletes == 1 && test.reconfigureBeforeStopsDelete {
					reconfigureConcurrently()
				}
				removed := harness.persisted.removeIfMatches(mode, interval, expectedLastActivity)
				if guardedDeletes == 1 && !test.reconfigureBeforeStopsDelete {
					reconfigureConcurrently()
				}
				return removed, nil
			}

			stopErr := b.stopCleanupTask(target.GuildID, target.ID)

			if !stdErrors.Is(stopErr, test.wantStopErr) {
				t.Fatalf("stopCleanupTask error = %v, want %v", stopErr, test.wantStopErr)
			}
			select {
			case err := <-reconfigureErr:
				if err != nil {
					t.Fatalf("applyAutoCleanupConfigTarget returned error: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expected the reconfiguring command to finish once the stop resolved")
			}
			persisted := harness.persisted.snapshot()
			if !persisted.Enabled || persisted.Interval != 600 {
				t.Fatalf("persisted config = %+v, want the reconfigured policy to survive the stop", persisted)
			}
			current := b.currentCleanupTask(taskKey)
			if current == nil || current == stoppedTask || current.Interval != 600 || inactiveCleanupTaskGeneration(current) != persisted.ConfigGeneration {
				t.Fatalf("current runtime = %+v, want one for the reconfigured policy at generation %d", current, persisted.ConfigGeneration)
			}
			select {
			case <-harness.armed:
			case <-time.After(2 * time.Second):
				t.Fatal("expected the reconfigured policy's runtime to be armed")
			}
		})
	}
}
