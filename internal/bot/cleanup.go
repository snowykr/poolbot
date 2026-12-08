package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

var (
	errPartialDelete                     = stdErrors.New("partial delete in cutoff purge")
	errCleanupConfigSurvivedStop         = stdErrors.New("cleanup config is still enabled after stop")
	errInactiveActivityUnverified        = stdErrors.New("inactive channel activity is unverified")
	errInactiveCleanupDenialStateChanged = stdErrors.New("inactive cleanup denial state changed")
	errInactiveCleanupStopOverlap        = stdErrors.New("stop overlaps inactive cleanup validation")
	errInactiveCleanupActivityPending    = stdErrors.New("local inactive cleanup activity is pending or changed")
	errInactiveCleanupClearInterrupted   = stdErrors.New("inactive cleanup clear did not return")
	errInactiveCleanupClearMiss          = stdErrors.New("inactive cleanup clear did not match the persisted arm")
)

const (
	minTimerSweepEvery            = time.Minute
	maxTimerSweepEvery            = 5 * time.Minute
	timerRetryBaseDelay           = 30 * time.Second
	maxTimerRetryDelay            = 5 * time.Minute
	timerStartupStep              = 250 * time.Millisecond
	maxTimerStartupDelay          = 5 * time.Second
	cleanupStopPollInterval       = 10 * time.Millisecond
	defaultTimerGeneration  int64 = 1
)

const (
	inactivePartialDeleteMaxRetries      = 5
	cleanupStopGuardedDeleteAttempts     = 3
	inactiveDowntimeVerificationMaxPages = 10
	bulkDeleteMaxMessageAge              = 14*24*time.Hour - time.Hour
)

var timerCleanupTaskGenerations sync.Map

type cleanupMessageSnapshot struct {
	ID string
}

type inactiveCleanupTaskGenerationStateValue int

const (
	inactiveCleanupTaskGenerationDifferentIdentity inactiveCleanupTaskGenerationStateValue = iota
	inactiveCleanupTaskGenerationStale
	inactiveCleanupTaskGenerationEqual
	inactiveCleanupTaskGenerationFresh
)

func (b *Bot) startInactiveCleanupRuntimeWithGenerationHintTarget(channel cleanupChannelTarget, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generationHint int64) error {
	taskKey := channel.taskKey()
	snapshotLastActivity := normalizeTimePtr(lastActivity)
	if snapshotLastActivity == nil {
		return nil
	}

	parent := b.backgroundContext()
	for parent.Err() == nil {
		currentTask := b.currentCleanupTask(taskKey)
		config, matches, err := b.validateInactiveCleanupStartConfig(parent, channel.GuildID, channel.ID, interval, snapshotLastActivity)
		if parent.Err() != nil {
			return nil
		}
		if err != nil {
			// The legacy write returns a generation hint, not a policy revision.
			// Only the worker's first successful read can authorize this fallback.
			targetGeneration := normalizeInactiveCleanupGeneration(generationHint)
			if targetGeneration == defaultTimerGeneration && observedOwner != nil {
				targetGeneration = inactiveCleanupTaskGeneration(observedOwner)
			}
			installMode := cleanupTaskInstallIfEmpty
			var expectedTask *CleanupTask

			if observedOwner == nil {
				if currentTask != nil {
					return nil
				}
			} else {
				switch inactiveCleanupTaskGenerationStateForPolicy(currentTask, interval, snapshotLastActivity, targetGeneration, 0) {
				case inactiveCleanupTaskGenerationEqual, inactiveCleanupTaskGenerationFresh:
					return nil
				}
				switch currentTask {
				case nil:
				case observedOwner:
					installMode = cleanupTaskReplaceIfCurrent
					expectedTask = observedOwner
				default:
					return nil
				}
			}

			ctx, task, installed := b.installCleanupTaskConditionally(
				b.backgroundContext(),
				taskKey,
				installMode,
				expectedTask,
				func(cancel context.CancelFunc) *CleanupTask {
					return newInactiveCleanupTask(channel.ID, interval, snapshotLastActivity, targetGeneration, cancel)
				},
			)
			if !installed {
				if b.cleanupStopInProgress(taskKey) {
					return nil
				}
				if observedOwner == nil || parent.Err() != nil {
					return nil
				}
				continue
			}

			b.launchInactiveCleanupRuntimeTarget(ctx, channel, taskKey, task)
			return nil
		}
		if !matches || config.PermissionSuspendedAt != nil {
			return nil
		}

		switch inactiveCleanupTaskGenerationStateForPolicy(currentTask, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision) {
		case inactiveCleanupTaskGenerationEqual, inactiveCleanupTaskGenerationFresh:
			return nil
		}

		installMode := cleanupTaskReplaceIfCurrent
		if currentTask == nil {
			installMode = cleanupTaskInstallIfEmpty
		}

		ctx, task, installed := b.installCleanupTaskConditionally(
			b.backgroundContext(),
			taskKey,
			installMode,
			currentTask,
			func(cancel context.CancelFunc) *CleanupTask {
				return newInactiveCleanupTaskFromConfig(channel.ID, config, cancel)
			},
		)
		if !installed {
			if b.cleanupStopInProgress(taskKey) {
				return nil
			}
			if b.backgroundContext().Err() != nil {
				return nil
			}
			continue
		}

		b.launchInactiveCleanupRuntimeTarget(ctx, channel, taskKey, task)
		return nil
	}
	return nil
}

func (b *Bot) newCleanupTaskContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(parent)
}

func (b *Bot) newInactiveCleanupTaskContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := b.newCleanupTaskContext(parent)
	lifecycle := b.backgroundContext()
	if lifecycle.Done() == nil || lifecycle.Done() == parent.Done() {
		return ctx, cancel
	}
	// A scoped caller may not descend from the lifecycle context. Stop must
	// still cancel a blocked read before joining tracked inactive work.
	stop := context.AfterFunc(lifecycle, cancel)
	if lifecycle.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}
}

type cleanupTaskInstallMode int

const (
	cleanupTaskInstallIfEmpty cleanupTaskInstallMode = iota
	cleanupTaskReplaceIfCurrent
)

func (b *Bot) currentCleanupTask(taskKey string) *CleanupTask {
	b.cleanupTasksMux.RLock()
	defer b.cleanupTasksMux.RUnlock()

	return b.cleanupTasks[taskKey]
}

func (b *Bot) beginCleanupStop(taskKey string) {
	b.cleanupTasksMux.Lock()
	defer b.cleanupTasksMux.Unlock()
	if b.cleanupTaskStops == nil {
		b.cleanupTaskStops = make(map[string]int)
	}
	b.cleanupTaskStops[taskKey]++
	if task := b.cleanupTasks[taskKey]; task != nil && task.Mode == CleanupModeInactive {
		task.stopSequence++
	}
}

func (b *Bot) endCleanupStop(taskKey string) {
	b.cleanupTasksMux.Lock()
	defer b.cleanupTasksMux.Unlock()
	if b.cleanupTaskStops == nil {
		return
	}
	remaining := b.cleanupTaskStops[taskKey] - 1
	if remaining <= 0 {
		delete(b.cleanupTaskStops, taskKey)
		return
	}
	b.cleanupTaskStops[taskKey] = remaining
}

func (b *Bot) cleanupStopInProgress(taskKey string) bool {
	b.cleanupTasksMux.RLock()
	defer b.cleanupTasksMux.RUnlock()
	return b.cleanupTaskStops != nil && b.cleanupTaskStops[taskKey] > 0
}

func (b *Bot) installCleanupTaskConditionally(
	parent context.Context,
	taskKey string,
	mode cleanupTaskInstallMode,
	expectedTask *CleanupTask,
	buildTask func(cancel context.CancelFunc) *CleanupTask,
) (context.Context, *CleanupTask, bool) {
	ctx, cancel := b.newCleanupTaskContext(parent)
	task := buildTask(cancel)

	var displacedTask *CleanupTask

	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	switch {
	case ctx.Err() != nil:
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return nil, nil, false
	case b.cleanupTaskStops != nil && b.cleanupTaskStops[taskKey] > 0:
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return nil, nil, false
	case mode == cleanupTaskInstallIfEmpty && exists:
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return nil, nil, false
	case mode == cleanupTaskReplaceIfCurrent && currentTask != expectedTask:
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return nil, nil, false
	}

	displacedTask = currentTask
	b.setCleanupTaskLocked(taskKey, task)
	if b.afterConditionalCleanupTaskSetFn != nil {
		b.afterConditionalCleanupTaskSetFn(taskKey, task)
	}
	if ctx.Err() != nil {
		if mode == cleanupTaskReplaceIfCurrent && displacedTask != nil {
			b.setCleanupTaskLocked(taskKey, displacedTask)
		} else {
			delete(b.cleanupTasks, taskKey)
		}
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return nil, nil, false
	}
	b.cleanupTasksMux.Unlock()

	if displacedTask != nil && displacedTask.cancel != nil {
		displacedTask.cancel()
	}
	clearTimerCleanupTaskGeneration(displacedTask)

	return ctx, task, true
}

func (b *Bot) validateInactiveCleanupStartConfig(ctx context.Context, guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time) (*models.Channel, bool, error) {
	if snapshotLastActivity == nil {
		return nil, false, nil
	}

	config, err := b.getInactiveCleanupChannelConfig(ctx, guildID, channelID)
	if err != nil {
		return nil, false, err
	}
	if config == nil || !config.Enabled {
		return nil, false, nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return nil, false, nil
	}
	if normalizedMode != CleanupModeInactive || config.Interval != snapshotInterval {
		return nil, false, nil
	}
	if config.LastActivity == nil {
		return nil, false, nil
	}
	if !timestampsEqual(config.LastActivity, snapshotLastActivity) {
		return nil, false, nil
	}

	return config, true, nil
}

func (b *Bot) validateTimerCleanupStartConfig(guildID, channelID string, snapshotInterval int) (*models.Channel, bool, error) {
	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return nil, false, err
	}
	if config == nil || !config.Enabled {
		return nil, false, nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return nil, false, nil
	}
	if normalizedMode != CleanupModeTimer || config.Interval != snapshotInterval {
		return nil, false, nil
	}

	return config, true, nil
}

func (b *Bot) resolveTimerCleanupGenerationForRestore(guildID, channelID string, interval int, generationHint int64) int64 {
	generationHint = normalizeTimerGeneration(generationHint)
	if b.getChannelConfigFn == nil && b.db == nil {
		return generationHint
	}

	config, matches, err := b.validateTimerCleanupStartConfig(guildID, channelID, interval)
	if err != nil || !matches {
		return generationHint
	}

	return normalizeTimerGeneration(config.ConfigGeneration)
}

func (b *Bot) isExpectedTimerCleanupConfig(guildID, channelID string, expectedInterval int, expectedGeneration int64) (bool, bool) {
	if b.getChannelConfigFn == nil && b.db == nil {
		return false, false
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return false, false
	}
	if config == nil || !config.Enabled {
		return false, true
	}

	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return false, true
	}
	if mode != CleanupModeTimer || config.Interval != expectedInterval {
		return false, true
	}

	return normalizeTimerGeneration(config.ConfigGeneration) == normalizeTimerGeneration(expectedGeneration), true
}

func normalizeInactiveCleanupGeneration(generation int64) int64 {
	return normalizeTimerGeneration(generation)
}

func inactiveCleanupTaskGeneration(task *CleanupTask) int64 {
	if task == nil || task.Mode != CleanupModeInactive {
		return 0
	}

	return normalizeInactiveCleanupGeneration(task.generation)
}

func newInactiveCleanupTask(channelID string, interval int, armedAt *time.Time, generation int64, cancel context.CancelFunc) *CleanupTask {
	return &CleanupTask{
		ChannelID:  channelID,
		Interval:   interval,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(armedAt),
		generation: normalizeInactiveCleanupGeneration(generation),
		cancel:     cancel,
	}
}

func newInactiveCleanupTaskFromConfig(channelID string, config *models.Channel, cancel context.CancelFunc) *CleanupTask {
	task := newInactiveCleanupTask(channelID, config.Interval, config.LastActivity, config.ConfigGeneration, cancel)
	task.policyRevision = config.PolicyRevision
	return task
}

func inactiveCleanupTaskGenerationStateForPolicy(task *CleanupTask, interval int, armedAt *time.Time, generation, policyRevision int64) inactiveCleanupTaskGenerationStateValue {
	if task == nil || task.policyRevision != policyRevision {
		return inactiveCleanupTaskGenerationDifferentIdentity
	}
	return inactiveCleanupTaskGenerationState(task, interval, armedAt, generation)
}

func matchesInactiveCleanupTaskPolicy(task *CleanupTask, config *models.Channel) bool {
	return inactiveCleanupTaskGenerationStateForPolicy(task, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision) == inactiveCleanupTaskGenerationEqual
}

// This unscoped comparison is also used by legacy generation-only seams.
// Config-derived decisions must use inactiveCleanupTaskGenerationStateForPolicy.
func inactiveCleanupTaskGenerationState(task *CleanupTask, interval int, armedAt *time.Time, generation int64) inactiveCleanupTaskGenerationStateValue {
	if task == nil || task.Mode != CleanupModeInactive || task.Interval != interval || !timestampsEqual(task.armedAt, armedAt) {
		return inactiveCleanupTaskGenerationDifferentIdentity
	}

	taskGeneration := inactiveCleanupTaskGeneration(task)
	targetGeneration := normalizeInactiveCleanupGeneration(generation)
	switch {
	case taskGeneration < targetGeneration:
		return inactiveCleanupTaskGenerationStale
	case taskGeneration > targetGeneration:
		return inactiveCleanupTaskGenerationFresh
	default:
		return inactiveCleanupTaskGenerationEqual
	}
}

func matchesInactiveCleanupTask(task *CleanupTask, interval int, armedAt *time.Time, generation int64) bool {
	return inactiveCleanupTaskGenerationState(task, interval, armedAt, generation) == inactiveCleanupTaskGenerationEqual
}

func (b *Bot) inactiveCleanupConfigMatchesCurrent(guildID, channelID string, interval int, lastActivity *time.Time, generation int64) (bool, error) {
	if lastActivity == nil {
		return false, nil
	}
	if b.getChannelConfigFn == nil && b.db == nil {
		return true, nil
	}

	_, matches, err := b.currentInactiveSnapshotConfig(guildID, channelID, interval, lastActivity, generation)
	if err != nil {
		return false, err
	}

	return matches, nil
}

func normalizeTimerGeneration(generation int64) int64 {
	if generation < defaultTimerGeneration {
		return defaultTimerGeneration
	}

	return generation
}

func setTimerCleanupTaskGeneration(task *CleanupTask, generation int64) {
	if task == nil || task.Mode != CleanupModeTimer {
		return
	}

	timerCleanupTaskGenerations.Store(task, normalizeTimerGeneration(generation))
}

func timerCleanupTaskGeneration(task *CleanupTask) int64 {
	if task == nil || task.Mode != CleanupModeTimer {
		return 0
	}

	if generation, ok := timerCleanupTaskGenerations.Load(task); ok {
		storedGeneration, ok := generation.(int64)
		if ok {
			return normalizeTimerGeneration(storedGeneration)
		}
	}

	return defaultTimerGeneration
}

func clearTimerCleanupTaskGeneration(task *CleanupTask) {
	if task == nil {
		return
	}

	timerCleanupTaskGenerations.Delete(task)
}

func newTimerCleanupTask(channelID string, interval int, generation int64, cancel context.CancelFunc) *CleanupTask {
	task := &CleanupTask{
		ChannelID: channelID,
		Interval:  interval,
		Mode:      CleanupModeTimer,
		cancel:    cancel,
	}
	setTimerCleanupTaskGeneration(task, generation)

	return task
}

func matchesTimerCleanupTask(task *CleanupTask, interval int, generation int64) bool {
	return task != nil && task.Mode == CleanupModeTimer && task.Interval == interval && timerCleanupTaskGeneration(task) == normalizeTimerGeneration(generation)
}

func (b *Bot) restartInactiveCleanupRuntimeIfCurrentTarget(channel cleanupChannelTarget, interval int, lastActivity *time.Time, generation int64, expectedTask *CleanupTask) (bool, error) {
	return b.restartInactiveCleanupRuntimeForPolicy(b.backgroundContext(), channel, interval, lastActivity, generation, 0, expectedTask)
}

func (b *Bot) restartInactiveCleanupRuntimeForPolicy(ctx context.Context, channel cleanupChannelTarget, interval int, lastActivity *time.Time, generation, policyRevision int64, expectedTask *CleanupTask) (bool, error) {
	if ctx.Err() != nil || lastActivity == nil {
		return false, nil
	}
	config, matches, err := b.currentInactiveSnapshotConfigForPolicy(ctx, channel.GuildID, channel.ID, interval, lastActivity, generation, policyRevision)
	if err != nil {
		return false, err
	}
	if ctx.Err() != nil || !matches || config.PermissionSuspendedAt != nil {
		return false, nil
	}
	return b.installInactiveCleanupRuntime(b.backgroundContext(), channel, config, expectedTask), nil
}

// installInactiveCleanupRuntime is the owner-local half of an exact policy read.
// The caller must supply a freshly validated enabled inactive policy.
func (b *Bot) installInactiveCleanupRuntime(parent context.Context, channel cleanupChannelTarget, config *models.Channel, expectedTask *CleanupTask) bool {
	taskKey := channel.taskKey()
	if config.LastActivity == nil {
		return false
	}
	ctx, cancel := b.newInactiveCleanupTaskContext(parent)
	task := newInactiveCleanupTaskFromConfig(channel.ID, config, cancel)
	var displacedTask *CleanupTask

	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	switch {
	case ctx.Err() != nil:
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	case b.cleanupTaskStops[taskKey] > 0:
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	case expectedTask == nil && exists:
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	case expectedTask != nil && (!exists || currentTask != expectedTask || currentTask.Mode != CleanupModeInactive):
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	case expectedTask != nil:
		switch inactiveCleanupTaskGenerationStateForPolicy(currentTask, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision) {
		case inactiveCleanupTaskGenerationEqual, inactiveCleanupTaskGenerationFresh:
			b.cleanupTasksMux.Unlock()
			cancel()
			return false
		}
	}
	displacedTask = currentTask
	b.setCleanupTaskLocked(taskKey, task)
	if b.afterConditionalCleanupTaskSetFn != nil {
		b.afterConditionalCleanupTaskSetFn(taskKey, task)
	}
	if ctx.Err() != nil {
		if displacedTask != nil {
			b.setCleanupTaskLocked(taskKey, displacedTask)
		} else {
			delete(b.cleanupTasks, taskKey)
		}
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	}
	b.cleanupTasksMux.Unlock()

	if displacedTask != nil && displacedTask.cancel != nil {
		displacedTask.cancel()
	}

	return b.launchInactiveCleanupRuntimeTarget(ctx, channel, taskKey, task)
}

func (b *Bot) restoreInactiveCleanupRuntimeIfMissingTarget(parent context.Context, channel cleanupChannelTarget, interval int, lastActivity *time.Time, generation int64) bool {
	return b.restoreInactiveCleanupRuntimeIfMissingForPolicy(parent, channel, interval, lastActivity, generation, 0)
}

func (b *Bot) restoreInactiveCleanupRuntimeIfMissingForPolicy(parent context.Context, channel cleanupChannelTarget, interval int, lastActivity *time.Time, generation, policyRevision int64) bool {
	taskKey := channel.taskKey()
	if parent.Err() != nil || lastActivity == nil {
		return false
	}
	config, matches, err := b.currentInactiveSnapshotConfigForPolicy(parent, channel.GuildID, channel.ID, interval, lastActivity, generation, policyRevision)
	if err != nil || !matches || config.PermissionSuspendedAt != nil {
		return false
	}

	ctx, cancel := b.newInactiveCleanupTaskContext(parent)
	task := newInactiveCleanupTaskFromConfig(channel.ID, config, cancel)
	task.armedFromPersistedActivity = true

	b.cleanupTasksMux.Lock()
	if ctx.Err() != nil {
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	}
	if b.cleanupTaskStops != nil && b.cleanupTaskStops[taskKey] > 0 {
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	}
	if _, exists := b.cleanupTasks[taskKey]; exists {
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	}
	b.setCleanupTaskLocked(taskKey, task)
	if b.afterConditionalCleanupTaskSetFn != nil {
		b.afterConditionalCleanupTaskSetFn(taskKey, task)
	}
	if ctx.Err() != nil {
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	}
	b.cleanupTasksMux.Unlock()

	return b.launchInactiveCleanupRuntimeTarget(ctx, channel, taskKey, task)
}

type inactiveCleanupRun struct {
	channel        cleanupChannelTarget
	taskKey        string
	task           *CleanupTask
	policyRevision int64
}

func (b *Bot) launchInactiveCleanupRuntimeTarget(ctx context.Context, channel cleanupChannelTarget, taskKey string, task *CleanupTask) bool {
	canRun := func() bool {
		return ctx.Err() == nil && b.backgroundContext().Err() == nil && b.isCleanupTaskCurrent(taskKey, task)
	}
	if canRun() && b.goBackground("inactive_cleanup_runtime", func() {
		defer b.discardCurrentCleanupTask(taskKey, task)
		armedLastActivity := task.armedAt
		run := inactiveCleanupRun{channel: channel, taskKey: taskKey, task: task}

		for {
			if !canRun() {
				return
			}
			dbConfig, err := b.getInactiveCleanupChannelConfig(ctx, channel.GuildID, channel.ID)
			if !canRun() {
				return
			}
			if err != nil {
				logger.Warn("Retrying inactive cleanup startup validation for channel %s after config lookup failed: %v", channel.Name, err)
				if !b.waitForCleanupDelay(ctx, PageSleep) {
					logger.Debug("Cleanup task cancelled for channel %s", channel.Name)
					return
				}
				continue
			}
			if dbConfig == nil || !dbConfig.Enabled {
				logger.Error("Cleanup task goroutine started but DB state is invalid for channel %s: config=%+v",
					channel.Name, dbConfig)
				return
			}

			normalizedMode, err := normalizePersistedCleanupConfig(dbConfig.Option, dbConfig.Interval)
			if err != nil || normalizedMode != CleanupModeInactive {
				logger.Warn("Inactive cleanup task goroutine started with non-inactive DB state for channel %s: err=%v, mode=%v",
					channel.Name, err, dbConfig.Option)
				return
			}
			if dbConfig.Interval != task.Interval {
				logger.Warn("Inactive cleanup task goroutine started with mismatched interval for channel %s: expected=%d got=%d",
					channel.Name, task.Interval, dbConfig.Interval)
				return
			}
			if armedLastActivity == nil || !timestampsEqual(dbConfig.LastActivity, armedLastActivity) {
				logger.Warn("Inactive cleanup task goroutine started with mismatched last_activity for channel %s", channel.Name)
				return
			}
			if dbConfig.PermissionSuspendedAt != nil ||
				(task.policyRevision != 0 && task.policyRevision != dbConfig.PolicyRevision) ||
				normalizeInactiveCleanupGeneration(dbConfig.ConfigGeneration) != inactiveCleanupTaskGeneration(task) {
				return
			}
			run.policyRevision = dbConfig.PolicyRevision
			break
		}

		verifiedAttempts := 0
		if task.armedFromPersistedActivity {
			failures := 0
			verified := b.persistedActivityIsStillNewest(ctx, run, &failures)
			if verified == nil {
				return
			}
			verifiedAttempts = verified.DeniedAttempts
		}

		delay := computeInactiveCleanupDelayAt(b.cleanupNow(), task.Interval, armedLastActivity)
		if b.afterInactiveStartupDelayComputedFn != nil {
			b.afterInactiveStartupDelayComputedFn(taskKey, task, delay)
		}
		logger.Debug("Starting cleanup task for channel %s with delay %v", channel.Name, delay)

		timer := time.NewTimer(delay)
		defer timer.Stop()

		select {
		case <-timer.C:
			if canRun() {
				purgeCutoff := b.cleanupNow().UTC().Truncate(time.Millisecond)
				b.runInactivePurgeUntilSettled(ctx, run, purgeCutoff, verifiedAttempts)
			}
		case <-ctx.Done():
			// Drain timer if not fired
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			logger.Debug("Cleanup task cancelled for channel %s", channel.Name)
		}
	}) {
		return true
	}
	b.discardCurrentCleanupTask(taskKey, task)
	return false
}

func (b *Bot) persistedActivityIsStillNewest(ctx context.Context, run inactiveCleanupRun, failures *int) *models.Channel {
	channel, task := run.channel, run.task
	for {
		observed := b.waitForInactiveCleanupRunReady(ctx, run, failures)
		if observed == nil {
			return nil
		}

		var missedActivity *time.Time
		var err error
		if b.inactiveActivity != nil {
			var verified bool
			verified, err = b.verifyInactiveActivityHistory(ctx, channel, *observed, func(scope *models.Channel) (bool, error) {
				current, err := b.currentInactiveCleanupRoundConfig(ctx, run, scope)
				return current != nil && sameInactiveActivityPolicy(current, scope) && timestampsEqual(current.LastActivity, scope.LastActivity), err
			})
			if err == nil {
				if verified {
					return observed
				}
				return nil
			}
		} else {
			// Nil-fence staging fixtures use the legacy history and refresh seams.
			shouldContinue := func() (bool, error) {
				config, err := b.currentInactiveCleanupRoundConfig(ctx, run, observed)
				if err != nil {
					return false, &cleanupMessageDispatchRejected{cause: err}
				}
				return config != nil, nil
			}
			missedActivity, err = b.newestHumanActivityInChannel(ctx, channel, task.armedAt, nil, shouldContinue)
			if ctx.Err() != nil {
				return nil
			}
			if err == nil {
				var current bool
				current, err = shouldContinue()
				if err == nil && !current {
					return nil
				}
			}
		}
		if b.handoffTerminalInactiveCleanupRound(channel, observed, err) || ctx.Err() != nil {
			return nil
		}
		if err == nil {
			if missedActivity == nil || !missedActivity.After(*task.armedAt) {
				return observed
			}
			if err = b.refreshInactiveLastActivity(channel.GuildID, channel.ID, missedActivity); err == nil {
				for {
					if ctx.Err() != nil || !b.isCleanupTaskCurrent(run.taskKey, task) {
						return nil
					}
					_, stillArmed, revalidateErr := b.currentInactiveSnapshotConfigForPolicy(ctx, channel.GuildID, channel.ID, task.Interval, task.armedAt, inactiveCleanupTaskGeneration(task), run.policyRevision)
					if revalidateErr != nil {
						logger.Warn("Retrying inactive cleanup activity confirmation for channel %s: %v", channel.Name, revalidateErr)
						if !b.waitForInactiveCleanupRetry(ctx, failures) {
							return nil
						}
						continue
					}
					if !stillArmed {
						b.discardCurrentCleanupTask(run.taskKey, task)
						b.maybeRestoreCleanupRuntimeAfterStopFailure(channel.GuildID, channel.ID, run.taskKey, task, nil)
						return nil
					}
					err = fmt.Errorf("newer activity at %s was not persisted", missedActivity.Format(time.RFC3339Nano))
					break
				}
			}
		} else if stdErrors.Is(err, errInactiveCleanupDenialStateChanged) {
			continue
		} else {
			switch classifyInactiveCleanupRequestFailure(err) {
			case discordRequestFailureAccessDenied:
				logger.Warn("Permission denied verifying missed activity in channel %s: %v", channel.Name, err)
				if !b.recordInactiveCleanupRoundDenial(ctx, run, observed) {
					return nil
				}
				continue
			case discordRequestFailureChannelGone:
				_, retireErr := b.retireTerminalInactiveCleanupTask(channel.GuildID, channel.ID, run.taskKey, task)
				if retireErr == nil {
					logger.Warn("Stopping inactive cleanup restore for channel %s because the channel no longer exists: %v", channel.Name, err)
					return nil
				}
				err = retireErr
			}
		}
		logger.Warn("Retrying inactive cleanup restore for channel %s before arming from persisted activity: %v", channel.Name, err)
		if !b.waitForInactiveCleanupRetry(ctx, failures) {
			return nil
		}
	}
}

func (b *Bot) newestHumanActivityInChannel(ctx context.Context, channel cleanupChannelTarget, persistedLastActivity *time.Time, dispatch *cleanupMessageDispatch, shouldContinue func() (bool, error)) (*time.Time, error) {
	beforeID := ""
	for page := 0; persistedLastActivity != nil || page < inactiveDowntimeVerificationMaxPages; page++ {
		if page > 0 && !b.waitForCleanupDelay(ctx, PageSleep) {
			return nil, fmt.Errorf("stopped paging newest messages: %w", errInactiveActivityUnverified)
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if shouldContinue != nil {
			proceed, err := shouldContinue()
			if err != nil || !proceed {
				return nil, err
			}
		}
		messages, err := b.fetchChannelMessagesPageWithDispatch(dispatch, channel, beforeID)
		if err != nil {
			return nil, fmt.Errorf("failed to fetch newest messages: %w", err)
		}

		var newestHuman, oldest *time.Time
		oldestID := ""
		for _, message := range messages {
			if !hasMessageID(message) {
				continue
			}
			postedAt, err := messageSnowflakeTimestamp(messageID(message))
			if err != nil {
				continue
			}
			postedAt = normalizeTimestamp(postedAt)
			if oldest == nil || postedAt.Before(*oldest) {
				oldest = &postedAt
				oldestID = messageID(message)
			}
			if messageAuthorIsBot(message) || (dispatch != nil && !hasMessageAuthor(message)) {
				continue
			}
			if newestHuman == nil || postedAt.After(*newestHuman) {
				newestHuman = &postedAt
			}
		}

		if newestHuman != nil {
			return newestHuman, nil
		}
		if len(messages) < MessageFetchBatchSize {
			return nil, nil
		}
		if oldest == nil {
			break
		}
		if persistedLastActivity != nil && !oldest.After(*persistedLastActivity) {
			return nil, nil
		}
		beforeID = oldestID
	}

	return nil, fmt.Errorf("no human message found while paging newest messages: %w", errInactiveActivityUnverified)
}

func (b *Bot) persistedInactiveCleanupConfigMatches(guildID, channelID string, interval int, lastActivity *time.Time, generation int64) (bool, error) {
	if lastActivity == nil {
		return b.suspendedInactiveCleanupConfigMatchesCurrent(guildID, channelID, interval, generation)
	}

	return b.inactiveCleanupConfigMatchesCurrent(guildID, channelID, interval, lastActivity, generation)
}

func (b *Bot) suspendedInactiveCleanupConfigMatchesCurrent(guildID, channelID string, interval int, generation int64) (bool, error) {
	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return false, fmt.Errorf("failed to get channel config for suspended inactive validation: %w", err)
	}
	if config == nil || !config.Enabled || config.LastActivity != nil {
		return false, nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil || normalizedMode != CleanupModeInactive || config.Interval != interval {
		return false, nil
	}

	return normalizeInactiveCleanupGeneration(config.ConfigGeneration) == normalizeInactiveCleanupGeneration(generation), nil
}

func (b *Bot) runInactivePurgeUntilSettled(ctx context.Context, run inactiveCleanupRun, purgeCutoff time.Time, verifiedAttempts int) {
	channel, task := run.channel, run.task
	failures := 0
	partialDeleteRetries := 0

	for {
		observed := b.waitForInactiveCleanupRunReady(ctx, run, &failures)
		if observed == nil {
			return
		}
		if observed.DeniedAttempts != verifiedAttempts {
			observed = b.persistedActivityIsStillNewest(ctx, run, &failures)
			if observed == nil {
				return
			}
			verifiedAttempts = observed.DeniedAttempts
		}

		logger.Info("Executing scheduled cleanup for channel %s", channel.Name)
		err := b.executeInactiveCleanupTarget(ctx, run, purgeCutoff, observed)
		if err == nil {
			return
		}
		requestErr := err
		var interrupted *inactiveCleanupDeletesInterrupted
		if stdErrors.As(err, &interrupted) {
			requestErr = interrupted.denial
		}
		if b.handoffTerminalInactiveCleanupRound(channel, observed, requestErr) || ctx.Err() != nil {
			return
		}
		if stdErrors.Is(err, errInactiveCleanupDenialStateChanged) {
			continue
		}
		if stdErrors.Is(err, errInactiveCleanupClearMiss) {
			// The SQL predicate includes denial state; a miss need not mean the
			// current owner or its arm is obsolete. Revalidate before retiring it.
			config, readErr := b.currentInactiveCleanupRun(ctx, run)
			if readErr == nil && (config == nil || config.PermissionSuspendedAt != nil) {
				return
			}
			if readErr != nil {
				logger.Warn("Retrying inactive cleanup for channel %s after clear miss and config lookup failed: %v", channel.Name, readErr)
			}
			if !b.waitForInactiveCleanupRetry(ctx, &failures) {
				return
			}
			continue
		}

		switch classifyInactiveCleanupRequestFailure(requestErr) {
		case discordRequestFailureAccessDenied:
			logger.Warn("Permission denied executing inactive cleanup for channel %s: %v", channel.Name, requestErr)
			if !b.recordInactiveCleanupRoundDenial(ctx, run, observed) {
				return
			}
			continue
		case discordRequestFailureChannelGone:
			retired, retireErr := b.retireTerminalInactiveCleanupTask(channel.GuildID, channel.ID, run.taskKey, task)
			if retireErr == nil {
				logger.Warn("Stopping inactive cleanup for channel %s after terminal failure (persisted config retired: %t): %v", channel.Name, retired, err)
				return
			}
			err = retireErr
		}

		if stdErrors.Is(err, errInactiveCleanupActivityPending) {
			// Local activity is not a failed Discord operation. Keep the round's
			// owner and retry budget while the admitted work settles.
			if !b.waitForCleanupDelay(ctx, timerRetryBaseDelay) {
				return
			}
			continue
		}
		logger.Error("Failed to execute cleanup for channel %s: %v", channel.Name, err)
		if stdErrors.Is(err, errPartialDelete) {
			if partialDeleteRetries >= inactivePartialDeleteMaxRetries {
				return
			}
			partialDeleteRetries++
		}
		if !b.waitForInactiveCleanupRetry(ctx, &failures) {
			logger.Debug("Cleanup task cancelled for channel %s", channel.Name)
			return
		}
	}
}

func classifyInactiveCleanupRequestFailure(err error) discordRequestFailure {
	var rejected *cleanupMessageDispatchRejected
	if stdErrors.As(err, &rejected) {
		return discordRequestFailureRetryable
	}
	return classifyDiscordRequestFailure(err)
}

func (b *Bot) waitForInactiveCleanupRetry(ctx context.Context, failures *int) bool {
	if ctx.Err() != nil {
		return false
	}
	delay := computeTimerRetryDelay(*failures)
	*failures = *failures + 1
	return b.waitForCleanupDelay(ctx, delay)
}

func (b *Bot) currentInactiveCleanupRun(ctx context.Context, run inactiveCleanupRun) (*models.Channel, error) {
	config, err := b.inactiveCleanupRunConfig(ctx, run.channel.GuildID, run.channel.ID, run.taskKey, run.task, run.task.armedAt)
	if config != nil && config.PolicyRevision != run.policyRevision {
		return nil, nil
	}
	return config, err
}

func (b *Bot) waitForInactiveCleanupRunReady(ctx context.Context, run inactiveCleanupRun, failures *int) *models.Channel {
	for b.waitForCleanupTaskStopResolution(ctx, run.taskKey, run.task) {
		config, err := b.currentInactiveCleanupRun(ctx, run)
		if err != nil {
			logger.Warn("Retrying inactive cleanup for channel %s after config lookup failed: %v", run.channel.Name, err)
			if !b.waitForInactiveCleanupRetry(ctx, failures) {
				return nil
			}
			continue
		}
		if config == nil || config.PermissionSuspendedAt != nil {
			return nil
		}
		if config.DeniedRetryAt != nil {
			if delay := config.DeniedRetryAt.Sub(b.cleanupNow()); delay > 0 {
				if !b.waitForCleanupDelay(ctx, delay) {
					return nil
				}
				continue
			}
		}
		return config
	}
	return nil
}

func (b *Bot) currentInactiveCleanupRoundConfig(ctx context.Context, run inactiveCleanupRun, observed *models.Channel) (*models.Channel, error) {
	config, err := b.currentInactiveCleanupRun(ctx, run)
	if err != nil || config == nil {
		return nil, err
	}
	if err := b.checkInactiveCleanupRoundPolicy(config, observed); err != nil {
		return nil, err
	}
	return config, nil
}

func (b *Bot) checkInactiveCleanupRoundPolicy(config, observed *models.Channel) error {
	if config.PermissionSuspendedAt != nil || config.DeniedAttempts != observed.DeniedAttempts || !timestampsEqual(config.DeniedRetryAt, observed.DeniedRetryAt) {
		return errInactiveCleanupDenialStateChanged
	}
	if config.DeniedRetryAt != nil && b.cleanupNow().Before(*config.DeniedRetryAt) {
		return errInactiveCleanupDenialStateChanged
	}
	return nil
}

func (b *Bot) recordInactiveCleanupRoundDenial(ctx context.Context, run inactiveCleanupRun, observed *models.Channel) bool {
	failures := 0
	for ctx.Err() == nil && b.waitForCleanupTaskStopResolution(ctx, run.taskKey, run.task) {
		// Recheck outside the REST limiter, after any stop wait and before each write.
		config, err := b.currentInactiveCleanupRoundConfig(ctx, run, observed)
		if stdErrors.Is(err, errInactiveCleanupDenialStateChanged) {
			return true
		}
		if ctx.Err() != nil || (err == nil && config == nil) {
			return false
		}
		if err != nil {
			logger.Warn("Retrying permission denial validation for inactive channel %s: %v", run.channel.Name, err)
			if !b.waitForInactiveCleanupRetry(ctx, &failures) {
				return false
			}
			continue
		}
		updated, err := b.recordCleanupPermissionDenial(ctx, observed)
		if err == nil {
			if updated != nil && updated.PermissionSuspendedAt != nil {
				logger.Warn("Suspending inactive cleanup for channel %s after %d permission denials", run.channel.Name, updated.DeniedAttempts)
				return false
			}
			// A CAS miss also returns to the persisted eligibility check, not to this write.
			return true
		}
		logger.Warn("Retrying permission denial recording for inactive channel %s: %v", run.channel.Name, err)
		if !b.waitForInactiveCleanupRetry(ctx, &failures) {
			return false
		}
	}
	return false
}

func computeInactiveCleanupDelayAt(now time.Time, interval int, lastActivity *time.Time) time.Duration {
	if lastActivity == nil {
		return time.Duration(interval) * time.Second
	}

	now = now.UTC()
	elapsed := now.Sub(*lastActivity)
	remaining := time.Duration(interval)*time.Second - elapsed
	if remaining > 0 {
		return remaining
	}

	return 0
}

func (b *Bot) startTimerCleanupTaskWithGenerationHintTarget(channel cleanupChannelTarget, interval int, firstSweepDelay time.Duration, observedOwner *CleanupTask, generationHint int64) error {
	taskKey := channel.taskKey()

	for {
		config, matches, err := b.validateTimerCleanupStartConfig(channel.GuildID, channel.ID, interval)
		if err != nil {
			targetGeneration := normalizeTimerGeneration(generationHint)
			if targetGeneration == defaultTimerGeneration && observedOwner != nil {
				targetGeneration = timerCleanupTaskGeneration(observedOwner)
			}

			currentTask := b.currentCleanupTask(taskKey)
			installMode := cleanupTaskInstallIfEmpty
			var expectedTask *CleanupTask

			if observedOwner == nil {
				if currentTask != nil {
					return nil
				}
			} else {
				if matchesTimerCleanupTask(currentTask, interval, targetGeneration) {
					return nil
				}
				switch currentTask {
				case nil:
				case observedOwner:
					installMode = cleanupTaskReplaceIfCurrent
					expectedTask = observedOwner
				default:
					return nil
				}
			}

			ctx, task, installed := b.installCleanupTaskConditionally(
				b.backgroundContext(),
				taskKey,
				installMode,
				expectedTask,
				func(cancel context.CancelFunc) *CleanupTask {
					return newTimerCleanupTask(channel.ID, interval, targetGeneration, cancel)
				},
			)
			if !installed {
				if b.cleanupStopInProgress(taskKey) {
					return nil
				}
				if observedOwner == nil || b.backgroundContext().Err() != nil {
					return nil
				}
				continue
			}

			b.launchTimerCleanupRuntimeTarget(ctx, channel, taskKey, task, firstSweepDelay)
			return nil
		}
		if !matches {
			return nil
		}

		currentTask := b.currentCleanupTask(taskKey)
		configGeneration := normalizeTimerGeneration(config.ConfigGeneration)
		if matchesTimerCleanupTask(currentTask, config.Interval, configGeneration) {
			return nil
		}

		installMode := cleanupTaskReplaceIfCurrent
		if currentTask == nil {
			installMode = cleanupTaskInstallIfEmpty
		}

		ctx, task, installed := b.installCleanupTaskConditionally(
			b.backgroundContext(),
			taskKey,
			installMode,
			currentTask,
			func(cancel context.CancelFunc) *CleanupTask {
				return newTimerCleanupTask(channel.ID, config.Interval, configGeneration, cancel)
			},
		)
		if !installed {
			if b.cleanupStopInProgress(taskKey) {
				return nil
			}
			if b.backgroundContext().Err() != nil {
				return nil
			}
			continue
		}

		b.launchTimerCleanupRuntimeTarget(ctx, channel, taskKey, task, firstSweepDelay)
		return nil
	}
}

func (b *Bot) launchTimerCleanupRuntimeTarget(ctx context.Context, channel cleanupChannelTarget, taskKey string, task *CleanupTask, firstSweepDelay time.Duration) {
	ttl := time.Duration(task.Interval) * time.Second
	sweepEvery := computeTimerSweepInterval(ttl)
	go b.runTimerCleanupLoopTarget(ctx, channel, taskKey, task, ttl, firstSweepDelay, sweepEvery)
}

func (b *Bot) restoreTimerCleanupRuntimeIfMissingTarget(parent context.Context, channel cleanupChannelTarget, interval int, firstSweepDelay time.Duration, generationHint int64) bool {
	taskKey := channel.taskKey()
	ctx, cancel := b.newCleanupTaskContext(parent)
	task := newTimerCleanupTask(channel.ID, interval, b.resolveTimerCleanupGenerationForRestore(channel.GuildID, channel.ID, interval, generationHint), cancel)

	b.cleanupTasksMux.Lock()
	if ctx.Err() != nil {
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return false
	}
	if b.cleanupTaskStops != nil && b.cleanupTaskStops[taskKey] > 0 {
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return false
	}
	if _, exists := b.cleanupTasks[taskKey]; exists {
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return false
	}
	b.setCleanupTaskLocked(taskKey, task)
	if ctx.Err() != nil {
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		clearTimerCleanupTaskGeneration(task)
		cancel()
		return false
	}
	b.cleanupTasksMux.Unlock()

	b.launchTimerCleanupRuntimeTarget(ctx, channel, taskKey, task, firstSweepDelay)

	return true
}

func (b *Bot) runTimerCleanupLoopTarget(ctx context.Context, channel cleanupChannelTarget, taskKey string, task *CleanupTask, ttl, firstSweepDelay, sweepEvery time.Duration) {
	nextDelay := firstSweepDelay
	failures := 0

	for {
		if !b.waitForCleanupDelay(ctx, nextDelay) {
			logger.Debug("Timer cleanup task cancelled for channel %s", channel.Name)
			b.discardCurrentCleanupTask(taskKey, task)
			return
		}

		keepRunning, err := b.runTimerCleanupSweepTarget(ctx, channel, taskKey, task, ttl)
		if err != nil {
			if !b.isCleanupTaskCurrent(taskKey, task) {
				logger.Debug("Timer cleanup task replaced for channel %s", channel.Name)
				return
			}
			if stdErrors.Is(err, errPartialDelete) {
				failures = 0
				nextDelay = sweepEvery
				logger.Warn("Timer cleanup sweep partially deleted messages for channel %s, resuming normal cadence in %v: %v", channel.Name, nextDelay, err)
				continue
			}

			nextDelay = computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Timer cleanup sweep failed for channel %s, retrying in %v: %v", channel.Name, nextDelay, err)
			continue
		}
		if !keepRunning {
			b.discardCurrentCleanupTask(taskKey, task)
			logger.Debug("Timer cleanup task stopped for channel %s", channel.Name)
			return
		}

		failures = 0
		nextDelay = sweepEvery
	}
}

func (b *Bot) runTimerCleanupSweepTarget(ctx context.Context, channel cleanupChannelTarget, taskKey string, task *CleanupTask, ttl time.Duration) (bool, error) {
	shouldContinue, err := b.shouldContinueTimerCleanupRun(ctx, channel.GuildID, channel.ID, taskKey, task)
	if err != nil {
		return true, err
	}
	if !shouldContinue {
		if b.isCleanupTaskCurrent(taskKey, task) {
			if _, retireErr := b.retirePersistedTimerCleanupConfigWithGeneration(channel.GuildID, channel.ID, task.Interval, timerCleanupTaskGeneration(task)); retireErr != nil {
				return false, retireErr
			}
		}
		return false, nil
	}

	cutoff := computeTimerCutoff(b.timerNow(), ttl)
	var pageAuthors messageAuthors
	if _, err := runCutoffPurge(
		func(beforeID string) ([]cleanupMessageSnapshot, error) {
			messages, err := b.fetchChannelMessagesPageTarget(channel, beforeID)
			if err != nil {
				return nil, err
			}
			pageAuthors = messageAuthorsOf(messages)
			return cleanupMessageSnapshotsFromMessages(messages), nil
		},
		func(messageIDs []string) int {
			return b.deleteMessagesTarget(channel, messageIDs, pageAuthors)
		},
		func() (bool, error) {
			return b.shouldContinueTimerCleanupRun(ctx, channel.GuildID, channel.ID, taskKey, task)
		},
		cutoff,
		func(delay time.Duration) {
			time.Sleep(delay)
		},
	); err != nil {
		if isTerminalChannelLookupError(err) {
			retired, retireErr := b.retireTerminalTimerCleanupTask(channel.GuildID, channel.ID, taskKey, task)
			if retireErr != nil {
				return true, retireErr
			}
			if retired {
				logger.Warn("Stopping timer cleanup for channel %s after terminal fetch failure: %v", channel.Name, err)
			}
			return false, nil
		}

		return true, err
	}

	shouldContinue, err = b.shouldContinueTimerCleanupRun(ctx, channel.GuildID, channel.ID, taskKey, task)
	if err != nil {
		return true, err
	}

	return shouldContinue, nil
}

func (b *Bot) retireTerminalTimerCleanupTask(guildID, channelID, taskKey string, task *CleanupTask) (bool, error) {
	if !b.isCleanupTaskCurrent(taskKey, task) {
		return false, nil
	}

	return b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, task.Interval, timerCleanupTaskGeneration(task))
}

func (b *Bot) retirePersistedTimerCleanupConfig(guildID, channelID string, expectedInterval int) (bool, error) {
	return b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, expectedInterval, defaultTimerGeneration)
}

func (b *Bot) retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID string, expectedInterval int, expectedGeneration int64) (bool, error) {
	expectedGeneration = normalizeTimerGeneration(expectedGeneration)
	if b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn != nil || b.db != nil {
		retired, err := b.removeTimerConfigIfMatchesAndInvalidateMessageExpiries(guildID, channelID, expectedInterval, expectedGeneration)
		if err != nil {
			return false, fmt.Errorf("failed to retire timer cleanup config: %w", err)
		}

		return retired, nil
	}

	var (
		retired bool
		err     error
	)
	if b.removeChannelConfigIfMatchesFn != nil {
		if matchesExpectedConfig, checked := b.isExpectedTimerCleanupConfig(guildID, channelID, expectedInterval, expectedGeneration); checked && !matchesExpectedConfig {
			mismatchedLastActivity := normalizeTimestamp(time.Unix(0, 0))
			_, _ = b.removeChannelConfigIfMatchesFn(guildID, channelID, CleanupModeTimer, expectedInterval, &mismatchedLastActivity)
			return false, nil
		}

		retired, err = b.removeChannelConfigIfMatchesFn(guildID, channelID, CleanupModeTimer, expectedInterval, nil)
	} else {
		if b.db == nil {
			return false, nil
		}

		retired, err = b.db.RemoveChannelConfigIfMatches(guildID, channelID, CleanupModeTimer, expectedInterval, nil, expectedGeneration)
	}
	if err != nil {
		return false, fmt.Errorf("failed to retire timer cleanup config: %w", err)
	}

	return retired, nil
}

func (b *Bot) usesExactInactivePolicyRetirement() bool {
	return b.inactiveActivity != nil || b.db != nil || b.removeInactivePolicyIfCurrentFn != nil
}

func (b *Bot) removeInactivePolicyIfCurrent(ctx context.Context, expected models.Channel) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if b.removeInactivePolicyIfCurrentFn != nil {
		return b.removeInactivePolicyIfCurrentFn(ctx, expected)
	}
	if b.db == nil {
		return false, fmt.Errorf("database is unavailable for retiring inactive cleanup policy")
	}
	return b.db.RemoveInactivePolicyIfCurrent(ctx, expected)
}

// A terminal observation can outlive the task that authorized the request.
// Keep that exact row in the bounded recovery scheduler, not the REST loop.
func (b *Bot) handoffTerminalInactiveCleanupRound(channel cleanupChannelTarget, observed *models.Channel, requestErr error) bool {
	if !b.usesExactInactivePolicyRetirement() || classifyInactiveCleanupRequestFailure(requestErr) != discordRequestFailureChannelGone {
		return false
	}
	ctx := b.backgroundContext()
	block := &inactiveActivityReconcileBlocked{
		observed: copyInactiveRetirementPolicy(*observed),
		failure:  discordRequestFailureChannelGone,
		request:  requestErr,
	}
	logger.Warn("Stopping inactive cleanup for channel %s after terminal failure: %v", channel.Name, requestErr)
	for failures := 0; ctx.Err() == nil; {
		if b.inactiveActivity != nil {
			if b.handoffInactiveActivityRetirement(block) {
				break
			}
			snapshot := b.inactiveActivity.snapshot(channel.ID)
			if !snapshot.registered || snapshot.guildID != channel.GuildID {
				// A disable may have drained the old lifetime during REST. No
				// terminal CAS was attempted, so absence can end this handoff.
				current, err := b.readInactiveActivityReconcilePolicy(ctx, channel)
				if err == nil && (current == nil || inactiveRetirementPolicySuperseded(current, block.observed)) {
					break
				}
			}
		} else {
			// Without a registry, the tracked task itself retains the observation
			// until classification or lifecycle shutdown, even if its owner changed.
			blocked, retryAt, err := b.retryInactiveActivityReconcileBlock(ctx, block)
			if !blocked {
				break
			}
			if err != nil {
				logger.Warn("Retrying terminal inactive cleanup retirement for channel %s: %v", channel.Name, err)
			}
			if delay := retryAt.Sub(b.cleanupNow()); delay > 0 {
				if !b.waitForCleanupDelay(ctx, delay) {
					break
				}
				continue
			}
		}
		if !b.waitForInactiveCleanupRetry(ctx, &failures) {
			break
		}
	}
	return true
}

func copyInactiveRetirementPolicy(observed models.Channel) models.Channel {
	observed.LastActivity = copyInactiveActivityTime(observed.LastActivity)
	observed.DeniedRetryAt = copyInactiveActivityTime(observed.DeniedRetryAt)
	observed.PermissionSuspendedAt = copyInactiveActivityTime(observed.PermissionSuspendedAt)
	return observed
}

func (b *Bot) retireTerminalInactiveCleanupTask(guildID, channelID, taskKey string, task *CleanupTask) (bool, error) {
	if !b.isCleanupTaskCurrent(taskKey, task) {
		return false, nil
	}

	return b.retirePersistedInactiveCleanupConfigWithGeneration(guildID, channelID, task.Interval, task.armedAt, inactiveCleanupTaskGeneration(task))
}

func (b *Bot) retirePersistedInactiveCleanupConfigWithGeneration(guildID, channelID string, expectedInterval int, expectedLastActivity *time.Time, expectedGeneration int64) (bool, error) {
	expectedGeneration = normalizeInactiveCleanupGeneration(expectedGeneration)

	if b.removeChannelConfigIfMatchesFn != nil {
		matches, err := b.persistedInactiveCleanupConfigMatches(guildID, channelID, expectedInterval, expectedLastActivity, expectedGeneration)
		if err != nil {
			return false, fmt.Errorf("failed to retire inactive cleanup config: %w", err)
		}
		if !matches {
			return false, nil
		}

		retired, err := b.removeChannelConfigIfMatchesFn(guildID, channelID, CleanupModeInactive, expectedInterval, expectedLastActivity)
		if err != nil {
			return false, fmt.Errorf("failed to retire inactive cleanup config: %w", err)
		}

		return retired, nil
	}
	if b.db == nil {
		return false, nil
	}

	retired, err := b.db.RemoveChannelConfigIfMatches(guildID, channelID, CleanupModeInactive, expectedInterval, expectedLastActivity, expectedGeneration)
	if err != nil {
		return false, fmt.Errorf("failed to retire inactive cleanup config: %w", err)
	}

	return retired, nil
}

func (b *Bot) cancelCleanupTaskRuntime(guildID, channelID string) {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	b.cleanupTasksMux.Lock()
	task, exists := b.removeCleanupTaskLocked(taskKey)
	b.cleanupTasksMux.Unlock()

	if exists {
		clearTimerCleanupTaskGeneration(task)
	}
	if exists && task.cancel != nil {
		task.cancel()
	}
}

type cleanupStopConfigSnapshot struct {
	mode             string
	interval         int
	lastActivity     *time.Time
	configGeneration int64
	policyRevision   int64
	policy           models.Channel
}

func (b *Bot) observeCleanupStopConfigSnapshot(guildID, channelID string) (*cleanupStopConfigSnapshot, bool, error) {
	if b.getChannelConfigFn == nil && b.getInactiveCleanupChannelConfigFn == nil && b.db == nil {
		if b.usesExactInactivePolicyRetirement() {
			return nil, true, fmt.Errorf("database is unavailable for observing cleanup policy before stop")
		}
		return nil, false, nil
	}

	config, err := b.getInactiveCleanupChannelConfig(b.backgroundContext(), guildID, channelID)
	if err != nil {
		return nil, true, err
	}
	if config == nil || !config.Enabled {
		return nil, true, nil
	}

	snapshot := &cleanupStopConfigSnapshot{
		interval:         config.Interval,
		configGeneration: normalizeTimerGeneration(config.ConfigGeneration),
		policyRevision:   config.PolicyRevision,
	}

	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return snapshot, true, nil
	}

	snapshot.mode = mode
	if mode == CleanupModeInactive {
		snapshot.lastActivity = normalizeTimePtr(config.LastActivity)
	}
	if b.db != nil || mode == CleanupModeInactive && b.usesExactInactivePolicyRetirement() {
		if config.GuildID != guildID || config.ChannelID != channelID {
			return nil, true, fmt.Errorf("cleanup stop policy belongs to a different channel")
		}
		snapshot.policy = copyInactiveRetirementPolicy(*config)
	}

	return snapshot, true, nil
}

func (b *Bot) removeObservedCleanupTask(taskKey string, observedTask *CleanupTask) (*CleanupTask, bool) {
	if observedTask == nil {
		return nil, false
	}

	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	if !exists || currentTask != observedTask {
		b.cleanupTasksMux.Unlock()
		return nil, false
	}
	delete(b.cleanupTasks, taskKey)
	b.cleanupTasksMux.Unlock()

	return observedTask, true
}

func cancelObservedCleanupTask(task *CleanupTask) {
	if task == nil {
		return
	}

	clearTimerCleanupTaskGeneration(task)
	if task.cancel != nil {
		task.cancel()
	}
}

func (b *Bot) removePersistedCleanupStopSnapshot(guildID, channelID string, snapshot *cleanupStopConfigSnapshot) (bool, error) {
	if snapshot == nil {
		return false, nil
	}

	switch snapshot.mode {
	case CleanupModeInactive:
		if b.usesExactInactivePolicyRetirement() {
			return b.retireInactivePolicyWithLifetime(b.backgroundContext(), snapshot.policy)
		}
		return b.retirePersistedInactiveCleanupConfigWithGeneration(guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.configGeneration)
	case CleanupModeTimer:
		return b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, snapshot.interval, snapshot.configGeneration)
	default:
		return false, nil
	}
}

func (b *Bot) removePersistedInvalidCleanupStopSnapshot(guildID, channelID string, snapshot *cleanupStopConfigSnapshot) (bool, error) {
	if snapshot == nil || snapshot.mode != "" {
		return false, nil
	}

	removed, err := b.removeChannelConfigIfGenerationMatches(guildID, channelID, snapshot.configGeneration)
	if err != nil {
		return false, fmt.Errorf("failed to retire invalid cleanup config: %w", err)
	}

	return removed, nil
}

func (b *Bot) requireNoCleanupConfigSurvivesStop(guildID, channelID string) error {
	surviving, _, err := b.observeCleanupStopConfigSnapshot(guildID, channelID)
	if err != nil {
		return err
	}
	if surviving != nil {
		return fmt.Errorf("%w: channel %s", errCleanupConfigSurvivedStop, channelID)
	}

	return nil
}

func (b *Bot) cleanupStopSnapshotMatchesCurrentConfig(guildID, channelID string, snapshot *cleanupStopConfigSnapshot) (bool, error) {
	if snapshot == nil {
		return false, nil
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return false, err
	}
	if config == nil || !config.Enabled {
		return false, nil
	}

	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return false, nil
	}
	if mode != snapshot.mode || config.Interval != snapshot.interval {
		return false, nil
	}

	if snapshot.mode == CleanupModeInactive {
		_, matches, err := b.currentInactiveSnapshotConfigForPolicy(b.backgroundContext(), guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.configGeneration, snapshot.policyRevision)
		if err != nil {
			return false, err
		}

		return matches, nil
	}

	return normalizeTimerGeneration(config.ConfigGeneration) == snapshot.configGeneration, nil
}

func (b *Bot) maybeRestoreCleanupRuntimeAfterStopFailure(guildID, channelID, taskKey string, removedTask *CleanupTask, snapshot *cleanupStopConfigSnapshot) {
	_ = removedTask
	if b.currentCleanupTask(taskKey) != nil {
		return
	}

	if snapshot != nil {
		matches, err := b.cleanupStopSnapshotMatchesCurrentConfig(guildID, channelID, snapshot)
		if err != nil || !matches {
			return
		}

		switch snapshot.mode {
		case CleanupModeInactive:
			restoreSnapshot := newInactiveStartupRestoreSnapshotWithGeneration(snapshot.interval, snapshot.lastActivity, snapshot.configGeneration)
			restoreSnapshot.policyRevision = snapshot.policyRevision
			b.launchInactiveStartupRestoreSnapshot(guildID, channelID, restoreSnapshot)
		case CleanupModeTimer:
			logger.Debug("Skipping discord timer runtime restore after stop failure for channel %s; expiry worker owns timer execution", channelID)
		}
		return
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil || config == nil || !config.Enabled || config.PermissionSuspendedAt != nil {
		return
	}

	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return
	}

	switch mode {
	case CleanupModeInactive:
		if config.LastActivity == nil {
			return
		}
		b.launchInactiveStartupRestoreSnapshot(guildID, channelID, newInactiveStartupRestoreSnapshot(config))
	case CleanupModeTimer:
		logger.Debug("Skipping discord timer runtime restore after stop failure for channel %s; expiry worker owns timer execution", channelID)
	}
}

func (b *Bot) stopCleanupTaskWithoutSnapshot(guildID, channelID, taskKey string, observedTask *CleanupTask) error {
	if b.usesExactInactivePolicyRetirement() && (observedTask == nil || observedTask.Mode != CleanupModeTimer) {
		return fmt.Errorf("inactive cleanup retirement requires a persisted policy snapshot")
	}
	hasAtomicTimerTeardown := observedTask != nil && observedTask.Mode == CleanupModeTimer && b.removeChannelConfigAndInvalidateMessageExpiriesFn != nil
	if b.removeChannelConfigFn == nil && b.db == nil && !hasAtomicTimerTeardown {
		removedTask, _ := b.removeObservedCleanupTask(taskKey, observedTask)
		cancelObservedCleanupTask(removedTask)
		return nil
	}

	b.beginCleanupStop(taskKey)
	defer b.endCleanupStop(taskKey)

	if observedTask != nil && observedTask.Mode == CleanupModeTimer {
		if err := b.removeChannelConfigAndInvalidateMessageExpiries(guildID, channelID); err != nil {
			return err
		}
	} else {
		if err := b.removeChannelConfig(guildID, channelID); err != nil {
			return err
		}
	}

	removedTask, _ := b.removeObservedCleanupTask(taskKey, observedTask)
	cancelObservedCleanupTask(removedTask)

	return nil
}

func (b *Bot) shouldContinueTimerCleanupRun(ctx context.Context, guildID, channelID, taskKey string, task *CleanupTask) (bool, error) {
	select {
	case <-ctx.Done():
		return false, nil
	default:
	}

	if b.cleanupStopInProgress(taskKey) {
		if !b.waitForCleanupTaskStopResolution(ctx, taskKey, task) {
			return false, nil
		}
	}

	if !b.isCleanupTaskCurrent(taskKey, task) {
		return false, nil
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return false, fmt.Errorf("failed to get channel config during timer cleanup run: %w", err)
	}
	if config == nil || !config.Enabled {
		return false, nil
	}

	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		logger.Warn("Stopping timer cleanup for channel %s due to invalid persisted config: %v", channelID, err)
		return false, nil
	}
	if mode != CleanupModeTimer || config.Interval != task.Interval {
		return false, nil
	}
	if normalizeTimerGeneration(config.ConfigGeneration) != timerCleanupTaskGeneration(task) {
		return false, nil
	}

	return true, nil
}

// Authorize one actual purge request, or reserve the same witness for SQL clear.
// History eligibility and permission denial recording do not use this fence.
func (b *Bot) authorizeInactiveCleanupDispatch(ctx context.Context, run inactiveCleanupRun, observed *models.Channel, finalizing bool) (*models.Channel, *inactiveActivityFinalization, error) {
	stopSequence, current, err := b.inactiveCleanupRunOwner(ctx, run.taskKey, run.task)
	if !current {
		return nil, nil, err
	}

	fence := b.inactiveActivity
	var snapshot inactiveActivitySnapshot
	if fence != nil {
		var pin *inactiveActivityPin
		snapshot, pin = fence.pin(run.channel.ID)
		defer fence.unpin(pin)
		if !snapshot.clean() || snapshot.guildID != run.channel.GuildID {
			return nil, nil, errInactiveCleanupActivityPending
		}
	}

	config, matches, policyErr := b.currentInactiveSnapshotConfigForPolicy(ctx, run.channel.GuildID, run.channel.ID, run.task.Interval, run.task.armedAt, inactiveCleanupTaskGeneration(run.task), run.policyRevision)
	if !matches || config.PolicyRevision != run.policyRevision {
		config = nil
	} else {
		policyErr = b.checkInactiveCleanupRoundPolicy(config, observed)
	}

	// Nothing that can wait or perform I/O belongs under either lock. Keep the
	// owner stable while checking the epoch (or installing the clear token).
	b.cleanupTasksMux.RLock()
	defer b.cleanupTasksMux.RUnlock()
	latestStopSequence, current, err := b.inactiveCleanupRunOwnerLocked(ctx, run.taskKey, run.task)
	if !current {
		return nil, nil, err
	}
	if latestStopSequence != stopSequence {
		return nil, nil, errInactiveCleanupStopOverlap
	}
	if fence != nil {
		if finalizing && config != nil && policyErr == nil {
			token := fence.beginFinalization(snapshot, *config)
			if token == nil {
				return nil, nil, errInactiveCleanupActivityPending
			}
			return config, token, nil
		}
		if !fence.recheck(snapshot) {
			return nil, nil, errInactiveCleanupActivityPending
		}
	}
	if policyErr != nil {
		return nil, nil, policyErr
	}
	return config, nil, nil
}

func (b *Bot) executeInactiveCleanupTarget(ctx context.Context, run inactiveCleanupRun, purgeCutoff time.Time, observed *models.Channel) error {
	channel, taskKey, task := run.channel, run.taskKey, run.task
	dispatch := &cleanupMessageDispatch{ctx: ctx, checkPolicy: func() (bool, error) {
		config, _, err := b.authorizeInactiveCleanupDispatch(ctx, run, observed, false)
		return config != nil, err
	}}
	deleted, err := b.purgeInactiveCleanupMessages(channel, purgeCutoff, dispatch)
	finalized := false
	defer func() {
		if !finalized && deleted > 0 {
			logger.Info("Scheduled cleanup in channel %s deleted %d messages before the round stopped", channel.Name, deleted)
		}
	}()

	var config *models.Channel
	var token *inactiveActivityFinalization
	if err == nil {
		config, token, err = b.authorizeInactiveCleanupDispatch(ctx, run, observed, true)
		if err != nil || config == nil {
			err = &cleanupMessageDispatchRejected{cause: err}
		}
	}
	if err != nil {
		var interrupted *inactiveCleanupDeletesInterrupted
		if stdErrors.As(err, &interrupted) {
			return err // Revalidate the genuine denial separately from the refusal.
		}
		var rejected *cleanupMessageDispatchRejected
		if stdErrors.As(err, &rejected) && rejected.cause == nil {
			b.discardCurrentCleanupTask(taskKey, task)
			return nil
		}
		return err
	}

	cleared, err := b.clearInactiveCleanupRound(ctx, run, config, token)
	if err != nil {
		return fmt.Errorf("failed to clear last activity: %w", err)
	}
	if !cleared {
		return errInactiveCleanupClearMiss
	}

	finalized = true

	if deleted > 0 {
		logger.Info("Scheduled cleanup completed in channel %s, deleted %d messages", channel.Name, deleted)
	} else {
		logger.Info("Scheduled cleanup completed in channel %s, no messages to delete. Task suspended until next message.", channel.Name)
	}

	return nil
}

func (b *Bot) clearInactiveCleanupRound(ctx context.Context, run inactiveCleanupRun, config *models.Channel, token *inactiveActivityFinalization) (cleared bool, err error) {
	if token != nil {
		// A panic (or Goexit) must release any crossing receipts without
		// presenting the possibly attempted write as a confirmed CAS miss.
		err = errInactiveCleanupClearInterrupted
		defer func() {
			if b.inactiveActivity.completeFinalization(token, cleared, err) {
				b.signalInactiveActivityRecovery()
			}
		}()
		config = &token.expected
	}
	clearInactiveActivity := b.clearInactiveActivityIfCurrentFn
	if clearInactiveActivity == nil {
		clearInactiveActivity = b.db.ClearInactiveActivityIfCurrent
	}
	cleared, err = clearInactiveActivity(ctx, *config)
	if err != nil {
		return false, err
	}
	if cleared {
		// A crossing receipt can rearm after success. It must not see the
		// spent owner when the token wakes it, nor may we remove a replacement.
		b.discardCurrentCleanupTask(run.taskKey, run.task)
	}
	return cleared, nil
}

func (b *Bot) purgeInactiveCleanupMessages(channel cleanupChannelTarget, cutoff time.Time, dispatch *cleanupMessageDispatch) (int, error) {
	deleted := 0
	for beforeID := ""; ; {
		messages, err := b.fetchChannelMessagesPageWithDispatch(dispatch, channel, beforeID)
		if err != nil {
			return deleted, fmt.Errorf("failed to fetch messages: %w", err)
		}

		page := cleanupMessageSnapshotsFromMessages(messages)
		messageIDs := filterMessageIDsBeforeCutoff(page, cutoff)
		if len(messageIDs) > 0 {
			pageDeleted, err := b.deleteMessagesReportingBatchFailureTargetContext(dispatch.ctx, channel, messageIDs, singleMessageDeletePolicy{
				dispatch:            dispatch,
				needsManageMessages: b.messagesAuthoredByOthers(messageAuthorsOf(messages)),
				stopOnBareForbidden: true,
			})
			deleted += pageDeleted
			if err != nil {
				return deleted, fmt.Errorf("failed to delete messages: %w", err)
			}
			if pageDeleted != len(messageIDs) {
				return deleted, fmt.Errorf("%w: deleted %d of %d messages", errPartialDelete, pageDeleted, len(messageIDs))
			}
		}

		if len(page) < MessageFetchBatchSize {
			return deleted, nil
		}
		if !b.waitForCleanupDelay(dispatch.ctx, PageSleep) {
			return deleted, &cleanupMessageDispatchRejected{cause: dispatch.ctx.Err()}
		}
		beforeID = page[len(page)-1].ID
	}
}

func (b *Bot) executeImmediateCleanupTarget(ctx context.Context, channel cleanupChannelTarget, duration *time.Duration) (int, error) {
	if b.executeImmediateCleanupFn != nil {
		return b.executeImmediateCleanupFn(ctx, channel.discordChannel(), duration)
	}

	deleted := 0
	beforeID := ""

	var cutoff time.Time
	if duration != nil {
		cutoff = time.Now().UTC().Add(-*duration)
	}

	for {
		if ctx.Err() != nil {
			return deleted, fmt.Errorf("%w: %w", errImmediateCleanupInterrupted, ctx.Err())
		}

		messages, err := b.fetchChannelMessagesPageTarget(channel, beforeID)
		if ctx.Err() != nil {
			return deleted, fmt.Errorf("%w: %w", errImmediateCleanupInterrupted, ctx.Err())
		}
		if err != nil {
			return deleted, fmt.Errorf("failed to fetch messages: %w", err)
		}
		messageSnapshots := cleanupMessageSnapshotsFromMessages(messages)

		if len(messageSnapshots) == 0 {
			break
		}

		messageIDs := make([]string, 0, len(messageSnapshots))
		for _, msg := range messageSnapshots {
			if duration != nil {
				msgTime, err := messageSnowflakeTimestamp(msg.ID)
				if err != nil {
					continue
				}
				if msgTime.Before(cutoff) {
					continue
				}
			}
			messageIDs = append(messageIDs, msg.ID)
		}

		if len(messageIDs) == 0 {
			break
		}

		pageDeleted, batchErr := b.deleteMessagesReportingBatchFailureTargetContext(ctx, channel, messageIDs, singleMessageDeletePolicy{
			needsManageMessages: b.messagesAuthoredByOthers(messageAuthorsOf(messages)),
		})
		deleted += pageDeleted
		if batchErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return deleted, fmt.Errorf("%w: %w: failed to delete messages: %w", errImmediateCleanupInterrupted, ctxErr, batchErr)
			}
			if stdErrors.Is(batchErr, context.Canceled) || stdErrors.Is(batchErr, context.DeadlineExceeded) {
				return deleted, fmt.Errorf("%w: %w", errImmediateCleanupInterrupted, batchErr)
			}
			return deleted, fmt.Errorf("failed to delete messages: %w", batchErr)
		}

		if len(messageSnapshots) < MessageFetchBatchSize {
			break
		}

		beforeID = messageSnapshots[len(messageSnapshots)-1].ID
		if !b.waitForCleanupDelay(ctx, PageSleep) {
			return deleted, errImmediateCleanupInterrupted
		}
	}

	return deleted, nil
}

func runCutoffPurge(
	fetchPage func(beforeID string) ([]cleanupMessageSnapshot, error),
	deletePage func(messageIDs []string) int,
	shouldContinue func() (bool, error),
	cutoff time.Time,
	sleep func(time.Duration),
) (int, error) {
	deleted := 0
	beforeID := ""

	for {
		shouldContinueRun, err := shouldContinue()
		if err != nil {
			return deleted, err
		}
		if !shouldContinueRun {
			return deleted, nil
		}

		messages, err := fetchPage(beforeID)
		if err != nil {
			return deleted, fmt.Errorf("failed to fetch messages: %w", err)
		}

		if len(messages) == 0 {
			return deleted, nil
		}

		messageIDs := filterMessageIDsBeforeCutoff(messages, cutoff)
		if len(messageIDs) > 0 {
			shouldContinueRun, err = shouldContinue()
			if err != nil {
				return deleted, err
			}
			if !shouldContinueRun {
				return deleted, nil
			}

			pageDeleted := deletePage(messageIDs)
			deleted += pageDeleted
			if pageDeleted != len(messageIDs) {
				return deleted, fmt.Errorf("%w: deleted %d of %d messages", errPartialDelete, pageDeleted, len(messageIDs))
			}
		}

		if len(messages) < MessageFetchBatchSize {
			return deleted, nil
		}

		beforeID = messages[len(messages)-1].ID

		shouldContinueRun, err = shouldContinue()
		if err != nil {
			return deleted, err
		}
		if !shouldContinueRun {
			return deleted, nil
		}

		sleep(PageSleep)
	}
}

func filterMessageIDsBeforeCutoff(messages []cleanupMessageSnapshot, cutoff time.Time) []string {
	messageIDs := make([]string, 0, len(messages))
	for _, msg := range messages {
		msgTime, err := messageSnowflakeTimestamp(msg.ID)
		if err != nil {
			continue
		}
		if !msgTime.Before(cutoff) {
			continue
		}
		messageIDs = append(messageIDs, msg.ID)
	}

	return messageIDs
}

func messageSnowflakeTimestamp(messageID string) (time.Time, error) {
	id, err := snowflake.Parse(messageID)
	if err != nil {
		return time.Time{}, err
	}
	return id.Time(), nil
}

func (b *Bot) shouldContinueCleanupRun(ctx context.Context, guildID, channelID, taskKey string, task *CleanupTask, armedLastActivity *time.Time) (bool, error) {
	for ctx.Err() == nil && b.waitForCleanupTaskStopResolution(ctx, taskKey, task) {
		config, err := b.inactiveCleanupRunConfig(ctx, guildID, channelID, taskKey, task, armedLastActivity)
		if !stdErrors.Is(err, errInactiveCleanupStopOverlap) {
			return config != nil && config.PermissionSuspendedAt == nil, err
		}
	}
	return false, nil
}

func (b *Bot) inactiveCleanupRunConfig(ctx context.Context, guildID, channelID, taskKey string, task *CleanupTask, armedLastActivity *time.Time) (*models.Channel, error) {
	stopSequence, current, err := b.inactiveCleanupRunOwner(ctx, taskKey, task)
	if !current {
		return nil, err
	}

	config, matches, readErr := b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, task.Interval, armedLastActivity, inactiveCleanupTaskGeneration(task), task.policyRevision)
	// A stop can fail during the read, leaving the same owner and no active stop.
	// Reject the row without waiting here: the worker retries outside the REST bucket.
	latestStopSequence, current, err := b.inactiveCleanupRunOwner(ctx, taskKey, task)
	if !current {
		return nil, err
	}
	if latestStopSequence != stopSequence {
		return nil, errInactiveCleanupStopOverlap
	}
	if !matches {
		return nil, readErr
	}
	return config, nil
}

func (b *Bot) inactiveCleanupRunOwner(ctx context.Context, taskKey string, task *CleanupTask) (stopSequence uint64, current bool, err error) {
	b.cleanupTasksMux.RLock()
	defer b.cleanupTasksMux.RUnlock()
	return b.inactiveCleanupRunOwnerLocked(ctx, taskKey, task)
}

func (b *Bot) inactiveCleanupRunOwnerLocked(ctx context.Context, taskKey string, task *CleanupTask) (stopSequence uint64, current bool, err error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if b.cleanupTasks[taskKey] != task {
		return 0, false, nil
	}
	if b.cleanupTaskStops[taskKey] > 0 {
		return 0, false, errInactiveCleanupStopOverlap
	}
	return task.stopSequence, true, nil
}

func (b *Bot) isCleanupTaskCurrent(taskKey string, task *CleanupTask) bool {
	b.cleanupTasksMux.RLock()
	defer b.cleanupTasksMux.RUnlock()

	currentTask, exists := b.cleanupTasks[taskKey]
	return exists && currentTask == task
}

func (b *Bot) discardCurrentCleanupTask(taskKey string, task *CleanupTask) {
	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	if !exists || currentTask != task {
		b.cleanupTasksMux.Unlock()
		return
	}
	delete(b.cleanupTasks, taskKey)
	b.cleanupTasksMux.Unlock()
	clearTimerCleanupTaskGeneration(task)

	if task.cancel != nil {
		task.cancel()
	}
}

func (b *Bot) waitForCleanupTaskStopResolution(ctx context.Context, taskKey string, task *CleanupTask) bool {
	for b.cleanupStopInProgress(taskKey) {
		select {
		case <-ctx.Done():
			return false
		default:
		}

		if task != nil && !b.isCleanupTaskCurrent(taskKey, task) {
			return false
		}

		if !b.waitForCleanupDelay(ctx, cleanupStopPollInterval) {
			return false
		}
	}

	if task == nil {
		return true
	}

	return b.isCleanupTaskCurrent(taskKey, task)
}

func timestampsEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return normalizeTimestamp(*a).Equal(normalizeTimestamp(*b))
}

func normalizeTimePtr(ts *time.Time) *time.Time {
	if ts == nil {
		return nil
	}

	normalized := normalizeTimestamp(*ts)
	return &normalized
}

func computeTimerSweepInterval(ttl time.Duration) time.Duration {
	sweepEvery := ttl / 10
	if sweepEvery < minTimerSweepEvery {
		return minTimerSweepEvery
	}
	if sweepEvery > maxTimerSweepEvery {
		return maxTimerSweepEvery
	}

	return sweepEvery
}

func computeTimerRetryDelay(failures int) time.Duration {
	if failures <= 0 {
		return timerRetryBaseDelay
	}

	delay := timerRetryBaseDelay
	for i := 0; i < failures; i++ {
		if delay >= maxTimerRetryDelay {
			return maxTimerRetryDelay
		}
		delay *= 2
		if delay >= maxTimerRetryDelay {
			return maxTimerRetryDelay
		}
	}

	return delay
}

func computeTimerCutoff(now time.Time, ttl time.Duration) time.Time {
	return now.UTC().Add(-ttl).Truncate(time.Millisecond)
}

func normalizeTimestamp(ts time.Time) time.Time {
	return ts.UTC().Truncate(time.Microsecond)
}

func waitForCleanupRetry(ctx context.Context, delay time.Duration) bool {
	retryTimer := time.NewTimer(delay)
	defer retryTimer.Stop()

	select {
	case <-retryTimer.C:
		return true
	case <-ctx.Done():
		if !retryTimer.Stop() {
			select {
			case <-retryTimer.C:
			default:
			}
		}
		return false
	}
}

func (b *Bot) deleteMessagesTarget(channel cleanupChannelTarget, messageIDs []string, authors messageAuthors) int {
	deleted, _ := b.deleteMessagesReportingBatchFailureTarget(channel, messageIDs, authors)
	return deleted
}

type messageAuthors map[string]string

func messageAuthorsOf(messages []*discordMessage) messageAuthors {
	authors := make(messageAuthors, len(messages))
	for _, message := range messages {
		if authorID := messageAuthorID(message); hasMessageID(message) && authorID != "" {
			authors[messageID(message)] = authorID
		}
	}
	return authors
}

func (b *Bot) messagesAuthoredByOthers(authors messageAuthors) func(messageID string) bool {
	return func(messageID string) bool {
		ownUserID := b.ownedBotUserID()
		authorID := authors[messageID]
		return ownUserID != "" && authorID != "" && authorID != ownUserID
	}
}

func (b *Bot) deleteMessagesReportingBatchFailureTarget(channel cleanupChannelTarget, messageIDs []string, authors messageAuthors) (int, error) {
	return b.deleteMessagesReportingBatchFailureTargetContext(context.Background(), channel, messageIDs, singleMessageDeletePolicy{
		needsManageMessages: b.messagesAuthoredByOthers(authors),
	})
}

func (b *Bot) deleteMessagesReportingBatchFailureTargetContext(ctx context.Context, channel cleanupChannelTarget, messageIDs []string, policy singleMessageDeletePolicy) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if b.deleteChannelMessagesTargetFn != nil || b.deleteChannelMessagesFn != nil {
		if err := policy.requestDispatch(messageIDs).validate(); err != nil {
			return 0, err
		}
		var deleted int
		if b.deleteChannelMessagesTargetFn != nil {
			deleted = b.deleteChannelMessagesTargetFn(channel, messageIDs)
		} else {
			deleted = b.deleteChannelMessagesFn(channel.ID, messageIDs)
		}
		if deleted != len(messageIDs) {
			return deleted, ctx.Err()
		}
		return deleted, nil
	}

	report, err := b.executeMessageDeletesContext(ctx, channel, messageIDs, policy)
	deleted := 0
	for _, result := range report.results {
		if result.outcome == messageDeleteOutcomeDeleted || result.outcome == messageDeleteOutcomeUnknown {
			deleted++
		}
	}

	if err != nil {
		if policy.dispatch != nil && report.channelErr != nil {
			return deleted, &inactiveCleanupDeletesInterrupted{cause: err, denial: report.channelErr}
		}
		return deleted, err
	}
	if report.channelErr != nil {
		return deleted, report.channelErr
	}
	return deleted, report.batchRetryErr
}

// Keep the observed Discord denial separate from the local interruption so
// only the genuine failure can be charged, after revalidating the round.
type inactiveCleanupDeletesInterrupted struct {
	cause  error
	denial error
}

func (e *inactiveCleanupDeletesInterrupted) Error() string { return e.cause.Error() }
func (e *inactiveCleanupDeletesInterrupted) Unwrap() error { return e.cause }

type messageDeleteOutcome string

const (
	messageDeleteOutcomeDeleted messageDeleteOutcome = "deleted"
	messageDeleteOutcomeUnknown messageDeleteOutcome = "unknown"
	messageDeleteOutcomeRetry   messageDeleteOutcome = "retry"
	messageDeleteOutcomeFailed  messageDeleteOutcome = "failed"
)

type messageDeleteResult struct {
	messageID   string
	outcome     messageDeleteOutcome
	err         error
	retryDelay  time.Duration
	errorReason string
}

func (b *Bot) deleteChannelMessagesDetailedTarget(channel cleanupChannelTarget, messageIDs []string) []messageDeleteResult {
	if b.deleteChannelMessagesDetailedTargetFn != nil {
		return b.deleteChannelMessagesDetailedTargetFn(channel, messageIDs)
	}
	if b.deleteChannelMessagesDetailedFn != nil {
		return b.deleteChannelMessagesDetailedFn(channel.ID, messageIDs)
	}
	return b.deleteMessagesDetailedTarget(channel, messageIDs)
}

func (b *Bot) deleteMessagesDetailedTarget(channel cleanupChannelTarget, messageIDs []string) []messageDeleteResult {
	report, _ := b.executeMessageDeletes(channel, messageIDs, singleMessageDeletePolicy{})
	return report.results
}

// A nil dispatch keeps the existing unscoped REST behavior.
type cleanupMessageDispatch struct {
	ctx         context.Context
	checkPolicy func() (bool, error)
}

type cleanupMessageDispatchRejected struct {
	cause error
}

func (e *cleanupMessageDispatchRejected) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("cleanup message dispatch rejected: %v", e.cause)
	}
	return "cleanup message dispatch rejected: cleanup policy changed"
}

func (e *cleanupMessageDispatchRejected) Unwrap() error { return e.cause }

func (d *cleanupMessageDispatch) validate() error {
	if d == nil {
		return nil
	}
	matches, err := d.checkPolicy()
	if err != nil || !matches {
		return &cleanupMessageDispatchRejected{cause: err}
	}
	return nil
}

func (d *cleanupMessageDispatch) interruption(err error) error {
	if d == nil || err == nil {
		return nil
	}
	if ctxErr := d.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	var rejected *cleanupMessageDispatchRejected
	if stdErrors.As(err, &rejected) {
		return err
	}
	return nil
}

type singleMessageDeletePolicy struct {
	dispatch            *cleanupMessageDispatch
	dispatchForRequest  func([]string) *cleanupMessageDispatch
	continueBefore      func(messageID string) (bool, error)
	stopAfterFailure    bool
	needsManageMessages func(messageID string) bool
	stopOnBareForbidden bool
}

func (p singleMessageDeletePolicy) requestDispatch(messageIDs []string) *cleanupMessageDispatch {
	if p.dispatchForRequest != nil {
		return p.dispatchForRequest(messageIDs)
	}
	return p.dispatch
}

type messageDeleteReport struct {
	results       []messageDeleteResult
	channelErr    error
	batchRetryErr error
}

func (r *messageDeleteReport) settleWithoutRequest(messageIDs []string, outcome messageDeleteOutcome, cause error, retryDelay time.Duration) {
	for _, messageID := range messageIDs {
		r.results = append(r.results, messageDeleteResult{
			messageID:   messageID,
			outcome:     outcome,
			err:         cause,
			retryDelay:  retryDelay,
			errorReason: cause.Error(),
		})
	}
}

func (b *Bot) executeMessageDeletes(channel cleanupChannelTarget, messageIDs []string, singles singleMessageDeletePolicy) (messageDeleteReport, error) {
	return b.executeMessageDeletesContext(context.Background(), channel, messageIDs, singles)
}

func (b *Bot) executeMessageDeletesContext(ctx context.Context, channel cleanupChannelTarget, messageIDs []string, singles singleMessageDeletePolicy) (messageDeleteReport, error) {
	report := messageDeleteReport{}
	if len(messageIDs) == 0 {
		return report, nil
	}
	report.results = make([]messageDeleteResult, 0, len(messageIDs))

	bulkEligible, individualOnly := partitionMessageIDsByBulkDeleteAge(b.cleanupNow(), messageIDs)
	individual := make([]string, 0, len(messageIDs))
	var fallbackDenial error
	fallbackDenialEnd := 0

	for len(bulkEligible) > 0 {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		chunk := bulkEligible[:min(len(bulkEligible), MessageDeleteBatchSize)]
		bulkEligible = bulkEligible[len(chunk):]
		if len(chunk) == 1 {
			individual = append(individual, chunk...)
			continue
		}

		dispatch := singles.requestDispatch(chunk)
		err := b.bulkDeleteMessagesTarget(dispatch, channel, chunk)
		if interrupted := dispatch.interruption(err); interrupted != nil {
			report.channelErr = fallbackDenial
			return report, interrupted
		}
		if err == nil {
			for _, messageID := range chunk {
				report.results = append(report.results, messageDeleteResult{messageID: messageID, outcome: messageDeleteOutcomeDeleted})
			}
			continue
		}

		switch resolveBulkDeleteFailure(err, singles.stopOnBareForbidden) {
		case bulkDeleteFailureFailsBatch:
			logger.Warn("Failed to bulk delete messages, channel is unusable: %v", err)
			report.channelErr = err
			report.settleWithoutRequest(slices.Concat(chunk, bulkEligible, individual, individualOnly), messageDeleteOutcomeFailed, err, 0)
			return report, nil
		case bulkDeleteFailureRetriesBatch:
			logger.Warn("Failed to bulk delete messages, leaving the batch for retry: %v", err)
			report.batchRetryErr = err
			report.settleWithoutRequest(slices.Concat(chunk, bulkEligible, individual, individualOnly), messageDeleteOutcomeRetry, err, classifyDiscordAPIError(err).retryAfter)
			return report, nil
		}

		logger.Warn("Failed to bulk delete messages, falling back to individual deletion: %v", err)
		individual = append(individual, chunk...)
		if singles.dispatch != nil && isDiscordRESTErrorCode(err, discordErrCodeMissingPermissions) {
			// Keep the genuine denial only while this fallback is outstanding.
			// It must not affect the result of a completed singleton fallback.
			fallbackDenial, fallbackDenialEnd = err, len(individual)
		}
	}
	individual = append(individual, individualOnly...)

	requested := false
	var missingPermissionsErr error
	for i, messageID := range individual {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if missingPermissionsErr != nil && singles.needsManageMessages(messageID) {
			report.settleWithoutRequest([]string{messageID}, messageDeleteOutcomeRetry, missingPermissionsErr, 0)
			continue
		}
		if requested && !waitForCleanupRetry(ctx, SingleDeleteSleep) {
			return report, ctx.Err()
		}
		requested = true
		if singles.continueBefore != nil {
			proceed, err := singles.continueBefore(messageID)
			if err != nil {
				return report, err
			}
			if !proceed {
				return report, nil
			}
		}

		if err := ctx.Err(); err != nil {
			return report, err
		}
		dispatch := singles.requestDispatch([]string{messageID})
		err := b.deleteSingleMessageTarget(dispatch, channel, messageID)
		if interrupted := dispatch.interruption(err); interrupted != nil {
			if report.channelErr == nil && i < fallbackDenialEnd {
				report.channelErr = fallbackDenial
			}
			return report, interrupted
		}
		result := messageDeleteResultForError(messageID, err)
		report.results = append(report.results, result)
		if result.outcome != messageDeleteOutcomeRetry && result.outcome != messageDeleteOutcomeFailed {
			continue
		}

		logger.Warn("Failed to delete message: %v", result.err)
		if deleteFailureMakesChannelUnusable(result.err, singles.stopOnBareForbidden) {
			report.channelErr = result.err
			report.settleWithoutRequest(individual[i+1:], messageDeleteOutcomeFailed, result.err, 0)
			return report, nil
		}
		if singles.needsManageMessages != nil && isDiscordRESTErrorCode(result.err, discordErrCodeMissingPermissions) {
			if missingPermissionsErr == nil {
				missingPermissionsErr = result.err
				report.channelErr = result.err
			}
			continue
		}
		if singles.stopAfterFailure {
			return report, nil
		}
	}

	return report, nil
}

func partitionMessageIDsByBulkDeleteAge(now time.Time, messageIDs []string) (bulkEligible, individualOnly []string) {
	oldestBulkDeletable := now.Add(-bulkDeleteMaxMessageAge)
	for _, messageID := range messageIDs {
		createdAt, err := messageSnowflakeTimestamp(messageID)
		if err != nil || createdAt.Before(oldestBulkDeletable) {
			individualOnly = append(individualOnly, messageID)
			continue
		}
		bulkEligible = append(bulkEligible, messageID)
	}

	return bulkEligible, individualOnly
}

type bulkDeleteFailureResolution int

const (
	bulkDeleteFailureFallsBackToSingles bulkDeleteFailureResolution = iota
	bulkDeleteFailureFailsBatch
	bulkDeleteFailureRetriesBatch
)

func resolveBulkDeleteFailure(err error, stopOnBareForbidden bool) bulkDeleteFailureResolution {
	switch {
	case deleteFailureMakesChannelUnusable(err, stopOnBareForbidden):
		return bulkDeleteFailureFailsBatch
	case classifyDiscordRequestFailure(err) == discordRequestFailureRetryable:
		return bulkDeleteFailureRetriesBatch
	default:
		return bulkDeleteFailureFallsBackToSingles
	}
}

func deleteFailureMakesChannelUnusable(err error, stopOnBareForbidden bool) bool {
	info := classifyDiscordAPIError(err)
	if info.hasCode(discordErrCodeUnknownChannel, discordErrCodeMissingAccess) {
		return true
	}
	// Scheduled inactive work holds on a bare 403. Missing Permissions may still
	// allow deletion of the bot's own messages, so it is handled separately.
	return stopOnBareForbidden && !info.hasAPICode && info.statusCodeIs(http.StatusForbidden)
}

func (b *Bot) deleteSingleMessageTarget(dispatch *cleanupMessageDispatch, channel cleanupChannelTarget, messageID string) error {
	if b.deleteSingleMessageTargetFn != nil || b.deleteSingleMessageFn != nil {
		if err := dispatch.validate(); err != nil {
			return err
		}
		if b.deleteSingleMessageTargetFn != nil {
			return b.deleteSingleMessageTargetFn(channel, messageID)
		}
		return b.deleteSingleMessageFn(channel.ID, messageID)
	}
	if dispatch != nil {
		runtime, err := b.ownedGuardedCleanupMessageRuntime()
		if err != nil {
			return err
		}
		return runtime.channelMessageDeleteWithDispatch(dispatch, channel.ID, messageID)
	}
	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil {
		return err
	}
	return runtime.ChannelMessageDelete(channel.ID, messageID)
}

func messageDeleteResultForError(messageID string, err error) messageDeleteResult {
	if err == nil {
		return messageDeleteResult{messageID: messageID, outcome: messageDeleteOutcomeDeleted}
	}

	classification := classifyMessageDeleteError(err)
	return messageDeleteResult{
		messageID:   messageID,
		outcome:     classification.outcome,
		err:         err,
		retryDelay:  classification.retryDelay,
		errorReason: classification.reason,
	}
}

func (b *Bot) stopCleanupTask(guildID, channelID string) (err error) {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	var observedTask *CleanupTask
	var snapshot *cleanupStopConfigSnapshot
	var snapshotObserved bool
	var exactInactiveStop bool

	b.beginCleanupStop(taskKey)
	if b.afterBeginCleanupStopFn != nil {
		b.afterBeginCleanupStopFn(taskKey)
	}
	observedTask = b.currentCleanupTask(taskKey)
	defer func() {
		b.endCleanupStop(taskKey)
		if exactInactiveStop {
			b.restoreSurvivingInactivePolicyAfterStop(cleanupChannelTarget{GuildID: guildID, ID: channelID})
			return // Do not supersede a possible replacement's recovery by key.
		}
		if err != nil && snapshotObserved {
			b.maybeRestoreCleanupRuntimeAfterStopFailure(guildID, channelID, taskKey, observedTask, snapshot)
		}
		if err == nil {
			b.supersedeCleanupRecoveryBackoff(guildID, channelID)
		}
	}()

	snapshot, snapshotObserved, err = b.observeCleanupStopConfigSnapshot(guildID, channelID)
	exactInactiveStop = b.usesExactInactivePolicyRetirement() && (snapshot != nil && snapshot.mode == CleanupModeInactive ||
		snapshot == nil && observedTask != nil && observedTask.Mode == CleanupModeInactive)
	if err != nil {
		return err
	}
	if !snapshotObserved {
		return b.stopCleanupTaskWithoutSnapshot(guildID, channelID, taskKey, observedTask)
	}

	if snapshot == nil {
		removedTask, _ := b.removeObservedCleanupTask(taskKey, observedTask)
		cancelObservedCleanupTask(removedTask)
		return nil
	}
	if snapshot.mode == "" {
		removedConfig, err := b.removePersistedInvalidCleanupStopSnapshot(guildID, channelID, snapshot)
		if err != nil {
			return err
		}
		if !removedConfig {
			if err := b.requireNoCleanupConfigSurvivesStop(guildID, channelID); err != nil {
				return err
			}
		}

		removedTask, _ := b.removeObservedCleanupTask(taskKey, observedTask)
		cancelObservedCleanupTask(removedTask)
		return nil
	}

	if snapshot.mode == CleanupModeTimer {
		var removedConfig bool
		var err error
		if b.db != nil {
			removedConfig, err = b.retireTimerPolicyWithLifetime(b.backgroundContext(), snapshot.policy)
		} else {
			removedConfig, err = b.removeTimerConfigIfMatchesAndInvalidateMessageExpiries(guildID, channelID, snapshot.interval, snapshot.configGeneration)
		}
		if err != nil {
			return err
		}
		if !removedConfig {
			if err := b.requireNoCleanupConfigSurvivesStop(guildID, channelID); err != nil {
				return err
			}
		}
		removedTask, _ := b.removeObservedCleanupTask(taskKey, observedTask)
		cancelObservedCleanupTask(removedTask)
		return nil
	}

	stoppedPolicyRevision := snapshot.policyRevision
	stillTheStoppedPolicy := func() bool {
		return snapshot != nil && snapshot.mode == CleanupModeInactive && snapshot.policyRevision == stoppedPolicyRevision
	}
	for attempt := 0; attempt < cleanupStopGuardedDeleteAttempts && stillTheStoppedPolicy(); attempt++ {
		removedConfig, err := b.removePersistedCleanupStopSnapshot(guildID, channelID, snapshot)
		if err != nil {
			return err
		}
		if removedConfig {
			snapshot = nil
			break
		}

		snapshot, _, err = b.observeCleanupStopConfigSnapshot(guildID, channelID)
		if err != nil {
			return err
		}
	}
	if snapshot != nil && !stillTheStoppedPolicy() {
		return fmt.Errorf("%w: channel %s was reconfigured while it was being stopped", errCleanupConfigSurvivedStop, channelID)
	}
	if snapshot != nil {
		return fmt.Errorf("%w: channel %s", errCleanupConfigSurvivedStop, channelID)
	}

	if !exactInactiveStop || observedTask != nil && observedTask.Mode == CleanupModeInactive && observedTask.policyRevision == stoppedPolicyRevision {
		removedTask, _ := b.removeObservedCleanupTask(taskKey, observedTask)
		cancelObservedCleanupTask(removedTask)
	}
	return nil
}

// Setup may commit while the stop gate prevents its runtime installation. A
// fresh read after releasing the gate is for runtime convergence only, never
// evidence that a retirement succeeded or a reason to retry the delete.
func (b *Bot) restoreSurvivingInactivePolicyAfterStop(target cleanupChannelTarget) {
	ctx := b.backgroundContext()
	current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil {
		if ctx.Err() == nil {
			logger.Warn("Could not read surviving inactive cleanup policy after stop for channel %s: %v", target.ID, err)
		}
		return
	}
	if inactiveActivityReconcileMode(current) == CleanupModeInactive && current.LastActivity != nil && current.PermissionSuspendedAt == nil &&
		!matchesInactiveCleanupTaskPolicy(b.currentCleanupTask(target.taskKey()), current) {
		b.launchInactiveStartupRestoreSnapshot(target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(current))
	}
}
