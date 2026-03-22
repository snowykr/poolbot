package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/errors"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

var errPartialDelete = stdErrors.New("partial delete in cutoff purge")

const (
	minTimerSweepEvery   = time.Minute
	maxTimerSweepEvery   = 5 * time.Minute
	timerRetryBaseDelay  = 30 * time.Second
	maxTimerRetryDelay   = 5 * time.Minute
	timerStartupStep     = 250 * time.Millisecond
	maxTimerStartupDelay = 5 * time.Second
)

func (b *Bot) startInactiveCleanupTask(channel *discordgo.Channel, interval int, lastActivity *time.Time) error {
	// CRITICAL FIX: Save to database BEFORE starting goroutine
	// This ensures state persistence before any async operations begin
	config := &models.ChannelConfig{
		GuildID:      channel.GuildID,
		ChannelID:    channel.ID,
		Enabled:      true,
		Option:       CleanupModeInactive,
		Interval:     interval,
		LastActivity: lastActivity,
	}

	if err := b.db.UpsertChannelConfig(config); err != nil {
		// Wrap database error with proper error type and context
		dbErr := errors.NewDatabaseQueryError(err, "UpsertChannelConfig")
		dbErr.Context = map[string]interface{}{
			"guild_id":   channel.GuildID,
			"channel_id": channel.ID,
			"interval":   interval,
		}
		return errors.NewTaskStartFailedError(dbErr, channel.ID, channel.GuildID, interval)
	}

	return b.startInactiveCleanupRuntime(channel, interval, lastActivity)
}

func (b *Bot) startInactiveCleanupRuntime(channel *discordgo.Channel, interval int, lastActivity *time.Time) error {
	return b.startInactiveCleanupRuntimeWithObservedOwner(channel, interval, lastActivity, nil)
}

func (b *Bot) startInactiveCleanupRuntimeWithObservedOwner(channel *discordgo.Channel, interval int, lastActivity *time.Time, observedOwner *CleanupTask) error {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshotLastActivity := normalizeTimePtr(lastActivity)
	if snapshotLastActivity == nil {
		return nil
	}

	for {
		config, matches, err := b.validateInactiveCleanupStartConfig(channel.GuildID, channel.ID, interval, snapshotLastActivity)
		if err != nil {
			currentTask := b.currentCleanupTask(taskKey)
			installMode := cleanupTaskInstallIfEmpty
			var expectedTask *CleanupTask

			if observedOwner == nil {
				if currentTask != nil {
					return nil
				}
			} else {
				if matchesInactiveCleanupTask(currentTask, interval, snapshotLastActivity) {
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
					return &CleanupTask{
						ChannelID: channel.ID,
						Interval:  interval,
						Mode:      CleanupModeInactive,
						armedAt:   snapshotLastActivity,
						cancel:    cancel,
					}
				},
			)
			if !installed {
				if observedOwner == nil || b.backgroundContext().Err() != nil {
					return nil
				}
				continue
			}

			b.launchInactiveCleanupRuntime(ctx, channel, taskKey, task)
			return nil
		}
		if !matches {
			return nil
		}

		armedAt := normalizeTimePtr(config.LastActivity)
		currentTask := b.currentCleanupTask(taskKey)
		if matchesInactiveCleanupTask(currentTask, config.Interval, armedAt) {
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
				return &CleanupTask{
					ChannelID: channel.ID,
					Interval:  config.Interval,
					Mode:      CleanupModeInactive,
					armedAt:   armedAt,
					cancel:    cancel,
				}
			},
		)
		if !installed {
			if b.backgroundContext().Err() != nil {
				return nil
			}
			continue
		}

		b.launchInactiveCleanupRuntime(ctx, channel, taskKey, task)
		return nil
	}
}

func (b *Bot) newCleanupTaskContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(parent)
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
		cancel()
		return nil, nil, false
	case mode == cleanupTaskInstallIfEmpty && exists:
		b.cleanupTasksMux.Unlock()
		cancel()
		return nil, nil, false
	case mode == cleanupTaskReplaceIfCurrent && currentTask != expectedTask:
		b.cleanupTasksMux.Unlock()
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
		cancel()
		return nil, nil, false
	}
	b.cleanupTasksMux.Unlock()

	if displacedTask != nil && displacedTask.cancel != nil {
		displacedTask.cancel()
	}

	return ctx, task, true
}

func (b *Bot) validateInactiveCleanupStartConfig(guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time) (*models.Channel, bool, error) {
	if snapshotLastActivity == nil {
		return nil, false, nil
	}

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

func matchesInactiveCleanupTask(task *CleanupTask, interval int, armedAt *time.Time) bool {
	return task != nil && task.Mode == CleanupModeInactive && task.Interval == interval && timestampsEqual(task.armedAt, armedAt)
}

func matchesTimerCleanupTask(task *CleanupTask, interval int) bool {
	return task != nil && task.Mode == CleanupModeTimer && task.Interval == interval
}

func (b *Bot) restartInactiveCleanupRuntimeIfCurrent(channel *discordgo.Channel, interval int, lastActivity *time.Time, expectedTask *CleanupTask) (bool, error) {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	ctx, cancel := b.newCleanupTaskContext(b.backgroundContext())
	task := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  interval,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(lastActivity),
		cancel:    cancel,
	}

	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	switch {
	case ctx.Err() != nil:
		b.cleanupTasksMux.Unlock()
		cancel()
		return false, nil
	case expectedTask == nil && exists:
		b.cleanupTasksMux.Unlock()
		cancel()
		return false, nil
	case expectedTask != nil && (!exists || currentTask != expectedTask || currentTask.Mode != CleanupModeInactive):
		b.cleanupTasksMux.Unlock()
		cancel()
		return false, nil
	}
	b.setCleanupTaskLocked(taskKey, task)
	if b.afterConditionalCleanupTaskSetFn != nil {
		b.afterConditionalCleanupTaskSetFn(taskKey, task)
	}
	if ctx.Err() != nil {
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		cancel()
		return false, nil
	}
	b.cleanupTasksMux.Unlock()

	if expectedTask != nil && expectedTask.cancel != nil {
		expectedTask.cancel()
	}

	b.launchInactiveCleanupRuntime(ctx, channel, taskKey, task)
	return true, nil
}

func (b *Bot) restoreInactiveCleanupRuntimeIfMissing(parent context.Context, channel *discordgo.Channel, interval int, lastActivity *time.Time) bool {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	ctx, cancel := b.newCleanupTaskContext(parent)
	task := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  interval,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(lastActivity),
		cancel:    cancel,
	}

	b.cleanupTasksMux.Lock()
	if ctx.Err() != nil {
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

	b.launchInactiveCleanupRuntime(ctx, channel, taskKey, task)
	return true
}

func (b *Bot) launchInactiveCleanupRuntime(ctx context.Context, channel *discordgo.Channel, taskKey string, task *CleanupTask) {
	go func() {
		armedLastActivity := task.armedAt

		for {
			dbConfig, err := b.getChannelConfig(channel.GuildID, channel.ID)
			if err != nil {
				logger.Warn("Retrying inactive cleanup startup validation for channel %s after config lookup failed: %v", channel.Name, err)
				if !b.waitForCleanupDelay(ctx, PageSleep) {
					logger.Debug("Cleanup task cancelled for channel %s", channel.Name)
					b.discardCurrentCleanupTask(taskKey, task)
					return
				}
				continue
			}
			if dbConfig == nil || !dbConfig.Enabled {
				logger.Error("Cleanup task goroutine started but DB state is invalid for channel %s: config=%+v",
					channel.Name, dbConfig)
				b.discardCurrentCleanupTask(taskKey, task)
				return
			}

			normalizedMode, err := normalizePersistedCleanupConfig(dbConfig.Option, dbConfig.Interval)
			if err != nil || normalizedMode != CleanupModeInactive {
				logger.Warn("Inactive cleanup task goroutine started with non-inactive DB state for channel %s: err=%v, mode=%v",
					channel.Name, err, dbConfig.Option)
				b.discardCurrentCleanupTask(taskKey, task)
				return
			}
			if dbConfig.Interval != task.Interval {
				logger.Warn("Inactive cleanup task goroutine started with mismatched interval for channel %s: expected=%d got=%d",
					channel.Name, task.Interval, dbConfig.Interval)
				b.discardCurrentCleanupTask(taskKey, task)
				return
			}
			if armedLastActivity == nil || !timestampsEqual(dbConfig.LastActivity, armedLastActivity) {
				logger.Warn("Inactive cleanup task goroutine started with mismatched last_activity for channel %s", channel.Name)
				b.discardCurrentCleanupTask(taskKey, task)
				return
			}

			break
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
			purgeCutoff := time.Now().UTC().Truncate(time.Millisecond)
			for {
				logger.Info("Executing scheduled cleanup for channel %s", channel.Name)
				if err := b.executeInactiveCleanup(ctx, channel, taskKey, task, armedLastActivity, purgeCutoff); err != nil {
					if isTerminalChannelLookupError(err) {
						retired, retireErr := b.retireTerminalInactiveCleanupTask(channel.GuildID, channel.ID, taskKey, task)
						if retireErr == nil {
							if retired {
								logger.Warn("Stopping inactive cleanup for channel %s after terminal fetch failure and retiring persisted config: %v", channel.Name, err)
							} else {
								logger.Warn("Stopping inactive cleanup for channel %s after terminal fetch failure: %v", channel.Name, err)
							}
							b.discardCurrentCleanupTask(taskKey, task)
							return
						}
						err = retireErr
					}

					logger.Error("Failed to execute cleanup for channel %s: %v", channel.Name, err)
					if stdErrors.Is(err, errPartialDelete) {
						b.discardCurrentCleanupTask(taskKey, task)
						return
					}
					if !b.waitForCleanupDelay(ctx, PageSleep) {
						logger.Debug("Cleanup task cancelled for channel %s", channel.Name)
						b.discardCurrentCleanupTask(taskKey, task)
						return
					}
					continue
				}
				return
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
			b.discardCurrentCleanupTask(taskKey, task)
		}
	}()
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

func (b *Bot) startTimerCleanupTask(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) error {
	return b.startTimerCleanupTaskWithObservedOwner(channel, interval, firstSweepDelay, nil)
}

func (b *Bot) startTimerCleanupTaskWithObservedOwner(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration, observedOwner *CleanupTask) error {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	for {
		config, matches, err := b.validateTimerCleanupStartConfig(channel.GuildID, channel.ID, interval)
		if err != nil {
			currentTask := b.currentCleanupTask(taskKey)
			installMode := cleanupTaskInstallIfEmpty
			var expectedTask *CleanupTask

			if observedOwner == nil {
				if currentTask != nil {
					return nil
				}
			} else {
				if matchesTimerCleanupTask(currentTask, interval) {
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
					return &CleanupTask{
						ChannelID: channel.ID,
						Interval:  interval,
						Mode:      CleanupModeTimer,
						cancel:    cancel,
					}
				},
			)
			if !installed {
				if observedOwner == nil || b.backgroundContext().Err() != nil {
					return nil
				}
				continue
			}

			b.launchTimerCleanupRuntime(ctx, channel, taskKey, task, firstSweepDelay)
			return nil
		}
		if !matches {
			return nil
		}

		currentTask := b.currentCleanupTask(taskKey)
		if matchesTimerCleanupTask(currentTask, config.Interval) {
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
				return &CleanupTask{
					ChannelID: channel.ID,
					Interval:  config.Interval,
					Mode:      CleanupModeTimer,
					cancel:    cancel,
				}
			},
		)
		if !installed {
			if b.backgroundContext().Err() != nil {
				return nil
			}
			continue
		}

		b.launchTimerCleanupRuntime(ctx, channel, taskKey, task, firstSweepDelay)
		return nil
	}
}

func (b *Bot) launchTimerCleanupRuntime(ctx context.Context, channel *discordgo.Channel, taskKey string, task *CleanupTask, firstSweepDelay time.Duration) {
	ttl := time.Duration(task.Interval) * time.Second
	sweepEvery := computeTimerSweepInterval(ttl)
	go b.runTimerCleanupLoop(ctx, channel, taskKey, task, ttl, firstSweepDelay, sweepEvery)
}

func (b *Bot) restoreTimerCleanupRuntimeIfMissing(parent context.Context, channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) bool {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	ctx, cancel := b.newCleanupTaskContext(parent)
	task := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  interval,
		Mode:      CleanupModeTimer,
		cancel:    cancel,
	}

	b.cleanupTasksMux.Lock()
	if ctx.Err() != nil {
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
	if ctx.Err() != nil {
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		cancel()
		return false
	}
	b.cleanupTasksMux.Unlock()

	b.launchTimerCleanupRuntime(ctx, channel, taskKey, task, firstSweepDelay)

	return true
}

func (b *Bot) runTimerCleanupLoop(ctx context.Context, channel *discordgo.Channel, taskKey string, task *CleanupTask, ttl, firstSweepDelay, sweepEvery time.Duration) {
	nextDelay := firstSweepDelay
	failures := 0

	for {
		if !b.waitForCleanupDelay(ctx, nextDelay) {
			logger.Debug("Timer cleanup task cancelled for channel %s", channel.Name)
			b.discardCurrentCleanupTask(taskKey, task)
			return
		}

		keepRunning, err := b.runTimerCleanupSweep(ctx, channel, taskKey, task, ttl)
		if err != nil {
			if !b.isCleanupTaskCurrent(taskKey, task) {
				logger.Debug("Timer cleanup task replaced for channel %s", channel.Name)
				return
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

func (b *Bot) runTimerCleanupSweep(ctx context.Context, channel *discordgo.Channel, taskKey string, task *CleanupTask, ttl time.Duration) (bool, error) {
	shouldContinue, err := b.shouldContinueTimerCleanupRun(ctx, channel.GuildID, channel.ID, taskKey, task)
	if err != nil {
		return true, err
	}
	if !shouldContinue {
		return false, nil
	}

	cutoff := computeTimerCutoff(b.timerNow(), ttl)
	if _, err := runCutoffPurge(
		func(beforeID string) ([]*discordgo.Message, error) {
			return b.fetchChannelMessagesPage(channel.ID, beforeID)
		},
		func(messageIDs []string) int {
			return b.deleteChannelMessages(channel.ID, messageIDs)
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

	return b.retirePersistedTimerCleanupConfig(guildID, channelID, task.Interval)
}

func (b *Bot) retirePersistedTimerCleanupConfig(guildID, channelID string, expectedInterval int) (bool, error) {
	retired, err := b.removeChannelConfigIfMatches(guildID, channelID, CleanupModeTimer, expectedInterval, nil)
	if err != nil {
		return false, fmt.Errorf("failed to retire timer cleanup config: %w", err)
	}

	return retired, nil
}

func (b *Bot) retireTerminalInactiveCleanupTask(guildID, channelID, taskKey string, task *CleanupTask) (bool, error) {
	if !b.isCleanupTaskCurrent(taskKey, task) {
		return false, nil
	}

	return b.retirePersistedInactiveCleanupConfig(guildID, channelID, task.Interval, task.armedAt)
}

func (b *Bot) retirePersistedInactiveCleanupConfig(guildID, channelID string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
	retired, err := b.removeChannelConfigIfMatches(guildID, channelID, CleanupModeInactive, expectedInterval, expectedLastActivity)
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

	if exists && task.cancel != nil {
		task.cancel()
	}
}

func (b *Bot) shouldContinueTimerCleanupRun(ctx context.Context, guildID, channelID, taskKey string, task *CleanupTask) (bool, error) {
	select {
	case <-ctx.Done():
		return false, nil
	default:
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

	return true, nil
}

func (b *Bot) executeInactiveCleanup(ctx context.Context, channel *discordgo.Channel, taskKey string, task *CleanupTask, armedLastActivity *time.Time, purgeCutoff time.Time) error {
	shouldContinue, err := b.shouldContinueCleanupRun(ctx, channel.GuildID, channel.ID, taskKey, task, armedLastActivity)
	if err != nil {
		return err
	}
	if !shouldContinue {
		b.discardCurrentCleanupTask(taskKey, task)
		return nil
	}

	deleted, err := runCutoffPurge(
		func(beforeID string) ([]*discordgo.Message, error) {
			return b.fetchChannelMessagesPage(channel.ID, beforeID)
		},
		func(messageIDs []string) int {
			return b.deleteMessages(channel.ID, messageIDs)
		},
		func() (bool, error) {
			return b.shouldContinueCleanupRun(ctx, channel.GuildID, channel.ID, taskKey, task, armedLastActivity)
		},
		purgeCutoff,
		time.Sleep,
	)
	if err != nil {
		return err
	}

	if !b.isCleanupTaskCurrent(taskKey, task) {
		return nil
	}

	cleared, err := b.db.ClearLastActivityIfMatches(channel.GuildID, channel.ID, armedLastActivity)
	if err != nil {
		return fmt.Errorf("failed to clear last activity: %w", err)
	}
	if !cleared {
		logger.Debug("Skipping cleanup finalization for channel %s because activity changed during purge", channel.Name)
		return nil
	}

	b.discardCurrentCleanupTask(taskKey, task)

	if deleted > 0 {
		logger.Info("Scheduled cleanup completed in channel %s, deleted %d messages", channel.Name, deleted)
	} else {
		logger.Info("Scheduled cleanup completed in channel %s, no messages to delete. Task suspended until next message.", channel.Name)
	}

	return nil
}

func (b *Bot) executeImmediateCleanup(channel *discordgo.Channel, duration *time.Duration) (int, error) {
	deleted := 0
	beforeID := ""

	var cutoff time.Time
	if duration != nil {
		cutoff = time.Now().UTC().Add(-*duration)
	}

	for {
		messages, err := b.fetchChannelMessagesPage(channel.ID, beforeID)
		if err != nil {
			return deleted, fmt.Errorf("failed to fetch messages: %w", err)
		}

		if len(messages) == 0 {
			break
		}

		messageIDs := make([]string, 0, len(messages))
		for _, msg := range messages {
			if duration != nil {
				msgTime, err := discordgo.SnowflakeTimestamp(msg.ID)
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

		deleted += b.deleteChannelMessages(channel.ID, messageIDs)

		if len(messages) < MessageFetchBatchSize {
			break
		}

		beforeID = messages[len(messages)-1].ID
		time.Sleep(PageSleep)
	}

	return deleted, nil
}

func runCutoffPurge(
	fetchPage func(beforeID string) ([]*discordgo.Message, error),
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

func filterMessageIDsBeforeCutoff(messages []*discordgo.Message, cutoff time.Time) []string {
	messageIDs := make([]string, 0, len(messages))
	for _, msg := range messages {
		msgTime, err := discordgo.SnowflakeTimestamp(msg.ID)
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

func (b *Bot) shouldContinueCleanupRun(ctx context.Context, guildID, channelID, taskKey string, task *CleanupTask, armedLastActivity *time.Time) (bool, error) {
	select {
	case <-ctx.Done():
		return false, nil
	default:
	}

	if !b.isCleanupTaskCurrent(taskKey, task) {
		return false, nil
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return false, fmt.Errorf("failed to get channel config during cleanup run: %w", err)
	}
	if config == nil || !config.Enabled {
		return false, nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		logger.Warn("Stopping inactive cleanup for channel %s due to invalid persisted config: %v", channelID, err)
		return false, nil
	}
	if normalizedMode != CleanupModeInactive || config.Interval != task.Interval {
		return false, nil
	}

	return timestampsEqual(config.LastActivity, armedLastActivity), nil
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

	if task.cancel != nil {
		task.cancel()
	}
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

func computeTimerStartupStagger(timerChannelIndex int) time.Duration {
	if timerChannelIndex <= 0 {
		return 0
	}

	stagger := time.Duration(timerChannelIndex) * timerStartupStep
	if stagger > maxTimerStartupDelay {
		return maxTimerStartupDelay
	}

	return stagger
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

// deleteMessages attempts bulk delete first, falls back to individual deletion on failure.
// Returns the number of successfully deleted messages.
func (b *Bot) deleteMessages(channelID string, messageIDs []string) int {
	if len(messageIDs) == 0 {
		return 0
	}

	if len(messageIDs) == 1 {
		if err := b.deleteSingleMessage(channelID, messageIDs[0]); err != nil {
			logger.Warn("Failed to delete message: %v", err)
			return 0
		}
		return 1
	}

	// Try bulk delete first
	if err := b.bulkDeleteMessages(channelID, messageIDs); err != nil {
		logger.Warn("Failed to bulk delete messages, falling back to individual deletion: %v", err)
		// Fallback to individual deletion
		deleted := 0
		for _, msgID := range messageIDs {
			if err := b.deleteSingleMessage(channelID, msgID); err != nil {
				logger.Warn("Failed to delete message: %v", err)
			} else {
				deleted++
			}
			time.Sleep(SingleDeleteSleep)
		}
		return deleted
	}

	return len(messageIDs)
}

func (b *Bot) stopCleanupTask(guildID, channelID string) error {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	if err := b.removeChannelConfig(guildID, channelID); err != nil {
		return err
	}

	b.cleanupTasksMux.Lock()
	task, exists := b.removeCleanupTaskLocked(taskKey)
	b.cleanupTasksMux.Unlock()

	if exists && task.cancel != nil {
		task.cancel()
	}

	return nil
}
