package bot

import (
	"context"
	"fmt"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/errors"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

func (b *Bot) startCleanupTask(channel *discordgo.Channel, interval int, lastActivity *time.Time) error {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	// Cancel existing task if any
	b.cleanupTasksMux.Lock()
	if existingTask, exists := b.cleanupTasks[taskKey]; exists {
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		if existingTask.cancel != nil {
			existingTask.cancel()
		}
	} else {
		b.cleanupTasksMux.Unlock()
	}

	// Calculate delay in UTC since lastActivity is stored in UTC
	now := time.Now().UTC()
	var delay time.Duration

	if lastActivity != nil {
		elapsed := now.Sub(*lastActivity)
		remaining := time.Duration(interval)*time.Second - elapsed
		if remaining > 0 {
			delay = remaining
		} else {
			delay = 0
		}
	} else {
		delay = time.Duration(interval) * time.Second
	}

	logger.Debug("Starting cleanup task for channel %s with delay %v", channel.Name, delay)

	// Get existing config to preserve cleanup mode settings
	//
	// RACE CONDITION NOTE:
	// There is a potential time-of-check-time-of-use (TOCTOU) race between reading
	// existingConfig here and upserting the new config below. If another goroutine
	// modifies the cleanup mode settings between these operations, the changes may be
	// overwritten by this function's upsert.
	//
	// Risk Assessment:
	// - Impact: LOW - Cleanup mode changes are infrequent (typically user-initiated)
	// - Likelihood: LOW - Task restarts are also infrequent
	// - Mitigation: Last write wins; task restarts will eventually converge to correct state
	//
	// This behavior is considered acceptable because:
	// 1. Config changes are rare user actions, not high-frequency operations
	// 2. The database is the source of truth; next cleanup cycle will use correct config
	// 3. Adding database transactions would add significant complexity for minimal benefit
	// 4. Defensive checks in the goroutine (lines 108-116) detect and handle inconsistencies
	//
	// Alternative: Use database transaction with SELECT FOR UPDATE to prevent concurrent modifications
	existingConfig, err := b.db.GetChannelConfig(channel.GuildID, channel.ID)
	if err != nil {
		// Wrap database error with proper error type and context
		dbErr := errors.NewDatabaseQueryError(err, "GetChannelConfig")
		dbErr.Context = map[string]interface{}{
			"guild_id":   channel.GuildID,
			"channel_id": channel.ID,
		}
		return errors.NewTaskStartFailedError(dbErr, channel.ID, channel.GuildID, interval)
	}

	// CRITICAL FIX: Save to database BEFORE starting goroutine
	// This ensures state persistence before any async operations begin
	config := &models.ChannelConfig{
		GuildID:      channel.GuildID,
		ChannelID:    channel.ID,
		Enabled:      true,
		Option:       "periodic",
		Interval:     interval,
		LastActivity: lastActivity,
	}

	// Preserve existing cleanup mode settings or use defaults
	if existingConfig != nil {
		config.CleanupMode = existingConfig.CleanupMode
		config.BatchSize = existingConfig.BatchSize
		config.TimeWindowHours = existingConfig.TimeWindowHours
	} else {
		config.CleanupMode = models.CleanupModeBatch
		config.BatchSize = models.MaxBatchSize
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

	// Create context and task AFTER successful DB save
	ctx, cancel := context.WithCancel(context.Background())
	task := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  interval,
		cancel:    cancel,
	}

	// Update in-memory state only after DB persistence
	b.cleanupTasksMux.Lock()
	b.setCleanupTaskLocked(taskKey, task)
	b.cleanupTasksMux.Unlock()

	// Start cleanup goroutine only after DB and in-memory state are consistent
	go func() {
		// Defensive check: Verify DB state exists on goroutine startup
		// This catches edge cases where DB might have been modified between save and goroutine start
		if dbConfig, err := b.db.GetChannelConfig(channel.GuildID, channel.ID); err != nil || dbConfig == nil || !dbConfig.Enabled {
			logger.Error("Cleanup task goroutine started but DB state is invalid for channel %s: err=%v, config=%+v",
				channel.Name, err, dbConfig)
			// Clean up in-memory state to match DB
			b.cleanupTasksMux.Lock()
			delete(b.cleanupTasks, taskKey)
			b.cleanupTasksMux.Unlock()
			return
		}

		timer := time.NewTimer(delay)
		defer timer.Stop()

		select {
		case <-timer.C:
			logger.Info("Executing scheduled cleanup for channel %s", channel.Name)
			if err := b.executeCleanup(channel); err != nil {
				logger.Error("Failed to execute cleanup for channel %s: %v", channel.Name, err)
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
	}()

	return nil
}

func (b *Bot) executeCleanup(channel *discordgo.Channel) error {
	startTime := time.Now()

	// Get channel config to determine cleanup mode
	config, err := b.db.GetChannelConfig(channel.GuildID, channel.ID)
	if err != nil {
		// Wrap database error with proper error type and context
		dbErr := errors.NewDatabaseQueryError(err, "GetChannelConfig")
		dbErr.Context = map[string]interface{}{
			"guild_id":   channel.GuildID,
			"channel_id": channel.ID,
			"channel_name": channel.Name,
		}
		return dbErr
	}

	if config == nil {
		// Config not found in database (should not happen for scheduled cleanups)
		// This indicates a data consistency issue
		return errors.NewDatabaseNotFoundError("channels", channel.ID)
	}

	// Default to batch mode if not specified (backward compatibility)
	cleanupMode := config.CleanupMode
	if cleanupMode == "" {
		cleanupMode = models.CleanupModeBatch
	}

	batchSize := config.BatchSize
	if batchSize <= 0 || batchSize > models.MaxBatchSize {
		batchSize = MessageFetchBatchSize
	}

	logger.Info("Starting scheduled cleanup for channel %s (mode: %s, batch_size: %d)",
		channel.Name, cleanupMode, batchSize)

	var deleted int

	switch cleanupMode {
	case models.CleanupModeBatch:
		deleted, err = b.executeBatchCleanup(channel, batchSize)
	case models.CleanupModeFull:
		deleted, err = b.executeFullCleanup(channel)
	case models.CleanupModeTimeBased:
		deleted, err = b.executeTimeBasedCleanup(channel, config.TimeWindowHours)
	default:
		// Invalid cleanup mode - this is a validation/config error
		return errors.NewInvalidInputError("cleanup_mode", cleanupMode,
			"one of: batch, full, time-based")
	}

	if err != nil {
		// Wrap the error from cleanup execution with task context
		taskErr := errors.NewTaskFailedError(err, fmt.Sprintf("%s:%s", channel.GuildID, channel.ID))
		taskErr.Context = map[string]interface{}{
			"channel_name": channel.Name,
			"cleanup_mode": cleanupMode,
			"operation":    "executeCleanup",
		}
		return taskErr
	}

	duration := time.Since(startTime)
	logger.Info("Scheduled cleanup completed in channel %s: deleted %d messages in %v (mode: %s)",
		channel.Name, deleted, duration, cleanupMode)

	// Clear last activity regardless of deletion result
	if err := b.db.UpdateLastActivity(channel.GuildID, channel.ID, nil); err != nil {
		logger.Error("Failed to clear last activity: %v", err)
	}

	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	// Read task info under lock, then cancel outside lock
	b.cleanupTasksMux.Lock()
	task, exists := b.removeCleanupTaskLocked(taskKey)
	b.cleanupTasksMux.Unlock()

	if !exists {
		logger.Warn("No cleanup task found for channel %s after cleanup", channel.Name)
		return nil
	}

	// Cancel old task outside the lock
	interval := task.Interval
	if task.cancel != nil {
		task.cancel()
	}

	// Only restart task if messages were deleted
	if deleted > 0 {
		logger.Debug("Restarting cleanup task for channel %s after cleanup", channel.Name)
		if err := b.startCleanupTask(channel, interval, nil); err != nil {
			logger.Error("Failed to restart cleanup task: %v", err)
			return err
		}
	} else {
		logger.Info("No messages to delete. Task suspended until next message.")
		// Keep config enabled in DB so new messages will restart the task
		// Task will be restarted by updateLastActivity when a new message arrives
	}

	return nil
}

// executeBatchCleanup deletes only the most recent N messages per cleanup cycle.
// This mode is optimal for high-frequency cleanup (e.g., every few minutes) as it
// minimizes API usage by fetching and deleting only a single batch of messages.
//
// Parameters:
//   - channel: The Discord channel to clean up
//   - batchSize: Number of recent messages to delete (1-100)
//
// Returns:
//   - int: Number of messages successfully deleted
//   - error: Error if message fetching or deletion fails
func (b *Bot) executeBatchCleanup(channel *discordgo.Channel, batchSize int) (int, error) {
	messages, err := b.session.ChannelMessages(channel.ID, batchSize, "", "", "")
	if err != nil {
		return 0, fmt.Errorf("failed to fetch messages: %w", err)
	}

	deleted := 0
	if len(messages) > 0 {
		messageIDs := make([]string, 0, len(messages))
		for _, msg := range messages {
			messageIDs = append(messageIDs, msg.ID)
		}

		deleted = b.deleteMessages(channel.ID, messageIDs)

		if deleted > 0 {
			logger.Debug("Batch cleanup: deleted %d messages", deleted)
			time.Sleep(PageSleep)
		}
	}

	return deleted, nil
}

// executeFullCleanup deletes ALL messages in the channel using pagination.
// This mode performs a complete channel sweep similar to immediate cleanup, suitable
// for low-frequency cleanup (e.g., daily/weekly). Uses pagination to process all messages
// while respecting Discord rate limits.
//
// Warning: This mode can be expensive for channels with thousands of messages, potentially
// requiring many API calls and significant time to complete.
//
// PAGINATION BEHAVIOR NOTE:
// Discord's ChannelMessages API uses message IDs for pagination (not timestamps).
// Messages are returned in reverse chronological order (newest first).
//
// Potential Issue: If new messages arrive during pagination, they may be missed
// - Example scenario:
//   1. Cleanup starts, fetches messages 1-100 (most recent)
//   2. User sends new message 101 while cleanup is processing
//   3. Cleanup continues with beforeID=100 (last message from first batch)
//   4. Message 101 is not included in remaining pages
//
// Risk Assessment:
// - Risk Level: LOW - Acceptable for periodic cleanup
// - Reason: Periodic cleanup runs regularly (every N seconds/minutes)
// - Result: Missed messages will be caught in the next cleanup cycle
// - This behavior is expected and documented for periodic cleanup operations
//
// Alternative: Use timestamp-based pagination (not supported by Discord API)
//
// Parameters:
//   - channel: The Discord channel to clean up
//
// Returns:
//   - int: Total number of messages successfully deleted
//   - error: Error if message fetching or deletion fails during pagination
func (b *Bot) executeFullCleanup(channel *discordgo.Channel) (int, error) {
	deleted := 0
	beforeID := ""
	pageCount := 0

	for {
		messages, err := b.session.ChannelMessages(channel.ID, MessageFetchBatchSize, beforeID, "", "")
		if err != nil {
			return deleted, fmt.Errorf("failed to fetch messages: %w", err)
		}

		if len(messages) == 0 {
			break
		}

		messageIDs := make([]string, 0, len(messages))
		for _, msg := range messages {
			messageIDs = append(messageIDs, msg.ID)
		}

		batchDeleted := b.deleteMessages(channel.ID, messageIDs)
		deleted += batchDeleted
		pageCount++

		logger.Debug("Full cleanup: page %d, deleted %d messages (total: %d)",
			pageCount, batchDeleted, deleted)

		if len(messages) < MessageFetchBatchSize {
			break
		}

		beforeID = messages[len(messages)-1].ID
		time.Sleep(PageSleep)
	}

	return deleted, nil
}

// executeTimeBasedCleanup deletes messages within a specified time window.
// This hybrid mode deletes all messages from the last N hours, balancing thoroughness
// with performance. Uses pagination to process messages until all messages in a batch
// are older than the cutoff time.
//
// The function handles out-of-order messages correctly by only stopping when ALL messages
// in a batch are older than the cutoff, preventing premature termination.
//
// Parameters:
//   - channel: The Discord channel to clean up
//   - timeWindowHours: Pointer to the number of hours to look back (must be positive)
//
// Returns:
//   - int: Total number of messages successfully deleted within the time window
//   - error: Error if timeWindowHours is invalid or if message fetching/deletion fails
func (b *Bot) executeTimeBasedCleanup(channel *discordgo.Channel, timeWindowHours *int) (int, error) {
	if timeWindowHours == nil || *timeWindowHours <= 0 {
		return 0, fmt.Errorf("invalid time window: must be a positive number of hours")
	}

	cutoff := time.Now().UTC().Add(-time.Duration(*timeWindowHours) * time.Hour)
	deleted := 0
	beforeID := ""
	pageCount := 0

	logger.Debug("Time-based cleanup: deleting messages from last %d hours (cutoff: %s)",
		*timeWindowHours, cutoff.Format(time.RFC3339))

	for {
		messages, err := b.session.ChannelMessages(channel.ID, MessageFetchBatchSize, beforeID, "", "")
		if err != nil {
			return deleted, fmt.Errorf("failed to fetch messages: %w", err)
		}

		if len(messages) == 0 {
			break
		}

		messageIDs := make([]string, 0, len(messages))
		allMessagesOld := true

		for _, msg := range messages {
			msgTime, err := discordgo.SnowflakeTimestamp(msg.ID)
			if err != nil {
				logger.Warn("Failed to parse message timestamp for %s: %v", msg.ID, err)
				continue
			}

			if msgTime.Before(cutoff) {
				continue // Skip this old message
			}

			allMessagesOld = false
			messageIDs = append(messageIDs, msg.ID)
		}

		if len(messageIDs) > 0 {
			batchDeleted := b.deleteMessages(channel.ID, messageIDs)
			deleted += batchDeleted
			pageCount++

			logger.Debug("Time-based cleanup: page %d, deleted %d messages (total: %d)",
				pageCount, batchDeleted, deleted)
		}

		// Only stop if ALL messages in this batch were older than the cutoff
		// This ensures we don't miss newer messages that might appear later in the batch
		if allMessagesOld || len(messages) < MessageFetchBatchSize {
			break
		}

		beforeID = messages[len(messages)-1].ID
		time.Sleep(PageSleep)
	}

	return deleted, nil
}

func (b *Bot) executeImmediateCleanup(channel *discordgo.Channel, duration *time.Duration) (int, error) {
	deleted := 0
	beforeID := ""

	var cutoff time.Time
	if duration != nil {
		cutoff = time.Now().UTC().Add(-*duration)
	}

	for {
		messages, err := b.session.ChannelMessages(channel.ID, MessageFetchBatchSize, beforeID, "", "")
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

		deleted += b.deleteMessages(channel.ID, messageIDs)

		if len(messages) < MessageFetchBatchSize {
			break
		}

		beforeID = messages[len(messages)-1].ID
		time.Sleep(PageSleep)
	}

	return deleted, nil
}

// deleteMessages attempts bulk delete first, falls back to individual deletion on failure.
// Returns the number of successfully deleted messages.
func (b *Bot) deleteMessages(channelID string, messageIDs []string) int {
	if len(messageIDs) == 0 {
		return 0
	}

	if len(messageIDs) == 1 {
		if err := b.session.ChannelMessageDelete(channelID, messageIDs[0]); err != nil {
			logger.Warn("Failed to delete message: %v", err)
			return 0
		}
		return 1
	}

	// Try bulk delete first
	if err := b.session.ChannelMessagesBulkDelete(channelID, messageIDs); err != nil {
		logger.Warn("Failed to bulk delete messages, falling back to individual deletion: %v", err)
		// Fallback to individual deletion
		deleted := 0
		for _, msgID := range messageIDs {
			if err := b.session.ChannelMessageDelete(channelID, msgID); err != nil {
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

	// Remove task under lock, cancel outside lock
	b.cleanupTasksMux.Lock()
	task, exists := b.removeCleanupTaskLocked(taskKey)
	b.cleanupTasksMux.Unlock()

	if exists && task.cancel != nil {
		task.cancel()
	}

	if err := b.db.RemoveChannelConfig(guildID, channelID); err != nil {
		return err
	}

	return nil
}
