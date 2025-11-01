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
		remaining := time.Duration(interval)*time.Minute - elapsed
		if remaining > 0 {
			delay = remaining
		} else {
			delay = 0
		}
	} else {
		delay = time.Duration(interval) * time.Minute
	}

	logger.Debug("Starting cleanup task for channel %s with delay %v", channel.Name, delay)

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
	messages, err := b.session.ChannelMessages(channel.ID, MessageFetchBatchSize, "", "", "")
	if err != nil {
		return fmt.Errorf("failed to fetch messages: %w", err)
	}

	deleted := 0
	if len(messages) > 0 {
		messageIDs := make([]string, 0, len(messages))
		for _, msg := range messages {
			messageIDs = append(messageIDs, msg.ID)
		}

		deleted = b.deleteMessages(channel.ID, messageIDs)

		if deleted > 0 {
			logger.Info("Deleted %d messages in channel %s", deleted, channel.Name)
			time.Sleep(PageSleep)
		}
	}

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
		logger.Info("Scheduled cleanup completed in channel %s, deleted %d messages", channel.Name, deleted)
		logger.Debug("Restarting cleanup task for channel %s after cleanup", channel.Name)
		if err := b.startCleanupTask(channel, interval, nil); err != nil {
			logger.Error("Failed to restart cleanup task: %v", err)
			return err
		}
	} else {
		logger.Info("Scheduled cleanup completed in channel %s, no messages to delete. Task suspended until next message.", channel.Name)
		// Keep config enabled in DB so new messages will restart the task
		// Task will be restarted by updateLastActivity when a new message arrives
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
