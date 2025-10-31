package bot

import (
	"fmt"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/snowykr/poolbot/internal/logger"
	"github.com/snowykr/poolbot/internal/models"
)

func (b *Bot) startCleanupTask(channel *discordgo.Channel, interval int, lastActivity *time.Time) error {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	b.cleanupTasksMux.Lock()
	if existingTask, exists := b.cleanupTasks[taskKey]; exists {
		close(existingTask.StopChan)
		if existingTask.Timer != nil {
			existingTask.Timer.Stop()
		}
		delete(b.cleanupTasks, taskKey)
	}
	b.cleanupTasksMux.Unlock()

	now := b.Now()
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

	stopChan := make(chan struct{})
	timer := time.AfterFunc(delay, func() {
		select {
		case <-stopChan:
			return
		default:
			if err := b.executeCleanup(channel); err != nil {
				logger.Error("Failed to execute cleanup for channel %s: %v", channel.Name, err)
			}
		}
	})

	task := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  interval,
		Timer:     timer,
		StopChan:  stopChan,
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks[taskKey] = task
	b.cleanupTasksMux.Unlock()

	config := &models.ChannelConfig{
		GuildID:      channel.GuildID,
		ChannelID:    channel.ID,
		Enabled:      true,
		Option:       "periodic",
		Interval:     interval,
		LastActivity: lastActivity,
	}

	if err := b.db.UpsertChannelConfig(config); err != nil {
		return fmt.Errorf("failed to save channel config: %w", err)
	}

	return nil
}

func (b *Bot) executeCleanup(channel *discordgo.Channel) error {
	logger.Info("Starting cleanup for channel %s (ID: %s)", channel.Name, channel.ID)

	deleted := 0
	beforeID := ""

	for {
		messages, err := b.session.ChannelMessages(channel.ID, 100, beforeID, "", "")
		if err != nil {
			return fmt.Errorf("failed to fetch messages: %w", err)
		}

		if len(messages) == 0 {
			break
		}

		messageIDs := make([]string, 0, len(messages))
		for _, msg := range messages {
			messageIDs = append(messageIDs, msg.ID)
		}

		if len(messageIDs) == 1 {
			if err := b.session.ChannelMessageDelete(channel.ID, messageIDs[0]); err != nil {
				logger.Warn("Failed to delete message: %v", err)
			} else {
				deleted++
			}
		} else if len(messageIDs) > 1 {
			if err := b.session.ChannelMessagesBulkDelete(channel.ID, messageIDs); err != nil {
				logger.Warn("Failed to bulk delete messages: %v", err)
				for _, msgID := range messageIDs {
					if err := b.session.ChannelMessageDelete(channel.ID, msgID); err != nil {
						logger.Warn("Failed to delete message: %v", err)
					} else {
						deleted++
					}
					time.Sleep(100 * time.Millisecond)
				}
			} else {
				deleted += len(messageIDs)
			}
		}

		if len(messages) < 100 {
			break
		}

		beforeID = messages[len(messages)-1].ID
		time.Sleep(1 * time.Second)
	}

	logger.Info("Cleanup completed for channel %s: deleted %d messages", channel.Name, deleted)

	if err := b.db.UpdateLastActivity(channel.GuildID, channel.ID, nil); err != nil {
		logger.Error("Failed to clear last activity: %v", err)
	}

	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	b.cleanupTasksMux.Lock()
	if task, exists := b.cleanupTasks[taskKey]; exists {
		close(task.StopChan)
		if task.Timer != nil {
			task.Timer.Stop()
		}
		delete(b.cleanupTasks, taskKey)
	}
	b.cleanupTasksMux.Unlock()

	return nil
}

func (b *Bot) executeImmediateCleanup(channel *discordgo.Channel, duration *time.Duration) (int, error) {
	deleted := 0
	beforeID := ""

	var cutoff time.Time
	if duration != nil {
		cutoff = b.Now().Add(-*duration)
	}

	for {
		messages, err := b.session.ChannelMessages(channel.ID, 100, beforeID, "", "")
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

		if len(messageIDs) == 1 {
			if err := b.session.ChannelMessageDelete(channel.ID, messageIDs[0]); err != nil {
				logger.Warn("Failed to delete message: %v", err)
			} else {
				deleted++
			}
		} else if len(messageIDs) > 1 {
			if err := b.session.ChannelMessagesBulkDelete(channel.ID, messageIDs); err != nil {
				logger.Warn("Failed to bulk delete messages: %v", err)
				for _, msgID := range messageIDs {
					if err := b.session.ChannelMessageDelete(channel.ID, msgID); err != nil {
						logger.Warn("Failed to delete message: %v", err)
					} else {
						deleted++
					}
					time.Sleep(100 * time.Millisecond)
				}
			} else {
				deleted += len(messageIDs)
			}
		}

		if len(messages) < 100 {
			break
		}

		beforeID = messages[len(messages)-1].ID
		time.Sleep(1 * time.Second)
	}

	return deleted, nil
}

func (b *Bot) stopCleanupTask(guildID, channelID string) error {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	b.cleanupTasksMux.Lock()
	defer b.cleanupTasksMux.Unlock()

	if task, exists := b.cleanupTasks[taskKey]; exists {
		close(task.StopChan)
		if task.Timer != nil {
			task.Timer.Stop()
		}
		delete(b.cleanupTasks, taskKey)
	}

	if err := b.db.RemoveChannelConfig(guildID, channelID); err != nil {
		return err
	}

	return nil
}
