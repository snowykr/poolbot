package bot

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/logger"
	"poolbot/internal/tts"

	"github.com/bwmarrin/discordgo"
)

// Time conversion constants
const (
	SecondsPerMinute = 60
	SecondsPerHour   = 3600
	SecondsPerDay    = 86400
	HoursPerDay      = 24
)

// TTS constants
const (
	MaxTTSLength = 500 // Maximum characters for TTS messages
)

// Bot represents a Discord bot instance that manages channel message cleanup tasks.
type Bot struct {
	config          *config.Config
	db              *database.Database
	session         *discordgo.Session
	cleanupTasks    map[string]*CleanupTask
	cleanupTasksMux sync.RWMutex
	timezone        *time.Location
	ttsService      *tts.Service
}

// CleanupTask represents a scheduled cleanup task for a Discord channel.
type CleanupTask struct {
	ChannelID string
	Interval  int
	cancel    context.CancelFunc
}

// New creates a new Bot instance with the given configuration and database.
// It initializes the Discord session and sets up event handlers.
func New(cfg *config.Config, db *database.Database) (*Bot, error) {
	session, err := discordgo.New("Bot " + cfg.DiscordToken)
	if err != nil {
		return nil, fmt.Errorf("failed to create Discord session: %w", err)
	}

	session.Identify.Intents = discordgo.IntentsGuilds | discordgo.IntentsGuildMessages | discordgo.IntentsGuildVoiceStates

	tz, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		logger.Warn("Failed to load timezone %s, using UTC: %v", cfg.Timezone, err)
		tz = time.UTC
	}

	// Initialize TTS service
	ttsService := tts.NewService(cfg.ElevenLabsAPIKey, db)

	bot := &Bot{
		config:       cfg,
		db:           db,
		session:      session,
		cleanupTasks: make(map[string]*CleanupTask),
		timezone:     tz,
		ttsService:   ttsService,
	}

	session.AddHandler(bot.onReady)
	session.AddHandler(bot.onMessageCreate)
	session.AddHandler(bot.onInteractionCreate)

	return bot, nil
}

// Start opens the Discord session and connects the bot to Discord.
func (b *Bot) Start() error {
	if err := b.session.Open(); err != nil {
		return fmt.Errorf("failed to open Discord session: %w", err)
	}

	logger.Info("Bot connected to Discord")
	return nil
}

// Stop gracefully shuts down the bot by canceling all cleanup tasks and closing the Discord session.
func (b *Bot) Stop() {
	b.cleanupTasksMux.Lock()
	tasks := make([]*CleanupTask, 0, len(b.cleanupTasks))
	for _, task := range b.cleanupTasks {
		tasks = append(tasks, task)
	}
	b.cleanupTasks = make(map[string]*CleanupTask)
	b.cleanupTasksMux.Unlock()

	// Cancel all tasks outside the lock
	for _, task := range tasks {
		if task.cancel != nil {
			task.cancel()
		}
	}

	// Close TTS service
	if b.ttsService != nil {
		b.ttsService.Close()
	}

	if b.session != nil {
		b.session.Close()
	}
	logger.Info("Bot disconnected from Discord")
}

// onReady is called when the bot successfully connects to Discord.
// It registers slash commands and loads persistent channel configurations.
func (b *Bot) onReady(s *discordgo.Session, event *discordgo.Ready) {
	logger.Info("Bot logged in: %s (ID: %s)", s.State.User.Username, s.State.User.ID)
	logger.Info("Number of connected servers: %d", len(event.Guilds))

	if err := b.registerCommands(); err != nil {
		logger.Error("Failed to register commands: %v", err)
	}

	if err := b.loadPersistentData(); err != nil {
		logger.Error("Failed to load persistent data: %v", err)
	}
}

func (b *Bot) loadPersistentData() error {
	channels, err := b.db.GetAllEnabledChannels()
	if err != nil {
		return fmt.Errorf("failed to get enabled channels: %w", err)
	}

	logger.Info("Found %d enabled channels in configuration", len(channels))

	for _, ch := range channels {
		channel, err := b.session.Channel(ch.ChannelID)
		if err != nil {
			logger.Warn("Channel ID %s not found, skipping: %v", ch.ChannelID, err)
			continue
		}

		if !ch.Enabled {
			logger.Debug("Channel %s (ID: %s) is disabled, skipping", channel.Name, ch.ChannelID)
			continue
		}

		if err := b.startCleanupTask(channel, ch.Interval, ch.LastActivity); err != nil {
			logger.Error("Failed to start cleanup task for channel %s: %v", channel.Name, err)
			continue
		}

		logger.Info("Channel loaded: %s (ID: %s), interval: %s", channel.Name, ch.ChannelID, formatIntervalForLog(ch.Interval))
	}

	return nil
}

func (b *Bot) onMessageCreate(s *discordgo.Session, m *discordgo.MessageCreate) {
	if m.Author.Bot {
		return
	}

	channel, err := s.Channel(m.ChannelID)
	if err != nil {
		logger.Error("Failed to get channel: %v", err)
		return
	}

	// Handle cleanup tasks
	config, err := b.db.GetChannelConfig(channel.GuildID, m.ChannelID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		return
	}

	if config != nil && config.Enabled {
		logger.Debug("Message received in tracked channel %s, resetting timer", channel.Name)
		now := time.Now().UTC() // Always store in UTC
		if err := b.updateLastActivity(channel.GuildID, m.ChannelID, &now); err != nil {
			logger.Error("Failed to update last activity: %v", err)
		}
	}

	// Handle TTS
	enabled, err := b.ttsService.IsChannelEnabled(channel.GuildID, m.ChannelID)
	if err != nil {
		logger.Error("Failed to check TTS channel status: %v", err)
		return
	}

	if enabled && m.Content != "" {
		// Validate message length
		// TODO: The message length validation uses len(m.Content) which counts bytes, not characters. For Unicode text, this can be misleading.
		if len(m.Content) > MaxTTSLength {
			logger.Warn("TTS message from %s exceeds max length: %d > %d", m.Author.Username, len(m.Content), MaxTTSLength)
			// Add warning reaction
			if err := s.MessageReactionAdd(m.ChannelID, m.ID, "⚠️"); err != nil {
				logger.Warn("Failed to add warning reaction: %v", err)
			}
			return
		}

		logger.Info("TTS message from %s in channel %s: %s", m.Author.Username, channel.Name, m.Content)

		// Process TTS in background
		// TODO: Handle errors more
		go func() {
			if err := b.ttsService.SynthesizeSpeech(channel.GuildID, m.Author.ID, m.Content); err != nil {
				logger.Error("Failed to synthesize speech: %v", err)

				// Check if it's a rate limit error
				if strings.Contains(err.Error(), "rate limit") {
					// Add rate limit reaction
					if err := s.MessageReactionAdd(m.ChannelID, m.ID, "⏱️"); err != nil {
						logger.Warn("Failed to add rate limit reaction: %v", err)
					}
				} else {
					// Add general error reaction
					if err := s.MessageReactionAdd(m.ChannelID, m.ID, "❌"); err != nil {
						logger.Warn("Failed to add error reaction: %v", err)
					}
				}
			} else {
				// Add reaction to indicate success
				if err := s.MessageReactionAdd(m.ChannelID, m.ID, "🔊"); err != nil {
					logger.Warn("Failed to add success reaction: %v", err)
				}
			}
		}()
	}
}

// removeCleanupTaskLocked removes and returns a task. Must be called with lock held.
func (b *Bot) removeCleanupTaskLocked(taskKey string) (*CleanupTask, bool) {
	task, exists := b.cleanupTasks[taskKey]
	if exists {
		delete(b.cleanupTasks, taskKey)
	}
	return task, exists
}

// setCleanupTaskLocked sets a task. Must be called with lock held.
func (b *Bot) setCleanupTaskLocked(taskKey string, task *CleanupTask) {
	b.cleanupTasks[taskKey] = task
}

func (b *Bot) updateLastActivity(guildID, channelID string, lastActivity *time.Time) error {
	logger.Debug("Updating last activity for channel %s to %v", channelID, lastActivity)

	if err := b.db.UpdateLastActivity(guildID, channelID, lastActivity); err != nil {
		logger.Error("Failed to update last activity in DB: %v", err)
		return err
	}

	channel, err := b.session.Channel(channelID)
	if err != nil {
		return err
	}

	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	// Read task info under lock, then cancel outside lock
	b.cleanupTasksMux.Lock()
	task, exists := b.removeCleanupTaskLocked(taskKey)
	b.cleanupTasksMux.Unlock()

	var interval int
	if exists {
		// Cancel old task outside the lock
		interval = task.Interval
		if task.cancel != nil {
			task.cancel()
		}
		logger.Debug("Restarting cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(interval))
	} else {
		// Task doesn't exist (was suspended or never started)
		// Get interval from DB config
		config, err := b.db.GetChannelConfig(guildID, channelID)
		if err != nil {
			return fmt.Errorf("failed to get channel config: %w", err)
		}
		if config == nil || !config.Enabled {
			logger.Debug("No enabled config found for channel %s", channelID)
			return nil
		}
		interval = config.Interval
		logger.Info("Resuming cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(interval))
	}

	if err := b.startCleanupTask(channel, interval, lastActivity); err != nil {
		return err
	}

	return nil
}

func (b *Bot) Now() time.Time {
	return time.Now().In(b.timezone)
}

// formatIntervalForLog formats interval in seconds for logging
func formatIntervalForLog(seconds int) string {
	if seconds < SecondsPerMinute {
		return fmt.Sprintf("%ds", seconds)
	}

	minutes := seconds / SecondsPerMinute
	remainingSeconds := seconds % SecondsPerMinute

	if minutes < SecondsPerMinute {
		if remainingSeconds == 0 {
			return fmt.Sprintf("%dm", minutes)
		}
		return fmt.Sprintf("%dm %ds", minutes, remainingSeconds)
	}

	hours := minutes / SecondsPerMinute
	remainingMinutes := (seconds % SecondsPerHour) / SecondsPerMinute
	remainingSeconds = seconds % SecondsPerMinute

	if hours < HoursPerDay {
		if remainingMinutes == 0 && remainingSeconds == 0 {
			return fmt.Sprintf("%dh", hours)
		} else if remainingSeconds == 0 {
			return fmt.Sprintf("%dh %dm", hours, remainingMinutes)
		}
		return fmt.Sprintf("%dh %dm %ds", hours, remainingMinutes, remainingSeconds)
	}

	days := hours / HoursPerDay
	remainingHours := hours % HoursPerDay
	remainingMinutes = (seconds % SecondsPerHour) / SecondsPerMinute
	remainingSeconds = seconds % SecondsPerMinute

	parts := []string{fmt.Sprintf("%dd", days)}
	if remainingHours > 0 {
		parts = append(parts, fmt.Sprintf("%dh", remainingHours))
	}
	if remainingMinutes > 0 {
		parts = append(parts, fmt.Sprintf("%dm", remainingMinutes))
	}
	if remainingSeconds > 0 {
		parts = append(parts, fmt.Sprintf("%ds", remainingSeconds))
	}

	return strings.Join(parts, " ")
}
