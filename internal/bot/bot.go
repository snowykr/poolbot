package bot

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/logger"
)

// ActivityState tracks in-memory activity state for a channel
type ActivityState struct {
	lastActivity time.Time // Current last activity timestamp (in-memory)
	lastDBSync   time.Time // Last time we synced to database
	dirty        bool      // Whether state has changed since last DB sync
}

// Bot represents a Discord bot instance that manages channel message cleanup tasks.
type Bot struct {
	config          *config.Config
	db              *database.Database
	session         *discordgo.Session
	cleanupTasks    map[string]*CleanupTask
	cleanupTasksMux sync.RWMutex
	timezone        *time.Location
	// In-memory activity tracking
	activityStates    map[string]*ActivityState
	activityStatesMux sync.RWMutex
	// Background sync control
	syncCancel context.CancelFunc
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

	session.Identify.Intents = discordgo.IntentsGuilds | discordgo.IntentsGuildMessages

	tz, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		logger.Warn("Failed to load timezone %s, using UTC: %v", cfg.Timezone, err)
		tz = time.UTC
	}

	bot := &Bot{
		config:         cfg,
		db:             db,
		session:        session,
		cleanupTasks:   make(map[string]*CleanupTask),
		timezone:       tz,
		activityStates: make(map[string]*ActivityState),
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

	// Start background sync worker
	b.startBackgroundSync()

	logger.Info("Bot connected to Discord")
	return nil
}

// Stop gracefully shuts down the bot by canceling all cleanup tasks and closing the Discord session.
func (b *Bot) Stop() {
	// Cancel background sync worker first
	if b.syncCancel != nil {
		b.syncCancel()
	}

	// Flush all pending activity updates to database
	logger.Info("Flushing pending activity updates to database...")
	b.flushAllActivityStates()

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

		logger.Info("Channel loaded: %s (ID: %s), interval: %d min", channel.Name, ch.ChannelID, ch.Interval)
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
	if lastActivity == nil {
		return fmt.Errorf("lastActivity cannot be nil")
	}

	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	// Update in-memory state (fast, no I/O)
	b.activityStatesMux.Lock()
	state, exists := b.activityStates[taskKey]
	if !exists {
		state = &ActivityState{
			lastActivity: *lastActivity,
			lastDBSync:   time.Time{}, // Never synced
			dirty:        true,
		}
		b.activityStates[taskKey] = state
	} else {
		state.lastActivity = *lastActivity
		state.dirty = true
	}
	previousActivity := state.lastActivity
	b.activityStatesMux.Unlock()

	logger.Debug("Updated in-memory activity for channel %s to %v", channelID, lastActivity)

	// Determine if we need to restart the timer
	needsRestart := b.shouldRestartTimer(taskKey, previousActivity, *lastActivity)

	if !needsRestart {
		logger.Debug("Timer restart not needed for channel %s (change too small)", channelID)
		return nil
	}

	// Get channel info
	channel, err := b.session.Channel(channelID)
	if err != nil {
		return err
	}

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
		logger.Debug("Restarting cleanup task for channel %s with interval %d min", channel.Name, interval)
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
		logger.Info("Resuming cleanup task for channel %s with interval %d min", channel.Name, interval)

		// First message after idle - sync to DB immediately
		if err := b.syncActivityStateToDB(guildID, channelID, lastActivity); err != nil {
			logger.Error("Failed to sync initial activity to DB: %v", err)
		}
	}

	if err := b.startCleanupTask(channel, interval, lastActivity); err != nil {
		return err
	}

	return nil
}

// shouldRestartTimer determines if timer restart is needed based on threshold
func (b *Bot) shouldRestartTimer(taskKey string, oldActivity, newActivity time.Time) bool {
	b.cleanupTasksMux.RLock()
	task, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()

	if !exists {
		// No task running, needs restart
		return true
	}

	// Calculate if the change is significant enough
	intervalDuration := time.Duration(task.Interval) * time.Minute
	timeDiff := newActivity.Sub(oldActivity)

	// Only restart if the time difference is greater than threshold% of interval
	threshold := float64(b.config.TimerResetThresholdPercent) / 100.0
	thresholdDuration := time.Duration(float64(intervalDuration) * threshold)

	return timeDiff >= thresholdDuration
}

// syncActivityStateToDB persists a single activity state to database
func (b *Bot) syncActivityStateToDB(guildID, channelID string, lastActivity *time.Time) error {
	if err := b.db.UpdateLastActivity(guildID, channelID, lastActivity); err != nil {
		return err
	}

	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	b.activityStatesMux.Lock()
	if state, exists := b.activityStates[taskKey]; exists {
		state.lastDBSync = time.Now().UTC()
		state.dirty = false
	}
	b.activityStatesMux.Unlock()

	logger.Debug("Synced activity state to DB for channel %s", channelID)
	return nil
}

// flushAllActivityStates writes all dirty activity states to database
func (b *Bot) flushAllActivityStates() {
	b.activityStatesMux.RLock()
	dirtyStates := make(map[string]*ActivityState)
	for key, state := range b.activityStates {
		if state.dirty {
			dirtyStates[key] = state
		}
	}
	b.activityStatesMux.RUnlock()

	if len(dirtyStates) == 0 {
		logger.Debug("No dirty activity states to flush")
		return
	}

	logger.Info("Flushing %d dirty activity states to database", len(dirtyStates))

	for key, state := range dirtyStates {
		// Parse taskKey to extract guildID and channelID
		// taskKey format: "guildID:channelID"
		parts := splitTaskKey(key)
		if len(parts) != 2 {
			logger.Error("Invalid task key format: %s", key)
			continue
		}

		guildID, channelID := parts[0], parts[1]
		if err := b.syncActivityStateToDB(guildID, channelID, &state.lastActivity); err != nil {
			logger.Error("Failed to flush activity state for %s: %v", key, err)
		}
	}
}

// startBackgroundSync starts a goroutine that periodically flushes dirty states to DB
func (b *Bot) startBackgroundSync() {
	ctx, cancel := context.WithCancel(context.Background())
	b.syncCancel = cancel

	go func() {
		flushInterval := time.Duration(b.config.ActivityFlushIntervalSeconds) * time.Second
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()

		logger.Info("Background activity sync worker started (interval: %v)", flushInterval)

		for {
			select {
			case <-ticker.C:
				b.flushAllActivityStates()
			case <-ctx.Done():
				logger.Info("Background activity sync worker stopped")
				return
			}
		}
	}()
}

// splitTaskKey splits "guildID:channelID" format
func splitTaskKey(taskKey string) []string {
	for i := 0; i < len(taskKey); i++ {
		if taskKey[i] == ':' {
			return []string{taskKey[:i], taskKey[i+1:]}
		}
	}
	return []string{taskKey}
}

func (b *Bot) Now() time.Time {
	return time.Now().In(b.timezone)
}
