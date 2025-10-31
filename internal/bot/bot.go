package bot

import (
	"fmt"
	"sync"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/snowykr/poolbot/internal/config"
	"github.com/snowykr/poolbot/internal/database"
	"github.com/snowykr/poolbot/internal/logger"
)

type Bot struct {
	config          *config.Config
	db              *database.Database
	session         *discordgo.Session
	cleanupTasks    map[string]*CleanupTask
	cleanupTasksMux sync.RWMutex
	timezone        *time.Location
}

type CleanupTask struct {
	ChannelID string
	Interval  int
	Timer     *time.Timer
	StopChan  chan struct{}
}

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
		config:       cfg,
		db:           db,
		session:      session,
		cleanupTasks: make(map[string]*CleanupTask),
		timezone:     tz,
	}

	session.AddHandler(bot.onReady)
	session.AddHandler(bot.onMessageCreate)
	session.AddHandler(bot.onInteractionCreate)

	return bot, nil
}

func (b *Bot) Start() error {
	if err := b.session.Open(); err != nil {
		return fmt.Errorf("failed to open Discord session: %w", err)
	}

	logger.Info("Bot connected to Discord")
	return nil
}

func (b *Bot) Stop() {
	b.cleanupTasksMux.Lock()
	for _, task := range b.cleanupTasks {
		close(task.StopChan)
		if task.Timer != nil {
			task.Timer.Stop()
		}
	}
	b.cleanupTasksMux.Unlock()

	if b.session != nil {
		b.session.Close()
	}
	logger.Info("Bot disconnected from Discord")
}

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
		return
	}

	config, err := b.db.GetChannelConfig(channel.GuildID, m.ChannelID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		return
	}

	if config != nil && config.Enabled {
		now := time.Now().In(b.timezone)
		if err := b.updateLastActivity(channel.GuildID, m.ChannelID, &now); err != nil {
			logger.Error("Failed to update last activity: %v", err)
		}
	}
}

func (b *Bot) updateLastActivity(guildID, channelID string, lastActivity *time.Time) error {
	if err := b.db.UpdateLastActivity(guildID, channelID, lastActivity); err != nil {
		return err
	}

	b.cleanupTasksMux.Lock()
	defer b.cleanupTasksMux.Unlock()

	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	if task, exists := b.cleanupTasks[taskKey]; exists {
		close(task.StopChan)
		if task.Timer != nil {
			task.Timer.Stop()
		}

		channel, err := b.session.Channel(channelID)
		if err != nil {
			return err
		}

		if err := b.startCleanupTask(channel, task.Interval, lastActivity); err != nil {
			return err
		}
	}

	return nil
}

func (b *Bot) Now() time.Time {
	return time.Now().In(b.timezone)
}
