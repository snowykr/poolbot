package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

// Time conversion constants
const (
	SecondsPerMinute = 60
	SecondsPerHour   = 3600
	SecondsPerDay    = 86400
	HoursPerDay      = 24
)

const (
	discordErrCodeUnknownChannel = 10003
)

// Bot represents a Discord bot instance that manages channel message cleanup tasks.
type Bot struct {
	config          *config.Config
	db              *database.Database
	session         *discordgo.Session
	cleanupTasks    map[string]*CleanupTask
	cleanupTasksMux sync.RWMutex
	timezone        *time.Location
	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc

	getAllEnabledChannelsFn               func() ([]*models.Channel, error)
	getChannelConfigFn                    func(guildID, channelID string) (*models.Channel, error)
	getCachedChannelFn                    func(channelID string) (*discordgo.Channel, error)
	getChannelFn                          func(channelID string) (*discordgo.Channel, error)
	getGuildRolesFn                       func(guildID string) ([]*discordgo.Role, error)
	startInactiveCleanupWorkerFn          func(channel *discordgo.Channel, interval int, lastActivity *time.Time) error
	startInactiveCleanupRuntimeFn         func(channel *discordgo.Channel, interval int, lastActivity *time.Time) error
	startTimerCleanupWorkerFn             func(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) error
	launchInactiveStartupRestoreFn        func(guildID, channelID string, interval int, lastActivity *time.Time)
	launchTimerStartupRestoreFn           func(guildID, channelID string, firstSweepDelay time.Duration)
	refreshInactiveLastActivityFn         func(guildID, channelID string, lastActivity *time.Time) error
	updateInactiveLastActivityIfCurrentFn func(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error)
	replaceChannelConfigFn                func(config *models.ChannelConfig, now time.Time) error
	removeChannelConfigFn                 func(guildID, channelID string) error
	removeChannelConfigIfMatchesFn        func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error)
	fetchChannelMessagesPageFn            func(channelID, beforeID string) ([]*discordgo.Message, error)
	deleteChannelMessagesFn               func(channelID string, messageIDs []string) int
	deleteSingleMessageFn                 func(channelID, messageID string) error
	bulkDeleteMessagesFn                  func(channelID string, messageIDs []string) error
	timerNowFn                            func() time.Time
	cleanupNowFn                          func() time.Time
	cleanupWaitFn                         func(ctx context.Context, delay time.Duration) bool
	afterInactiveStartupDelayComputedFn   func(taskKey string, task *CleanupTask, delay time.Duration)
	followUpWithEmbedFn                   func(s *discordgo.Session, i *discordgo.InteractionCreate, title, description string, color int)
	interactionRespondFn                  func(s *discordgo.Session, i *discordgo.InteractionCreate, response *discordgo.InteractionResponse) error
	createFollowupMessageFn               func(s *discordgo.Session, i *discordgo.InteractionCreate, wait bool, params *discordgo.WebhookParams) (*discordgo.Message, error)
	getRoleFn                             func(guildID, roleID string) (*discordgo.Role, error)
	bulkOverwriteCommandsFn               func(applicationID, guildID string, commands []*discordgo.ApplicationCommand) ([]*discordgo.ApplicationCommand, error)
	executeImmediateCleanupFn             func(channel *discordgo.Channel, duration *time.Duration) (int, error)
	sessionOpenFn                         func() error
	sessionCloseFn                        func() error
	afterConditionalCleanupTaskSetFn      func(taskKey string, task *CleanupTask)
}

// CleanupTask represents a scheduled cleanup task for a Discord channel.
type CleanupTask struct {
	ChannelID string
	Interval  int
	Mode      string
	armedAt   *time.Time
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

	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())

	bot := &Bot{
		config:          cfg,
		db:              db,
		session:         session,
		cleanupTasks:    make(map[string]*CleanupTask),
		timezone:        tz,
		lifecycleCtx:    lifecycleCtx,
		lifecycleCancel: lifecycleCancel,
	}

	session.AddHandler(bot.onReady)
	session.AddHandler(bot.onMessageCreate)
	session.AddHandler(bot.onInteractionCreate)

	return bot, nil
}

// Start opens the Discord session and connects the bot to Discord.
func (b *Bot) Start() error {
	if b.sessionOpenFn != nil {
		if err := b.sessionOpenFn(); err != nil {
			return fmt.Errorf("failed to open Discord session: %w", err)
		}

		logger.Info("Bot connected to Discord")
		return nil
	}

	if err := b.session.Open(); err != nil {
		return fmt.Errorf("failed to open Discord session: %w", err)
	}

	logger.Info("Bot connected to Discord")
	return nil
}

// Stop gracefully shuts down the bot by canceling all cleanup tasks and closing the Discord session.
func (b *Bot) Stop() {
	if b.lifecycleCancel != nil {
		b.lifecycleCancel()
	}

	b.cleanupTasksMux.Lock()
	tasks := make([]*CleanupTask, 0, len(b.cleanupTasks))
	for _, task := range b.cleanupTasks {
		tasks = append(tasks, task)
	}
	b.cleanupTasks = make(map[string]*CleanupTask)
	b.cleanupTasksMux.Unlock()

	// Cancel all tasks outside the lock
	for _, task := range tasks {
		cancelObservedCleanupTask(task)
	}

	if b.sessionCloseFn != nil {
		if err := b.sessionCloseFn(); err != nil {
			logger.Error("Failed to close Discord session: %v", err)
		}
	} else if b.session != nil {
		if err := b.session.Close(); err != nil {
			logger.Error("Failed to close Discord session: %v", err)
		}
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
	channels, err := b.getAllEnabledChannels()
	if err != nil {
		return fmt.Errorf("failed to get enabled channels: %w", err)
	}

	logger.Info("Found %d enabled channels in configuration", len(channels))
	timerChannelIndex := 0

	for _, ch := range channels {
		normalizedMode, err := normalizePersistedCleanupConfig(ch.Option, ch.Interval)
		if err != nil {
			logger.Warn("Skipping invalid cleanup config for channel ID %s: %v", ch.ChannelID, err)
			continue
		}

		if normalizedMode == CleanupModeInactive && ch.LastActivity == nil {
			logger.Debug("Skipping suspended inactive cleanup runtime restore for channel ID %s", ch.ChannelID)
			continue
		}

		channel, err := b.lookupCleanupChannel(ch.ChannelID)
		if err != nil {
			if normalizedMode == CleanupModeTimer {
				if isTerminalChannelLookupError(err) {
					retired, retireErr := b.retirePersistedTimerCleanupConfigWithGeneration(ch.GuildID, ch.ChannelID, ch.Interval, ch.ConfigGeneration)
					if retireErr != nil {
						logger.Warn("Failed to retire timer cleanup config for permanently unavailable channel %s during startup: %v", ch.ChannelID, retireErr)
						continue
					}
					if retired {
						logger.Warn("Channel ID %s is permanently unavailable during startup, retired timer cleanup config: %v", ch.ChannelID, err)
					} else {
						logger.Warn("Channel ID %s is permanently unavailable during startup, skipping timer runtime restore: %v", ch.ChannelID, err)
					}
					continue
				}
				firstSweepDelay := computeTimerStartupStagger(timerChannelIndex)
				timerChannelIndex++
				logger.Warn("Channel ID %s unavailable during startup, scheduling timer runtime restore: %v", ch.ChannelID, err)
				b.launchTimerStartupRestore(ch.GuildID, ch.ChannelID, firstSweepDelay)
				continue
			}
			if isTerminalChannelLookupError(err) {
				retired, retireErr := b.retirePersistedInactiveCleanupConfig(ch.GuildID, ch.ChannelID, ch.Interval, ch.LastActivity)
				if retireErr != nil {
					logger.Warn("Failed to retire inactive cleanup config for permanently unavailable channel %s during startup: %v", ch.ChannelID, retireErr)
					continue
				}
				if retired {
					logger.Warn("Channel ID %s is permanently unavailable during startup, retired inactive cleanup config: %v", ch.ChannelID, err)
				} else {
					logger.Warn("Channel ID %s is permanently unavailable during startup, skipping inactive runtime restore: %v", ch.ChannelID, err)
				}
				continue
			}
			logger.Warn("Channel ID %s unavailable during startup, scheduling inactive runtime restore: %v", ch.ChannelID, err)
			b.launchInactiveStartupRestore(ch.GuildID, ch.ChannelID, ch.Interval, ch.LastActivity)
			continue
		}

		if !ch.Enabled {
			logger.Debug("Channel %s (ID: %s) is disabled, skipping", channel.Name, ch.ChannelID)
			continue
		}

		if normalizedMode == CleanupModeInactive {
			started, restoreErr := b.restoreInactiveStartupRuntime(b.backgroundContext(), channel, ch.Interval, ch.LastActivity)
			if restoreErr != nil {
				logger.Warn("Failed to validate inactive cleanup startup restore for channel %s, scheduling retry: %v", ch.ChannelID, restoreErr)
				b.launchInactiveStartupRestore(ch.GuildID, ch.ChannelID, ch.Interval, ch.LastActivity)
				continue
			}
			if started {
				logger.Info("Channel loaded: %s (ID: %s), mode: %s, interval: %s", channel.Name, ch.ChannelID, normalizedMode, formatIntervalForLog(ch.Interval))
			}
			continue
		}

		firstSweepDelay := time.Duration(0)
		if normalizedMode == CleanupModeTimer {
			firstSweepDelay = computeTimerStartupStagger(timerChannelIndex)
		}

		if err := b.startCleanupWorkerForMode(normalizedMode, channel, ch.Interval, ch.LastActivity, firstSweepDelay, ch.ConfigGeneration); err != nil {
			logger.Error("Failed to start cleanup task for channel %s: %v", channel.Name, err)
			continue
		}
		if normalizedMode == CleanupModeTimer {
			timerChannelIndex++
		}

		logger.Info("Channel loaded: %s (ID: %s), mode: %s, interval: %s", channel.Name, ch.ChannelID, normalizedMode, formatIntervalForLog(ch.Interval))
	}

	return nil
}

func (b *Bot) onMessageCreate(s *discordgo.Session, m *discordgo.MessageCreate) {
	if m.Author.Bot {
		return
	}

	guildID := m.GuildID
	if guildID == "" {
		channel, err := b.getChannel(m.ChannelID)
		if err != nil {
			logger.Error("Failed to get channel: %v", err)
			return
		}
		guildID = channel.GuildID
	}

	config, err := b.getChannelConfig(guildID, m.ChannelID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		return
	}

	if config != nil && config.Enabled {
		normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
		if err != nil {
			logger.Warn("Skipping message activity handling for channel ID %s: %v", m.ChannelID, err)
			return
		}

		switch normalizedMode {
		case CleanupModeInactive:
			logger.Debug("Message received in inactive cleanup channel %s, resetting timer", m.ChannelID)
			now := normalizeTimestamp(time.Now())
			if err := b.refreshInactiveLastActivity(guildID, m.ChannelID, &now); err != nil {
				logger.Error("Failed to update last activity: %v", err)
			}
		case CleanupModeTimer:
			logger.Debug("Message received in timer cleanup channel %s, leaving timer worker unchanged", m.ChannelID)
		}
	}
}

func normalizePersistedCleanupConfig(rawMode string, interval int) (string, error) {
	normalizedMode, err := NormalizeCleanupMode(rawMode)
	if err != nil {
		return "", err
	}

	switch normalizedMode {
	case CleanupModeInactive:
		if interval <= 0 {
			return "", fmt.Errorf("inactive cleanup interval must be greater than 0: %d", interval)
		}
	case CleanupModeTimer:
		if interval < models.TimerCleanupMinimumIntervalSeconds {
			return "", fmt.Errorf("timer cleanup interval must be at least %d seconds: %d", models.TimerCleanupMinimumIntervalSeconds, interval)
		}
	default:
		return "", fmt.Errorf("unknown cleanup mode: %q", normalizedMode)
	}

	return normalizedMode, nil
}

func (b *Bot) getAllEnabledChannels() ([]*models.Channel, error) {
	if b.getAllEnabledChannelsFn != nil {
		return b.getAllEnabledChannelsFn()
	}

	return b.db.GetAllEnabledChannels()
}

func (b *Bot) getChannelConfig(guildID, channelID string) (*models.Channel, error) {
	if b.getChannelConfigFn != nil {
		return b.getChannelConfigFn(guildID, channelID)
	}

	return b.db.GetChannelConfig(guildID, channelID)
}

func (b *Bot) getCachedChannel(channelID string) (*discordgo.Channel, error) {
	if b.getCachedChannelFn != nil {
		return b.getCachedChannelFn(channelID)
	}
	if b.session == nil || b.session.State == nil {
		return nil, fmt.Errorf("discord state is unavailable")
	}

	return b.session.State.Channel(channelID)
}

func (b *Bot) getChannel(channelID string) (*discordgo.Channel, error) {
	if b.getChannelFn != nil {
		return b.getChannelFn(channelID)
	}
	if b.session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}

	return b.session.Channel(channelID)
}

func (b *Bot) lookupCleanupChannel(channelID string) (*discordgo.Channel, error) {
	channel, err := b.getCachedChannel(channelID)
	if err == nil && channel != nil {
		return channel, nil
	}

	return b.getChannel(channelID)
}

func isTerminalChannelLookupError(err error) bool {
	var restErr *discordgo.RESTError
	if !stdErrors.As(err, &restErr) {
		return false
	}

	if restErr.Message != nil {
		switch restErr.Message.Code {
		case discordErrCodeUnknownChannel:
			return true
		}
	}

	if restErr.Response == nil {
		return false
	}

	switch restErr.Response.StatusCode {
	case 404:
		return true
	default:
		return false
	}
}

func (b *Bot) startCleanupWorkerForMode(mode string, channel *discordgo.Channel, interval int, lastActivity *time.Time, firstSweepDelay time.Duration, generationHint int64) error {
	switch mode {
	case CleanupModeInactive:
		return b.dispatchInactiveCleanupWorker(channel, interval, lastActivity)
	case CleanupModeTimer:
		return b.dispatchTimerCleanupWorkerWithGeneration(channel, interval, firstSweepDelay, generationHint)
	default:
		return fmt.Errorf("unknown cleanup mode: %q", mode)
	}
}

func (b *Bot) dispatchInactiveCleanupWorker(channel *discordgo.Channel, interval int, lastActivity *time.Time) error {
	if b.startInactiveCleanupWorkerFn != nil {
		return b.startInactiveCleanupWorkerFn(channel, interval, lastActivity)
	}

	return b.startInactiveCleanupTask(channel, interval, lastActivity)
}

func (b *Bot) dispatchInactiveCleanupRuntime(channel *discordgo.Channel, interval int, lastActivity *time.Time) error {
	if b.startInactiveCleanupRuntimeFn != nil {
		return b.startInactiveCleanupRuntimeFn(channel, interval, lastActivity)
	}

	return b.startInactiveCleanupRuntime(channel, interval, lastActivity)
}

func (b *Bot) dispatchInactiveCleanupRuntimeForCommand(channel *discordgo.Channel, interval int, lastActivity *time.Time, observedOwner *CleanupTask) error {
	if observedOwner == nil {
		return b.dispatchInactiveCleanupRuntime(channel, interval, lastActivity)
	}

	return b.startInactiveCleanupRuntimeWithObservedOwner(channel, interval, lastActivity, observedOwner)
}

func (b *Bot) dispatchTimerCleanupWorkerWithGeneration(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration, generationHint int64) error {
	if b.startTimerCleanupWorkerFn != nil {
		return b.startTimerCleanupWorkerFn(channel, interval, firstSweepDelay)
	}

	return b.startTimerCleanupTaskWithGenerationHint(channel, interval, firstSweepDelay, nil, generationHint)
}

func (b *Bot) dispatchTimerCleanupWorkerForCommand(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration, observedOwner *CleanupTask, generationHint int64) error {
	if observedOwner == nil {
		return b.dispatchTimerCleanupWorkerWithGeneration(channel, interval, firstSweepDelay, generationHint)
	}

	return b.startTimerCleanupTaskWithGenerationHint(channel, interval, firstSweepDelay, observedOwner, generationHint)
}

func (b *Bot) refreshInactiveLastActivity(guildID, channelID string, lastActivity *time.Time) error {
	if b.refreshInactiveLastActivityFn != nil {
		return b.refreshInactiveLastActivityFn(guildID, channelID, lastActivity)
	}

	return b.updateLastActivity(guildID, channelID, lastActivity)
}

func (b *Bot) updateInactiveLastActivityIfCurrent(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
	if b.updateInactiveLastActivityIfCurrentFn != nil {
		return b.updateInactiveLastActivityIfCurrentFn(guildID, channelID, lastActivity)
	}

	return b.db.UpdateLastActivityIfInactiveAndEnabled(guildID, channelID, lastActivity)
}

func (b *Bot) replaceChannelConfig(config *models.ChannelConfig, now time.Time) error {
	if b.replaceChannelConfigFn != nil {
		return b.replaceChannelConfigFn(config, now)
	}

	return b.db.ReplaceChannelConfig(config, now)
}

func (b *Bot) removeChannelConfig(guildID, channelID string) error {
	if b.removeChannelConfigFn != nil {
		return b.removeChannelConfigFn(guildID, channelID)
	}

	return b.db.RemoveChannelConfig(guildID, channelID)
}

func (b *Bot) removeChannelConfigIfMatches(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
	if b.removeChannelConfigIfMatchesFn != nil {
		return b.removeChannelConfigIfMatchesFn(guildID, channelID, expectedMode, expectedInterval, expectedLastActivity)
	}

	return b.db.RemoveChannelConfigIfMatches(guildID, channelID, expectedMode, expectedInterval, expectedLastActivity)
}

func (b *Bot) fetchChannelMessagesPage(channelID, beforeID string) ([]*discordgo.Message, error) {
	if b.fetchChannelMessagesPageFn != nil {
		return b.fetchChannelMessagesPageFn(channelID, beforeID)
	}

	return b.session.ChannelMessages(channelID, MessageFetchBatchSize, beforeID, "", "")
}

func (b *Bot) deleteChannelMessages(channelID string, messageIDs []string) int {
	if b.deleteChannelMessagesFn != nil {
		return b.deleteChannelMessagesFn(channelID, messageIDs)
	}

	return b.deleteMessages(channelID, messageIDs)
}

func (b *Bot) deleteSingleMessage(channelID, messageID string) error {
	if b.deleteSingleMessageFn != nil {
		return b.deleteSingleMessageFn(channelID, messageID)
	}

	return b.session.ChannelMessageDelete(channelID, messageID)
}

func (b *Bot) bulkDeleteMessages(channelID string, messageIDs []string) error {
	if b.bulkDeleteMessagesFn != nil {
		return b.bulkDeleteMessagesFn(channelID, messageIDs)
	}

	return b.session.ChannelMessagesBulkDelete(channelID, messageIDs)
}

func (b *Bot) timerNow() time.Time {
	if b.timerNowFn != nil {
		return b.timerNowFn()
	}

	return time.Now()
}

func (b *Bot) cleanupNow() time.Time {
	if b.cleanupNowFn != nil {
		return b.cleanupNowFn()
	}

	return time.Now().UTC()
}

func (b *Bot) waitForCleanupDelay(ctx context.Context, delay time.Duration) bool {
	if b.cleanupWaitFn != nil {
		return b.cleanupWaitFn(ctx, delay)
	}

	return waitForCleanupRetry(ctx, delay)
}

func (b *Bot) getRole(guildID, roleID string) (*discordgo.Role, error) {
	if b.getRoleFn != nil {
		return b.getRoleFn(guildID, roleID)
	}
	if b.session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}

	if b.session.State != nil {
		role, err := b.session.State.Role(guildID, roleID)
		if err == nil {
			return role, nil
		}
	}

	var roles []*discordgo.Role
	var err error
	if b.getGuildRolesFn != nil {
		roles, err = b.getGuildRolesFn(guildID)
	} else {
		roles, err = b.session.GuildRoles(guildID)
	}
	if err != nil {
		return nil, err
	}

	for _, role := range roles {
		if role != nil && role.ID == roleID {
			return role, nil
		}
	}

	return nil, fmt.Errorf("role %s not found in guild %s", roleID, guildID)
}

func (b *Bot) respondToInteraction(s *discordgo.Session, i *discordgo.InteractionCreate, response *discordgo.InteractionResponse) error {
	if b.interactionRespondFn != nil {
		return b.interactionRespondFn(s, i, response)
	}

	return s.InteractionRespond(i.Interaction, response)
}

func (b *Bot) createFollowupMessage(s *discordgo.Session, i *discordgo.InteractionCreate, wait bool, params *discordgo.WebhookParams) (*discordgo.Message, error) {
	if b.createFollowupMessageFn != nil {
		return b.createFollowupMessageFn(s, i, wait, params)
	}

	return s.FollowupMessageCreate(i.Interaction, wait, params)
}

func (b *Bot) bulkOverwriteCommands(applicationID, guildID string, commands []*discordgo.ApplicationCommand) ([]*discordgo.ApplicationCommand, error) {
	if b.bulkOverwriteCommandsFn != nil {
		return b.bulkOverwriteCommandsFn(applicationID, guildID, commands)
	}

	return b.session.ApplicationCommandBulkOverwrite(applicationID, guildID, commands)
}

func (b *Bot) executeImmediateCleanupNow(channel *discordgo.Channel, duration *time.Duration) (int, error) {
	if b.executeImmediateCleanupFn != nil {
		return b.executeImmediateCleanupFn(channel, duration)
	}

	return b.executeImmediateCleanup(channel, duration)
}

func (b *Bot) backgroundContext() context.Context {
	if b.lifecycleCtx != nil {
		return b.lifecycleCtx
	}

	return context.Background()
}

func (b *Bot) currentInactiveStartupRestoreConfig(guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time) (*models.Channel, bool, error) {
	if snapshotLastActivity == nil {
		return nil, false, nil
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return nil, false, fmt.Errorf("failed to get channel config during inactive startup restore: %w", err)
	}
	if config == nil || !config.Enabled {
		return nil, false, nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		logger.Warn("Stopping inactive cleanup startup restore for channel %s due to invalid config: %v", channelID, err)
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

func (b *Bot) restoreInactiveStartupRuntime(parent context.Context, channel *discordgo.Channel, snapshotInterval int, snapshotLastActivity *time.Time) (bool, error) {
	if snapshotLastActivity == nil {
		return false, nil
	}

	config, matches, err := b.currentInactiveStartupRestoreConfig(channel.GuildID, channel.ID, snapshotInterval, snapshotLastActivity)
	if err != nil {
		return false, err
	}
	if !matches {
		return false, nil
	}

	return b.restoreInactiveCleanupRuntimeIfMissing(parent, channel, config.Interval, config.LastActivity), nil
}

func (b *Bot) launchInactiveStartupRestore(guildID, channelID string, interval int, lastActivity *time.Time) {
	if b.launchInactiveStartupRestoreFn != nil {
		b.launchInactiveStartupRestoreFn(guildID, channelID, interval, normalizeTimePtr(lastActivity))
		return
	}

	go b.runInactiveStartupRestore(b.backgroundContext(), guildID, channelID, interval, normalizeTimePtr(lastActivity))
}

func (b *Bot) runInactiveStartupRestore(ctx context.Context, guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time) {
	if snapshotLastActivity == nil {
		return
	}

	failures := 0
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	for {
		config, matches, err := b.currentInactiveStartupRestoreConfig(guildID, channelID, snapshotInterval, snapshotLastActivity)
		if err != nil {
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying inactive cleanup startup restore for channel %s after config lookup failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}
		if !matches {
			logger.Debug("Stopping inactive cleanup startup restore for channel %s because live config no longer matches startup snapshot", channelID)
			return
		}

		b.cleanupTasksMux.RLock()
		_, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if exists {
			logger.Debug("Skipping inactive cleanup startup restore for channel %s because runtime already exists", channelID)
			return
		}

		channel, err := b.lookupCleanupChannel(channelID)
		if err != nil {
			if isTerminalChannelLookupError(err) {
				retired, retireErr := b.retirePersistedInactiveCleanupConfig(guildID, channelID, config.Interval, config.LastActivity)
				if retireErr != nil {
					delay := computeTimerRetryDelay(failures)
					failures++
					logger.Warn("Retrying inactive cleanup startup restore for channel %s after terminal lookup retirement failed: %v", channelID, retireErr)
					if !b.waitForCleanupDelay(ctx, delay) {
						return
					}
					continue
				}
				if retired {
					logger.Warn("Stopping inactive cleanup startup restore for channel %s after terminal lookup failure and retiring persisted config: %v", channelID, err)
				} else {
					logger.Warn("Stopping inactive cleanup startup restore for channel %s after terminal lookup failure: %v", channelID, err)
				}
				return
			}
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying inactive cleanup startup restore for channel %s after channel lookup failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}

		if ctx.Err() != nil {
			return
		}

		if b.restoreInactiveCleanupRuntimeIfMissing(ctx, channel, config.Interval, config.LastActivity) {
			logger.Info("Restored missing inactive cleanup task for channel %s", channel.Name)
		}
		return
	}
}

func (b *Bot) launchTimerStartupRestore(guildID, channelID string, firstSweepDelay time.Duration) {
	if b.launchTimerStartupRestoreFn != nil {
		b.launchTimerStartupRestoreFn(guildID, channelID, firstSweepDelay)
		return
	}

	go b.runTimerStartupRestore(b.backgroundContext(), guildID, channelID, firstSweepDelay)
}

func (b *Bot) runTimerStartupRestore(ctx context.Context, guildID, channelID string, firstSweepDelay time.Duration) {
	failures := 0
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	for {
		config, err := b.getChannelConfig(guildID, channelID)
		if err != nil {
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying timer cleanup startup restore for channel %s after config lookup failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}
		if config == nil || !config.Enabled {
			logger.Debug("Stopping timer cleanup startup restore for channel %s because config is missing or disabled", channelID)
			return
		}

		normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
		if err != nil {
			logger.Warn("Stopping timer cleanup startup restore for channel %s due to invalid config: %v", channelID, err)
			return
		}
		if normalizedMode != CleanupModeTimer {
			logger.Debug("Stopping timer cleanup startup restore for channel %s because mode is %s", channelID, normalizedMode)
			return
		}

		b.cleanupTasksMux.RLock()
		currentTask, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if exists {
			if currentTask.Mode == CleanupModeTimer {
				logger.Debug("Skipping timer cleanup startup restore for channel %s because runtime already exists", channelID)
				return
			}

			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Debug("Retrying timer cleanup startup restore for channel %s because runtime slot is occupied by %s", channelID, currentTask.Mode)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}

		channel, err := b.lookupCleanupChannel(channelID)
		if err != nil {
			if isTerminalChannelLookupError(err) {
				retired, retireErr := b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, config.Interval, config.ConfigGeneration)
				if retireErr != nil {
					delay := computeTimerRetryDelay(failures)
					failures++
					logger.Warn("Retrying timer cleanup startup restore for channel %s after terminal lookup retirement failed: %v", channelID, retireErr)
					if !b.waitForCleanupDelay(ctx, delay) {
						return
					}
					continue
				}
				if retired {
					logger.Warn("Stopping timer cleanup startup restore for channel %s after terminal lookup failure and retiring persisted config: %v", channelID, err)
				} else {
					logger.Warn("Stopping timer cleanup startup restore for channel %s after terminal lookup failure: %v", channelID, err)
				}
				return
			}
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying timer cleanup startup restore for channel %s after channel lookup failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}

		if ctx.Err() != nil {
			return
		}

		if b.restoreTimerCleanupRuntimeIfMissing(ctx, channel, config.Interval, firstSweepDelay, config.ConfigGeneration) {
			logger.Info("Restored missing timer cleanup task for channel %s", channel.Name)
		}
		return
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

	decision, err := b.updateInactiveLastActivityIfCurrent(guildID, channelID, lastActivity)
	if err != nil {
		logger.Error("Failed to update last activity in DB: %v", err)
		return err
	}
	if decision == nil {
		logger.Debug("Skipping inactive cleanup restart for channel %s because config is no longer inactive", channelID)
		return nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(decision.Option, decision.Interval)
	if err != nil {
		logger.Warn("Skipping inactive cleanup restart for channel %s due to invalid rearm decision: %v", channelID, err)
		return nil
	}
	if normalizedMode != CleanupModeInactive {
		logger.Debug("Skipping inactive cleanup restart for channel %s because rearm decision mode is %s", channelID, normalizedMode)
		return nil
	}

	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	var observedTask *CleanupTask
	b.cleanupTasksMux.Lock()
	task, exists := b.cleanupTasks[taskKey]
	if exists {
		if task.Mode != CleanupModeInactive {
			b.cleanupTasksMux.Unlock()
			logger.Debug("Skipping inactive cleanup restart for channel %s because current runtime mode is %s", channelID, task.Mode)
			return nil
		}
		observedTask = task
	}
	b.cleanupTasksMux.Unlock()

	channel, err := b.lookupCleanupChannel(channelID)
	if err != nil {
		logger.Warn("Falling back to ID-only inactive cleanup channel for %s due to lookup failure: %v", channelID, err)
		channel = &discordgo.Channel{ID: channelID, GuildID: guildID}
	}

	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	if exists {
		if currentTask.Mode != CleanupModeInactive {
			b.cleanupTasksMux.Unlock()
			logger.Debug("Skipping inactive cleanup restart for channel %s because runtime mode changed to %s", channelID, currentTask.Mode)
			return nil
		}
		if currentTask != observedTask {
			if !shouldReplaceInactiveTask(currentTask, decision.Interval, lastActivity) {
				b.cleanupTasksMux.Unlock()
				logger.Debug("Skipping inactive cleanup restart for channel %s because runtime task changed during lookup", channelID)
				return nil
			}
			observedTask = currentTask
		}
	} else if observedTask != nil {
		observedTask = nil
	}
	b.cleanupTasksMux.Unlock()

	started, err := b.restartInactiveCleanupRuntimeIfCurrent(channel, decision.Interval, lastActivity, observedTask)
	if err != nil {
		return err
	}
	if !started {
		logger.Debug("Skipping inactive cleanup restart for channel %s because runtime ownership changed before restart", channelID)
		return nil
	}

	if observedTask != nil {
		logger.Debug("Restarting inactive cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(decision.Interval))
	} else {
		logger.Info("Resuming inactive cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(decision.Interval))
	}

	return nil
}

func shouldReplaceInactiveTask(currentTask *CleanupTask, expectedInterval int, lastActivity *time.Time) bool {
	if currentTask.Interval != expectedInterval {
		return false
	}
	if timestampsEqual(currentTask.armedAt, lastActivity) {
		return false
	}
	if currentTask.armedAt == nil {
		return lastActivity != nil
	}
	if lastActivity == nil {
		return false
	}

	return normalizeTimestamp(*currentTask.armedAt).Before(normalizeTimestamp(*lastActivity))
}

// Now returns the current time in the bot's configured timezone.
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
