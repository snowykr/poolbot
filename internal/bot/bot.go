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
	config                     *config.Config
	db                         *database.Database
	session                    *discordgo.Session
	cleanupTasks               map[string]*CleanupTask
	cleanupTaskStops           map[string]int
	cleanupTasksMux            sync.RWMutex
	inactiveStartupRestores    map[string]*inactiveStartupRestoreState
	inactiveStartupRestoresMux sync.Mutex
	timezone                   *time.Location
	lifecycleCtx               context.Context
	lifecycleCancel            context.CancelFunc

	getAllEnabledChannelsFn                  func() ([]*models.Channel, error)
	getChannelConfigFn                       func(guildID, channelID string) (*models.Channel, error)
	getCachedChannelFn                       func(channelID string) (*discordgo.Channel, error)
	getChannelFn                             func(channelID string) (*discordgo.Channel, error)
	getGuildRolesFn                          func(guildID string) ([]*discordgo.Role, error)
	startInactiveCleanupWorkerFn             func(channel *discordgo.Channel, interval int, lastActivity *time.Time) error
	startInactiveCleanupRuntimeFn            func(channel *discordgo.Channel, interval int, lastActivity *time.Time) error
	startTimerCleanupWorkerFn                func(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) error
	launchInactiveStartupRestoreFn           func(guildID, channelID string, interval int, lastActivity *time.Time)
	launchTimerStartupRestoreFn              func(guildID, channelID string, firstSweepDelay time.Duration)
	refreshInactiveLastActivityFn            func(guildID, channelID string, lastActivity *time.Time) error
	updateInactiveLastActivityIfCurrentFn    func(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error)
	replaceChannelConfigFn                   func(config *models.ChannelConfig, now time.Time) error
	removeChannelConfigFn                    func(guildID, channelID string) error
	removeChannelConfigIfMatchesFn           func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error)
	removeChannelConfigIfGenerationMatchesFn func(guildID, channelID string, expectedConfigGeneration int64) (bool, error)
	fetchChannelMessagesPageFn               func(channelID, beforeID string) ([]*discordgo.Message, error)
	deleteChannelMessagesFn                  func(channelID string, messageIDs []string) int
	deleteSingleMessageFn                    func(channelID, messageID string) error
	bulkDeleteMessagesFn                     func(channelID string, messageIDs []string) error
	timerNowFn                               func() time.Time
	cleanupNowFn                             func() time.Time
	cleanupWaitFn                            func(ctx context.Context, delay time.Duration) bool
	afterInactiveStartupDelayComputedFn      func(taskKey string, task *CleanupTask, delay time.Duration)
	afterInactiveStartupLookupFn             func(guildID, channelID string, channel *discordgo.Channel)
	followUpWithEmbedFn                      func(s *discordgo.Session, i *discordgo.InteractionCreate, title, description string, color int)
	interactionRespondFn                     func(s *discordgo.Session, i *discordgo.InteractionCreate, response *discordgo.InteractionResponse) error
	createFollowupMessageFn                  func(s *discordgo.Session, i *discordgo.InteractionCreate, wait bool, params *discordgo.WebhookParams) (*discordgo.Message, error)
	getRoleFn                                func(guildID, roleID string) (*discordgo.Role, error)
	bulkOverwriteCommandsFn                  func(applicationID, guildID string, commands []*discordgo.ApplicationCommand) ([]*discordgo.ApplicationCommand, error)
	executeImmediateCleanupFn                func(channel *discordgo.Channel, duration *time.Duration) (int, error)
	sessionOpenFn                            func() error
	sessionCloseFn                           func() error
	afterBeginCleanupStopFn                  func(taskKey string)
	afterConditionalCleanupTaskSetFn         func(taskKey string, task *CleanupTask)
}

// CleanupTask represents a scheduled cleanup task for a Discord channel.
type CleanupTask struct {
	ChannelID  string
	Interval   int
	Mode       string
	armedAt    *time.Time
	generation int64
	cancel     context.CancelFunc
}

type inactiveStartupRestoreSnapshot struct {
	interval     int
	lastActivity *time.Time
	generation   int64
}

type inactiveStartupRestoreState struct {
	active  inactiveStartupRestoreSnapshot
	pending *inactiveStartupRestoreSnapshot
}

func newInactiveStartupRestoreSnapshot(interval int, lastActivity *time.Time) inactiveStartupRestoreSnapshot {
	return newInactiveStartupRestoreSnapshotWithGeneration(interval, lastActivity, defaultTimerGeneration)
}

func newInactiveStartupRestoreSnapshotWithGeneration(interval int, lastActivity *time.Time, generation int64) inactiveStartupRestoreSnapshot {
	return inactiveStartupRestoreSnapshot{
		interval:     interval,
		lastActivity: normalizeTimePtr(lastActivity),
		generation:   normalizeInactiveCleanupGeneration(generation),
	}
}

func (s inactiveStartupRestoreSnapshot) equal(other inactiveStartupRestoreSnapshot) bool {
	return s.interval == other.interval && timestampsEqual(s.lastActivity, other.lastActivity) && s.generation == other.generation
}

func (s inactiveStartupRestoreSnapshot) supersedes(other inactiveStartupRestoreSnapshot) bool {
	if s.equal(other) {
		return false
	}
	if s.generation != other.generation {
		return s.generation > other.generation
	}
	if timestampsEqual(s.lastActivity, other.lastActivity) {
		return true
	}
	if s.lastActivity == nil {
		return false
	}
	if other.lastActivity == nil {
		return true
	}

	return s.lastActivity.After(*other.lastActivity)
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
		config:                  cfg,
		db:                      db,
		session:                 session,
		cleanupTasks:            make(map[string]*CleanupTask),
		cleanupTaskStops:        make(map[string]int),
		inactiveStartupRestores: make(map[string]*inactiveStartupRestoreState),
		timezone:                tz,
		lifecycleCtx:            lifecycleCtx,
		lifecycleCancel:         lifecycleCancel,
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
				retired, retireErr := b.retirePersistedInactiveCleanupConfigWithGeneration(ch.GuildID, ch.ChannelID, ch.Interval, ch.LastActivity, ch.ConfigGeneration)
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
			b.launchInactiveStartupRestoreWithGeneration(ch.GuildID, ch.ChannelID, ch.Interval, ch.LastActivity, ch.ConfigGeneration)
			continue
		}

		if !ch.Enabled {
			logger.Debug("Channel %s (ID: %s) is disabled, skipping", channel.Name, ch.ChannelID)
			continue
		}

		if normalizedMode == CleanupModeInactive {
			started, restoreErr := b.restoreInactiveStartupRuntime(b.backgroundContext(), channel, ch.Interval, ch.LastActivity, ch.ConfigGeneration)
			if restoreErr != nil {
				logger.Warn("Failed to validate inactive cleanup startup restore for channel %s, scheduling retry: %v", ch.ChannelID, restoreErr)
				b.launchInactiveStartupRestoreWithGeneration(ch.GuildID, ch.ChannelID, ch.Interval, ch.LastActivity, ch.ConfigGeneration)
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

func (b *Bot) dispatchInactiveCleanupRuntimeForCommand(channel *discordgo.Channel, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generationHint int64) error {
	if observedOwner == nil && b.startInactiveCleanupRuntimeFn != nil {
		return b.dispatchInactiveCleanupRuntime(channel, interval, lastActivity)
	}

	return b.startInactiveCleanupRuntimeWithGenerationHint(channel, interval, lastActivity, observedOwner, generationHint)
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

func (b *Bot) removeChannelConfigIfGenerationMatches(guildID, channelID string, expectedConfigGeneration int64) (bool, error) {
	if b.removeChannelConfigIfGenerationMatchesFn != nil {
		return b.removeChannelConfigIfGenerationMatchesFn(guildID, channelID, expectedConfigGeneration)
	}
	if b.db == nil {
		return false, nil
	}

	return b.db.RemoveChannelConfigIfGenerationMatches(guildID, channelID, expectedConfigGeneration)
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

func (b *Bot) currentInactiveSnapshotConfig(guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time, snapshotGeneration int64) (*models.Channel, bool, error) {
	if snapshotLastActivity == nil {
		return nil, false, nil
	}

	snapshotGeneration = normalizeInactiveCleanupGeneration(snapshotGeneration)

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		return nil, false, fmt.Errorf("failed to get channel config for inactive snapshot validation: %w", err)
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
	if normalizeInactiveCleanupGeneration(config.ConfigGeneration) != snapshotGeneration {
		return nil, false, nil
	}

	return config, true, nil
}

func (b *Bot) restoreInactiveStartupRuntime(parent context.Context, channel *discordgo.Channel, snapshotInterval int, snapshotLastActivity *time.Time, snapshotGeneration int64) (bool, error) {
	if snapshotLastActivity == nil {
		return false, nil
	}

	config, matches, err := b.currentInactiveSnapshotConfig(channel.GuildID, channel.ID, snapshotInterval, snapshotLastActivity, snapshotGeneration)
	if err != nil {
		return false, err
	}
	if !matches {
		return false, nil
	}

	return b.restoreInactiveCleanupRuntimeIfMissing(parent, channel, config.Interval, config.LastActivity, config.ConfigGeneration), nil
}

func (b *Bot) launchInactiveStartupRestore(guildID, channelID string, interval int, lastActivity *time.Time) {
	b.launchInactiveStartupRestoreWithGeneration(guildID, channelID, interval, lastActivity, defaultTimerGeneration)
}

func (b *Bot) launchInactiveStartupRestoreWithGeneration(guildID, channelID string, interval int, lastActivity *time.Time, generation int64) {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	snapshot := newInactiveStartupRestoreSnapshotWithGeneration(interval, lastActivity, generation)
	if !b.tryBeginInactiveStartupRestore(taskKey, snapshot) {
		logger.Debug("Coalescing inactive cleanup startup restore launch for channel %s", channelID)
		return
	}

	b.startInactiveStartupRestore(taskKey, guildID, channelID, snapshot)
}

func (b *Bot) startInactiveStartupRestore(taskKey, guildID, channelID string, snapshot inactiveStartupRestoreSnapshot) {
	if b.launchInactiveStartupRestoreFn != nil {
		b.launchInactiveStartupRestoreFn(guildID, channelID, snapshot.interval, snapshot.lastActivity)
		b.completeInactiveStartupRestore(taskKey, guildID, channelID)
		return
	}

	go func(snapshot inactiveStartupRestoreSnapshot) {
		b.runInactiveStartupRestore(b.backgroundContext(), guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation)
		b.completeInactiveStartupRestore(taskKey, guildID, channelID)
	}(snapshot)
}

func (b *Bot) tryBeginInactiveStartupRestore(taskKey string, snapshot inactiveStartupRestoreSnapshot) bool {
	b.inactiveStartupRestoresMux.Lock()
	defer b.inactiveStartupRestoresMux.Unlock()

	if b.inactiveStartupRestores == nil {
		b.inactiveStartupRestores = make(map[string]*inactiveStartupRestoreState)
	}
	state, exists := b.inactiveStartupRestores[taskKey]
	if !exists {
		b.inactiveStartupRestores[taskKey] = &inactiveStartupRestoreState{active: snapshot}
		return true
	}
	if state.active.equal(snapshot) {
		return false
	}
	if state.pending != nil {
		if state.pending.equal(snapshot) || !snapshot.supersedes(*state.pending) {
			return false
		}
	} else if !snapshot.supersedes(state.active) {
		return false
	}

	pending := snapshot
	state.pending = &pending
	return false
}

func (b *Bot) completeInactiveStartupRestore(taskKey, guildID, channelID string) {
	for {
		nextSnapshot := b.finishInactiveStartupRestore(taskKey)
		if nextSnapshot == nil {
			return
		}
		if !b.shouldStartInactiveStartupRestoreSnapshot(taskKey, guildID, channelID, *nextSnapshot) {
			continue
		}

		b.startInactiveStartupRestore(taskKey, guildID, channelID, *nextSnapshot)
		return
	}
}

func (b *Bot) finishInactiveStartupRestore(taskKey string) *inactiveStartupRestoreSnapshot {
	b.inactiveStartupRestoresMux.Lock()
	defer b.inactiveStartupRestoresMux.Unlock()

	state, exists := b.inactiveStartupRestores[taskKey]
	if !exists {
		return nil
	}
	if state.pending != nil {
		nextSnapshot := *state.pending
		state.active = nextSnapshot
		state.pending = nil
		return &nextSnapshot
	}

	delete(b.inactiveStartupRestores, taskKey)
	return nil
}

func (b *Bot) shouldStartInactiveStartupRestoreSnapshot(taskKey, guildID, channelID string, snapshot inactiveStartupRestoreSnapshot) bool {
	b.cleanupTasksMux.RLock()
	currentTask, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists && currentTask.Mode == CleanupModeInactive {
		if !shouldReplaceInactiveTask(currentTask, snapshot.interval, snapshot.lastActivity, snapshot.generation) {
			logger.Debug("Skipping inactive cleanup startup restore launch for channel %s because equal or fresher inactive runtime already exists", channelID)
			return false
		}
	}
	if b.getChannelConfigFn == nil && b.db == nil {
		return true
	}

	_, matches, err := b.currentInactiveSnapshotConfig(guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation)
	if err != nil {
		return true
	}
	if !matches {
		logger.Debug("Skipping inactive cleanup startup restore launch for channel %s because live config no longer matches startup snapshot", channelID)
		return false
	}

	return true
}

func (b *Bot) inactiveRuntimeSatisfiesSnapshot(taskKey string, interval int, lastActivity *time.Time, generation int64) bool {
	currentTask := b.currentCleanupTask(taskKey)
	if currentTask == nil || currentTask.Mode != CleanupModeInactive {
		return false
	}

	return !shouldReplaceInactiveTask(currentTask, interval, lastActivity, generation)
}

func (b *Bot) runInactiveStartupRestore(ctx context.Context, guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time, snapshotGeneration int64) {
	if snapshotLastActivity == nil {
		return
	}

	failures := 0
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	for {
		config, matches, err := b.currentInactiveSnapshotConfig(guildID, channelID, snapshotInterval, snapshotLastActivity, snapshotGeneration)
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

		var observedInactiveTask *CleanupTask
		b.cleanupTasksMux.RLock()
		currentTask, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if exists {
			if currentTask.Mode == CleanupModeInactive {
				if !shouldReplaceInactiveTask(currentTask, config.Interval, config.LastActivity, config.ConfigGeneration) {
					logger.Debug("Skipping inactive cleanup startup restore for channel %s because equal or fresher inactive runtime already exists", channelID)
					return
				}
				observedInactiveTask = currentTask
			} else {
				delay := computeTimerRetryDelay(failures)
				failures++
				logger.Debug("Retrying inactive cleanup startup restore for channel %s because runtime is currently owned by %s", channelID, currentTask.Mode)
				if !b.waitForCleanupDelay(ctx, delay) {
					return
				}
				continue
			}
		}

		channel, err := b.lookupCleanupChannel(channelID)
		if err != nil {
			if isTerminalChannelLookupError(err) {
				config, matches, refreshErr := b.currentInactiveSnapshotConfig(guildID, channelID, snapshotInterval, snapshotLastActivity, snapshotGeneration)
				if refreshErr != nil {
					delay := computeTimerRetryDelay(failures)
					failures++
					logger.Warn("Retrying inactive cleanup startup restore for channel %s after config revalidation failed following terminal lookup error: %v", channelID, refreshErr)
					if !b.waitForCleanupDelay(ctx, delay) {
						return
					}
					continue
				}
				if !matches {
					logger.Debug("Stopping inactive cleanup startup restore for channel %s because live config no longer matches startup snapshot", channelID)
					return
				}

				retired, retireErr := b.retirePersistedInactiveCleanupConfigWithGeneration(guildID, channelID, config.Interval, config.LastActivity, config.ConfigGeneration)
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
				if observedInactiveTask != nil {
					b.discardCurrentCleanupTask(taskKey, observedInactiveTask)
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
		if b.afterInactiveStartupLookupFn != nil {
			b.afterInactiveStartupLookupFn(guildID, channelID, channel)
		}

		config, matches, err = b.currentInactiveSnapshotConfig(guildID, channelID, snapshotInterval, snapshotLastActivity, snapshotGeneration)
		if err != nil {
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying inactive cleanup startup restore for channel %s after config revalidation failed before install: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}
		if !matches {
			logger.Debug("Stopping inactive cleanup startup restore for channel %s because live config no longer matches startup snapshot", channelID)
			return
		}

		if observedInactiveTask != nil {
			started, restartErr := b.restartInactiveCleanupRuntimeIfCurrent(channel, config.Interval, config.LastActivity, config.ConfigGeneration, observedInactiveTask)
			if restartErr != nil {
				delay := computeTimerRetryDelay(failures)
				failures++
				logger.Warn("Retrying inactive cleanup startup restore for channel %s after runtime restart failed: %v", channelID, restartErr)
				if !b.waitForCleanupDelay(ctx, delay) {
					return
				}
				continue
			}
			if started {
				logger.Info("Replaced stale inactive cleanup task for channel %s", channel.Name)
				return
			}
		}

		if b.restoreInactiveCleanupRuntimeIfMissing(ctx, channel, config.Interval, config.LastActivity, config.ConfigGeneration) {
			logger.Info("Restored inactive cleanup task for channel %s", channel.Name)
			return
		}

		config, matches, err = b.currentInactiveSnapshotConfig(guildID, channelID, snapshotInterval, snapshotLastActivity, snapshotGeneration)
		if err != nil {
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying inactive cleanup startup restore for channel %s after final install revalidation failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}
		if !matches {
			logger.Debug("Stopping inactive cleanup startup restore for channel %s because live config no longer matches startup snapshot", channelID)
			return
		}
		if b.inactiveRuntimeSatisfiesSnapshot(taskKey, config.Interval, config.LastActivity, config.ConfigGeneration) {
			logger.Debug("Stopping inactive cleanup startup restore for channel %s because equal or fresher inactive runtime won the final install race", channelID)
			return
		}

		logger.Debug("Retrying inactive cleanup startup restore for channel %s because runtime ownership changed during final install", channelID)
		continue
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
			logger.Debug("Deferring inactive cleanup restart for channel %s because current runtime mode is %s", channelID, task.Mode)
			b.launchInactiveStartupRestoreWithGeneration(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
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

	_, matchesLiveConfig, err := b.currentInactiveSnapshotConfig(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
	if err != nil {
		logger.Warn("Deferring inactive cleanup restart for channel %s because live config revalidation failed: %v", channelID, err)
		b.launchInactiveStartupRestoreWithGeneration(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
		return nil
	}
	if !matchesLiveConfig {
		logger.Debug("Skipping inactive cleanup restart for channel %s because live config changed after last activity update", channelID)
		return nil
	}

	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	if exists {
		if currentTask.Mode != CleanupModeInactive {
			b.cleanupTasksMux.Unlock()
			logger.Debug("Deferring inactive cleanup restart for channel %s because runtime mode changed to %s", channelID, currentTask.Mode)
			b.launchInactiveStartupRestoreWithGeneration(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
			return nil
		}
		if currentTask != observedTask {
			if !shouldReplaceInactiveTask(currentTask, decision.Interval, lastActivity, decision.ConfigGeneration) {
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

	started, err := b.restartInactiveCleanupRuntimeIfCurrent(channel, decision.Interval, lastActivity, decision.ConfigGeneration, observedTask)
	if err != nil {
		return err
	}
	if !started {
		_, matchesLiveConfig, revalidateErr := b.currentInactiveSnapshotConfig(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
		if revalidateErr != nil {
			logger.Warn("Deferring inactive cleanup restart for channel %s because final revalidation after restart miss failed: %v", channelID, revalidateErr)
			b.launchInactiveStartupRestoreWithGeneration(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
			return nil
		}
		if !matchesLiveConfig {
			logger.Debug("Skipping inactive cleanup restart for channel %s because live config changed before recovery scheduling", channelID)
			return nil
		}
		if b.inactiveRuntimeSatisfiesSnapshot(taskKey, decision.Interval, lastActivity, decision.ConfigGeneration) {
			logger.Debug("Skipping inactive cleanup restart for channel %s because equal or fresher inactive runtime already satisfies the snapshot", channelID)
			return nil
		}

		logger.Debug("Deferring inactive cleanup restart for channel %s because runtime ownership changed before restart", channelID)
		b.launchInactiveStartupRestoreWithGeneration(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
		return nil
	}

	if observedTask != nil {
		logger.Debug("Restarting inactive cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(decision.Interval))
	} else {
		logger.Info("Resuming inactive cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(decision.Interval))
	}

	return nil
}

func shouldReplaceInactiveTask(currentTask *CleanupTask, expectedInterval int, lastActivity *time.Time, expectedGeneration int64) bool {
	currentGeneration := inactiveCleanupTaskGeneration(currentTask)
	expectedGeneration = normalizeInactiveCleanupGeneration(expectedGeneration)
	if currentGeneration != 0 {
		switch {
		case currentGeneration > expectedGeneration:
			return false
		case currentGeneration < expectedGeneration:
			return true
		}
	}

	if currentTask.Interval != expectedInterval {
		return true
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
