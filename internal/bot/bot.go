package bot

import (
	"context"
	"encoding/json"
	stdErrors "errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/disgovoice"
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
	discordErrCodeUnknownChannel            = 10003
	timerQueueRecoveryMaxConcurrentLaunches = 4
	timerQueueRecoveryMaxQueuedLaunches     = 128
	maxLiveTTSAccessConfigLookupRetries     = 4
)

var errTTSAccessCachedGuildStateUnavailable = stdErrors.New("cached guild state is unavailable for TTS reconciliation")

var syncTTSRoleGrantJournalTempFile = func(file *os.File) error {
	return file.Sync()
}

var syncTTSRoleGrantJournalDirectory = func(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()

	return dir.Sync()
}

// Bot represents a Discord bot instance that manages channel message cleanup tasks.
type Bot struct {
	config                         *config.Config
	db                             *database.Database
	session                        *discordgo.Session
	ttsDisgoVoiceManager           disgovoice.Manager
	cleanupTasks                   map[string]*CleanupTask
	cleanupTaskStops               map[string]int
	cleanupTasksMux                sync.RWMutex
	guildTTSAccessReconciles       map[string]*guildTTSAccessReconcileState
	guildTTSAccessReconcilesMux    sync.Mutex
	ttsAccessInterestedGuilds      map[string]ttsAccessInterestedGuildState
	ttsAccessInterestedGuildsReady bool
	ttsAccessInterestedGuildsMux   sync.RWMutex
	inactiveStartupRestores        map[string]*inactiveStartupRestoreState
	inactiveStartupRestoresMux     sync.Mutex
	messageCreateRecoveries        map[string]*messageCreateRecoveryState
	messageCreateRecoveriesMux     sync.Mutex
	persistentDataRecoveries       map[string]*persistentDataRecoveryState
	persistentDataRecoveriesMux    sync.Mutex
	timerQueueRecoveries           map[string]*timerQueueRecoveryState
	timerQueueRecoveriesMux        sync.Mutex
	ttsRoleGrantJournalMux         sync.Mutex
	timerQueueRecoveryLaunchQueue  chan timerQueueRecoveryLaunchRequest
	timerQueueRecoveryLaunchOnce   sync.Once
	timerQueueRecoveryDispatchSig  chan struct{}
	timerQueueRecoveryDispatchOnce sync.Once
	ttsSessionManager              *ttsSessionManager
	ttsDisgoVoiceManagerMux        sync.Mutex
	ttsSessionManagerMux           sync.Mutex
	ttsChannelConfigCache          *ttsChannelConfigCache
	ttsReadinessCache              *ttsReadinessCache
	ttsUserVoiceCache              *ttsUserVoiceCache
	expiryWorkerMux                sync.Mutex
	expiryWorkerStarted            bool
	expiryWorkerID                 string
	timezone                       *time.Location
	lifecycleCtx                   context.Context
	lifecycleCancel                context.CancelFunc

	getAllEnabledChannelsFn                                  func() ([]*models.Channel, error)
	getChannelConfigFn                                       func(guildID, channelID string) (*models.Channel, error)
	getTTSChannelConfigFn                                    func(guildID string) (*models.TTSChannel, error)
	getTTSUserVoiceFn                                        func(guildID, userID string) (*models.TTSUserVoice, error)
	loadTTSChannelConfigUncachedFn                           func(guildID string) (*models.TTSChannel, error)
	loadTTSUserVoiceUncachedFn                               func(guildID, userID string) (*models.TTSUserVoice, error)
	listAllTTSChannelConfigsFn                               func() ([]*models.TTSChannel, error)
	listAllTTSRoleGrantGuildIDsFn                            func() ([]string, error)
	listAllTTSRoleGrantRecoveryGuildIDsFn                    func() ([]string, error)
	listAllTTSRoleGrantReceiptGuildIDsFn                     func() ([]string, error)
	listAllTTSRoleGrantJournalGuildIDsFn                     func() ([]string, error)
	replaceTTSChannelConfigFn                                func(config *models.TTSChannelConfig) error
	upsertTTSChannelIDFn                                     func(guildID, channelID string) error
	upsertTTSExternalBotUserIDFn                             func(guildID, userID string) error
	upsertTTSChatRoleIDFn                                    func(guildID, roleID string) error
	upsertTTSUserVoiceFn                                     func(guildID, userID, voiceKey string) error
	deleteTTSUserVoiceFn                                     func(guildID, userID string) error
	listTTSRoleGrantsFn                                      func(guildID string) ([]*models.TTSRoleGrant, error)
	listTTSRoleGrantRecoveriesFn                             func(guildID string) ([]*models.TTSRoleGrantRecovery, error)
	listTTSRoleGrantReceiptsFn                               func(guildID string) ([]*models.TTSRoleGrantReceipt, error)
	listTTSRoleGrantJournalReceiptsFn                        func(guildID string) ([]*models.TTSRoleGrantReceipt, error)
	upsertTTSRoleGrantFn                                     func(grant *models.TTSRoleGrant) error
	upsertTTSRoleGrantRecoveryFn                             func(recovery *models.TTSRoleGrantRecovery) error
	upsertTTSRoleGrantReceiptFn                              func(receipt *models.TTSRoleGrantReceipt) error
	upsertTTSRoleGrantJournalReceiptFn                       func(receipt *models.TTSRoleGrantReceipt) error
	deleteTTSRoleGrantFn                                     func(guildID, userID, roleID string) error
	deleteTTSRoleGrantRecoveryFn                             func(guildID, userID, roleID string) error
	deleteTTSRoleGrantReceiptFn                              func(guildID, userID, roleID string) error
	deleteTTSRoleGrantJournalReceiptFn                       func(guildID, userID, roleID string) error
	upsertMessageExpiryFn                                    func(expiry *models.MessageExpiry) error
	insertMissingMessageExpiryFn                             func(expiry *models.MessageExpiry) (bool, error)
	ensureMessageExpiryIfTimerConfigMatchesFn                func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error)
	invalidateMessageExpiriesForChannelFn                    func(guildID, channelID string) (int64, error)
	recomputePendingMessageExpiriesForChannelFn              func(guildID, channelID string, interval time.Duration, configGeneration int64) (int64, error)
	requeueMessageExpiriesForChannelFn                       func(guildID, channelID string, interval time.Duration, configGeneration int64) (int64, error)
	claimDueMessageExpiriesFn                                func(ctx context.Context, workerID string) ([]*models.MessageExpiry, error)
	authorizeClaimedMessageExpiriesForDeleteFn               func(ctx context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error)
	deleteClaimedMessageExpiriesFn                           func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error)
	releaseClaimedMessageExpiriesFn                          func(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error)
	markClaimedMessageExpiriesFailedFn                       func(ctx context.Context, claimed []*models.MessageExpiry, lastError string) (int64, error)
	reapExpiredMessageExpiryLeasesFn                         func(ctx context.Context) (int64, error)
	nextPendingMessageExpiryDueAtFn                          func(ctx context.Context) (*time.Time, error)
	getCachedChannelFn                                       func(channelID string) (*discordgo.Channel, error)
	getChannelFn                                             func(channelID string) (*discordgo.Channel, error)
	getGuildRolesFn                                          func(guildID string) ([]*discordgo.Role, error)
	getGuildMemberFn                                         func(guildID, userID string) (*discordgo.Member, error)
	startInactiveCleanupWorkerFn                             func(channel *discordgo.Channel, interval int, lastActivity *time.Time) error
	startInactiveCleanupRuntimeFn                            func(channel *discordgo.Channel, interval int, lastActivity *time.Time) error
	startTimerCleanupWorkerFn                                func(channel *discordgo.Channel, interval int, firstSweepDelay time.Duration) error
	launchInactiveStartupRestoreFn                           func(guildID, channelID string, interval int, lastActivity *time.Time)
	launchTimerStartupRestoreFn                              func(guildID, channelID string, firstSweepDelay time.Duration)
	refreshInactiveLastActivityFn                            func(guildID, channelID string, lastActivity *time.Time) error
	updateInactiveLastActivityIfCurrentFn                    func(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error)
	replaceChannelConfigFn                                   func(config *models.ChannelConfig, now time.Time) error
	replaceTimerConfigAndRequeueMessageExpiriesFn            func(config *models.ChannelConfig) error
	removeChannelConfigFn                                    func(guildID, channelID string) error
	removeChannelConfigAndInvalidateMessageExpiriesFn        func(guildID, channelID string) error
	removeChannelConfigIfMatchesFn                           func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error)
	removeChannelConfigIfGenerationMatchesFn                 func(guildID, channelID string, expectedConfigGeneration int64) (bool, error)
	removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error)
	fetchChannelMessagesPageFn                               func(channelID, beforeID string) ([]*discordgo.Message, error)
	deleteChannelMessagesFn                                  func(channelID string, messageIDs []string) int
	deleteChannelMessagesDetailedFn                          func(channelID string, messageIDs []string) []messageDeleteResult
	deleteSingleMessageFn                                    func(channelID, messageID string) error
	bulkDeleteMessagesFn                                     func(channelID string, messageIDs []string) error
	timerNowFn                                               func() time.Time
	cleanupNowFn                                             func() time.Time
	cleanupWaitFn                                            func(ctx context.Context, delay time.Duration) bool
	afterInactiveStartupDelayComputedFn                      func(taskKey string, task *CleanupTask, delay time.Duration)
	afterInactiveStartupLookupFn                             func(guildID, channelID string, channel *discordgo.Channel)
	followUpWithEmbedFn                                      func(s *discordgo.Session, i *discordgo.InteractionCreate, title, description string, color int)
	interactionRespondFn                                     func(s *discordgo.Session, i *discordgo.InteractionCreate, response *discordgo.InteractionResponse) error
	createFollowupMessageFn                                  func(s *discordgo.Session, i *discordgo.InteractionCreate, wait bool, params *discordgo.WebhookParams) (*discordgo.Message, error)
	getRoleFn                                                func(guildID, roleID string) (*discordgo.Role, error)
	addMemberRoleFn                                          func(guildID, userID, roleID string) error
	removeMemberRoleFn                                       func(guildID, userID, roleID string) error
	bulkOverwriteCommandsFn                                  func(applicationID, guildID string, commands []*discordgo.ApplicationCommand) ([]*discordgo.ApplicationCommand, error)
	executeImmediateCleanupFn                                func(channel *discordgo.Channel, duration *time.Duration) (int, error)
	sessionOpenFn                                            func() error
	sessionCloseFn                                           func() error
	loadPersistentTTSAccessDataFn                            func() error
	reconcileGuildTTSAccessFn                                func(guildID string, allowTrackedGrantCleanup bool) error
	scheduleGuildTTSAccessReconcileFn                        func(guildID string)
	scheduleGuildTTSAccessStartupReconcileFn                 func(guildID string)
	enqueueTTSIngressJobFn                                   func(job *ttsIngressJob) error
	currentTTSTargetVoiceChannelIDFn                         func(guildID string) string
	runTTSPlaybackJobFn                                      func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error
	newTTSVoiceAdapterFn                                     func(session *discordgo.Session) voiceAdapter
	newTTSSynthClientFn                                      func() ttsSynthClient
	encodeTTSAudioFn                                         func(ctx context.Context, wav []byte) ([]byte, error)
	parseTTSOpusPacketsFn                                    func(ogg []byte) ([][]byte, error)
	checkTTSPlaybackPermissionsFn                            func(session *discordgo.Session, guildID, channelID string) error
	afterBeginCleanupStopFn                                  func(taskKey string)
	afterConditionalCleanupTaskSetFn                         func(taskKey string, task *CleanupTask)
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

type messageCreateRecoverySnapshot struct {
	messageID  string
	occurredAt *time.Time
}

type messageCreateRecoveryState struct {
	active  messageCreateRecoverySnapshot
	pending *messageCreateRecoverySnapshot
}

type guildTTSAccessReconcileState struct {
	activeAllowTrackedGrantCleanup  bool
	pending                         bool
	pendingAllowTrackedGrantCleanup bool
}

type ttsAccessInterestedGuildState struct {
	hasConfig             bool
	hasTrackedGrant       bool
	configInterestStale   bool
	configInterestTouched bool
	grantInterestTouched  bool
}

type persistentDataRecoveryState struct{}

type timerQueueRecoveryState struct {
	pending   bool
	scheduled bool
	request   timerQueueRecoveryLaunchRequest
}

type timerQueueRecoveryLaunchRequest struct {
	taskKey   string
	guildID   string
	channelID string
}

type retryableTTSAccessConfigLookupError struct {
	guildID string
	err     error
}

type retryableTTSAccessMemberResolutionError struct {
	guildID string
}

type retryableTTSRoleGrantAddError struct {
	guildID string
	err     error
}

type retryableTTSRoleGrantCleanupError struct {
	guildID                string
	err                    error
	skippedTrackedGrantIDs map[string]struct{}
}

type ttsAccessRetryIncompleteMemberResolutionContextKey struct{}

func (e *retryableTTSAccessConfigLookupError) Error() string {
	if e == nil {
		return "retryable TTS access config lookup error"
	}
	return fmt.Sprintf("failed to get TTS access config for guild %s: %v", e.guildID, e.err)
}

func (e *retryableTTSAccessConfigLookupError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func (e *retryableTTSAccessMemberResolutionError) Error() string {
	if e == nil {
		return "retryable TTS access member resolution error"
	}
	return fmt.Sprintf("eligible TTS access members in guild %s remain unresolved after hydration", e.guildID)
}

func (e *retryableTTSRoleGrantAddError) Error() string {
	if e == nil {
		return "retryable TTS role grant add error"
	}
	return fmt.Sprintf("failed to add TTS role in guild %s: %v", e.guildID, e.err)
}

func (e *retryableTTSRoleGrantAddError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func (e *retryableTTSRoleGrantCleanupError) Error() string {
	if e == nil {
		return "retryable TTS role grant cleanup error"
	}
	return fmt.Sprintf("failed to clean up tracked TTS role grant for guild %s: %v", e.guildID, e.err)
}

func (e *retryableTTSRoleGrantCleanupError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func trackedTTSRoleGrantKey(userID, roleID string) string {
	return strings.TrimSpace(userID) + "\x00" + strings.TrimSpace(roleID)
}

func ttsRoleGrantJournalReceiptKey(guildID, userID, roleID string) string {
	return strings.TrimSpace(guildID) + "\x00" + strings.TrimSpace(userID) + "\x00" + strings.TrimSpace(roleID)
}

func normalizeTTSRoleGrantJournalReceipt(receipt *models.TTSRoleGrantReceipt) *models.TTSRoleGrantReceipt {
	if receipt == nil {
		return nil
	}
	copied := *receipt
	copied.GuildID = strings.TrimSpace(copied.GuildID)
	copied.UserID = strings.TrimSpace(copied.UserID)
	copied.RoleID = strings.TrimSpace(copied.RoleID)
	return &copied
}

func ttsRoleGrantJournalPath() string {
	return filepath.Join(".", "logs", "tts_role_grant_receipts.json")
}

func readTTSRoleGrantJournal(path string) ([]*models.TTSRoleGrantReceipt, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if stdErrors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	var receipts []*models.TTSRoleGrantReceipt
	if err := json.Unmarshal(data, &receipts); err != nil {
		return nil, err
	}
	return receipts, nil
}

func writeTTSRoleGrantJournal(path string, receipts []*models.TTSRoleGrantReceipt) error {
	dirPath := filepath.Dir(path)
	if err := os.MkdirAll(dirPath, 0755); err != nil {
		return err
	}
	data, err := json.Marshal(receipts)
	if err != nil {
		return err
	}
	tempFile, err := os.CreateTemp(dirPath, ".tts-role-grant-receipts-*.tmp")
	if err != nil {
		return err
	}
	tempPath := tempFile.Name()
	defer func() { _ = os.Remove(tempPath) }()
	if _, err := tempFile.Write(data); err != nil {
		_ = tempFile.Close()
		return err
	}
	if err := syncTTSRoleGrantJournalTempFile(tempFile); err != nil {
		_ = tempFile.Close()
		return err
	}
	if err := tempFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return err
	}
	return syncTTSRoleGrantJournalDirectory(dirPath)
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

func newMessageCreateRecoverySnapshot(messageID string) messageCreateRecoverySnapshot {
	messageID = strings.TrimSpace(messageID)
	if messageID == "" {
		return messageCreateRecoverySnapshot{}
	}

	occurredAt, err := discordgo.SnowflakeTimestamp(messageID)
	if err != nil {
		return messageCreateRecoverySnapshot{messageID: messageID}
	}
	occurredAt = normalizeTimestamp(occurredAt)

	return messageCreateRecoverySnapshot{
		messageID:  messageID,
		occurredAt: &occurredAt,
	}
}

func (s messageCreateRecoverySnapshot) equal(other messageCreateRecoverySnapshot) bool {
	return s.messageID == other.messageID && timestampsEqual(s.occurredAt, other.occurredAt)
}

func (s messageCreateRecoverySnapshot) supersedes(other messageCreateRecoverySnapshot) bool {
	if s.equal(other) {
		return false
	}
	if s.occurredAt == nil {
		return false
	}
	if other.occurredAt == nil {
		return true
	}
	if s.occurredAt.After(*other.occurredAt) {
		return true
	}

	return s.occurredAt.Equal(*other.occurredAt) && s.messageID != other.messageID
}

// New creates a new Bot instance with the given configuration and database.
// It initializes the Discord session and sets up event handlers.
func New(cfg *config.Config, db *database.Database) (*Bot, error) {
	session, err := discordgo.New("Bot " + cfg.DiscordToken)
	if err != nil {
		return nil, fmt.Errorf("failed to create Discord session: %w", err)
	}
	configureDiscordgoLogging(session, cfg)

	session.Identify.Intents = discordgo.IntentsGuilds | discordgo.IntentsGuildMessages | discordgo.IntentsGuildVoiceStates | discordgo.IntentsMessageContent

	tz, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		logger.Warn("Failed to load timezone %s, using UTC: %v", cfg.Timezone, err)
		tz = time.UTC
	}

	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())

	bot := &Bot{
		config:                        cfg,
		db:                            db,
		session:                       session,
		cleanupTasks:                  make(map[string]*CleanupTask),
		cleanupTaskStops:              make(map[string]int),
		guildTTSAccessReconciles:      make(map[string]*guildTTSAccessReconcileState),
		ttsAccessInterestedGuilds:     make(map[string]ttsAccessInterestedGuildState),
		inactiveStartupRestores:       make(map[string]*inactiveStartupRestoreState),
		messageCreateRecoveries:       make(map[string]*messageCreateRecoveryState),
		persistentDataRecoveries:      make(map[string]*persistentDataRecoveryState),
		timerQueueRecoveries:          make(map[string]*timerQueueRecoveryState),
		ttsChannelConfigCache:         newTTSChannelConfigCache(),
		ttsReadinessCache:             newTTSReadinessCache(),
		ttsUserVoiceCache:             newTTSUserVoiceCache(),
		timerQueueRecoveryLaunchQueue: make(chan timerQueueRecoveryLaunchRequest, timerQueueRecoveryMaxQueuedLaunches),
		timerQueueRecoveryDispatchSig: make(chan struct{}, 1),
		timezone:                      tz,
		lifecycleCtx:                  lifecycleCtx,
		lifecycleCancel:               lifecycleCancel,
	}

	session.AddHandler(bot.onReady)
	session.AddHandler(bot.onResumed)
	session.AddHandler(bot.onMessageCreate)
	session.AddHandler(bot.onVoiceStateUpdate)
	session.AddHandler(bot.onVoiceServerUpdate)
	session.AddHandler(bot.onGuildCreate)
	session.AddHandler(bot.onInteractionCreate)

	return bot, nil
}

// Start opens the Discord session and connects the bot to Discord.
func (b *Bot) Start() error {
	if b.sessionOpenFn != nil {
		if err := b.sessionOpenFn(); err != nil {
			return fmt.Errorf("failed to open Discord session: %w", annotateDiscordSessionOpenError(err))
		}

		logger.Info("Bot connected to Discord")
		return nil
	}

	if err := b.session.Open(); err != nil {
		return fmt.Errorf("failed to open Discord session: %w", annotateDiscordSessionOpenError(err))
	}

	logger.Info("Bot connected to Discord")
	return nil
}

func annotateDiscordSessionOpenError(err error) error {
	if err == nil {
		return nil
	}

	message := strings.ToLower(err.Error())
	if strings.Contains(message, "4014") && strings.Contains(message, "disallowed intent") {
		return fmt.Errorf("%w (Discord rejected the requested gateway intents. Enable Message Content Intent for this bot in the Discord Developer Portal, save the setting, and restart PoolBot)", err)
	}

	return err
}

func configureDiscordgoLogging(session *discordgo.Session, cfg *config.Config) {
	if session == nil {
		return
	}
	level := discordgoLogLevel("info")
	if cfg != nil {
		level = discordgoLogLevel(cfg.DiscordLogLevel)
	}
	session.LogLevel = level
	discordgo.Logger = func(msgL, caller int, format string, a ...interface{}) {
		message := strings.TrimSpace(fmt.Sprintf(format, a...))
		if message == "" || shouldSuppressDiscordgoLog(msgL, message) {
			return
		}
		prefix := fmt.Sprintf("discordgo[%s]", discordgoLogLevelName(msgL))
		switch msgL {
		case discordgo.LogError:
			logger.Error("%s %s", prefix, message)
		case discordgo.LogWarning:
			logger.Warn("%s %s", prefix, message)
		case discordgo.LogInformational:
			logger.Info("%s %s", prefix, message)
		case discordgo.LogDebug:
			logger.Debug("%s %s", prefix, message)
		default:
			logger.Info("%s %s", prefix, message)
		}
	}
}

func shouldSuppressDiscordgoLog(level int, message string) bool {
	trimmed := strings.TrimSpace(message)
	if level == discordgo.LogInformational {
		switch trimmed {
		case "called", "done", "exiting":
			return true
		}
	}

	if level == discordgo.LogWarning && strings.HasPrefix(trimmed, "unknown event:") {
		if strings.Contains(trimmed, "Type: VOICE_CHANNEL_START_TIME_UPDATE") {
			return true
		}
		if strings.Contains(trimmed, "Type: VOICE_CHANNEL_STATUS_UPDATE") {
			return true
		}
	}

	return false
}

func discordgoLogLevel(value string) int {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "debug", "trace":
		return discordgo.LogDebug
	case "info", "":
		return discordgo.LogInformational
	case "warn", "warning":
		return discordgo.LogWarning
	case "error", "fatal", "panic":
		return discordgo.LogError
	default:
		return discordgo.LogInformational
	}
}

func discordgoLogLevelName(level int) string {
	switch level {
	case discordgo.LogError:
		return "error"
	case discordgo.LogWarning:
		return "warn"
	case discordgo.LogInformational:
		return "info"
	case discordgo.LogDebug:
		return "debug"
	default:
		return fmt.Sprintf("level-%d", level)
	}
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

	b.timerQueueRecoveriesMux.Lock()
	b.timerQueueRecoveries = make(map[string]*timerQueueRecoveryState)
	b.timerQueueRecoveriesMux.Unlock()

	b.guildTTSAccessReconcilesMux.Lock()
	b.guildTTSAccessReconciles = make(map[string]*guildTTSAccessReconcileState)
	b.guildTTSAccessReconcilesMux.Unlock()

	b.ttsAccessInterestedGuildsMux.Lock()
	b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	b.ttsAccessInterestedGuildsReady = false
	b.ttsAccessInterestedGuildsMux.Unlock()

	b.shutdownTTSSessionManager()
	b.shutdownTTSDisgoVoiceManager()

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
		b.launchPersistentDataRecovery()
	}

	b.startExpiryWorker()
}

func (b *Bot) onResumed(_ *discordgo.Session, event *discordgo.Resumed) {
	traceCount := 0
	if event != nil {
		traceCount = len(event.Trace)
	}
	logger.Info("Bot resumed Discord gateway session (trace entries: %d)", traceCount)

	if b.ttsAccessAutomaticReconcileDisabled() {
		return
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		logger.Error("Failed to reload persistent TTS access data after resume: %v", err)
	}
}

func (b *Bot) loadPersistentData() error {
	channels, err := b.getAllEnabledChannels()
	if err != nil {
		return fmt.Errorf("failed to get enabled channels: %w", err)
	}

	logger.Info("Found %d enabled channels in configuration", len(channels))

	for _, ch := range channels {
		normalizedMode, err := normalizePersistedCleanupConfig(ch.Option, ch.Interval)
		if err != nil {
			if strings.EqualFold(strings.TrimSpace(ch.Option), CleanupModeTimer) && ch.Interval > models.TimerCleanupMaximumIntervalSeconds {
				retired, retireErr := b.retirePersistedTimerCleanupConfigWithGeneration(ch.GuildID, ch.ChannelID, ch.Interval, ch.ConfigGeneration)
				if retireErr != nil {
					logger.Warn("Failed to retire timer cleanup config for channel ID %s during startup: %v", ch.ChannelID, retireErr)
					continue
				}
				if retired {
					logger.Warn("Channel ID %s has a legacy timer cleanup interval above the supported maximum, retired during startup: %v", ch.ChannelID, err)
				} else {
					logger.Warn("Channel ID %s has a legacy timer cleanup interval above the supported maximum, skipping startup restore: %v", ch.ChannelID, err)
				}
				continue
			}
			logger.Warn("Skipping invalid cleanup config for channel ID %s: %v", ch.ChannelID, err)
			continue
		}

		if normalizedMode == CleanupModeInactive && ch.LastActivity == nil {
			logger.Debug("Skipping suspended inactive cleanup runtime restore for channel ID %s", ch.ChannelID)
			continue
		}

		if normalizedMode == CleanupModeTimer {
			b.launchTimerStartupRestore(ch.GuildID, ch.ChannelID, 0)
			logger.Info("Channel loaded: ID=%s, mode: %s, interval: %s (scheduled expiry queue recovery)", ch.ChannelID, normalizedMode, formatIntervalForLog(ch.Interval))
			continue
		}

		channel, err := b.lookupCleanupChannel(ch.ChannelID)
		if err != nil {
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

		if err := b.startCleanupWorkerForMode(normalizedMode, channel, ch.Interval, ch.LastActivity, 0, ch.ConfigGeneration); err != nil {
			logger.Error("Failed to start cleanup task for channel %s: %v", channel.Name, err)
			continue
		}

		logger.Info("Channel loaded: %s (ID: %s), mode: %s, interval: %s", channel.Name, ch.ChannelID, normalizedMode, formatIntervalForLog(ch.Interval))
	}

	if b.ttsAccessAutomaticReconcileDisabled() {
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		return fmt.Errorf("failed to load persistent TTS access data: %w", err)
	}

	return nil
}

func (b *Bot) launchPersistentDataRecovery() {
	const taskKey = "persistent-data-startup"

	if !b.tryBeginPersistentDataRecovery(taskKey) {
		logger.Debug("Coalescing persistent data startup recovery launch")
		return
	}

	go func() {
		b.runPersistentDataRecovery(b.backgroundContext())
		b.completePersistentDataRecovery(taskKey)
	}()
}

func (b *Bot) tryBeginPersistentDataRecovery(taskKey string) bool {
	b.persistentDataRecoveriesMux.Lock()
	defer b.persistentDataRecoveriesMux.Unlock()

	if b.persistentDataRecoveries == nil {
		b.persistentDataRecoveries = make(map[string]*persistentDataRecoveryState)
	}
	if _, exists := b.persistentDataRecoveries[taskKey]; exists {
		return false
	}

	b.persistentDataRecoveries[taskKey] = &persistentDataRecoveryState{}
	return true
}

func (b *Bot) completePersistentDataRecovery(taskKey string) {
	b.persistentDataRecoveriesMux.Lock()
	defer b.persistentDataRecoveriesMux.Unlock()

	delete(b.persistentDataRecoveries, taskKey)
}

func (b *Bot) runPersistentDataRecovery(ctx context.Context) {
	failures := 0

	for {
		if err := b.loadPersistentData(); err != nil {
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying startup persistent data load after failure: %v", err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}

		return
	}
}

func (b *Bot) launchMessageCreateRecovery(guildID, channelID, messageID string) {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	snapshot := newMessageCreateRecoverySnapshot(messageID)
	if !b.tryBeginMessageCreateRecovery(taskKey, snapshot) {
		logger.Debug("Coalescing live message recovery launch for channel %s", channelID)
		return
	}

	go func(snapshot messageCreateRecoverySnapshot) {
		b.runMessageCreateRecovery(b.backgroundContext(), taskKey, guildID, channelID, snapshot)
		b.completeMessageCreateRecovery(taskKey, guildID, channelID)
	}(snapshot)
}

func (b *Bot) tryBeginMessageCreateRecovery(taskKey string, snapshot messageCreateRecoverySnapshot) bool {
	b.messageCreateRecoveriesMux.Lock()
	defer b.messageCreateRecoveriesMux.Unlock()

	if b.messageCreateRecoveries == nil {
		b.messageCreateRecoveries = make(map[string]*messageCreateRecoveryState)
	}
	state, exists := b.messageCreateRecoveries[taskKey]
	if !exists {
		b.messageCreateRecoveries[taskKey] = &messageCreateRecoveryState{active: snapshot}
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

func (b *Bot) completeMessageCreateRecovery(taskKey, guildID, channelID string) {
	nextSnapshot := b.finishMessageCreateRecovery(taskKey)
	if nextSnapshot == nil {
		return
	}

	go func(snapshot messageCreateRecoverySnapshot) {
		b.runMessageCreateRecovery(b.backgroundContext(), taskKey, guildID, channelID, snapshot)
		b.completeMessageCreateRecovery(taskKey, guildID, channelID)
	}(*nextSnapshot)
}

func (b *Bot) discardPendingMessageCreateRecovery(taskKey string) {
	b.messageCreateRecoveriesMux.Lock()
	defer b.messageCreateRecoveriesMux.Unlock()

	state, exists := b.messageCreateRecoveries[taskKey]
	if !exists {
		return
	}
	state.pending = nil
}

func (b *Bot) finishMessageCreateRecovery(taskKey string) *messageCreateRecoverySnapshot {
	b.messageCreateRecoveriesMux.Lock()
	defer b.messageCreateRecoveriesMux.Unlock()

	state, exists := b.messageCreateRecoveries[taskKey]
	if !exists {
		return nil
	}
	if state.pending != nil {
		nextSnapshot := *state.pending
		state.active = nextSnapshot
		state.pending = nil
		return &nextSnapshot
	}

	delete(b.messageCreateRecoveries, taskKey)
	return nil
}

func (b *Bot) runMessageCreateRecovery(ctx context.Context, taskKey, guildID, channelID string, snapshot messageCreateRecoverySnapshot) {
	failures := 0

	for {
		config, err := b.getChannelConfig(guildID, channelID)
		if err != nil {
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying live message recovery for channel %s after config lookup failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}
		if config == nil || !config.Enabled {
			return
		}

		normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
		if err != nil {
			logger.Warn("Skipping live message recovery for channel %s due to invalid config: %v", channelID, err)
			return
		}

		switch normalizedMode {
		case CleanupModeInactive:
			lastActivity := normalizeTimePtr(snapshot.occurredAt)
			if lastActivity == nil {
				now := normalizeTimestamp(b.cleanupNow())
				lastActivity = &now
			}
			if err := b.refreshInactiveLastActivity(guildID, channelID, lastActivity); err != nil {
				delay := computeTimerRetryDelay(failures)
				failures++
				logger.Warn("Retrying live message recovery for channel %s after last activity update failed: %v", channelID, err)
				if !b.waitForCleanupDelay(ctx, delay) {
					return
				}
				continue
			}
			return
		case CleanupModeTimer:
			b.discardPendingMessageCreateRecovery(taskKey)
			b.launchTimerStartupRestore(guildID, channelID, 0)
			return
		default:
			return
		}
	}
}

func (b *Bot) onMessageCreate(s *discordgo.Session, m *discordgo.MessageCreate) {
	guildID := m.GuildID
	if guildID == "" {
		channel, err := b.getChannel(m.ChannelID)
		if err != nil {
			logger.Error("Failed to get channel: %v", err)
			return
		}
		guildID = channel.GuildID
		if guildID == "" {
			logger.Warn("Skipping message activity handling for channel %s because guild ID is unavailable", m.ChannelID)
			return
		}
	}
	isBotAuthor := m.Author != nil && m.Author.Bot
	if isBotAuthor {
		selfUserID := ""
		if s != nil && s.State != nil && s.State.User != nil {
			selfUserID = strings.TrimSpace(s.State.User.ID)
		}
		if selfUserID == "" && b.session != nil && b.session.State != nil && b.session.State.User != nil {
			selfUserID = strings.TrimSpace(b.session.State.User.ID)
		}
		if selfUserID != "" && m.Author.ID == selfUserID {
			return
		}
	}

	config, err := b.getChannelConfig(guildID, m.ChannelID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		b.launchMessageCreateRecovery(guildID, m.ChannelID, m.ID)
		return
	} else if config != nil && config.Enabled {
		normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
		if err != nil {
			logger.Warn("Skipping message activity handling for channel ID %s: %v", m.ChannelID, err)
		} else {
			switch normalizedMode {
			case CleanupModeInactive:
				if isBotAuthor {
					break
				}
				logger.Debug("Message received in inactive cleanup channel %s, resetting timer", m.ChannelID)
				now := normalizeTimestamp(time.Now())
				if err := b.refreshInactiveLastActivity(guildID, m.ChannelID, &now); err != nil {
					logger.Error("Failed to update last activity: %v", err)
				}
			case CleanupModeTimer:
				b.enqueueGuardedTimerExpiry(guildID, m.ChannelID, m.ID, models.MessageExpirySourceUserMessage, config.Interval, config.ConfigGeneration)
			}
		}
	}

	b.handleTTSIngress(s, m)
}

func (b *Bot) onVoiceStateUpdate(s *discordgo.Session, voiceState *discordgo.VoiceStateUpdate) {
	if manager := b.getTTSDisgoVoiceManager(); manager != nil {
		manager.HandleVoiceStateUpdate(voiceState)
	}
	guildID, membershipChanged := liveTTSAccessVoiceStateTransition(voiceState)
	if !membershipChanged {
		return
	}
	b.disconnectTTSSessionIfBotLeftAlone(s, guildID, voiceState)
	b.tryHydrateAndScheduleLiveGuildTTSAccessReconcile(guildID, voiceState)
}

func (b *Bot) onVoiceServerUpdate(_ *discordgo.Session, update *discordgo.VoiceServerUpdate) {
	if manager := b.getTTSDisgoVoiceManager(); manager != nil {
		manager.HandleVoiceServerUpdate(update)
	}
}

func (b *Bot) tryHydrateAndScheduleLiveGuildTTSAccessReconcile(guildID string, voiceState *discordgo.VoiceStateUpdate) {
	if b.ttsAccessAutomaticReconcileDisabled() {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}
	if b.hasInFlightGuildTTSAccessReconcile(guildID) {
		if b.shouldHydrateDuringInFlightLiveTTSAccessReconcile(guildID) {
			b.hydrateLiveTTSAccessVoiceStateMember(voiceState)
		}
		b.scheduleGuildTTSAccessReconcile(guildID)
		return
	}

	shouldSchedule, shouldHydrate, err := b.shouldScheduleLiveGuildTTSAccessReconcile(guildID)
	if err != nil {
		logger.Warn("Failed to load TTS access config for guild %s before live voice-state reconcile; scheduling retry with backoff: %v", guildID, err)
		b.scheduleGuildTTSAccessReconcile(guildID)
		return
	}
	if !shouldSchedule {
		return
	}

	if shouldHydrate {
		b.hydrateLiveTTSAccessVoiceStateMember(voiceState)
	}
	b.scheduleGuildTTSAccessReconcile(guildID)
}

func (b *Bot) shouldHydrateDuringInFlightLiveTTSAccessReconcile(guildID string) bool {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false
	}

	b.guildTTSAccessReconcilesMux.Lock()
	_, inFlight := b.guildTTSAccessReconciles[guildID]
	b.guildTTSAccessReconcilesMux.Unlock()
	if !inFlight {
		return false
	}

	b.ttsAccessInterestedGuildsMux.RLock()
	interestedState := b.ttsAccessInterestedGuilds[guildID]
	interestedReady := b.ttsAccessInterestedGuildsReady
	b.ttsAccessInterestedGuildsMux.RUnlock()
	if !interestedReady {
		return true
	}

	return interestedState.configInterestStale || interestedState.hasConfig
}

func (b *Bot) hydrateLiveTTSAccessVoiceStateMember(voiceState *discordgo.VoiceStateUpdate) {
	if voiceState == nil || voiceState.VoiceState == nil {
		return
	}

	guildID := strings.TrimSpace(voiceState.GuildID)
	userID := strings.TrimSpace(voiceState.UserID)
	channelID := strings.TrimSpace(voiceState.ChannelID)
	if guildID == "" || userID == "" || channelID == "" {
		return
	}

	session := b.resolveDiscordSession(nil)
	if session == nil || session.State == nil {
		return
	}
	if member, err := session.State.Member(guildID, userID); err == nil && member != nil && len(member.Roles) > 0 {
		return
	}

	fallbackMember := cloneVoiceStateMember(voiceState.Member, guildID)
	if fallbackMember != nil && len(fallbackMember.Roles) > 0 {
		if err := session.State.MemberAdd(fallbackMember); err != nil {
			logger.Warn("Failed to seed live TTS voice-state member %s in guild %s from event snapshot: %v", userID, guildID, err)
		}
		return
	}
	if fallbackMember != nil && !hasResolvedVoiceStateMemberIdentity(fallbackMember) {
		return
	}

	hydratedMember, err := b.getGuildMemberFromSession(session, guildID, userID)
	if err != nil {
		if !isDiscordRESTErrorCode(err, discordgo.ErrCodeUnknownMember) {
			logger.Warn("Failed to hydrate live TTS voice-state member %s in guild %s before reconcile: %v", userID, guildID, err)
		}
		return
	}
	if hydratedMember == nil || hydratedMember.User == nil || strings.TrimSpace(hydratedMember.User.ID) == "" {
		return
	}
	if hydratedMember.GuildID == "" {
		hydratedMember.GuildID = guildID
	}
	if err := session.State.MemberAdd(hydratedMember); err != nil {
		logger.Warn("Failed to cache hydrated live TTS voice-state member %s in guild %s: %v", userID, guildID, err)
	}
}

func (b *Bot) disconnectTTSSessionIfBotLeftAlone(session *discordgo.Session, guildID string, voiceState *discordgo.VoiceStateUpdate) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" || b == nil {
		return
	}

	manager := b.getTTSSessionManager()
	if manager == nil {
		return
	}

	state, targetVoiceChannelID, _, _, ok := manager.sessionSnapshot(guildID)
	if !ok || targetVoiceChannelID == "" {
		return
	}

	previousChannelID, currentChannelID := voiceStateTransitionChannelIDs(voiceState)
	isConnectedOrPlaying := state == ttsSessionStateConnected || state == ttsSessionStatePlaying
	selfUserID := b.currentBotUserID(session)
	updatedUserID := voiceStateTransitionUserID(voiceState)
	if selfUserID != "" && updatedUserID == selfUserID && currentChannelID != targetVoiceChannelID && (previousChannelID == targetVoiceChannelID || isConnectedOrPlaying) {
		if manager.suppressesSelfVoiceLeave(guildID) {
			return
		}
		logTTSEvent(ttsLogLevelInfo, ttsLogEventSession, ttsLogOutcomeSuccess, ttsLogReasonBotAloneDisconnect, map[string]string{
			"guild_id":                guildID,
			"target_voice_channel_id": targetVoiceChannelID,
		})
		manager.CancelGuild(guildID)
		return
	}
	if previousChannelID != targetVoiceChannelID && currentChannelID != targetVoiceChannelID {
		return
	}
	if !isConnectedOrPlaying {
		return
	}
	if !b.ttsVoiceChannelHasOnlyBot(session, guildID, targetVoiceChannelID) {
		return
	}

	logTTSEvent(ttsLogLevelInfo, ttsLogEventSession, ttsLogOutcomeSuccess, ttsLogReasonBotAloneDisconnect, map[string]string{
		"guild_id":                guildID,
		"target_voice_channel_id": targetVoiceChannelID,
	})
	manager.CancelGuild(guildID)
}

func liveTTSAccessVoiceStateTransition(voiceState *discordgo.VoiceStateUpdate) (string, bool) {
	if voiceState == nil {
		return "", false
	}

	guildID := ""
	currentChannelID := ""
	if voiceState.VoiceState != nil {
		guildID = strings.TrimSpace(voiceState.GuildID)
		currentChannelID = strings.TrimSpace(voiceState.ChannelID)
	}

	previousChannelID := ""
	if voiceState.BeforeUpdate != nil {
		if guildID == "" {
			guildID = strings.TrimSpace(voiceState.BeforeUpdate.GuildID)
		}
		previousChannelID = strings.TrimSpace(voiceState.BeforeUpdate.ChannelID)
	}

	if guildID == "" {
		return "", false
	}

	if voiceState.BeforeUpdate != nil && previousChannelID == currentChannelID {
		return guildID, false
	}

	return guildID, true
}

func voiceStateTransitionChannelIDs(voiceState *discordgo.VoiceStateUpdate) (string, string) {
	if voiceState == nil {
		return "", ""
	}

	currentChannelID := ""
	if voiceState.VoiceState != nil {
		currentChannelID = strings.TrimSpace(voiceState.ChannelID)
	}

	previousChannelID := ""
	if voiceState.BeforeUpdate != nil {
		previousChannelID = strings.TrimSpace(voiceState.BeforeUpdate.ChannelID)
	}

	return previousChannelID, currentChannelID
}

func voiceStateTransitionUserID(voiceState *discordgo.VoiceStateUpdate) string {
	if voiceState == nil {
		return ""
	}
	if voiceState.VoiceState != nil {
		return strings.TrimSpace(voiceState.UserID)
	}
	if voiceState.BeforeUpdate != nil {
		return strings.TrimSpace(voiceState.BeforeUpdate.UserID)
	}
	return ""
}

func (b *Bot) ttsVoiceChannelHasOnlyBot(session *discordgo.Session, guildID, channelID string) bool {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	if guildID == "" || channelID == "" {
		return false
	}

	selfUserID := b.currentBotUserID(session)
	if selfUserID == "" {
		return false
	}

	resolved := b.resolveDiscordSession(session)
	if resolved == nil || resolved.State == nil {
		return false
	}

	guild, err := resolved.State.Guild(guildID)
	if err != nil || guild == nil {
		return false
	}

	botPresent := false
	for _, voiceState := range guild.VoiceStates {
		if voiceState == nil || strings.TrimSpace(voiceState.ChannelID) != channelID {
			continue
		}
		if strings.TrimSpace(voiceState.UserID) == selfUserID {
			botPresent = true
			break
		}
	}
	if !botPresent {
		return false
	}

	for _, voiceState := range guild.VoiceStates {
		if voiceState == nil || strings.TrimSpace(voiceState.ChannelID) != channelID {
			continue
		}

		userID := strings.TrimSpace(voiceState.UserID)
		if userID == "" {
			continue
		}
		if userID == selfUserID {
			continue
		}

		member, unresolved, err := b.cachedGuildMemberForTTSAccess(guildID, voiceState, false)
		if err != nil || unresolved || member == nil || member.User == nil {
			return false
		}
		if !member.User.Bot {
			return false
		}
	}

	return true
}

func (b *Bot) onGuildCreate(_ *discordgo.Session, guild *discordgo.GuildCreate) {
	if guild == nil || guild.Guild == nil {
		return
	}
	if b.ttsAccessAutomaticReconcileDisabled() {
		return
	}
	guildID := strings.TrimSpace(guild.ID)
	if !b.shouldScheduleGuildCreateTTSAccessReconcile(guildID) {
		return
	}

	b.scheduleGuildTTSAccessSnapshotReconcile(guildID, guild.Guild)
}

func (b *Bot) shouldScheduleLiveGuildTTSAccessReconcile(guildID string) (bool, bool, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false, false, nil
	}

	b.ttsAccessInterestedGuildsMux.RLock()
	interestedState := b.ttsAccessInterestedGuilds[guildID]
	interestedReady := b.ttsAccessInterestedGuildsReady
	b.ttsAccessInterestedGuildsMux.RUnlock()
	if interestedReady && !interestedState.configInterestStale && !interestedState.hasConfig && !interestedState.hasTrackedGrant {
		return false, false, nil
	}

	config, err := b.getTTSChannelConfig(guildID)
	if err != nil {
		return false, false, err
	}

	active, _, _ := activeTTSAccessConfigIDs(config)
	if active {
		return true, true, nil
	}

	grants, err := b.listTTSRoleGrants(guildID)
	if err != nil {
		return false, false, err
	}
	for _, grant := range grants {
		if grant != nil {
			return true, false, nil
		}
	}
	recoveries, err := b.listTTSRoleGrantRecoveries(guildID)
	if err != nil {
		return false, false, err
	}
	for _, recovery := range recoveries {
		if recovery != nil {
			return true, false, nil
		}
	}
	receipts, err := b.listTTSRoleGrantReceipts(guildID)
	if err != nil {
		return false, false, err
	}
	for _, receipt := range receipts {
		if receipt != nil {
			return true, false, nil
		}
	}
	journalReceipts, err := b.listTTSRoleGrantJournalReceipts(guildID)
	if err != nil {
		journalReceipts = nil
	}
	for _, receipt := range journalReceipts {
		if receipt != nil {
			return true, false, nil
		}
	}

	return false, false, nil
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
		if interval > models.TimerCleanupMaximumIntervalSeconds {
			return "", fmt.Errorf("timer cleanup interval must be at most %d seconds: %d", models.TimerCleanupMaximumIntervalSeconds, interval)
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
	if b.db == nil {
		return nil, nil
	}

	return b.db.GetChannelConfig(guildID, channelID)
}

func (b *Bot) getTTSChannelConfig(guildID string) (*models.TTSChannel, error) {
	if b.getTTSChannelConfigFn != nil {
		return b.getTTSChannelConfigFn(guildID)
	}
	if cached, hit, found := b.ttsChannelConfigCache.get(guildID); hit {
		if !found {
			return nil, nil
		}
		return cached, nil
	}
	config, err := b.loadTTSChannelConfigUncached(guildID)
	if err != nil {
		return nil, err
	}
	b.ttsChannelConfigCache.set(guildID, config)
	return cloneTTSChannel(config), nil
}

func (b *Bot) loadTTSChannelConfigUncached(guildID string) (*models.TTSChannel, error) {
	if b.loadTTSChannelConfigUncachedFn != nil {
		return b.loadTTSChannelConfigUncachedFn(guildID)
	}
	if b.db == nil {
		return nil, nil
	}
	return b.db.GetTTSChannelConfig(guildID)
}

func (b *Bot) getTTSUserVoice(guildID, userID string) (*models.TTSUserVoice, error) {
	if b.getTTSUserVoiceFn != nil {
		return b.getTTSUserVoiceFn(guildID, userID)
	}
	if cached, hit, found := b.ttsUserVoiceCache.get(guildID, userID); hit {
		if !found {
			return nil, nil
		}
		return cached, nil
	}
	voice, err := b.loadTTSUserVoiceUncached(guildID, userID)
	if err != nil {
		return nil, err
	}
	b.ttsUserVoiceCache.set(guildID, userID, voice)
	return cloneTTSUserVoice(voice), nil
}

func (b *Bot) loadTTSUserVoiceUncached(guildID, userID string) (*models.TTSUserVoice, error) {
	if b.loadTTSUserVoiceUncachedFn != nil {
		return b.loadTTSUserVoiceUncachedFn(guildID, userID)
	}
	if b.db == nil {
		return nil, nil
	}
	return b.db.GetTTSUserVoice(guildID, userID)
}

func (b *Bot) getFreshTTSChannelConfig(guildID string) (*models.TTSChannel, error) {
	if b.getTTSChannelConfigFn != nil {
		return b.getTTSChannelConfigFn(guildID)
	}
	config, err := b.loadTTSChannelConfigUncached(guildID)
	if err != nil {
		return nil, err
	}
	b.ttsChannelConfigCache.set(guildID, config)
	return cloneTTSChannel(config), nil
}

func (b *Bot) getTTSChannelConfigForRevalidation(guildID string, expectedGeneration int64) (*models.TTSChannel, string, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return nil, "", nil
	}
	if b.getTTSChannelConfigFn != nil {
		config, err := b.getTTSChannelConfigFn(guildID)
		if err != nil {
			return nil, "", err
		}
		return config, "db_fallback", nil
	}
	if cached, hit, found := b.ttsChannelConfigCache.get(guildID); hit {
		if found && cached != nil && cached.ConfigGeneration == expectedGeneration {
			return cached, "cache_hit", nil
		}
		config, err := b.getFreshTTSChannelConfig(guildID)
		if err != nil {
			return nil, "cache_refresh", err
		}
		return config, "cache_refresh", nil
	}
	config, err := b.getFreshTTSChannelConfig(guildID)
	if err != nil {
		return nil, "db_fallback", err
	}
	return config, "db_fallback", nil
}

func (b *Bot) invalidateTTSChannelConfigCache(guildID string) {
	if b == nil {
		return
	}
	b.ttsChannelConfigCache.invalidate(guildID)
}

func (b *Bot) invalidateTTSUserVoiceCache(guildID, userID string) {
	if b == nil {
		return
	}
	b.ttsUserVoiceCache.invalidate(guildID, userID)
}

func (b *Bot) listAllTTSChannelConfigs() ([]*models.TTSChannel, error) {
	if b.listAllTTSChannelConfigsFn != nil {
		return b.listAllTTSChannelConfigsFn()
	}
	if b.db == nil {
		return nil, nil
	}

	return b.db.ListAllTTSChannelConfigs()
}

func (b *Bot) listAllTTSRoleGrantGuildIDs() ([]string, error) {
	if b.listAllTTSRoleGrantGuildIDsFn != nil {
		return b.listAllTTSRoleGrantGuildIDsFn()
	}
	if b.db == nil {
		return nil, nil
	}

	return b.db.ListAllTTSRoleGrantGuildIDs()
}

func (b *Bot) listAllTTSRoleGrantRecoveryGuildIDs() ([]string, error) {
	if b.listAllTTSRoleGrantRecoveryGuildIDsFn != nil {
		return b.listAllTTSRoleGrantRecoveryGuildIDsFn()
	}
	if b.db == nil {
		return nil, nil
	}
	return b.db.ListAllTTSRoleGrantRecoveryGuildIDs()
}

func (b *Bot) listAllTTSRoleGrantReceiptGuildIDs() ([]string, error) {
	if b.listAllTTSRoleGrantReceiptGuildIDsFn != nil {
		return b.listAllTTSRoleGrantReceiptGuildIDsFn()
	}
	if b.db == nil {
		return nil, nil
	}
	return b.db.ListAllTTSRoleGrantReceiptGuildIDs()
}

func (b *Bot) listAllTTSRoleGrantJournalGuildIDs() ([]string, error) {
	if b.listAllTTSRoleGrantJournalGuildIDsFn != nil {
		return b.listAllTTSRoleGrantJournalGuildIDsFn()
	}
	b.ttsRoleGrantJournalMux.Lock()
	defer b.ttsRoleGrantJournalMux.Unlock()
	receipts, err := readTTSRoleGrantJournal(ttsRoleGrantJournalPath())
	if err != nil {
		return nil, err
	}
	set := make(map[string]struct{})
	guildIDs := make([]string, 0)
	for _, receipt := range receipts {
		if receipt == nil {
			continue
		}
		guildID := strings.TrimSpace(receipt.GuildID)
		if guildID == "" {
			continue
		}
		if _, exists := set[guildID]; exists {
			continue
		}
		set[guildID] = struct{}{}
		guildIDs = append(guildIDs, guildID)
	}
	return guildIDs, nil
}

func buildTTSAccessInterestedGuilds(configs []*models.TTSChannel, grantGuildIDs []string, recoveryGuildIDs []string, receiptGuildIDs []string, journalGuildIDs []string) map[string]ttsAccessInterestedGuildState {
	interestedGuilds := make(map[string]ttsAccessInterestedGuildState)
	for _, config := range configs {
		if config == nil {
			continue
		}

		guildID := strings.TrimSpace(config.GuildID)
		if guildID == "" {
			continue
		}

		state := interestedGuilds[guildID]
		state.hasConfig, _, _ = activeTTSAccessConfigIDs(config)
		interestedGuilds[guildID] = state
	}
	for _, guildID := range grantGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}

		state := interestedGuilds[guildID]
		state.hasTrackedGrant = true
		interestedGuilds[guildID] = state
	}
	for _, guildID := range recoveryGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}
		state := interestedGuilds[guildID]
		state.hasTrackedGrant = true
		interestedGuilds[guildID] = state
	}
	for _, guildID := range receiptGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}
		state := interestedGuilds[guildID]
		state.hasTrackedGrant = true
		interestedGuilds[guildID] = state
	}
	for _, guildID := range journalGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}
		state := interestedGuilds[guildID]
		state.hasTrackedGrant = true
		interestedGuilds[guildID] = state
	}

	return interestedGuilds
}

func (b *Bot) beginTTSAccessInterestedGuildsReload() {
	b.ttsAccessInterestedGuildsMux.Lock()
	b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	b.ttsAccessInterestedGuildsReady = false
	b.ttsAccessInterestedGuildsMux.Unlock()
}

func (b *Bot) replaceTTSAccessInterestedGuilds(interestedGuilds map[string]ttsAccessInterestedGuildState) {
	if interestedGuilds == nil {
		interestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	}

	b.ttsAccessInterestedGuildsMux.Lock()
	for guildID, currentState := range b.ttsAccessInterestedGuilds {
		state := interestedGuilds[guildID]
		if currentState.configInterestTouched {
			state.hasConfig = currentState.hasConfig
			state.configInterestStale = currentState.configInterestStale
		}
		if currentState.grantInterestTouched {
			state.hasTrackedGrant = currentState.hasTrackedGrant
		} else {
			state.hasTrackedGrant = state.hasTrackedGrant || currentState.hasTrackedGrant
		}
		interestedGuilds[guildID] = state
	}
	b.ttsAccessInterestedGuilds = interestedGuilds
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuildsMux.Unlock()
}

func (b *Bot) setTTSAccessGuildConfigInterest(guildID string, hasConfig bool) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	b.ttsAccessInterestedGuildsMux.Lock()
	if b.ttsAccessInterestedGuilds == nil {
		b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	}
	state := b.ttsAccessInterestedGuilds[guildID]
	state.hasConfig = hasConfig
	state.configInterestStale = false
	state.configInterestTouched = true
	ready := b.ttsAccessInterestedGuildsReady
	if !state.hasConfig && !state.hasTrackedGrant && !state.configInterestStale {
		if !ready {
			b.ttsAccessInterestedGuilds[guildID] = state
		} else {
			delete(b.ttsAccessInterestedGuilds, guildID)
		}
	} else {
		b.ttsAccessInterestedGuilds[guildID] = state
	}
	b.ttsAccessInterestedGuildsMux.Unlock()
}

func (b *Bot) markTTSAccessGuildHasTrackedGrant(guildID string) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	b.ttsAccessInterestedGuildsMux.Lock()
	if b.ttsAccessInterestedGuilds == nil {
		b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	}
	state := b.ttsAccessInterestedGuilds[guildID]
	state.hasTrackedGrant = true
	state.grantInterestTouched = true
	b.ttsAccessInterestedGuilds[guildID] = state
	b.ttsAccessInterestedGuildsMux.Unlock()
}

func (b *Bot) markTTSAccessGuildConfigInterestStale(guildID string) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	b.ttsAccessInterestedGuildsMux.Lock()
	if b.ttsAccessInterestedGuilds == nil {
		b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	}
	state := b.ttsAccessInterestedGuilds[guildID]
	state.configInterestStale = true
	state.configInterestTouched = true
	b.ttsAccessInterestedGuilds[guildID] = state
	b.ttsAccessInterestedGuildsMux.Unlock()
}

func (b *Bot) setTTSAccessGuildTrackedGrantInterest(guildID string, hasTrackedGrant bool) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	b.ttsAccessInterestedGuildsMux.Lock()
	if b.ttsAccessInterestedGuilds == nil {
		b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	}
	state := b.ttsAccessInterestedGuilds[guildID]
	state.hasTrackedGrant = hasTrackedGrant
	state.grantInterestTouched = true
	ready := b.ttsAccessInterestedGuildsReady
	if !state.hasConfig && !state.hasTrackedGrant && !state.configInterestStale {
		if !ready {
			b.ttsAccessInterestedGuilds[guildID] = state
		} else {
			delete(b.ttsAccessInterestedGuilds, guildID)
		}
	} else {
		b.ttsAccessInterestedGuilds[guildID] = state
	}
	b.ttsAccessInterestedGuildsMux.Unlock()
}

func (b *Bot) refreshTTSAccessGuildTrackedGrantInterest(guildID string) error {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return nil
	}

	grants, err := b.listTTSRoleGrants(guildID)
	if err != nil {
		return err
	}

	hasTrackedGrant := false
	for _, grant := range grants {
		if grant == nil {
			continue
		}
		hasTrackedGrant = true
		break
	}
	if !hasTrackedGrant {
		recoveries, err := b.listTTSRoleGrantRecoveries(guildID)
		if err != nil {
			return err
		}
		for _, recovery := range recoveries {
			if recovery != nil {
				hasTrackedGrant = true
				break
			}
		}
	}
	if !hasTrackedGrant {
		receipts, err := b.listTTSRoleGrantReceipts(guildID)
		if err != nil {
			return err
		}
		for _, receipt := range receipts {
			if receipt != nil {
				hasTrackedGrant = true
				break
			}
		}
	}
	if !hasTrackedGrant {
		journalReceipts, err := b.listTTSRoleGrantJournalReceipts(guildID)
		if err != nil {
			return err
		}
		for _, receipt := range journalReceipts {
			if receipt != nil {
				hasTrackedGrant = true
				break
			}
		}
	}

	b.setTTSAccessGuildTrackedGrantInterest(guildID, hasTrackedGrant)
	return nil
}

func (b *Bot) refreshTTSAccessGuildConfigInterest(guildID string) error {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return nil
	}

	config, err := b.getTTSChannelConfig(guildID)
	if err != nil {
		return err
	}
	hasConfig, _, _ := activeTTSAccessConfigIDs(config)
	b.setTTSAccessGuildConfigInterest(guildID, hasConfig)
	return nil
}

func (b *Bot) shouldScheduleGuildCreateTTSAccessReconcile(guildID string) bool {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false
	}

	b.ttsAccessInterestedGuildsMux.RLock()
	defer b.ttsAccessInterestedGuildsMux.RUnlock()

	if !b.ttsAccessInterestedGuildsReady {
		return true
	}

	state := b.ttsAccessInterestedGuilds[guildID]
	return state.configInterestStale || state.hasConfig || state.hasTrackedGrant
}

func (b *Bot) replaceTTSChannelConfig(config *models.TTSChannelConfig) error {
	guildID := ""
	if config != nil {
		guildID = config.GuildID
	}
	previousSelectedBotUserID, previousLookupErr := b.currentSelectedTTSBotUserID(guildID)
	if b.replaceTTSChannelConfigFn != nil {
		if err := b.replaceTTSChannelConfigFn(config); err != nil {
			return err
		}
		if config != nil {
			b.invalidateTTSChannelConfigCache(config.GuildID)
			hasConfig, _, _ := activeTTSAccessConfigIDs(&models.TTSChannel{GuildID: config.GuildID, ChannelID: config.ChannelID, ExternalBotUserID: config.ExternalBotUserID, ChatRoleID: config.ChatRoleID, Enabled: config.Enabled})
			b.setTTSAccessGuildConfigInterest(config.GuildID, hasConfig)
			b.cancelSelfModeTTSIfDeselected(config.GuildID, previousSelectedBotUserID, normalizeOptionalString(config.ExternalBotUserID), previousLookupErr != nil)
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	if _, err := b.db.ReplaceTTSChannelConfig(config); err != nil {
		return err
	}
	if config != nil {
		b.invalidateTTSChannelConfigCache(config.GuildID)
	}
	if config != nil {
		hasConfig, _, _ := activeTTSAccessConfigIDs(&models.TTSChannel{GuildID: config.GuildID, ChannelID: config.ChannelID, ExternalBotUserID: config.ExternalBotUserID, ChatRoleID: config.ChatRoleID, Enabled: config.Enabled})
		b.setTTSAccessGuildConfigInterest(config.GuildID, hasConfig)
		b.cancelSelfModeTTSIfDeselected(config.GuildID, previousSelectedBotUserID, normalizeOptionalString(config.ExternalBotUserID), previousLookupErr != nil)
	}
	return nil
}

func (b *Bot) upsertTTSChannelID(guildID, channelID string) error {
	if b.upsertTTSChannelIDFn != nil {
		if err := b.upsertTTSChannelIDFn(guildID, channelID); err != nil {
			return err
		}
		b.invalidateTTSChannelConfigCache(guildID)
		b.markTTSAccessGuildConfigInterestStale(guildID)
		if err := b.refreshTTSAccessGuildConfigInterest(guildID); err != nil {
			logger.Warn("Failed to refresh TTS config interest for guild %s after channel write: %v", guildID, err)
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	if _, err := b.db.UpsertTTSChannelID(guildID, channelID); err != nil {
		return err
	}
	b.invalidateTTSChannelConfigCache(guildID)
	b.markTTSAccessGuildConfigInterestStale(guildID)
	if err := b.refreshTTSAccessGuildConfigInterest(guildID); err != nil {
		logger.Warn("Failed to refresh TTS config interest for guild %s after channel write: %v", guildID, err)
	}
	return nil
}

func (b *Bot) upsertTTSExternalBotUserID(guildID, userID string) error {
	previousSelectedBotUserID, previousLookupErr := b.currentSelectedTTSBotUserID(guildID)
	if b.upsertTTSExternalBotUserIDFn != nil {
		if err := b.upsertTTSExternalBotUserIDFn(guildID, userID); err != nil {
			return err
		}
		b.invalidateTTSChannelConfigCache(guildID)
		b.markTTSAccessGuildConfigInterestStale(guildID)
		if err := b.refreshTTSAccessGuildConfigInterest(guildID); err != nil {
			logger.Warn("Failed to refresh TTS config interest for guild %s after external bot write: %v", guildID, err)
		}
		b.cancelSelfModeTTSIfDeselected(guildID, previousSelectedBotUserID, strings.TrimSpace(userID), previousLookupErr != nil)
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	if _, err := b.db.UpsertTTSExternalBotUserID(guildID, userID); err != nil {
		return err
	}
	b.invalidateTTSChannelConfigCache(guildID)
	b.markTTSAccessGuildConfigInterestStale(guildID)
	if err := b.refreshTTSAccessGuildConfigInterest(guildID); err != nil {
		logger.Warn("Failed to refresh TTS config interest for guild %s after external bot write: %v", guildID, err)
	}
	b.cancelSelfModeTTSIfDeselected(guildID, previousSelectedBotUserID, strings.TrimSpace(userID), previousLookupErr != nil)
	return nil
}

func (b *Bot) upsertTTSChatRoleID(guildID, roleID string) error {
	if b.upsertTTSChatRoleIDFn != nil {
		if err := b.upsertTTSChatRoleIDFn(guildID, roleID); err != nil {
			return err
		}
		b.invalidateTTSChannelConfigCache(guildID)
		b.markTTSAccessGuildConfigInterestStale(guildID)
		if err := b.refreshTTSAccessGuildConfigInterest(guildID); err != nil {
			logger.Warn("Failed to refresh TTS config interest for guild %s after chat-role write: %v", guildID, err)
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	if _, err := b.db.UpsertTTSChatRoleID(guildID, roleID); err != nil {
		return err
	}
	b.invalidateTTSChannelConfigCache(guildID)
	b.markTTSAccessGuildConfigInterestStale(guildID)
	if err := b.refreshTTSAccessGuildConfigInterest(guildID); err != nil {
		logger.Warn("Failed to refresh TTS config interest for guild %s after chat-role write: %v", guildID, err)
	}
	return nil
}

func (b *Bot) upsertTTSUserVoice(guildID, userID, voiceKey string) error {
	if b.upsertTTSUserVoiceFn != nil {
		if err := b.upsertTTSUserVoiceFn(guildID, userID, voiceKey); err != nil {
			return err
		}
		b.invalidateTTSUserVoiceCache(guildID, userID)
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	if err := b.db.UpsertTTSUserVoice(guildID, userID, voiceKey); err != nil {
		return err
	}
	b.invalidateTTSUserVoiceCache(guildID, userID)
	return nil
}

func (b *Bot) deleteTTSUserVoice(guildID, userID string) error {
	if b.deleteTTSUserVoiceFn != nil {
		if err := b.deleteTTSUserVoiceFn(guildID, userID); err != nil {
			return err
		}
		b.invalidateTTSUserVoiceCache(guildID, userID)
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}
	if err := b.db.DeleteTTSUserVoice(guildID, userID); err != nil {
		return err
	}
	b.invalidateTTSUserVoiceCache(guildID, userID)
	return nil
}

func (b *Bot) enqueueTTSIngressJob(job *ttsIngressJob) error {
	if b.enqueueTTSIngressJobFn != nil {
		return b.enqueueTTSIngressJobFn(job)
	}

	return b.getTTSSessionManager().Enqueue(job)
}

func (b *Bot) currentTTSTargetVoiceChannelID(guildID string) string {
	if b.currentTTSTargetVoiceChannelIDFn == nil {
		return b.getTTSSessionManager().CurrentTargetVoiceChannelID(guildID)
	}

	return strings.TrimSpace(b.currentTTSTargetVoiceChannelIDFn(guildID))
}

func (b *Bot) getTTSSessionManager() *ttsSessionManager {
	if b == nil {
		return nil
	}

	b.ttsSessionManagerMux.Lock()
	defer b.ttsSessionManagerMux.Unlock()

	if b.ttsSessionManager == nil {
		b.ttsSessionManager = newTTSSessionManager(b)
	}

	return b.ttsSessionManager
}

func (b *Bot) getTTSDisgoVoiceManager() disgovoice.Manager {
	if b == nil {
		return nil
	}

	b.ttsDisgoVoiceManagerMux.Lock()
	defer b.ttsDisgoVoiceManagerMux.Unlock()

	if b.ttsDisgoVoiceManager != nil {
		return b.ttsDisgoVoiceManager
	}
	resolved := b.resolveDiscordSession(nil)
	if resolved == nil {
		return nil
	}
	selfUserID := b.currentBotUserID(resolved)
	if selfUserID == "" {
		return nil
	}
	manager, err := disgovoice.NewManager(resolved, selfUserID)
	if err != nil {
		logger.Warn("Failed to initialize disgo TTS voice manager: %v", err)
		return nil
	}
	b.ttsDisgoVoiceManager = manager
	return b.ttsDisgoVoiceManager
}

func (b *Bot) shutdownTTSSessionManager() {
	if b == nil {
		return
	}

	b.ttsSessionManagerMux.Lock()
	manager := b.ttsSessionManager
	b.ttsSessionManager = nil
	b.ttsSessionManagerMux.Unlock()

	if manager != nil {
		manager.Shutdown()
	}
}

func (b *Bot) shutdownTTSDisgoVoiceManager() {
	if b == nil {
		return
	}

	b.ttsDisgoVoiceManagerMux.Lock()
	manager := b.ttsDisgoVoiceManager
	b.ttsDisgoVoiceManager = nil
	b.ttsDisgoVoiceManagerMux.Unlock()

	if manager != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		manager.Close(ctx)
	}
}

func (b *Bot) currentSelectedTTSBotUserID(guildID string) (string, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return "", nil
	}

	config, err := b.getTTSChannelConfig(guildID)
	if err != nil || config == nil {
		return "", err
	}

	return normalizeOptionalString(config.ExternalBotUserID), nil
}

func (b *Bot) cancelSelfModeTTSIfDeselected(guildID, previousSelectedBotUserID, nextSelectedBotUserID string, previousLookupFailed bool) {
	selfUserID := b.currentBotUserID(nil)
	if selfUserID == "" {
		return
	}
	if nextSelectedBotUserID == selfUserID {
		return
	}
	if previousSelectedBotUserID != selfUserID && !previousLookupFailed {
		return
	}

	b.getTTSSessionManager().CancelGuild(guildID)
	logger.Info("Cancelled in-memory TTS session for guild %s after deselecting PoolBot self mode", guildID)
}

func (b *Bot) listTTSRoleGrants(guildID string) ([]*models.TTSRoleGrant, error) {
	if b.listTTSRoleGrantsFn != nil {
		return b.listTTSRoleGrantsFn(guildID)
	}
	if b.db == nil {
		return nil, nil
	}

	return b.db.ListTTSRoleGrants(guildID)
}

func (b *Bot) listTTSRoleGrantRecoveries(guildID string) ([]*models.TTSRoleGrantRecovery, error) {
	if b.listTTSRoleGrantRecoveriesFn != nil {
		return b.listTTSRoleGrantRecoveriesFn(guildID)
	}
	if b.db == nil {
		return nil, nil
	}
	return b.db.ListTTSRoleGrantRecoveries(guildID)
}

func (b *Bot) listTTSRoleGrantReceipts(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
	if b.listTTSRoleGrantReceiptsFn != nil {
		return b.listTTSRoleGrantReceiptsFn(guildID)
	}
	if b.db == nil {
		return nil, nil
	}
	return b.db.ListTTSRoleGrantReceipts(guildID)
}

func (b *Bot) listTTSRoleGrantJournalReceipts(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
	if b.listTTSRoleGrantJournalReceiptsFn != nil {
		return b.listTTSRoleGrantJournalReceiptsFn(guildID)
	}
	b.ttsRoleGrantJournalMux.Lock()
	defer b.ttsRoleGrantJournalMux.Unlock()
	receipts, err := readTTSRoleGrantJournal(ttsRoleGrantJournalPath())
	if err != nil {
		return nil, err
	}
	filtered := make([]*models.TTSRoleGrantReceipt, 0)
	for _, receipt := range receipts {
		if receipt != nil && strings.TrimSpace(receipt.GuildID) == strings.TrimSpace(guildID) {
			filtered = append(filtered, receipt)
		}
	}
	return filtered, nil
}

func (b *Bot) upsertTTSRoleGrant(grant *models.TTSRoleGrant) error {
	if b.upsertTTSRoleGrantFn != nil {
		if err := b.upsertTTSRoleGrantFn(grant); err != nil {
			return err
		}
		if grant != nil {
			b.markTTSAccessGuildHasTrackedGrant(grant.GuildID)
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	if err := b.db.UpsertTTSRoleGrant(grant); err != nil {
		return err
	}
	if grant != nil {
		if err := b.deleteTTSRoleGrantRecoveryWithRefresh(grant.GuildID, grant.UserID, grant.RoleID, false); err != nil {
			logger.Warn("Failed to clear TTS role grant recovery for guild %s user %s role %s after durable grant upsert: %v", grant.GuildID, grant.UserID, grant.RoleID, err)
		}
		if err := b.deleteTTSRoleGrantReceiptWithRefresh(grant.GuildID, grant.UserID, grant.RoleID, false); err != nil {
			logger.Warn("Failed to clear TTS role grant receipt for guild %s user %s role %s after durable grant upsert: %v", grant.GuildID, grant.UserID, grant.RoleID, err)
		}
		if err := b.deleteTTSRoleGrantJournalReceiptWithRefresh(grant.GuildID, grant.UserID, grant.RoleID, false); err != nil {
			logger.Warn("Failed to clear TTS role grant journal receipt for guild %s user %s role %s after durable grant upsert: %v", grant.GuildID, grant.UserID, grant.RoleID, err)
		}
	}
	if grant != nil {
		b.markTTSAccessGuildHasTrackedGrant(grant.GuildID)
	}
	return nil
}

func (b *Bot) upsertTTSRoleGrantRecovery(recovery *models.TTSRoleGrantRecovery) error {
	if b.upsertTTSRoleGrantRecoveryFn != nil {
		if err := b.upsertTTSRoleGrantRecoveryFn(recovery); err != nil {
			return err
		}
		if recovery != nil {
			if err := b.deleteTTSRoleGrantReceipt(recovery.GuildID, recovery.UserID, recovery.RoleID); err != nil {
				logger.Warn("Failed to clear TTS role grant receipt for guild %s user %s role %s after recovery upsert: %v", recovery.GuildID, recovery.UserID, recovery.RoleID, err)
			}
			if err := b.deleteTTSRoleGrantJournalReceipt(recovery.GuildID, recovery.UserID, recovery.RoleID); err != nil {
				logger.Warn("Failed to clear TTS role grant journal receipt for guild %s user %s role %s after recovery upsert: %v", recovery.GuildID, recovery.UserID, recovery.RoleID, err)
			}
		}
		if recovery != nil {
			b.markTTSAccessGuildHasTrackedGrant(recovery.GuildID)
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}
	if err := b.db.UpsertTTSRoleGrantRecovery(recovery); err != nil {
		return err
	}
	if recovery != nil {
		if err := b.deleteTTSRoleGrantReceipt(recovery.GuildID, recovery.UserID, recovery.RoleID); err != nil {
			logger.Warn("Failed to clear TTS role grant receipt for guild %s user %s role %s after recovery upsert: %v", recovery.GuildID, recovery.UserID, recovery.RoleID, err)
		}
		if err := b.deleteTTSRoleGrantJournalReceipt(recovery.GuildID, recovery.UserID, recovery.RoleID); err != nil {
			logger.Warn("Failed to clear TTS role grant journal receipt for guild %s user %s role %s after recovery upsert: %v", recovery.GuildID, recovery.UserID, recovery.RoleID, err)
		}
	}
	if recovery != nil {
		b.markTTSAccessGuildHasTrackedGrant(recovery.GuildID)
	}
	return nil
}

func (b *Bot) upsertTTSRoleGrantReceipt(receipt *models.TTSRoleGrantReceipt) error {
	if b.upsertTTSRoleGrantReceiptFn != nil {
		if err := b.upsertTTSRoleGrantReceiptFn(receipt); err != nil {
			return err
		}
		if receipt != nil {
			if err := b.deleteTTSRoleGrantJournalReceipt(receipt.GuildID, receipt.UserID, receipt.RoleID); err != nil {
				logger.Warn("Failed to clear TTS role grant journal receipt for guild %s user %s role %s after receipt upsert: %v", receipt.GuildID, receipt.UserID, receipt.RoleID, err)
			}
		}
		if receipt != nil {
			b.markTTSAccessGuildHasTrackedGrant(receipt.GuildID)
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}
	if err := b.db.UpsertTTSRoleGrantReceipt(receipt); err != nil {
		return err
	}
	if receipt != nil {
		if err := b.deleteTTSRoleGrantJournalReceipt(receipt.GuildID, receipt.UserID, receipt.RoleID); err != nil {
			logger.Warn("Failed to clear TTS role grant journal receipt for guild %s user %s role %s after receipt upsert: %v", receipt.GuildID, receipt.UserID, receipt.RoleID, err)
		}
	}
	if receipt != nil {
		b.markTTSAccessGuildHasTrackedGrant(receipt.GuildID)
	}
	return nil
}

func (b *Bot) upsertTTSRoleGrantJournalReceipt(receipt *models.TTSRoleGrantReceipt) error {
	if b.upsertTTSRoleGrantJournalReceiptFn != nil {
		return b.upsertTTSRoleGrantJournalReceiptFn(receipt)
	}
	normalizedReceipt := normalizeTTSRoleGrantJournalReceipt(receipt)
	if normalizedReceipt == nil {
		return fmt.Errorf("tts role grant journal receipt is nil")
	}
	b.ttsRoleGrantJournalMux.Lock()
	receipts, err := readTTSRoleGrantJournal(ttsRoleGrantJournalPath())
	if err != nil {
		b.ttsRoleGrantJournalMux.Unlock()
		return err
	}
	updated := false
	receiptKey := ttsRoleGrantJournalReceiptKey(normalizedReceipt.GuildID, normalizedReceipt.UserID, normalizedReceipt.RoleID)
	for idx, existing := range receipts {
		if existing != nil && ttsRoleGrantJournalReceiptKey(existing.GuildID, existing.UserID, existing.RoleID) == receiptKey {
			receipts[idx] = normalizedReceipt
			updated = true
			break
		}
	}
	if !updated {
		receipts = append(receipts, normalizedReceipt)
	}
	if err := writeTTSRoleGrantJournal(ttsRoleGrantJournalPath(), receipts); err != nil {
		b.ttsRoleGrantJournalMux.Unlock()
		return err
	}
	b.ttsRoleGrantJournalMux.Unlock()
	b.markTTSAccessGuildHasTrackedGrant(normalizedReceipt.GuildID)
	return nil
}

func (b *Bot) deleteTTSRoleGrant(guildID, userID, roleID string) error {
	if b.deleteTTSRoleGrantFn != nil {
		if err := b.deleteTTSRoleGrantFn(guildID, userID, roleID); err != nil {
			return err
		}
		if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
			logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant delete: %v", guildID, err)
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	if err := b.db.DeleteTTSRoleGrant(guildID, userID, roleID); err != nil {
		return err
	}
	if err := b.deleteTTSRoleGrantRecoveryWithRefresh(guildID, userID, roleID, false); err != nil {
		logger.Warn("Failed to delete TTS role grant recovery for guild %s user %s role %s after durable grant delete: %v", guildID, userID, roleID, err)
	}
	if err := b.deleteTTSRoleGrantReceiptWithRefresh(guildID, userID, roleID, false); err != nil {
		logger.Warn("Failed to delete TTS role grant receipt for guild %s user %s role %s after durable grant delete: %v", guildID, userID, roleID, err)
	}
	if err := b.deleteTTSRoleGrantJournalReceiptWithRefresh(guildID, userID, roleID, false); err != nil {
		logger.Warn("Failed to delete TTS role grant journal receipt for guild %s user %s role %s after durable grant delete: %v", guildID, userID, roleID, err)
	}
	if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
		logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant delete: %v", guildID, err)
	}
	return nil
}

func (b *Bot) deleteTTSRoleGrantRowOnly(guildID, userID, roleID string) error {
	if b.deleteTTSRoleGrantFn != nil {
		return b.deleteTTSRoleGrantFn(guildID, userID, roleID)
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}
	return b.db.DeleteTTSRoleGrant(guildID, userID, roleID)
}

func (b *Bot) deleteTTSRoleGrantRecovery(guildID, userID, roleID string) error {
	return b.deleteTTSRoleGrantRecoveryWithRefresh(guildID, userID, roleID, true)
}

func (b *Bot) deleteTTSRoleGrantRecoveryWithRefresh(guildID, userID, roleID string, shouldRefresh bool) error {
	if b.deleteTTSRoleGrantRecoveryFn != nil {
		if err := b.deleteTTSRoleGrantRecoveryFn(guildID, userID, roleID); err != nil {
			return err
		}
		if shouldRefresh {
			if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
				logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant recovery delete: %v", guildID, err)
			}
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}
	if err := b.db.DeleteTTSRoleGrantRecovery(guildID, userID, roleID); err != nil {
		return err
	}
	if shouldRefresh {
		if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
			logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant recovery delete: %v", guildID, err)
		}
	}
	return nil
}

func (b *Bot) deleteTTSRoleGrantReceipt(guildID, userID, roleID string) error {
	return b.deleteTTSRoleGrantReceiptWithRefresh(guildID, userID, roleID, true)
}

func (b *Bot) deleteTTSRoleGrantReceiptWithRefresh(guildID, userID, roleID string, shouldRefresh bool) error {
	if b.deleteTTSRoleGrantReceiptFn != nil {
		if err := b.deleteTTSRoleGrantReceiptFn(guildID, userID, roleID); err != nil {
			return err
		}
		if shouldRefresh {
			if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
				logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant receipt delete: %v", guildID, err)
			}
		}
		return nil
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}
	if err := b.db.DeleteTTSRoleGrantReceipt(guildID, userID, roleID); err != nil {
		return err
	}
	if shouldRefresh {
		if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
			logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant receipt delete: %v", guildID, err)
		}
	}
	return nil
}

func (b *Bot) deleteTTSRoleGrantJournalReceipt(guildID, userID, roleID string) error {
	return b.deleteTTSRoleGrantJournalReceiptWithRefresh(guildID, userID, roleID, true)
}

func (b *Bot) deleteTTSRoleGrantJournalReceiptWithRefresh(guildID, userID, roleID string, shouldRefresh bool) error {
	if b.deleteTTSRoleGrantJournalReceiptFn != nil {
		if err := b.deleteTTSRoleGrantJournalReceiptFn(guildID, userID, roleID); err != nil {
			return err
		}
		if shouldRefresh {
			if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
				logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant journal receipt delete: %v", guildID, err)
			}
		}
		return nil
	}
	b.ttsRoleGrantJournalMux.Lock()
	receipts, err := readTTSRoleGrantJournal(ttsRoleGrantJournalPath())
	if err != nil {
		b.ttsRoleGrantJournalMux.Unlock()
		return err
	}
	filtered := make([]*models.TTSRoleGrantReceipt, 0, len(receipts))
	targetKey := ttsRoleGrantJournalReceiptKey(guildID, userID, roleID)
	for _, receipt := range receipts {
		if receipt != nil && ttsRoleGrantJournalReceiptKey(receipt.GuildID, receipt.UserID, receipt.RoleID) == targetKey {
			continue
		}
		filtered = append(filtered, receipt)
	}
	if err := writeTTSRoleGrantJournal(ttsRoleGrantJournalPath(), filtered); err != nil {
		b.ttsRoleGrantJournalMux.Unlock()
		return err
	}
	b.ttsRoleGrantJournalMux.Unlock()
	if shouldRefresh {
		if err := b.refreshTTSAccessGuildTrackedGrantInterest(guildID); err != nil {
			logger.Warn("Failed to refresh TTS grant interest for guild %s after tracked-grant journal receipt delete: %v", guildID, err)
		}
	}
	return nil
}

func (b *Bot) loadPersistentTTSAccessData() error {
	if b.loadPersistentTTSAccessDataFn != nil {
		return b.loadPersistentTTSAccessDataFn()
	}
	b.beginTTSAccessInterestedGuildsReload()

	configs, err := b.listAllTTSChannelConfigs()
	if err != nil {
		return fmt.Errorf("failed to list TTS access configs: %w", err)
	}
	grantGuildIDs, err := b.listAllTTSRoleGrantGuildIDs()
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant guild IDs: %w", err)
	}
	recoveryGuildIDs, err := b.listAllTTSRoleGrantRecoveryGuildIDs()
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant recovery guild IDs: %w", err)
	}
	receiptGuildIDs, err := b.listAllTTSRoleGrantReceiptGuildIDs()
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant receipt guild IDs: %w", err)
	}
	journalGuildIDs, err := b.listAllTTSRoleGrantJournalGuildIDs()
	if err != nil {
		logger.Warn("Failed to list TTS role grant journal guild IDs during persistent load; continuing without journal fallback markers: %v", err)
		journalGuildIDs = nil
	}
	b.replaceTTSAccessInterestedGuilds(buildTTSAccessInterestedGuilds(configs, grantGuildIDs, recoveryGuildIDs, receiptGuildIDs, journalGuildIDs))

	scheduledGuilds := make(map[string]struct{})
	for _, config := range configs {
		if config == nil {
			continue
		}

		guildID := strings.TrimSpace(config.GuildID)
		if guildID == "" {
			continue
		}

		scheduledGuilds[guildID] = struct{}{}
		b.scheduleGuildTTSAccessSnapshotReconcile(guildID, nil)
	}
	for _, guildID := range grantGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}
		if _, ok := scheduledGuilds[guildID]; ok {
			continue
		}
		b.scheduleGuildTTSAccessSnapshotReconcile(guildID, nil)
		scheduledGuilds[guildID] = struct{}{}
	}
	for _, guildID := range recoveryGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}
		if _, ok := scheduledGuilds[guildID]; ok {
			continue
		}
		b.scheduleGuildTTSAccessSnapshotReconcile(guildID, nil)
		scheduledGuilds[guildID] = struct{}{}
	}
	for _, guildID := range receiptGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}
		if _, ok := scheduledGuilds[guildID]; ok {
			continue
		}
		b.scheduleGuildTTSAccessSnapshotReconcile(guildID, nil)
		scheduledGuilds[guildID] = struct{}{}
	}
	for _, guildID := range journalGuildIDs {
		guildID = strings.TrimSpace(guildID)
		if guildID == "" {
			continue
		}
		if _, ok := scheduledGuilds[guildID]; ok {
			continue
		}
		b.scheduleGuildTTSAccessSnapshotReconcile(guildID, nil)
		scheduledGuilds[guildID] = struct{}{}
	}

	return nil
}

func (b *Bot) reconcileGuildTTSAccess(guildID string) error {
	return b.reconcileGuildTTSAccessWithCleanupMode(guildID, true)
}

func (b *Bot) reconcileGuildTTSAccessWithCleanupMode(guildID string, allowTrackedGrantCleanup bool) error {
	return b.reconcileGuildTTSAccessWithContext(b.backgroundContext(), guildID, allowTrackedGrantCleanup)
}

func (b *Bot) reconcileGuildTTSAccessWithContext(ctx context.Context, guildID string, allowTrackedGrantCleanup bool) error {
	return b.reconcileGuildTTSAccessWithContextAndSkipSet(ctx, guildID, allowTrackedGrantCleanup, nil)
}

func (b *Bot) reconcileGuildTTSAccessWithContextAndSkipSet(ctx context.Context, guildID string, allowTrackedGrantCleanup bool, skippedTrackedGrantIDs map[string]struct{}) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.reconcileGuildTTSAccessFn != nil {
		return b.reconcileGuildTTSAccessFn(guildID, allowTrackedGrantCleanup)
	}

	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	config, err := b.getTTSChannelConfig(guildID)
	if err != nil {
		return &retryableTTSAccessConfigLookupError{guildID: guildID, err: err}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	trackedGrants, err := b.listTTSRoleGrants(guildID)
	if err != nil {
		return fmt.Errorf("failed to list tracked TTS role grants for guild %s: %w", guildID, err)
	}
	recoveryGrants, err := b.listTTSRoleGrantRecoveries(guildID)
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant recoveries for guild %s: %w", guildID, err)
	}
	receiptGrants, err := b.listTTSRoleGrantReceipts(guildID)
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant receipts for guild %s: %w", guildID, err)
	}
	journalReceipts, err := b.listTTSRoleGrantJournalReceipts(guildID)
	if err != nil {
		logger.Warn("Failed to list TTS role grant journal receipts for guild %s during reconcile; continuing without journal fallback markers: %v", guildID, err)
		journalReceipts = nil
	}

	active, externalBotUserID, chatRoleID := activeTTSAccessConfigIDs(config)
	desiredMembers := make(map[string]*discordgo.Member)
	unresolvedDesiredUsers := make(map[string]struct{})
	desiredMemberResolutionIncomplete := false
	if active {
		desiredMembers, unresolvedDesiredUsers, _, desiredMemberResolutionIncomplete, err = b.computeDesiredTTSAccessMembers(ctx, guildID, externalBotUserID)
		if err != nil {
			if b.shouldTreatMissingTTSAccessGuildAsInactive(guildID, err) {
				active = false
			} else if stdErrors.Is(err, errTTSAccessCachedGuildStateUnavailable) {
				return &retryableTTSAccessMemberResolutionError{guildID: guildID}
			} else {
				return err
			}
		}
	}

	desiredUsers := make(map[string]struct{}, len(desiredMembers))
	for userID := range desiredMembers {
		desiredUsers[userID] = struct{}{}
	}
	trackedGrantCleanupAllowed := !active || allowTrackedGrantCleanup
	existingChatRoleGrantByUser := make(map[string]*models.TTSRoleGrant, len(trackedGrants))
	existingGrantByKey := make(map[string]*models.TTSRoleGrant, len(trackedGrants))
	existingGrantIndexByKey := make(map[string]int, len(trackedGrants))
	seenGrantKeys := make(map[string]struct{}, len(trackedGrants)+len(recoveryGrants)+len(receiptGrants)+len(journalReceipts))
	recoveryGrantKeys := make(map[string]struct{}, len(recoveryGrants))
	receiptGrantKeys := make(map[string]struct{}, len(receiptGrants))
	journalReceiptKeys := make(map[string]struct{}, len(journalReceipts))

	var retryableCleanupErr error
	nonRetryableCleanupGrantIDs := make(map[string]struct{})
	for idx, grant := range trackedGrants {
		if grant == nil {
			continue
		}

		grantUserID := strings.TrimSpace(grant.UserID)
		grantRoleID := strings.TrimSpace(grant.RoleID)
		grantKey := trackedTTSRoleGrantKey(grantUserID, grantRoleID)
		grantState := strings.TrimSpace(grant.State)
		if grantState == "" {
			grantState = models.TTSRoleGrantStateTracked
			grant.State = grantState
		}
		if grantUserID == "" || grantRoleID == "" {
			return fmt.Errorf("tracked TTS role grant for guild %s is missing user or role ID", guildID)
		}
		if grantState != models.TTSRoleGrantStatePending && grantState != models.TTSRoleGrantStateTracked && grantState != models.TTSRoleGrantStateIntentOnly && grantState != models.TTSRoleGrantStateUnconfirmed && grantState != models.TTSRoleGrantStateAppliedUnconfirmed {
			return fmt.Errorf("tracked TTS role grant for guild %s has invalid state %q", guildID, grantState)
		}
		existingGrantByKey[grantKey] = grant
		existingGrantIndexByKey[grantKey] = idx
		if active && grantRoleID == chatRoleID {
			existingChatRoleGrantByUser[grantUserID] = grant
		}
		seenGrantKeys[grantKey] = struct{}{}
	}
	for _, recovery := range recoveryGrants {
		if recovery == nil {
			continue
		}
		recoveryUserID := strings.TrimSpace(recovery.UserID)
		recoveryRoleID := strings.TrimSpace(recovery.RoleID)
		if recoveryUserID == "" || recoveryRoleID == "" {
			continue
		}
		recoveryKey := trackedTTSRoleGrantKey(recoveryUserID, recoveryRoleID)
		if _, exists := seenGrantKeys[recoveryKey]; exists {
			if existing := existingGrantByKey[recoveryKey]; existing != nil && (existing.State == models.TTSRoleGrantStateIntentOnly || existing.State == models.TTSRoleGrantStateUnconfirmed) {
				if err := b.deleteTTSRoleGrantRowOnly(guildID, existing.UserID, existing.RoleID); err != nil {
					logger.Warn("Failed to replace weaker TTS role grant row for guild %s user %s role %s with recovery tier: %v", guildID, existing.UserID, existing.RoleID, err)
					continue
				}
				if idx, ok := existingGrantIndexByKey[recoveryKey]; ok {
					trackedGrants[idx] = nil
				}
				delete(existingGrantByKey, recoveryKey)
				delete(existingGrantIndexByKey, recoveryKey)
				delete(seenGrantKeys, recoveryKey)
				if active && recoveryRoleID == chatRoleID {
					delete(existingChatRoleGrantByUser, recoveryUserID)
				}
			} else {
				if err := b.deleteTTSRoleGrantRecovery(guildID, recoveryUserID, recoveryRoleID); err != nil {
					logger.Warn("Failed to delete stale TTS role grant recovery for guild %s user %s role %s while stronger tier already exists: %v", guildID, recoveryUserID, recoveryRoleID, err)
				}
				continue
			}
		}
		synthetic := &models.TTSRoleGrant{GuildID: recovery.GuildID, UserID: recovery.UserID, RoleID: recovery.RoleID, State: recovery.State, CreatedAt: recovery.CreatedAt, UpdatedAt: recovery.UpdatedAt}
		trackedGrants = append(trackedGrants, synthetic)
		recoveryGrantKeys[recoveryKey] = struct{}{}
		seenGrantKeys[recoveryKey] = struct{}{}
		if active && recoveryRoleID == chatRoleID {
			existingChatRoleGrantByUser[recoveryUserID] = synthetic
		}
	}
	for _, receipt := range receiptGrants {
		if receipt == nil {
			continue
		}
		receiptUserID := strings.TrimSpace(receipt.UserID)
		receiptRoleID := strings.TrimSpace(receipt.RoleID)
		if receiptUserID == "" || receiptRoleID == "" {
			continue
		}
		receiptKey := trackedTTSRoleGrantKey(receiptUserID, receiptRoleID)
		if _, exists := seenGrantKeys[receiptKey]; exists {
			if existing := existingGrantByKey[receiptKey]; existing != nil && (existing.State == models.TTSRoleGrantStateIntentOnly || existing.State == models.TTSRoleGrantStateUnconfirmed) {
				if err := b.deleteTTSRoleGrantRowOnly(guildID, existing.UserID, existing.RoleID); err != nil {
					logger.Warn("Failed to replace weaker TTS role grant row for guild %s user %s role %s with receipt tier: %v", guildID, existing.UserID, existing.RoleID, err)
					continue
				}
				if idx, ok := existingGrantIndexByKey[receiptKey]; ok {
					trackedGrants[idx] = nil
				}
				delete(existingGrantByKey, receiptKey)
				delete(existingGrantIndexByKey, receiptKey)
				delete(seenGrantKeys, receiptKey)
				if active && receiptRoleID == chatRoleID {
					delete(existingChatRoleGrantByUser, receiptUserID)
				}
			} else {
				if err := b.deleteTTSRoleGrantReceipt(guildID, receiptUserID, receiptRoleID); err != nil {
					logger.Warn("Failed to delete stale TTS role grant receipt for guild %s user %s role %s while stronger tier already exists: %v", guildID, receiptUserID, receiptRoleID, err)
				}
				continue
			}
		}
		synthetic := &models.TTSRoleGrant{GuildID: receipt.GuildID, UserID: receipt.UserID, RoleID: receipt.RoleID, State: receipt.State, CreatedAt: receipt.CreatedAt, UpdatedAt: receipt.UpdatedAt}
		trackedGrants = append(trackedGrants, synthetic)
		receiptGrantKeys[receiptKey] = struct{}{}
		seenGrantKeys[receiptKey] = struct{}{}
		if active && receiptRoleID == chatRoleID {
			existingChatRoleGrantByUser[receiptUserID] = synthetic
		}
	}
	for _, receipt := range journalReceipts {
		if receipt == nil {
			continue
		}
		receiptUserID := strings.TrimSpace(receipt.UserID)
		receiptRoleID := strings.TrimSpace(receipt.RoleID)
		if receiptUserID == "" || receiptRoleID == "" {
			continue
		}
		receiptKey := trackedTTSRoleGrantKey(receiptUserID, receiptRoleID)
		if _, exists := seenGrantKeys[receiptKey]; exists {
			if existing := existingGrantByKey[receiptKey]; existing != nil && (existing.State == models.TTSRoleGrantStateIntentOnly || existing.State == models.TTSRoleGrantStateUnconfirmed) {
				if err := b.deleteTTSRoleGrantRowOnly(guildID, existing.UserID, existing.RoleID); err != nil {
					logger.Warn("Failed to replace weaker TTS role grant row for guild %s user %s role %s with journal tier: %v", guildID, existing.UserID, existing.RoleID, err)
					continue
				}
				if idx, ok := existingGrantIndexByKey[receiptKey]; ok {
					trackedGrants[idx] = nil
				}
				delete(existingGrantByKey, receiptKey)
				delete(existingGrantIndexByKey, receiptKey)
				delete(seenGrantKeys, receiptKey)
				if active && receiptRoleID == chatRoleID {
					delete(existingChatRoleGrantByUser, receiptUserID)
				}
			} else {
				if err := b.deleteTTSRoleGrantJournalReceipt(guildID, receiptUserID, receiptRoleID); err != nil {
					logger.Warn("Failed to delete stale TTS role grant journal receipt for guild %s user %s role %s while stronger tier already exists: %v", guildID, receiptUserID, receiptRoleID, err)
				}
				continue
			}
		}
		synthetic := &models.TTSRoleGrant{GuildID: receipt.GuildID, UserID: receipt.UserID, RoleID: receipt.RoleID, State: receipt.State, CreatedAt: receipt.CreatedAt, UpdatedAt: receipt.UpdatedAt}
		trackedGrants = append(trackedGrants, synthetic)
		journalReceiptKeys[receiptKey] = struct{}{}
		seenGrantKeys[receiptKey] = struct{}{}
		if active && receiptRoleID == chatRoleID {
			existingChatRoleGrantByUser[receiptUserID] = synthetic
		}
	}

	var retryableAddErr error
	if active {
		for userID, member := range desiredMembers {
			if err := ctx.Err(); err != nil {
				return err
			}
			existingGrant := existingChatRoleGrantByUser[userID]
			hadExistingGrant := existingGrant != nil
			_, unresolved := unresolvedDesiredUsers[userID]
			if member == nil {
				if !unresolved {
					return fmt.Errorf("failed to resolve cached member %s in guild %s", userID, guildID)
				}
			}

			if !unresolved && member != nil && memberHasRole(member, chatRoleID) {
				shouldPromoteExistingRoleGrant := existingGrant != nil &&
					(existingGrant.State == models.TTSRoleGrantStatePending ||
						existingGrant.State == models.TTSRoleGrantStateIntentOnly ||
						existingGrant.State == models.TTSRoleGrantStateAppliedUnconfirmed)
				if shouldPromoteExistingRoleGrant {
					if err := b.upsertTTSRoleGrant(&models.TTSRoleGrant{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}); err != nil {
						logger.Warn("Failed to promote %s TTS role grant for user %s in guild %s during reconcile: %v", existingGrant.State, userID, guildID, err)
						if retryableAddErr == nil {
							retryableAddErr = &retryableTTSRoleGrantAddError{guildID: guildID, err: err}
						}
					} else {
						existingGrant.State = models.TTSRoleGrantStateTracked
						if _, exists := existingChatRoleGrantByUser[userID]; !exists {
							existingChatRoleGrantByUser[userID] = existingGrant
							trackedGrants = append(trackedGrants, existingGrant)
						}
					}
				}
				continue
			}

			persistedGrant := false
			if existingGrant == nil {
				existingGrant = &models.TTSRoleGrant{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateIntentOnly}
				if err := b.upsertTTSRoleGrant(existingGrant); err != nil {
					logger.Warn("Failed to persist intent-only TTS role grant for user %s in guild %s before Discord add: %v", userID, guildID, err)
				} else {
					persistedGrant = true
					trackedGrants = append(trackedGrants, existingGrant)
					existingChatRoleGrantByUser[userID] = existingGrant
				}
			} else {
				persistedGrant = true
			}

			if err := ctx.Err(); err != nil {
				return err
			}
			if err := b.addMemberRole(guildID, userID, chatRoleID); err != nil {
				logger.Warn("Failed to add TTS chat role %s to user %s in guild %s during reconcile: %v", chatRoleID, userID, guildID, err)
				if shouldPreservePendingTTSRoleGrantOnAddError(err) && retryableAddErr == nil {
					retryableAddErr = &retryableTTSRoleGrantAddError{guildID: guildID, err: err}
				}
				if shouldPreservePendingTTSRoleGrantOnAddError(err) {
					if existingGrant == nil || existingGrant.State == models.TTSRoleGrantStateIntentOnly || existingGrant.State == models.TTSRoleGrantStateUnconfirmed {
						if pendingErr := b.upsertTTSRoleGrant(&models.TTSRoleGrant{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateUnconfirmed}); pendingErr != nil {
							logger.Warn("Failed to mark TTS role grant unconfirmed for user %s in guild %s after ambiguous add failure: %v", userID, guildID, pendingErr)
							if !persistedGrant {
								if recoveryErr := b.upsertTTSRoleGrantRecovery(&models.TTSRoleGrantRecovery{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateUnconfirmed}); recoveryErr != nil {
									logger.Warn("Failed to persist unconfirmed recovery TTS role grant %s for user %s in guild %s after ambiguous add failure: %v", chatRoleID, userID, guildID, recoveryErr)
									if receiptErr := b.upsertTTSRoleGrantReceipt(&models.TTSRoleGrantReceipt{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateUnconfirmed}); receiptErr != nil {
										logger.Warn("Failed to persist unconfirmed receipt TTS role grant %s for user %s in guild %s after recovery-marker failure: %v", chatRoleID, userID, guildID, receiptErr)
										if journalErr := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateUnconfirmed}); journalErr != nil {
											logger.Warn("Failed to persist unconfirmed journal TTS role grant %s for user %s in guild %s after receipt failure: %v", chatRoleID, userID, guildID, journalErr)
										}
									}
								} else {
									existingGrant.State = models.TTSRoleGrantStateUnconfirmed
									trackedGrants = append(trackedGrants, existingGrant)
									existingChatRoleGrantByUser[userID] = existingGrant
								}
							}
						} else {
							existingGrant.State = models.TTSRoleGrantStateUnconfirmed
							if _, exists := existingChatRoleGrantByUser[userID]; !exists {
								trackedGrants = append(trackedGrants, existingGrant)
								existingChatRoleGrantByUser[userID] = existingGrant
							}
						}
					}
				} else {
					if unresolved && hadExistingGrant {
						continue
					}
					if err := b.deleteTTSRoleGrant(guildID, userID, chatRoleID); err != nil {
						return fmt.Errorf("failed to clear TTS role grant ownership %s for user %s in guild %s after definitive add failure: %w", chatRoleID, userID, guildID, err)
					}
					delete(existingChatRoleGrantByUser, userID)
					for idx, grant := range trackedGrants {
						if grant == existingGrant {
							trackedGrants = append(trackedGrants[:idx], trackedGrants[idx+1:]...)
							break
						}
					}
				}
				continue
			}
			if unresolved {
				if existingGrant == nil || existingGrant.State == models.TTSRoleGrantStateIntentOnly || existingGrant.State == models.TTSRoleGrantStateUnconfirmed {
					if err := b.upsertTTSRoleGrant(&models.TTSRoleGrant{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateAppliedUnconfirmed}); err != nil {
						logger.Warn("Failed to mark unresolved TTS role grant applied-unconfirmed for user %s in guild %s after Discord add: %v", userID, guildID, err)
						persistedFallback := false
						if !persistedGrant {
							if recoveryErr := b.upsertTTSRoleGrantRecovery(&models.TTSRoleGrantRecovery{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateAppliedUnconfirmed}); recoveryErr != nil {
								logger.Warn("Failed to persist unresolved recovery TTS role grant %s for user %s in guild %s after applied-unconfirmed write failure: %v", chatRoleID, userID, guildID, recoveryErr)
								if receiptErr := b.upsertTTSRoleGrantReceipt(&models.TTSRoleGrantReceipt{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateAppliedUnconfirmed}); receiptErr != nil {
									logger.Warn("Failed to persist unresolved receipt TTS role grant %s for user %s in guild %s after recovery-marker failure: %v", chatRoleID, userID, guildID, receiptErr)
									if journalErr := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateAppliedUnconfirmed}); journalErr != nil {
										logger.Warn("Failed to persist unresolved journal TTS role grant %s for user %s in guild %s after receipt failure: %v", chatRoleID, userID, guildID, journalErr)
									} else {
										persistedFallback = true
									}
								} else {
									existingGrant.State = models.TTSRoleGrantStateAppliedUnconfirmed
									trackedGrants = append(trackedGrants, existingGrant)
									existingChatRoleGrantByUser[userID] = existingGrant
									persistedFallback = true
								}
							} else {
								existingGrant.State = models.TTSRoleGrantStateAppliedUnconfirmed
								trackedGrants = append(trackedGrants, existingGrant)
								existingChatRoleGrantByUser[userID] = existingGrant
								persistedFallback = true
							}
						}
						if !persistedFallback && retryableAddErr == nil {
							retryableAddErr = &retryableTTSRoleGrantAddError{guildID: guildID, err: err}
						}
					} else {
						existingGrant.State = models.TTSRoleGrantStateAppliedUnconfirmed
						if !persistedGrant && existingChatRoleGrantByUser[userID] == nil {
							trackedGrants = append(trackedGrants, existingGrant)
							existingChatRoleGrantByUser[userID] = existingGrant
						}
					}
				}
				continue
			}
			if existingGrant != nil && (existingGrant.State == models.TTSRoleGrantStateIntentOnly || existingGrant.State == models.TTSRoleGrantStateUnconfirmed) {
				if pendingErr := b.upsertTTSRoleGrant(&models.TTSRoleGrant{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}); pendingErr != nil {
					logger.Warn("Failed to mark TTS role grant pending for user %s in guild %s after Discord add: %v", userID, guildID, pendingErr)
					if retryableAddErr == nil {
						retryableAddErr = &retryableTTSRoleGrantAddError{guildID: guildID, err: pendingErr}
					}
				} else {
					existingGrant.State = models.TTSRoleGrantStatePending
					if _, exists := existingChatRoleGrantByUser[userID]; !exists {
						trackedGrants = append(trackedGrants, existingGrant)
						existingChatRoleGrantByUser[userID] = existingGrant
					}
				}
			}
			if err := b.upsertTTSRoleGrant(&models.TTSRoleGrant{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}); err != nil {
				logger.Warn("Failed to track TTS role grant for user %s in guild %s during reconcile; preserving role for recovery: %v", userID, guildID, err)
				if pendingErr := b.upsertTTSRoleGrant(&models.TTSRoleGrant{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}); pendingErr != nil {
					logger.Warn("Failed to preserve pending TTS role grant for user %s in guild %s after tracked write failure: %v", userID, guildID, pendingErr)
					persistedFallback := false
					if !persistedGrant {
						if recoveryErr := b.upsertTTSRoleGrantRecovery(&models.TTSRoleGrantRecovery{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}); recoveryErr != nil {
							logger.Warn("Failed to persist tracked recovery TTS role grant %s for user %s in guild %s after tracked write failure: %v", chatRoleID, userID, guildID, recoveryErr)
							if receiptErr := b.upsertTTSRoleGrantReceipt(&models.TTSRoleGrantReceipt{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}); receiptErr != nil {
								logger.Warn("Failed to persist tracked receipt TTS role grant %s for user %s in guild %s after recovery-marker failure: %v", chatRoleID, userID, guildID, receiptErr)
								if journalErr := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: guildID, UserID: userID, RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}); journalErr != nil {
									logger.Warn("Failed to persist tracked journal TTS role grant %s for user %s in guild %s after receipt failure: %v", chatRoleID, userID, guildID, journalErr)
								} else {
									persistedFallback = true
								}
							} else {
								existingGrant.State = models.TTSRoleGrantStatePending
								trackedGrants = append(trackedGrants, existingGrant)
								existingChatRoleGrantByUser[userID] = existingGrant
								persistedFallback = true
							}
						} else {
							existingGrant.State = models.TTSRoleGrantStatePending
							trackedGrants = append(trackedGrants, existingGrant)
							existingChatRoleGrantByUser[userID] = existingGrant
							persistedFallback = true
						}
					}
					if !persistedFallback && retryableAddErr == nil {
						retryableAddErr = &retryableTTSRoleGrantAddError{guildID: guildID, err: err}
					}
				}
				if retryableAddErr == nil && existingGrant.State != models.TTSRoleGrantStatePending {
					retryableAddErr = &retryableTTSRoleGrantAddError{guildID: guildID, err: err}
				}
				continue
			}
			existingGrant.State = models.TTSRoleGrantStateTracked
			if !persistedGrant && existingChatRoleGrantByUser[userID] == nil {
				trackedGrants = append(trackedGrants, existingGrant)
				existingChatRoleGrantByUser[userID] = existingGrant
			}
		}
	}

	for _, grant := range trackedGrants {
		if err := ctx.Err(); err != nil {
			return err
		}
		if grant == nil {
			continue
		}

		grantUserID := strings.TrimSpace(grant.UserID)
		grantRoleID := strings.TrimSpace(grant.RoleID)
		grantKey := trackedTTSRoleGrantKey(grantUserID, grantRoleID)
		if grantUserID == "" || grantRoleID == "" {
			return fmt.Errorf("tracked TTS role grant for guild %s is missing user or role ID", guildID)
		}

		if trackedTTSRoleGrantMatchesCurrentDesiredUsers(grantUserID, grantRoleID, chatRoleID, desiredUsers) {
			continue
		}
		if _, unresolved := unresolvedDesiredUsers[grantUserID]; unresolved {
			continue
		}

		if !trackedGrantCleanupAllowed {
			continue
		}
		if _, skipped := skippedTrackedGrantIDs[grantKey]; skipped {
			continue
		}
		if grant.State == models.TTSRoleGrantStateIntentOnly || grant.State == models.TTSRoleGrantStateUnconfirmed || grant.State == models.TTSRoleGrantStateAppliedUnconfirmed {
			var err error
			if _, isRecovery := recoveryGrantKeys[grantKey]; isRecovery {
				err = b.deleteTTSRoleGrantRecovery(guildID, grantUserID, grantRoleID)
			} else if _, isReceipt := receiptGrantKeys[grantKey]; isReceipt {
				err = b.deleteTTSRoleGrantReceipt(guildID, grantUserID, grantRoleID)
			} else if _, isJournal := journalReceiptKeys[grantKey]; isJournal {
				err = b.deleteTTSRoleGrantJournalReceipt(guildID, grantUserID, grantRoleID)
			} else {
				err = b.deleteTTSRoleGrant(guildID, grantUserID, grantRoleID)
			}
			if err != nil {
				return fmt.Errorf("failed to delete non-owning TTS role grant %s for user %s in guild %s: %w", grantRoleID, grantUserID, guildID, err)
			}
			continue
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		if err := b.removeMemberRole(guildID, grantUserID, grantRoleID); err != nil {
			if isTerminalTTSRoleRemovalError(err) {
				logger.Warn("Failed to remove tracked TTS role %s from user %s in guild %s during reconcile because Discord reported terminal state; deleting tracked grant anyway: %v", grantRoleID, grantUserID, guildID, err)
			} else if isRetryableTTSRoleRemovalError(err) {
				logger.Warn("Failed to remove tracked TTS role %s from user %s in guild %s during reconcile; keeping tracked grant for bounded retry: %v", grantRoleID, grantUserID, guildID, err)
				if retryableCleanupErr == nil {
					retryableCleanupErr = &retryableTTSRoleGrantCleanupError{guildID: guildID, err: err}
				}
				continue
			} else {
				logger.Warn("Failed to remove tracked TTS role %s from user %s in guild %s during reconcile; keeping tracked grant until a future config or permission change: %v", grantRoleID, grantUserID, guildID, err)
				nonRetryableCleanupGrantIDs[grantKey] = struct{}{}
				continue
			}
		}
		var err error
		if _, isRecovery := recoveryGrantKeys[grantKey]; isRecovery {
			err = b.deleteTTSRoleGrantRecovery(guildID, grantUserID, grantRoleID)
		} else if _, isReceipt := receiptGrantKeys[grantKey]; isReceipt {
			err = b.deleteTTSRoleGrantReceipt(guildID, grantUserID, grantRoleID)
		} else if _, isJournal := journalReceiptKeys[grantKey]; isJournal {
			err = b.deleteTTSRoleGrantJournalReceipt(guildID, grantUserID, grantRoleID)
		} else {
			err = b.deleteTTSRoleGrant(guildID, grantUserID, grantRoleID)
		}
		if err != nil {
			return fmt.Errorf("failed to delete tracked TTS role grant %s for user %s in guild %s: %w", grantRoleID, grantUserID, guildID, err)
		}
	}

	if retryableCleanupErr != nil {
		if retryableCleanup, ok := retryableCleanupErr.(*retryableTTSRoleGrantCleanupError); ok {
			retryableCleanup.skippedTrackedGrantIDs = nonRetryableCleanupGrantIDs
		}
		return retryableCleanupErr
	}
	if retryableAddErr != nil {
		return retryableAddErr
	}
	if active && desiredMemberResolutionIncomplete && shouldRetryIncompleteTTSAccessMemberResolution(ctx) {
		return &retryableTTSAccessMemberResolutionError{guildID: guildID}
	}

	return nil
}

func trackedTTSRoleGrantMatchesCurrentDesiredUsers(grantUserID, grantRoleID, chatRoleID string, desiredUsers map[string]struct{}) bool {
	grantUserID = strings.TrimSpace(grantUserID)
	grantRoleID = strings.TrimSpace(grantRoleID)
	chatRoleID = strings.TrimSpace(chatRoleID)
	if grantUserID == "" || grantRoleID == "" || chatRoleID == "" || len(desiredUsers) == 0 {
		return false
	}
	if grantRoleID != chatRoleID {
		return false
	}

	_, ok := desiredUsers[grantUserID]
	return ok
}

func (b *Bot) resolveDiscordSession(session *discordgo.Session) *discordgo.Session {
	if b.session != nil {
		return b.session
	}

	return session
}

func (b *Bot) currentBotMember(session *discordgo.Session, guildID string) (*discordgo.Member, error) {
	session = b.resolveDiscordSession(session)
	if session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}
	if session.State == nil || session.State.User == nil || strings.TrimSpace(session.State.User.ID) == "" {
		return nil, fmt.Errorf("discord session bot user is unavailable")
	}

	botUserID := strings.TrimSpace(session.State.User.ID)
	var cachedMember *discordgo.Member
	if member, err := session.State.Member(guildID, botUserID); err == nil && member != nil && len(member.Roles) > 0 {
		return member, nil
	} else if err == nil && member != nil {
		cachedMember = member
	}
	if guild, err := session.State.Guild(guildID); err == nil && guild != nil {
		for _, member := range guild.Members {
			if member != nil && member.User != nil && strings.TrimSpace(member.User.ID) == botUserID && len(member.Roles) > 0 {
				return member, nil
			}
			if cachedMember == nil && member != nil && member.User != nil && strings.TrimSpace(member.User.ID) == botUserID {
				cachedMember = member
			}
		}
	}
	if cachedMember != nil && b.getGuildMemberFn == nil && (session.Client == nil || session.Ratelimiter == nil) {
		return cachedMember, nil
	}

	member, err := b.getGuildMemberFromSession(session, guildID, botUserID)
	if err != nil {
		return nil, err
	}

	return member, nil
}

func (b *Bot) getGuildMemberFromSession(session *discordgo.Session, guildID, userID string) (*discordgo.Member, error) {
	if b.getGuildMemberFn != nil {
		return b.getGuildMemberFn(guildID, userID)
	}

	session = b.resolveDiscordSession(session)
	if session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}

	return session.GuildMember(guildID, userID)
}

func (b *Bot) getGuildFromSession(session *discordgo.Session, guildID string) (*discordgo.Guild, error) {
	session = b.resolveDiscordSession(session)
	if session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}

	if session.State != nil {
		guild, err := session.State.Guild(guildID)
		if err == nil && guild != nil {
			return guild, nil
		}
	}

	return session.Guild(guildID)
}

func (b *Bot) shouldTreatMissingTTSAccessGuildAsInactive(guildID string, err error) bool {
	if !stdErrors.Is(err, errTTSAccessCachedGuildStateUnavailable) {
		return false
	}

	_, guildErr := b.getGuildFromSession(nil, guildID)
	return isDiscordRESTErrorCode(guildErr, discordgo.ErrCodeUnknownGuild)
}

func (b *Bot) getGuildRolesFromSession(session *discordgo.Session, guildID string) ([]*discordgo.Role, error) {
	if guild, err := b.getGuildFromSession(session, guildID); err == nil && guild != nil && len(guild.Roles) > 0 {
		return guild.Roles, nil
	}

	session = b.resolveDiscordSession(session)
	if session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}
	if b.getGuildRolesFn != nil {
		return b.getGuildRolesFn(guildID)
	}

	return session.GuildRoles(guildID)
}

func (b *Bot) botHasGuildPermission(session *discordgo.Session, guildID string, member *discordgo.Member, permission int64) (bool, error) {
	session = b.resolveDiscordSession(session)
	if session == nil {
		return false, fmt.Errorf("discord session is unavailable")
	}
	if member == nil || member.User == nil || strings.TrimSpace(member.User.ID) == "" {
		return false, fmt.Errorf("bot member is unavailable")
	}

	guild, err := b.getGuildFromSession(session, guildID)
	if err != nil {
		return false, fmt.Errorf("failed to resolve guild %s while checking bot permissions: %w", guildID, err)
	}
	if guild != nil && strings.TrimSpace(guild.OwnerID) != "" && strings.TrimSpace(guild.OwnerID) == strings.TrimSpace(member.User.ID) {
		return true, nil
	}

	guildRoles, err := b.getGuildRolesFromSession(session, guildID)
	if err != nil {
		return false, fmt.Errorf("failed to resolve guild roles for guild %s while checking bot permissions: %w", guildID, err)
	}
	rolesByID := make(map[string]*discordgo.Role, len(guildRoles))
	for _, role := range guildRoles {
		if role != nil && strings.TrimSpace(role.ID) != "" {
			rolesByID[strings.TrimSpace(role.ID)] = role
		}
	}

	permissions := int64(0)
	for _, memberRoleID := range member.Roles {
		memberRole := rolesByID[strings.TrimSpace(memberRoleID)]
		if memberRole == nil {
			var err error
			memberRole, err = b.getRoleFromSession(session, guildID, memberRoleID)
			if err != nil {
				return false, fmt.Errorf("failed to resolve bot role %s in guild %s while checking permissions: %w", memberRoleID, guildID, err)
			}
		}
		if memberRole != nil {
			permissions |= memberRole.Permissions
		}
	}
	if everyoneRole := rolesByID[strings.TrimSpace(guildID)]; everyoneRole != nil {
		permissions |= everyoneRole.Permissions
	}
	if permissions&discordgo.PermissionAdministrator != 0 {
		return true, nil
	}

	return permissions&permission == permission, nil
}

func (b *Bot) canAssignRole(session *discordgo.Session, guildID string, role *discordgo.Role) (bool, bool, error) {
	if role == nil {
		return false, false, fmt.Errorf("role is nil")
	}

	session = b.resolveDiscordSession(session)
	member, err := b.currentBotMember(session, guildID)
	if err != nil {
		return false, false, err
	}

	hasManageRoles, err := b.botHasGuildPermission(session, guildID, member, discordgo.PermissionManageRoles)
	if err != nil {
		return false, false, err
	}
	if !hasManageRoles {
		return false, false, nil
	}
	if role.Managed {
		return true, false, nil
	}

	highestPosition := 0
	for _, memberRoleID := range member.Roles {
		memberRole, err := b.getRoleFromSession(session, guildID, memberRoleID)
		if err != nil {
			return true, false, fmt.Errorf("failed to resolve bot role %s in guild %s: %w", memberRoleID, guildID, err)
		}
		if memberRole != nil && memberRole.Position > highestPosition {
			highestPosition = memberRole.Position
		}
	}

	return true, role.Position < highestPosition, nil
}

func (b *Bot) getRoleFromSession(session *discordgo.Session, guildID, roleID string) (*discordgo.Role, error) {
	if b.getRoleFn != nil {
		return b.getRoleFn(guildID, roleID)
	}
	session = b.resolveDiscordSession(session)
	if session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}

	if session.State != nil {
		role, err := session.State.Role(guildID, roleID)
		if err == nil {
			return role, nil
		}
	}

	var roles []*discordgo.Role
	var err error
	if b.getGuildRolesFn != nil {
		roles, err = b.getGuildRolesFn(guildID)
	} else {
		roles, err = session.GuildRoles(guildID)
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

func activeTTSAccessConfigIDs(config *models.TTSChannel) (bool, string, string) {
	if config == nil || !config.Enabled || config.ChannelID == nil || config.ExternalBotUserID == nil || config.ChatRoleID == nil {
		return false, "", ""
	}

	channelID := strings.TrimSpace(*config.ChannelID)
	externalBotUserID := strings.TrimSpace(*config.ExternalBotUserID)
	chatRoleID := strings.TrimSpace(*config.ChatRoleID)
	if channelID == "" || externalBotUserID == "" || chatRoleID == "" {
		return false, "", ""
	}

	return true, externalBotUserID, chatRoleID
}

func (b *Bot) computeDesiredTTSAccessMembers(ctx context.Context, guildID, externalBotUserID string) (map[string]*discordgo.Member, map[string]struct{}, bool, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	externalBotUserID = strings.TrimSpace(externalBotUserID)
	if externalBotUserID == "" {
		return make(map[string]*discordgo.Member), make(map[string]struct{}), false, false, nil
	}
	if b.session == nil {
		return nil, nil, false, false, fmt.Errorf("discord session is unavailable for guild %s TTS reconciliation", guildID)
	}
	if b.session.State == nil {
		return nil, nil, false, false, fmt.Errorf("discord session state is unavailable for guild %s TTS reconciliation", guildID)
	}

	guild, err := b.session.State.Guild(guildID)
	if err != nil {
		return nil, nil, false, false, fmt.Errorf("%w for guild %s: %v", errTTSAccessCachedGuildStateUnavailable, guildID, err)
	}

	// Intended TTS access model:
	// 1) Idle (configured external bot is not in voice): all human voice participants are eligible.
	// 2) External bot present in voice: eligibility narrows to humans in that same voice channel.
	// 3) External bot leaves voice: eligibility expands back to all human voice participants.
	// 4) When a human user leaves voice entirely, they become ineligible and their tracked access is revoked.
	// 5) Users with unresolved member state stay out of grant/cleanup decisions until hydration catches up.
	botChannelID := ""
	for _, voiceState := range guild.VoiceStates {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, false, err
		}
		if voiceState == nil {
			continue
		}

		userID := strings.TrimSpace(voiceState.UserID)
		channelID := strings.TrimSpace(voiceState.ChannelID)
		if userID == "" || channelID == "" {
			continue
		}
		if userID == externalBotUserID {
			botChannelID = channelID
			break
		}
	}

	allHumanOccupants := make(map[string]*discordgo.Member)
	allHumanUnresolvedOccupants := make(map[string]struct{})
	channelHumanOccupants := make(map[string]map[string]*discordgo.Member)
	channelHumanUnresolvedOccupants := make(map[string]map[string]struct{})
	memberResolutionIncomplete := false
	desiredMemberResolutionIncomplete := false
	for _, voiceState := range guild.VoiceStates {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, false, err
		}
		if voiceState == nil {
			continue
		}

		userID := strings.TrimSpace(voiceState.UserID)
		channelID := strings.TrimSpace(voiceState.ChannelID)
		if userID == "" || channelID == "" {
			continue
		}
		if userID == externalBotUserID {
			continue
		}

		allowHydration := botChannelID == "" || channelID == botChannelID
		member, unresolved, err := b.cachedGuildMemberForTTSAccess(guildID, voiceState, allowHydration)
		if err != nil {
			return nil, nil, false, false, err
		}
		if member == nil {
			memberResolutionIncomplete = true
			if allowHydration {
				desiredMemberResolutionIncomplete = true
			}
			allHumanUnresolvedOccupants[userID] = struct{}{}
			unresolvedOccupants := channelHumanUnresolvedOccupants[channelID]
			if unresolvedOccupants == nil {
				unresolvedOccupants = make(map[string]struct{})
				channelHumanUnresolvedOccupants[channelID] = unresolvedOccupants
			}
			unresolvedOccupants[userID] = struct{}{}
			continue
		}
		if member.User == nil || strings.TrimSpace(member.User.ID) == "" {
			memberResolutionIncomplete = true
			if allowHydration {
				desiredMemberResolutionIncomplete = true
			}
			allHumanUnresolvedOccupants[userID] = struct{}{}
			unresolvedOccupants := channelHumanUnresolvedOccupants[channelID]
			if unresolvedOccupants == nil {
				unresolvedOccupants = make(map[string]struct{})
				channelHumanUnresolvedOccupants[channelID] = unresolvedOccupants
			}
			unresolvedOccupants[userID] = struct{}{}
			continue
		}
		if member.User.Bot {
			continue
		}

		allHumanOccupants[userID] = member
		occupants := channelHumanOccupants[channelID]
		if occupants == nil {
			occupants = make(map[string]*discordgo.Member)
			channelHumanOccupants[channelID] = occupants
		}
		occupants[userID] = member
		if unresolved {
			memberResolutionIncomplete = true
			if allowHydration {
				desiredMemberResolutionIncomplete = true
			}
			allHumanUnresolvedOccupants[userID] = struct{}{}
			unresolvedOccupants := channelHumanUnresolvedOccupants[channelID]
			if unresolvedOccupants == nil {
				unresolvedOccupants = make(map[string]struct{})
				channelHumanUnresolvedOccupants[channelID] = unresolvedOccupants
			}
			unresolvedOccupants[userID] = struct{}{}
		}
	}

	if botChannelID == "" {
		for userID := range allHumanUnresolvedOccupants {
			if _, alreadyDesired := allHumanOccupants[userID]; !alreadyDesired {
				allHumanOccupants[userID] = nil
			}
		}
		return allHumanOccupants, allHumanUnresolvedOccupants, memberResolutionIncomplete, desiredMemberResolutionIncomplete, nil
	}

	desiredMembers := make(map[string]*discordgo.Member)
	unresolvedDesiredUsers := make(map[string]struct{})
	for userID, member := range channelHumanOccupants[botChannelID] {
		desiredMembers[userID] = member
		if unresolvedOccupants := channelHumanUnresolvedOccupants[botChannelID]; unresolvedOccupants != nil {
			if _, unresolved := unresolvedOccupants[userID]; unresolved {
				unresolvedDesiredUsers[userID] = struct{}{}
			}
		}
	}
	if unresolvedOccupants := channelHumanUnresolvedOccupants[botChannelID]; unresolvedOccupants != nil {
		for userID := range unresolvedOccupants {
			if _, alreadyDesired := desiredMembers[userID]; !alreadyDesired {
				desiredMembers[userID] = nil
				unresolvedDesiredUsers[userID] = struct{}{}
			}
		}
	}
	for userID := range allHumanUnresolvedOccupants {
		if _, alreadyDesired := desiredMembers[userID]; !alreadyDesired {
			unresolvedDesiredUsers[userID] = struct{}{}
		}
	}

	return desiredMembers, unresolvedDesiredUsers, memberResolutionIncomplete, desiredMemberResolutionIncomplete, nil
}

func (b *Bot) cachedGuildMember(guildID string, voiceState *discordgo.VoiceState) (*discordgo.Member, bool, error) {
	return b.cachedGuildMemberForTTSAccess(guildID, voiceState, true)
}

func (b *Bot) cachedGuildMemberForTTSAccess(guildID string, voiceState *discordgo.VoiceState, allowHydration bool) (*discordgo.Member, bool, error) {
	if voiceState == nil {
		return nil, false, fmt.Errorf("voice state is nil while reconciling guild %s", guildID)
	}

	userID := strings.TrimSpace(voiceState.UserID)
	if userID == "" {
		return nil, false, fmt.Errorf("voice state is missing user ID in guild %s", guildID)
	}

	session := b.resolveDiscordSession(nil)
	var cachedMember *discordgo.Member
	if session != nil && session.State != nil {
		member, err := session.State.Member(guildID, userID)
		if err == nil && member != nil {
			cachedMember = member
		}
	}
	fallbackMember := cloneVoiceStateMember(voiceState.Member, guildID)
	if cachedMember != nil {
		if fallbackMember != nil && len(fallbackMember.Roles) > 0 {
			return fallbackMember, false, nil
		}
		if allowHydration && len(cachedMember.Roles) == 0 && b.canHydrateSparseGuildMember(session) {
			member, err := b.getGuildMemberFromSession(session, guildID, userID)
			if err != nil {
				if isDiscordRESTErrorCode(err, discordgo.ErrCodeUnknownMember) {
					if fallbackMember != nil {
						return fallbackMember, true, nil
					}
					return cachedMember, true, nil
				}
				if fallbackMember != nil {
					return fallbackMember, true, nil
				}
				return cachedMember, true, nil
			}
			if member != nil {
				if member.GuildID == "" {
					member.GuildID = guildID
				}
				if session.State != nil {
					if err := session.State.MemberAdd(member); err != nil {
						logger.Warn("Failed to refresh cached sparse guild member %s in guild %s during TTS reconciliation: %v", userID, guildID, err)
					}
				}
				return member, false, nil
			}
		}
		return cachedMember, false, nil
	}
	if fallbackMember != nil && len(fallbackMember.Roles) > 0 {
		return fallbackMember, false, nil
	}
	if session == nil {
		return nil, false, fmt.Errorf("discord session is unavailable for guild %s TTS reconciliation", guildID)
	}
	if allowHydration && b.canHydrateSparseGuildMember(session) {
		member, err := b.getGuildMemberFromSession(session, guildID, userID)
		if err != nil {
			if isDiscordRESTErrorCode(err, discordgo.ErrCodeUnknownMember) {
				if fallbackMember != nil {
					return fallbackMember, true, nil
				}
				return nil, true, nil
			}
			if fallbackMember != nil {
				return fallbackMember, true, nil
			}
			return nil, true, nil
		}
		if member != nil {
			if member.GuildID == "" {
				member.GuildID = guildID
			}
			if session.State != nil {
				if err := session.State.MemberAdd(member); err != nil {
					logger.Warn("Failed to cache hydrated sparse guild member %s in guild %s during TTS reconciliation: %v", userID, guildID, err)
				}
			}
			return member, false, nil
		}
	}
	if fallbackMember != nil {
		return fallbackMember, true, nil
	}

	return nil, true, nil
}

func (b *Bot) canHydrateSparseGuildMember(session *discordgo.Session) bool {
	if b.getGuildMemberFn != nil {
		return true
	}
	if session == nil {
		return false
	}

	return session.Client != nil && session.Ratelimiter != nil
}

func shouldRetryIncompleteTTSAccessMemberResolution(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	value, _ := ctx.Value(ttsAccessRetryIncompleteMemberResolutionContextKey{}).(bool)
	return value
}

func cloneVoiceStateMember(member *discordgo.Member, guildID string) *discordgo.Member {
	if member == nil {
		return nil
	}

	clonedMember := *member
	if clonedMember.GuildID == "" {
		clonedMember.GuildID = guildID
	}

	return &clonedMember
}

func hasResolvedVoiceStateMemberIdentity(member *discordgo.Member) bool {
	return member != nil && member.User != nil && strings.TrimSpace(member.User.ID) != ""
}

func memberHasRole(member *discordgo.Member, roleID string) bool {
	if member == nil {
		return false
	}

	roleID = strings.TrimSpace(roleID)
	if roleID == "" {
		return false
	}

	for _, memberRoleID := range member.Roles {
		if strings.TrimSpace(memberRoleID) == roleID {
			return true
		}
	}

	return false
}

func (b *Bot) scheduleGuildTTSAccessReconcile(guildID string) {
	if b.scheduleGuildTTSAccessReconcileFn != nil {
		b.scheduleGuildTTSAccessReconcileFn(guildID)
		return
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode(guildID, true)
}

func (b *Bot) scheduleGuildTTSAccessStartupReconcile(guildID string) {
	if b.ttsAccessAutomaticReconcileDisabled() {
		return
	}
	if b.scheduleGuildTTSAccessStartupReconcileFn != nil {
		b.scheduleGuildTTSAccessStartupReconcileFn(guildID)
		return
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode(guildID, false)
}

func (b *Bot) ttsAccessAutomaticReconcileDisabled() bool {
	return b.config != nil && b.config.DisableTTSAccessStartupReconcile
}

func (b *Bot) scheduleGuildTTSAccessSnapshotReconcile(guildID string, snapshot *discordgo.Guild) {
	if b.hasHydratedTTSAccessVoiceSnapshot(guildID, snapshot) {
		b.scheduleGuildTTSAccessReconcile(guildID)
		return
	}

	b.scheduleGuildTTSAccessStartupReconcile(guildID)
}

func (b *Bot) hasHydratedTTSAccessVoiceSnapshot(guildID string, snapshot *discordgo.Guild) bool {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false
	}

	if hydratedTTSAccessVoiceSnapshot(snapshot, guildID) {
		return true
	}
	if b.session == nil || b.session.State == nil {
		return false
	}

	guild, err := b.session.State.Guild(guildID)
	if err != nil {
		return false
	}

	return hydratedTTSAccessVoiceSnapshot(guild, guildID)
}

func hydratedTTSAccessVoiceSnapshot(guild *discordgo.Guild, guildID string) bool {
	if guild == nil || strings.TrimSpace(guild.ID) != guildID || guild.Unavailable {
		return false
	}

	return guild.VoiceStates != nil
}

func (b *Bot) scheduleGuildTTSAccessReconcileWithCleanupMode(guildID string, allowTrackedGrantCleanup bool) {

	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	ctx := b.backgroundContext()
	if ctx.Err() != nil {
		return
	}
	if !b.tryBeginGuildTTSAccessReconcile(guildID, allowTrackedGrantCleanup) {
		return
	}

	go func(ctx context.Context) {
		defer b.completeGuildTTSAccessReconcile(ctx, guildID)

		if err := b.runGuildTTSAccessReconcile(ctx, guildID, allowTrackedGrantCleanup); err != nil && ctx.Err() == nil {
			logger.Warn("Failed to reconcile TTS access for guild %s: %v", guildID, err)
		}
	}(ctx)
}

func (b *Bot) scheduleDelayedGuildTTSAccessReconcile(guildID string, allowTrackedGrantCleanup bool, delay time.Duration) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	ctx := b.backgroundContext()
	if ctx.Err() != nil {
		return
	}

	go func(ctx context.Context) {
		if !b.waitForCleanupDelay(ctx, delay) || ctx.Err() != nil {
			return
		}
		if allowTrackedGrantCleanup {
			b.scheduleGuildTTSAccessReconcile(guildID)
			return
		}
		b.scheduleGuildTTSAccessStartupReconcile(guildID)
	}(ctx)
}

func (b *Bot) hasInFlightGuildTTSAccessReconcile(guildID string) bool {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false
	}

	b.guildTTSAccessReconcilesMux.Lock()
	defer b.guildTTSAccessReconcilesMux.Unlock()

	_, exists := b.guildTTSAccessReconciles[guildID]
	return exists
}

func (b *Bot) runGuildTTSAccessReconcile(ctx context.Context, guildID string, allowTrackedGrantCleanup bool) error {
	failures := 0
	skippedTrackedGrantIDs := make(map[string]struct{})
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, ttsAccessRetryIncompleteMemberResolutionContextKey{}, true)

	for {
		err := b.reconcileGuildTTSAccessWithContextAndSkipSet(ctx, guildID, allowTrackedGrantCleanup, skippedTrackedGrantIDs)
		if err == nil || ctx.Err() != nil {
			return err
		}

		var retryableErr *retryableTTSAccessConfigLookupError
		if stdErrors.As(err, &retryableErr) {
			if !allowTrackedGrantCleanup {
				return err
			}
		} else {
			var retryableMemberResolutionErr *retryableTTSAccessMemberResolutionError
			if stdErrors.As(err, &retryableMemberResolutionErr) {
				retryableErr = &retryableTTSAccessConfigLookupError{guildID: retryableMemberResolutionErr.guildID, err: retryableMemberResolutionErr}
			} else {
				var retryableGrantAddErr *retryableTTSRoleGrantAddError
				if stdErrors.As(err, &retryableGrantAddErr) {
					retryableErr = &retryableTTSAccessConfigLookupError{guildID: retryableGrantAddErr.guildID, err: retryableGrantAddErr}
				} else {
					var retryableCleanupErr *retryableTTSRoleGrantCleanupError
					if !stdErrors.As(err, &retryableCleanupErr) {
						return err
					}
					for grantKey := range retryableCleanupErr.skippedTrackedGrantIDs {
						skippedTrackedGrantIDs[grantKey] = struct{}{}
					}
					retryableErr = &retryableTTSAccessConfigLookupError{guildID: retryableCleanupErr.guildID, err: retryableCleanupErr.Unwrap()}
				}
			}
		}
		if failures >= maxLiveTTSAccessConfigLookupRetries {
			if _, ok := err.(*retryableTTSAccessMemberResolutionError); ok {
				b.scheduleDelayedGuildTTSAccessReconcile(guildID, allowTrackedGrantCleanup, computeTimerRetryDelay(failures))
				return nil
			}
			if _, ok := err.(*retryableTTSRoleGrantAddError); ok {
				b.scheduleDelayedGuildTTSAccessReconcile(guildID, allowTrackedGrantCleanup, computeTimerRetryDelay(failures))
				return nil
			}
			return err
		}

		delay := computeTimerRetryDelay(failures)
		failures++
		logger.Warn("Retrying live TTS access reconcile for guild %s after retryable failure: %v", guildID, retryableErr.Unwrap())
		if !b.waitForCleanupDelay(ctx, delay) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}
}

func (b *Bot) tryBeginGuildTTSAccessReconcile(guildID string, allowTrackedGrantCleanup bool) bool {
	b.guildTTSAccessReconcilesMux.Lock()
	defer b.guildTTSAccessReconcilesMux.Unlock()

	if b.guildTTSAccessReconciles == nil {
		b.guildTTSAccessReconciles = make(map[string]*guildTTSAccessReconcileState)
	}
	if state, exists := b.guildTTSAccessReconciles[guildID]; exists {
		state.pending = true
		state.pendingAllowTrackedGrantCleanup = state.pendingAllowTrackedGrantCleanup || allowTrackedGrantCleanup
		return false
	}

	b.guildTTSAccessReconciles[guildID] = &guildTTSAccessReconcileState{activeAllowTrackedGrantCleanup: allowTrackedGrantCleanup}
	return true
}

func (b *Bot) completeGuildTTSAccessReconcile(ctx context.Context, guildID string) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		shouldRerun, allowTrackedGrantCleanup := b.finishGuildTTSAccessReconcile(guildID)
		if !shouldRerun || ctx.Err() != nil {
			return
		}

		if err := b.runGuildTTSAccessReconcile(ctx, guildID, allowTrackedGrantCleanup); err != nil && ctx.Err() == nil {
			logger.Warn("Failed to reconcile TTS access for guild %s: %v", guildID, err)
		}
	}
}

func (b *Bot) finishGuildTTSAccessReconcile(guildID string) (bool, bool) {
	b.guildTTSAccessReconcilesMux.Lock()
	defer b.guildTTSAccessReconcilesMux.Unlock()

	state, exists := b.guildTTSAccessReconciles[guildID]
	if !exists {
		return false, false
	}
	if state.pending {
		allowTrackedGrantCleanup := state.activeAllowTrackedGrantCleanup || state.pendingAllowTrackedGrantCleanup
		state.activeAllowTrackedGrantCleanup = allowTrackedGrantCleanup
		state.pending = false
		state.pendingAllowTrackedGrantCleanup = false
		return true, allowTrackedGrantCleanup
	}

	delete(b.guildTTSAccessReconciles, guildID)
	return false, false
}

func (b *Bot) ensureMessageExpiryIfTimerConfigMatches(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
	if b.ensureMessageExpiryIfTimerConfigMatchesFn != nil {
		return b.ensureMessageExpiryIfTimerConfigMatchesFn(expiry, expectedInterval, expectedConfigGeneration)
	}
	if b.db == nil {
		return false, fmt.Errorf("database is unavailable")
	}

	return b.db.EnsureMessageExpiryIfTimerConfigMatches(expiry, expectedInterval, expectedConfigGeneration)
}

func (b *Bot) enqueueGuardedTimerExpiry(guildID, channelID, messageID, source string, interval int, configGeneration int64) {
	createdAt, err := discordgo.SnowflakeTimestamp(messageID)
	if err != nil {
		logger.Warn("Skipping timer expiry enqueue for message %s in channel %s due to invalid snowflake timestamp: %v", messageID, channelID, err)
		return
	}

	createdAt = normalizeTimestamp(createdAt)
	ttl := time.Duration(interval) * time.Second
	expiresAt := createdAt.Add(ttl)
	expectedGeneration := normalizeTimerGeneration(configGeneration)
	expiry := &models.MessageExpiry{
		GuildID:          guildID,
		ChannelID:        channelID,
		MessageID:        messageID,
		Source:           source,
		CreatedAt:        createdAt,
		ExpiresAt:        expiresAt,
		AvailableAt:      expiresAt,
		ConfigGeneration: expectedGeneration,
	}
	changed, err := b.ensureMessageExpiryIfTimerConfigMatches(expiry, interval, expectedGeneration)
	if err != nil {
		logger.Error("Failed to enqueue timer expiry for message %s in channel %s: %v", messageID, channelID, err)
		b.launchTimerStartupRestore(guildID, channelID, 0)
		return
	}
	if changed && (b.getChannelConfigFn != nil || b.db != nil) {
		if matches, checked := b.isExpectedTimerCleanupConfig(guildID, channelID, interval, expectedGeneration); !checked || !matches {
			logger.Warn("Timer config changed after enqueuing message %s in channel %s; scheduling timer queue recovery", messageID, channelID)
			b.launchTimerStartupRestore(guildID, channelID, 0)
			return
		}
	}
	if !changed {
		if matches, checked := b.isExpectedTimerCleanupConfig(guildID, channelID, interval, expectedGeneration); !checked || !matches {
			logger.Warn("Timer config changed while enqueuing message %s in channel %s; scheduling timer queue recovery", messageID, channelID)
			b.launchTimerStartupRestore(guildID, channelID, 0)
		}
		return
	}

	logger.Debug("Enqueued timer expiry for message %s in channel %s at %s", messageID, channelID, expiresAt.Format(time.RFC3339Nano))
}

func (b *Bot) backfillMissingTimerMessageExpiries(config *models.Channel) error {
	return b.scanExistingTimerMessagesForConfig(config, true)
}

func (b *Bot) backfilledMessageExpirySource(message *discordgo.Message) string {
	if message == nil || message.Author == nil || !message.Author.Bot {
		return models.MessageExpirySourceUserMessage
	}
	if b.session == nil || b.session.State == nil || b.session.State.User == nil {
		return models.MessageExpirySourceUserMessage
	}
	if strings.TrimSpace(b.session.State.User.ID) == "" || message.Author.ID != b.session.State.User.ID {
		return models.MessageExpirySourceUserMessage
	}

	return models.MessageExpirySourceBotFollowup
}

func (b *Bot) scanExistingTimerMessagesForConfig(config *models.Channel, deleteOverdue bool) error {
	if config == nil || !config.Enabled {
		return nil
	}

	interval := time.Duration(config.Interval) * time.Second
	beforeID := ""
	deleteOnly := false
	ctx := b.backgroundContext()
	snapshotInterval := config.Interval
	generation := normalizeTimerGeneration(config.ConfigGeneration)

	for {
		messages, err := b.fetchChannelMessagesPage(config.ChannelID, beforeID)
		if err != nil {
			return fmt.Errorf("failed to fetch timer channel messages while scanning existing timer messages: %w", err)
		}
		if len(messages) == 0 {
			return nil
		}
		if deleteOnly {
			if err := b.deleteOverdueTimerMessagesForConfig(config, messages, messages[0].ID, snapshotInterval, generation); err != nil {
				return err
			}
		} else {
			now := normalizeTimestamp(b.cleanupNow())
			for _, message := range messages {
				if message == nil || strings.TrimSpace(message.ID) == "" {
					continue
				}

				createdAt, err := discordgo.SnowflakeTimestamp(message.ID)
				if err != nil {
					logger.Warn("Skipping timer startup backfill for message %s in channel %s due to invalid snowflake timestamp: %v", message.ID, config.ChannelID, err)
					continue
				}

				createdAt = normalizeTimestamp(createdAt)

				expiresAt := createdAt.Add(interval)
				if !expiresAt.After(now) {
					if !deleteOverdue {
						return nil
					}
					if err := b.deleteOverdueTimerMessagesForConfig(config, messages, message.ID, snapshotInterval, generation); err != nil {
						return err
					}
					deleteOnly = true
					break
				}

				if _, err := b.ensureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
					GuildID:          config.GuildID,
					ChannelID:        config.ChannelID,
					MessageID:        message.ID,
					Source:           b.backfilledMessageExpirySource(message),
					CreatedAt:        createdAt,
					ExpiresAt:        expiresAt,
					AvailableAt:      expiresAt,
					ConfigGeneration: generation,
				}, snapshotInterval, generation); err != nil {
					return fmt.Errorf("failed to ensure timer expiry for message %s: %w", message.ID, err)
				}
			}
		}

		matches, err := b.validateExpectedTimerCleanupConfigForBackfill(config.GuildID, config.ChannelID, snapshotInterval, generation)
		if err != nil {
			if deleteOverdue {
				return fmt.Errorf("failed to verify timer cleanup config after processing backfill page for channel %s: %w", config.ChannelID, err)
			}
		} else if !matches {
			return nil
		}

		if len(messages) < MessageFetchBatchSize {
			return nil
		}

		beforeID = messages[len(messages)-1].ID
		if !b.waitForCleanupDelay(ctx, PageSleep) {
			return ctx.Err()
		}
	}
}

func (b *Bot) deleteOverdueTimerMessagesForConfig(config *models.Channel, messages []*discordgo.Message, firstOverdueMessageID string, expectedInterval int, expectedGeneration int64) error {
	matches, err := b.validateExpectedTimerCleanupConfigForBackfill(config.GuildID, config.ChannelID, expectedInterval, expectedGeneration)
	if err != nil {
		return fmt.Errorf("failed to verify timer cleanup config before deleting overdue messages for channel %s: %w", config.ChannelID, err)
	}
	if !matches {
		return nil
	}

	overdueIDs := make([]string, 0, len(messages))
	deleting := false
	for _, message := range messages {
		if message == nil || strings.TrimSpace(message.ID) == "" {
			continue
		}
		if !deleting {
			if message.ID != firstOverdueMessageID {
				continue
			}
			deleting = true
		}
		overdueIDs = append(overdueIDs, message.ID)
	}
	if len(overdueIDs) == 0 {
		return nil
	}

	if b.deleteChannelMessagesDetailedFn != nil {
		return verifyOverdueTimerDeleteResults(overdueIDs, b.deleteChannelMessagesDetailed(config.ChannelID, overdueIDs))
	}
	if b.session != nil && len(overdueIDs) > 1 {
		err := b.bulkDeleteMessages(config.ChannelID, overdueIDs)
		if err == nil {
			return nil
		}
		logger.Warn("Failed to bulk delete overdue timer messages for channel %s, falling back to individual deletion: %v", config.ChannelID, err)
		return b.deleteOverdueTimerMessagesIndividually(config, overdueIDs, expectedInterval, expectedGeneration, true)
	}

	return b.deleteOverdueTimerMessagesIndividually(config, overdueIDs, expectedInterval, expectedGeneration, false)
}

func (b *Bot) deleteOverdueTimerMessagesIndividually(config *models.Channel, overdueIDs []string, expectedInterval int, expectedGeneration int64, sleepBetweenDeletes bool) error {
	for i, messageID := range overdueIDs {
		matches, err := b.validateExpectedTimerCleanupConfigForBackfill(config.GuildID, config.ChannelID, expectedInterval, expectedGeneration)
		if err != nil {
			return fmt.Errorf("failed to verify timer cleanup config before deleting overdue timer message %s for channel %s: %w", messageID, config.ChannelID, err)
		}
		if !matches {
			return nil
		}

		if err := verifyOverdueTimerDeleteResults([]string{messageID}, []messageDeleteResult{b.deleteSingleMessageDetailed(config.ChannelID, messageID)}); err != nil {
			return err
		}
		if sleepBetweenDeletes && i < len(overdueIDs)-1 {
			time.Sleep(SingleDeleteSleep)
		}
	}

	return nil
}

func verifyOverdueTimerDeleteResults(overdueIDs []string, results []messageDeleteResult) error {
	resultsByMessageID := make(map[string]messageDeleteResult, len(results))
	for _, result := range results {
		resultsByMessageID[result.messageID] = result
	}
	for _, messageID := range overdueIDs {
		result, ok := resultsByMessageID[messageID]
		if !ok {
			return fmt.Errorf("failed to delete overdue timer message %s: no delete result returned", messageID)
		}
		switch result.outcome {
		case messageDeleteOutcomeDeleted, messageDeleteOutcomeUnknown:
			continue
		case messageDeleteOutcomeRetry, messageDeleteOutcomeFailed:
			reason := strings.TrimSpace(result.errorReason)
			if reason == "" && result.err != nil {
				reason = result.err.Error()
			}
			if reason == "" {
				reason = string(result.outcome)
			}

			return fmt.Errorf("failed to delete overdue timer message %s: %s", messageID, reason)
		default:
			return fmt.Errorf("failed to delete overdue timer message %s: unknown delete outcome %q", messageID, result.outcome)
		}
	}

	return nil
}

func (b *Bot) validateExpectedTimerCleanupConfigForBackfill(guildID, channelID string, expectedInterval int, expectedGeneration int64) (bool, error) {
	if b.getChannelConfigFn == nil && b.db == nil {
		return true, nil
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
	if mode != CleanupModeTimer || config.Interval != expectedInterval {
		return false, nil
	}

	return normalizeTimerGeneration(config.ConfigGeneration) == normalizeTimerGeneration(expectedGeneration), nil
}

func (b *Bot) invalidateMessageExpiriesForChannel(guildID, channelID string) (int64, error) {
	if b.invalidateMessageExpiriesForChannelFn != nil {
		return b.invalidateMessageExpiriesForChannelFn(guildID, channelID)
	}
	if b.db == nil {
		return 0, fmt.Errorf("database is unavailable")
	}

	return b.db.InvalidateMessageExpiriesForChannel(guildID, channelID)
}

func (b *Bot) requeueMessageExpiriesForChannel(guildID, channelID string, interval time.Duration, configGeneration int64) (int64, error) {
	if b.requeueMessageExpiriesForChannelFn != nil {
		return b.requeueMessageExpiriesForChannelFn(guildID, channelID, interval, configGeneration)
	}
	if b.db == nil {
		return 0, fmt.Errorf("database is unavailable")
	}

	return b.db.RequeueMessageExpiriesForChannel(guildID, channelID, interval, configGeneration)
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

func isTerminalTTSRoleRemovalError(err error) bool {
	if isDiscordRESTErrorCode(err, discordgo.ErrCodeUnknownGuild, discordgo.ErrCodeUnknownMember, discordgo.ErrCodeUnknownRole) {
		return true
	}

	var restErr *discordgo.RESTError
	if !stdErrors.As(err, &restErr) || restErr == nil || restErr.Response == nil {
		return false
	}

	return restErr.Response.StatusCode == http.StatusNotFound
}

func isRetryableTTSRoleRemovalError(err error) bool {
	if err == nil || isTerminalTTSRoleRemovalError(err) {
		return false
	}

	var restErr *discordgo.RESTError
	if !stdErrors.As(err, &restErr) || restErr == nil || restErr.Response == nil {
		return true
	}

	switch restErr.Response.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		return true
	default:
		return restErr.Response.StatusCode >= http.StatusInternalServerError
	}
}

func shouldPreservePendingTTSRoleGrantOnAddError(err error) bool {
	if err == nil {
		return false
	}
	if isDiscordRESTErrorCode(err, discordgo.ErrCodeMissingPermissions, discordgo.ErrCodeMissingAccess) {
		return false
	}

	var restErr *discordgo.RESTError
	if !stdErrors.As(err, &restErr) || restErr == nil || restErr.Response == nil {
		return true
	}

	return restErr.Response.StatusCode != http.StatusForbidden
}

func isDiscordRESTErrorCode(err error, codes ...int) bool {
	var restErr *discordgo.RESTError
	if !stdErrors.As(err, &restErr) || restErr == nil || restErr.Message == nil {
		return false
	}

	for _, code := range codes {
		if restErr.Message.Code == code {
			return true
		}
	}

	return false
}

func (b *Bot) startCleanupWorkerForMode(mode string, channel *discordgo.Channel, interval int, lastActivity *time.Time, firstSweepDelay time.Duration, generationHint int64) error {
	switch mode {
	case CleanupModeInactive:
		return b.dispatchInactiveCleanupWorker(channel, interval, lastActivity)
	case CleanupModeTimer:
		return nil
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

func (b *Bot) replaceTimerConfigAndRequeueMessageExpiries(config *models.ChannelConfig) error {
	if b.replaceTimerConfigAndRequeueMessageExpiriesFn != nil {
		return b.replaceTimerConfigAndRequeueMessageExpiriesFn(config)
	}
	if b.db != nil {
		return b.db.ReplaceTimerConfigAndRequeueMessageExpiries(config)
	}
	now := time.Now().UTC()
	if err := b.replaceChannelConfig(config, now); err != nil {
		return err
	}

	persistedGeneration := defaultTimerGeneration
	if config != nil && config.ConfigGeneration != nil {
		persistedGeneration = *config.ConfigGeneration
	}
	_, err := b.requeueMessageExpiriesForChannel(config.GuildID, config.ChannelID, time.Duration(config.Interval)*time.Second, persistedGeneration)
	if err != nil {
		return err
	}

	return nil
}

func (b *Bot) removeChannelConfig(guildID, channelID string) error {
	if b.removeChannelConfigFn != nil {
		return b.removeChannelConfigFn(guildID, channelID)
	}

	return b.db.RemoveChannelConfig(guildID, channelID)
}

func (b *Bot) removeChannelConfigAndInvalidateMessageExpiries(guildID, channelID string) error {
	if b.removeChannelConfigAndInvalidateMessageExpiriesFn != nil {
		return b.removeChannelConfigAndInvalidateMessageExpiriesFn(guildID, channelID)
	}
	if b.db != nil {
		return b.db.RemoveChannelConfigAndInvalidateMessageExpiries(guildID, channelID)
	}
	if err := b.removeChannelConfig(guildID, channelID); err != nil {
		return err
	}
	if _, err := b.invalidateMessageExpiriesForChannel(guildID, channelID); err != nil {
		return fmt.Errorf("failed to invalidate timer expiry queue after disable: %w", err)
	}

	return nil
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

func (b *Bot) removeTimerConfigIfMatchesAndInvalidateMessageExpiries(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
	expectedConfigGeneration = normalizeTimerGeneration(expectedConfigGeneration)
	if b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn != nil {
		return b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn(guildID, channelID, expectedInterval, expectedConfigGeneration)
	}
	if b.db != nil {
		return b.db.RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries(guildID, channelID, expectedInterval, expectedConfigGeneration)
	}

	removed, err := b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, expectedInterval, expectedConfigGeneration)
	if err != nil || !removed {
		return removed, err
	}
	if _, err := b.invalidateMessageExpiriesForChannel(guildID, channelID); err != nil {
		return false, fmt.Errorf("failed to invalidate timer expiry queue after disable: %w", err)
	}

	return true, nil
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
	return b.getRoleFromSession(nil, guildID, roleID)
}

func (b *Bot) addMemberRole(guildID, userID, roleID string) error {
	if b.addMemberRoleFn != nil {
		return b.addMemberRoleFn(guildID, userID, roleID)
	}
	if b.session == nil {
		return fmt.Errorf("discord session is unavailable")
	}

	return b.session.GuildMemberRoleAdd(guildID, userID, roleID)
}

func (b *Bot) removeMemberRole(guildID, userID, roleID string) error {
	if b.removeMemberRoleFn != nil {
		return b.removeMemberRoleFn(guildID, userID, roleID)
	}
	if b.session == nil {
		return fmt.Errorf("discord session is unavailable")
	}

	return b.session.GuildMemberRoleRemove(guildID, userID, roleID)
}

func (b *Bot) respondToInteraction(s *discordgo.Session, i *discordgo.InteractionCreate, response *discordgo.InteractionResponse) error {
	if b.interactionRespondFn != nil {
		return b.interactionRespondFn(s, i, response)
	}

	return s.InteractionRespond(i.Interaction, response)
}

func (b *Bot) createFollowupMessage(s *discordgo.Session, i *discordgo.InteractionCreate, wait bool, params *discordgo.WebhookParams) (*discordgo.Message, error) {
	var (
		message *discordgo.Message
		err     error
	)

	if b.createFollowupMessageFn != nil {
		message, err = b.createFollowupMessageFn(s, i, wait, params)
	} else {
		message, err = s.FollowupMessageCreate(i.Interaction, wait, params)
	}
	if err != nil {
		return nil, err
	}

	b.enqueueTimerExpiryForFollowup(i, params, message)

	return message, nil
}

func (b *Bot) enqueueTimerExpiryForFollowup(i *discordgo.InteractionCreate, params *discordgo.WebhookParams, message *discordgo.Message) {
	if message == nil || i == nil || i.Interaction == nil {
		return
	}
	if params != nil && params.Flags&discordgo.MessageFlagsEphemeral != 0 {
		return
	}

	guildID := i.GuildID
	channelID := i.ChannelID
	if channelID == "" {
		logger.Warn("Skipping timer expiry enqueue for followup %s because interaction channel ID is missing", message.ID)
		return
	}
	if guildID == "" {
		channel, err := b.getChannel(channelID)
		if err != nil {
			logger.Warn("Skipping timer expiry enqueue for followup %s in channel %s because guild lookup failed: %v", message.ID, channelID, err)
			return
		}
		guildID = channel.GuildID
		if guildID == "" {
			logger.Warn("Skipping timer expiry enqueue for followup %s in channel %s because guild ID is unavailable", message.ID, channelID)
			return
		}
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		logger.Error("Failed to get channel config for followup %s in channel %s: %v", message.ID, channelID, err)
		b.launchTimerStartupRestore(guildID, channelID, 0)
		return
	}
	if config == nil || !config.Enabled {
		return
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		logger.Warn("Skipping timer expiry enqueue for followup %s in channel %s: %v", message.ID, channelID, err)
		return
	}
	if normalizedMode != CleanupModeTimer {
		return
	}

	b.enqueueGuardedTimerExpiry(guildID, channelID, message.ID, models.MessageExpirySourceBotFollowup, config.Interval, config.ConfigGeneration)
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
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	if !b.tryBeginTimerQueueRecovery(taskKey, guildID, channelID) {
		logger.Debug("Coalescing timer expiry queue recovery launch for channel %s", channelID)
		return
	}

	if b.launchTimerStartupRestoreFn != nil {
		b.launchTimerStartupRestoreFn(guildID, channelID, firstSweepDelay)
		b.completeTimerQueueRecovery(taskKey, guildID, channelID)
		return
	}

	b.launchTimerQueueRecovery(taskKey, guildID, channelID)
}

func (b *Bot) startTimerQueueRecoveryLaunchWorkers() {
	b.timerQueueRecoveryLaunchOnce.Do(func() {
		for i := 0; i < timerQueueRecoveryMaxConcurrentLaunches; i++ {
			go b.runTimerQueueRecoveryLaunchWorker()
		}
	})
}

func (b *Bot) startTimerQueueRecoveryDispatchWorker() {
	b.timerQueueRecoveryDispatchOnce.Do(func() {
		go b.runTimerQueueRecoveryDispatchWorker()
	})
}

func (b *Bot) launchTimerQueueRecovery(taskKey, guildID, channelID string) {
	b.startTimerQueueRecoveryLaunchWorkers()
	b.startTimerQueueRecoveryDispatchWorker()

	request := timerQueueRecoveryLaunchRequest{
		taskKey:   taskKey,
		guildID:   guildID,
		channelID: channelID,
	}

	scheduled, canceled := b.tryScheduleTimerQueueRecovery(b.backgroundContext(), request)
	if canceled {
		b.completeTimerQueueRecovery(taskKey, guildID, channelID)
		return
	}
	if scheduled {
		return
	}

	b.signalTimerQueueRecoveryDispatch()
}

func (b *Bot) runTimerQueueRecoveryLaunchWorker() {
	ctx := b.backgroundContext()

	for {
		select {
		case <-ctx.Done():
			return
		case request := <-b.timerQueueRecoveryLaunchQueue:
			b.signalTimerQueueRecoveryDispatch()
			for {
				b.runTimerQueueRecovery(ctx, request.guildID, request.channelID)
				if ctx.Err() != nil {
					return
				}
				if !b.finishTimerQueueRecovery(request.taskKey) {
					break
				}
			}
		}
	}
}

func (b *Bot) tryBeginTimerQueueRecovery(taskKey, guildID, channelID string) bool {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	if b.timerQueueRecoveries == nil {
		b.timerQueueRecoveries = make(map[string]*timerQueueRecoveryState)
	}
	if state, exists := b.timerQueueRecoveries[taskKey]; exists {
		state.pending = true
		return false
	}

	b.timerQueueRecoveries[taskKey] = &timerQueueRecoveryState{
		request: timerQueueRecoveryLaunchRequest{
			taskKey:   taskKey,
			guildID:   guildID,
			channelID: channelID,
		},
	}
	return true
}

func (b *Bot) tryScheduleTimerQueueRecovery(ctx context.Context, request timerQueueRecoveryLaunchRequest) (scheduled bool, canceled bool) {
	if !b.reserveTimerQueueRecoverySchedule(request) {
		return true, false
	}

	select {
	case <-ctx.Done():
		b.releaseTimerQueueRecoverySchedule(request.taskKey)
		return false, true
	case b.timerQueueRecoveryLaunchQueue <- request:
		return true, false
	default:
		b.releaseTimerQueueRecoverySchedule(request.taskKey)
		return false, false
	}
}

func (b *Bot) reserveTimerQueueRecoverySchedule(request timerQueueRecoveryLaunchRequest) bool {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	state, exists := b.timerQueueRecoveries[request.taskKey]
	if !exists || state == nil || state.scheduled {
		return false
	}

	state.request = request
	state.scheduled = true
	return true
}

func (b *Bot) releaseTimerQueueRecoverySchedule(taskKey string) {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	state, exists := b.timerQueueRecoveries[taskKey]
	if !exists || state == nil {
		return
	}

	state.scheduled = false
}

func (b *Bot) signalTimerQueueRecoveryDispatch() {
	if b.timerQueueRecoveryDispatchSig == nil {
		return
	}

	select {
	case b.timerQueueRecoveryDispatchSig <- struct{}{}:
	default:
	}
}

func (b *Bot) runTimerQueueRecoveryDispatchWorker() {
	ctx := b.backgroundContext()

	for {
		select {
		case <-ctx.Done():
			return
		case <-b.timerQueueRecoveryDispatchSig:
			for {
				request, ok := b.nextUnscheduledTimerQueueRecovery()
				if !ok {
					break
				}

				scheduled, canceled := b.tryScheduleTimerQueueRecovery(ctx, request)
				if canceled {
					b.completeTimerQueueRecovery(request.taskKey, request.guildID, request.channelID)
					continue
				}
				if !scheduled {
					break
				}
			}
		}
	}
}

func (b *Bot) nextUnscheduledTimerQueueRecovery() (timerQueueRecoveryLaunchRequest, bool) {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	for _, state := range b.timerQueueRecoveries {
		if state == nil || state.scheduled || state.request.taskKey == "" {
			continue
		}

		return state.request, true
	}

	return timerQueueRecoveryLaunchRequest{}, false
}

func (b *Bot) completeTimerQueueRecovery(taskKey, guildID, channelID string) {
	for {
		if !b.finishTimerQueueRecovery(taskKey) {
			return
		}

		if b.launchTimerStartupRestoreFn != nil {
			b.launchTimerStartupRestoreFn(guildID, channelID, 0)
			continue
		}

		b.launchTimerQueueRecovery(taskKey, guildID, channelID)
		return
	}
}

func (b *Bot) finishTimerQueueRecovery(taskKey string) bool {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	state, exists := b.timerQueueRecoveries[taskKey]
	if !exists {
		return false
	}
	if state.pending {
		state.pending = false
		return true
	}

	delete(b.timerQueueRecoveries, taskKey)
	return false
}

func (b *Bot) runTimerQueueRecovery(ctx context.Context, guildID, channelID string) {
	failures := 0

	for {
		if ctx.Err() != nil {
			return
		}

		config, err := b.getChannelConfig(guildID, channelID)
		if err != nil {
			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying timer expiry queue recovery for channel %s after config lookup failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}
		if config == nil || !config.Enabled {
			logger.Debug("Stopping timer expiry queue recovery for channel %s because config is missing or disabled", channelID)
			return
		}

		normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
		if err != nil {
			if strings.EqualFold(strings.TrimSpace(config.Option), CleanupModeTimer) && config.Interval > models.TimerCleanupMaximumIntervalSeconds {
				retired, retireErr := b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, config.Interval, config.ConfigGeneration)
				if retireErr != nil {
					logger.Warn("Stopping timer expiry queue recovery for channel %s after legacy interval retirement failed: %v", channelID, retireErr)
					return
				}
				if retired {
					logger.Warn("Stopping timer expiry queue recovery for channel %s after retiring legacy interval above the supported maximum: %v", channelID, err)
				} else {
					logger.Warn("Stopping timer expiry queue recovery for channel %s after legacy interval was already retired or changed: %v", channelID, err)
				}
				return
			}

			logger.Warn("Stopping timer expiry queue recovery for channel %s due to invalid config: %v", channelID, err)
			return
		}
		if normalizedMode != CleanupModeTimer {
			logger.Debug("Stopping timer expiry queue recovery for channel %s because mode is %s", channelID, normalizedMode)
			return
		}
		if ctx.Err() != nil {
			return
		}

		if err := b.backfillMissingTimerMessageExpiries(config); err != nil {
			if isTerminalChannelLookupError(err) {
				retired, retireErr := b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, config.Interval, config.ConfigGeneration)
				if retireErr != nil {
					delay := computeTimerRetryDelay(failures)
					failures++
					logger.Warn("Retrying timer expiry queue recovery for channel %s after terminal backfill retirement failed: %v", channelID, retireErr)
					if !b.waitForCleanupDelay(ctx, delay) {
						return
					}
					continue
				}
				if retired {
					logger.Warn("Stopping timer expiry queue recovery for channel %s after terminal backfill failure and retiring persisted config: %v", channelID, err)
				} else {
					logger.Warn("Stopping timer expiry queue recovery for channel %s after terminal backfill failure: %v", channelID, err)
				}
				return
			}

			delay := computeTimerRetryDelay(failures)
			failures++
			logger.Warn("Retrying timer expiry queue recovery for channel %s after backfill failed: %v", channelID, err)
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}

		return
	}
}

// Deprecated: runTimerStartupRestore preserves the legacy timer startup/restore
// loop. Production timer recovery now goes through launchTimerStartupRestore,
// which coalesces work into runTimerQueueRecovery and the expiry worker.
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
			if strings.EqualFold(strings.TrimSpace(config.Option), CleanupModeTimer) && config.Interval > models.TimerCleanupMaximumIntervalSeconds {
				retired, retireErr := b.retirePersistedTimerCleanupConfigWithGeneration(guildID, channelID, config.Interval, config.ConfigGeneration)
				if retireErr != nil {
					logger.Warn("Stopping timer cleanup startup restore for channel %s after legacy interval retirement failed: %v", channelID, retireErr)
					return
				}
				if retired {
					logger.Warn("Stopping timer cleanup startup restore for channel %s after retiring legacy interval above the supported maximum: %v", channelID, err)
				} else {
					logger.Warn("Stopping timer cleanup startup restore for channel %s after legacy interval was already retired or changed: %v", channelID, err)
				}
				return
			}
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
