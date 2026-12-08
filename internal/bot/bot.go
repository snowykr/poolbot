package bot

import (
	"context"
	"encoding/json"
	stdErrors "errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgogateway "github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"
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
	discordErrCodeUnknownGuild              = 10004
	discordErrCodeUnknownMember             = 10007
	discordErrCodeUnknownMessage            = 10008
	discordErrCodeUnknownRole               = 10011
	discordErrCodeMissingAccess             = 50001
	discordErrCodeMissingPermissions        = 50013
	timerQueueRecoveryMaxConcurrentLaunches = 4
	timerQueueRecoveryMaxQueuedLaunches     = 128
	maxLiveTTSAccessConfigLookupRetries     = 4
)

var (
	errTTSAccessCachedGuildStateUnavailable = stdErrors.New("cached guild state is unavailable for TTS reconciliation")
	errTTSAccessRefreshQueued               = stdErrors.New("new voice membership event queued during reconciliation")
)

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

// CleanupTask represents a scheduled cleanup task for a Discord channel.
type CleanupTask struct {
	ChannelID      string
	Interval       int
	Mode           string
	armedAt        *time.Time
	generation     int64
	policyRevision int64 // Inactive only; zero for legacy generation-only callers (stored revisions start at one).
	cancel         context.CancelFunc

	armedFromPersistedActivity bool
	stopSequence               uint64 // guarded by Bot.cleanupTasksMux
}

type inactiveStartupRestoreSnapshot struct {
	interval       int
	lastActivity   *time.Time
	generation     int64
	policyRevision int64
	observedDenial *models.Channel
}

type inactiveStartupRestoreAttempt struct {
	inactiveStartupRestoreSnapshot
	taskKey  string
	ctx      context.Context
	cancel   context.CancelFunc
	topology cleanupTopologyWitness
}

type inactiveStartupRestoreState struct {
	active     *inactiveStartupRestoreAttempt
	pending    *inactiveStartupRestoreSnapshot
	superseded bool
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
	pending                timerQueueRecoveryLaunchRequest
	scheduled              bool
	failures               int
	request                timerQueueRecoveryLaunchRequest
	wakeRetry              context.CancelFunc
	supersededWhileRunning bool
	attempt                timerQueueRecoveryAttempt
}

// Only the admitted lane's scanner writes the attempt. Its retry is scheduled
// before another scanner can own the same lane.
type timerQueueRecoveryAttempt struct {
	unrecordedDenial *models.Channel
	retryAt          time.Time
}

type timerQueueRecoveryOutcome int

const (
	timerQueueRecoverySettled timerQueueRecoveryOutcome = iota
	timerQueueRecoveryRetryAfterBackoff
	timerQueueRecoveryRecheck
)

var errTimerQueueRecoveryPermissionHold = stdErrors.New("timer backfill permission policy is on hold")

type timerQueueRecoveryLaunchRequest struct {
	taskKey   string
	guildID   string
	channelID string
	scope     timerQueueRecoveryScope
	owner     *timerQueueRecoveryOwner
}

// Each admission owns its context independently of the lane key and scope.
// An old queued envelope or retry callback may outlive the owner in the map.
type timerQueueRecoveryOwner struct {
	ctx      context.Context
	cancel   context.CancelFunc
	topology cleanupTopologyWitness
}

// The zero value is an ordinary recovery of the channel's current timer policy.
type timerQueueRecoveryScope struct {
	policyRevision   int64
	configGeneration int64
}

func (scope timerQueueRecoveryScope) isScoped() bool {
	return scope != (timerQueueRecoveryScope{})
}

func (scope timerQueueRecoveryScope) matches(config *models.Channel) bool {
	return !scope.isScoped() || config != nil &&
		config.PolicyRevision == scope.policyRevision && config.ConfigGeneration == scope.configGeneration
}

type retryableTTSAccessConfigLookupError struct {
	guildID string
	err     error
}

type retryableTTSAccessMemberResolutionError struct {
	guildID string
}

type retryableLiveTTSAccessMemberRefreshError struct {
	guildID string
	err     error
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

func (e *retryableLiveTTSAccessMemberRefreshError) Error() string {
	return fmt.Sprintf("failed to refresh live TTS access member in guild %s: %v", e.guildID, e.err)
}

func (e *retryableLiveTTSAccessMemberRefreshError) Unwrap() error {
	return e.err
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

func newInactiveStartupRestoreSnapshotWithGeneration(interval int, lastActivity *time.Time, generation int64) inactiveStartupRestoreSnapshot {
	return inactiveStartupRestoreSnapshot{
		interval:     interval,
		lastActivity: normalizeTimePtr(lastActivity),
		generation:   normalizeInactiveCleanupGeneration(generation),
	}
}

func newInactiveStartupRestoreSnapshot(config *models.Channel) inactiveStartupRestoreSnapshot {
	snapshot := newInactiveStartupRestoreSnapshotWithGeneration(config.Interval, config.LastActivity, config.ConfigGeneration)
	snapshot.policyRevision = config.PolicyRevision
	return snapshot
}

func (s inactiveStartupRestoreSnapshot) equal(other inactiveStartupRestoreSnapshot) bool {
	return s.policyRevision == other.policyRevision && s.generation == other.generation &&
		s.interval == other.interval && timestampsEqual(s.lastActivity, other.lastActivity)
}

func (s inactiveStartupRestoreSnapshot) supersedes(other inactiveStartupRestoreSnapshot) bool {
	if s.equal(other) {
		return false
	}
	if s.policyRevision != other.policyRevision {
		// A legacy hint has no ordering across revisions and must be revalidated.
		return s.policyRevision == 0 || other.policyRevision == 0 || s.policyRevision > other.policyRevision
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

func newBotWithBackend(ctx context.Context, cancel context.CancelFunc, cfg *config.Config, db *database.Database, timezone *time.Location, backend *discordBackend) *Bot {
	if timezone == nil {
		timezone = time.UTC
	}
	bot := &Bot{
		config:                        cfg,
		db:                            db,
		cleanupTasks:                  make(map[string]*CleanupTask),
		cleanupTaskStops:              make(map[string]int),
		inactiveActivity:              newInactiveActivityFence(inactiveActivityTotalLimit, inactiveActivityGuildLimit),
		guildTTSAccessReconciles:      make(map[string]*guildTTSAccessReconcileState),
		liveTTSAccessMemberRefreshes:  make(map[liveTTSAccessMemberRefreshKey]*liveVoiceStateHandle),
		ttsAccessInterestedGuilds:     make(map[string]ttsAccessInterestedGuildState),
		inactiveStartupRestores:       make(map[string]*inactiveStartupRestoreState),
		messageCreateRecoveries:       make(map[string]*messageCreateRecoveryState),
		musicDownloadSpools:           make(map[string]int64),
		musicPanelEphemerals:          make(map[musicPanelEphemeralKey]*musicPanelEphemeralRecord),
		musicPlaybackFailureNotifiers: make(map[musicPlaybackFailureNotifierKey][]musicPlaybackFailureNotifier),
		musicPanelSearchSessions:      make(map[string]*musicPanelSearchSession),
		persistentDataRecoveries:      make(map[string]*persistentDataRecoveryState),
		timerQueueRecoveries:          make(map[string]*timerQueueRecoveryState),
		ttsChannelConfigCache:         newTTSChannelConfigCache(),
		ttsReadinessCache:             newTTSReadinessCache(),
		ttsUserVoiceCache:             newTTSUserVoiceCache(),
		timerQueueRecoveryLaunchQueue: make(chan timerQueueRecoveryLaunchRequest, timerQueueRecoveryMaxQueuedLaunches),
		timerQueueRecoveryDispatchSig: make(chan struct{}, 1),
		timezone:                      timezone,
		lifecycleCtx:                  ctx,
		lifecycleCancel:               cancel,
		gatewayReadyStormGuard:        newGatewayReadyStormGuard(gatewayReadyStormThreshold),
		gatewayStormClosed:            map[string]bool{},
		fatalCh:                       make(chan error, 1),
	}
	if backend != nil {
		bot.runtime = backend.runtime
		bot.stateCache = backend.stateCache
		bot.commandRegistrar = backend.commandRegistrar
	}
	return bot
}

// New creates a new Bot instance with the given configuration and database.
// It initializes the Discord session and sets up event handlers.
func New(cfg *config.Config, db *database.Database) (*Bot, error) {
	discordToken := strings.TrimSpace(cfg.DiscordToken)
	musicDiscordToken := strings.TrimSpace(cfg.MusicDiscordToken)

	tz, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		logger.Warn("Failed to load timezone %s, using UTC: %v", cfg.Timezone, err)
		tz = time.UTC
	}

	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	bot := newBotWithBackend(lifecycleCtx, lifecycleCancel, cfg, db, tz, nil)

	client, err := newDisgoClientFn(discordToken, cfg.DiscordLogLevel, bot.logVoiceGatewayCloseDiagnosticsFromDependencyLog)
	if err != nil {
		lifecycleCancel()
		return nil, fmt.Errorf("failed to create Discord client: %w", err)
	}
	musicClient, err := newMusicDisgoClientIfConfigured(discordToken, musicDiscordToken, cfg.DiscordLogLevel, bot.logVoiceGatewayCloseDiagnosticsFromDependencyLog)
	if err != nil {
		lifecycleCancel()
		return nil, err
	}

	bundle := newDisgoBackendBundle(client)
	if bundle != nil && bundle.backend != nil {
		bot.runtime = bundle.backend.runtime
		bot.stateCache = bundle.backend.stateCache
		bot.commandRegistrar = bundle.backend.commandRegistrar
	}
	if bundle != nil && bundle.bindHandlers != nil {
		bundle.bindHandlers(bot)
	}
	if musicClient != nil {
		bot.musicBotVoiceChannelFn = disgoOwnVoiceChannelLookup(musicClient)
		musicBundle := newDisgoMusicBackendBundle(musicClient)
		if musicBundle != nil && musicBundle.backend != nil {
			bot.musicRuntime = musicBundle.backend.runtime
		}
		if musicBundle != nil && musicBundle.bindHandlers != nil {
			musicBundle.bindHandlers(bot)
		}
	}

	return bot, nil
}

// Start seeds the cleanup policy inventory, then opens the Discord runtimes.
// The caller must Stop the bot after Start returns, even on error, to drain
// admitted callbacks and release resources such as the pinned journal.
func (b *Bot) Start(ctx context.Context) (err error) {
	b.startupMu.Lock()
	b.startupCtx = ctx
	b.startupMu.Unlock()
	defer func() {
		b.startupMu.Lock()
		b.startupCtx = nil
		b.startupMu.Unlock()
	}()

	if b.lifecycleCancel != nil {
		stop := context.AfterFunc(ctx, b.lifecycleCancel)
		defer func() {
			stop()
			if err != nil || ctx.Err() != nil {
				b.lifecycleCancel()
			}
		}()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Register policy cells before replay can retire their persisted revisions.
	if err := b.seedInactiveActivityInventory(ctx); err != nil {
		return fmt.Errorf("failed to seed cleanup policy inventory: %w", err)
	}
	if err := b.seedCleanupTopologyGuilds(ctx); err != nil {
		return fmt.Errorf("failed to seed cleanup topology inventory: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.sessionOpenFn != nil {
		if err := b.sessionOpenFn(ctx); err != nil {
			return fmt.Errorf("failed to open Discord session: %w", annotateDiscordSessionOpenError(err))
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		logger.Info("Bot connected to Discord")
		return nil
	}

	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil {
		return fmt.Errorf("failed to open Discord session: %w", err)
	}
	if err := runtime.Open(ctx); err != nil {
		return fmt.Errorf("failed to open Discord session: %w", annotateDiscordSessionOpenError(err))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.musicRuntime != nil {
		if err := b.musicRuntime.Open(ctx); err != nil {
			return fmt.Errorf("failed to open music Discord session: %w", annotateDiscordSessionOpenError(err))
		}
	}
	if err := ctx.Err(); err != nil {
		return err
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

func shouldSuppressDiscordGatewayLog(level int, message string) bool {
	trimmed := strings.TrimSpace(message)
	if level == discordLogInformational {
		switch trimmed {
		case "called", "done", "exiting":
			return true
		}
	}

	if level == discordLogWarning && strings.HasPrefix(trimmed, "unknown event:") {
		if strings.Contains(trimmed, "Type: VOICE_CHANNEL_START_TIME_UPDATE") {
			return true
		}
		if strings.Contains(trimmed, "Type: VOICE_CHANNEL_STATUS_UPDATE") {
			return true
		}
	}

	return false
}

func (b *Bot) gatewayReadyCanceled() bool {
	b.startupMu.Lock()
	defer b.startupMu.Unlock()
	return b.backgroundContext().Err() != nil || (b.startupCtx != nil && b.startupCtx.Err() != nil)
}

func (b *Bot) handleReadyEvent(username, userID string, guildCount int) {
	if b.gatewayReadyCanceled() || b.closeGatewayOnReadyStorm("main") {
		return
	}

	b.rememberReadyBotUserID(userID)

	logger.Info("Bot logged in: %s (ID: %s)", username, userID)
	logger.Info("Number of connected servers: %d", guildCount)

	if err := b.initTTSDisgoVoiceManager(); err != nil {
		logger.Error("Failed to initialize disgo TTS voice manager: %v", err)
	}

	b.requestGatewayBootstrap(gatewayBootstrapReady)
}

func (b *Bot) runReadyBootstrap() {
	ctx := b.backgroundContext()
	if err := b.registerCommands(); err != nil {
		logger.Error("Failed to register commands: %v", err)
	}
	if ctx.Err() != nil {
		return
	}

	if err := b.loadPersistentData(); err != nil {
		if ctx.Err() != nil {
			return
		}
		logger.Error("Failed to load persistent data: %v", err)
		b.launchPersistentDataRecovery()
	}
	if ctx.Err() != nil {
		return
	}
	b.startExpiryWorker()
	b.startMusicNoticeRecoveryWorker()
	if err := b.reconcilePersistentMusicPanels(); err != nil {
		logger.Error("Failed to reconcile persistent music panels: %v", err)
	}
}

func (b *Bot) onResumed(event *discordResumed) {
	b.handleResumedEvent(event)
}

func (b *Bot) handleResumedEvent(event *discordResumed) {
	b.recordGatewayResumed("main")

	traceCount := 0
	if event != nil {
		traceCount = len(event.Trace)
	}
	logger.Info("Bot resumed Discord gateway session (trace entries: %d)", traceCount)

	b.requestGatewayBootstrap(gatewayBootstrapResumed)
}

func (b *Bot) runResumedBootstrap() {
	ctx := b.backgroundContext()
	b.logVoiceGatewayResumeDiagnostics()
	if ctx.Err() != nil {
		return
	}

	if err := b.reconcilePersistentMusicPanels(); err != nil {
		logger.Error("Failed to reload persistent music panels after resume: %v", err)
	}
	if ctx.Err() != nil || b.ttsAccessAutomaticReconcileDisabled() {
		return
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		logger.Error("Failed to reload persistent TTS access data after resume: %v", err)
	}
}

func persistentDataLoadInterrupted(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("persistent data load interrupted by shutdown: %w", err)
	}
	return nil
}

func (b *Bot) getAllEnabledChannels(ctx context.Context) ([]*models.Channel, error) {
	if b.getAllEnabledChannelsFn != nil {
		return b.getAllEnabledChannelsFn()
	}
	if b.db == nil {
		return nil, fmt.Errorf("database is unavailable")
	}
	return b.db.GetAllEnabledChannels(ctx)
}

func (b *Bot) seedInactiveActivityInventory(ctx context.Context) error {
	// Only the synthetic session hook can run without an inventory source.
	if b.sessionOpenFn != nil && b.db == nil && b.getAllEnabledChannelsFn == nil {
		return ctx.Err()
	}
	channels, err := b.getAllEnabledChannels(ctx)
	if err != nil {
		return err
	}
	fence := b.inactiveActivity
	if fence == nil {
		return fmt.Errorf("cleanup policy fence is unavailable")
	}

	b.persistentDataRecoveriesMux.Lock()
	defer b.persistentDataRecoveriesMux.Unlock()
	if err := registerInactiveActivityInventory(ctx, fence, channels); err != nil {
		return err
	}
	fence.mu.Lock()
	fence.startupInventorySeeded = true
	fence.mu.Unlock()
	return ctx.Err()
}

func registerInactiveActivityInventory(ctx context.Context, fence *inactiveActivityFence, channels []*models.Channel) error {
	for _, ch := range channels {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ch == nil || !ch.Enabled {
			continue
		}
		if _, err := normalizePersistedCleanupConfig(ch.Option, ch.Interval); err != nil {
			continue
		}
		if !fence.register(ch.GuildID, ch.ChannelID) {
			return fmt.Errorf("could not register cleanup policy for guild %q channel %q", ch.GuildID, ch.ChannelID)
		}
	}
	return ctx.Err()
}

func (b *Bot) registerInactiveActivityStartup(ctx context.Context, channels []*models.Channel) (bool, error) {
	fence := b.inactiveActivity
	if fence == nil {
		return false, nil
	}

	// READY and recovery can overlap. Only the first complete load opens the
	// fence. Never replay a seeded inventory: the fresh list can already be
	// stale relative to live policy setup or retirement.
	b.persistentDataRecoveriesMux.Lock()
	defer b.persistentDataRecoveriesMux.Unlock()
	fence.mu.Lock()
	ready, seeded := fence.ready, fence.startupInventorySeeded
	fence.mu.Unlock()
	if err := ctx.Err(); ready || err != nil {
		return seeded, err
	}
	if !seeded {
		// Direct bootstrap fixtures can load persistent data without Start.
		if err := registerInactiveActivityInventory(ctx, fence, channels); err != nil {
			return false, err
		}
	}
	fence.finishRegistration()
	// A pre-ready wake may have drained before any of this evidence could be
	// claimed. Wake recovery again before starting any restore or retirement.
	b.signalInactiveActivityRecovery()
	return seeded, nil
}

func (b *Bot) loadPersistentData() error {
	ctx := b.backgroundContext()
	if err := persistentDataLoadInterrupted(ctx); err != nil {
		return err
	}
	channels, err := b.getAllEnabledChannels(ctx)
	if err != nil {
		return fmt.Errorf("failed to get enabled channels: %w", err)
	}

	// A worker can become due as soon as it is restored. Finish registration
	// only after a complete READY-time read and before launching any restores.
	if err := persistentDataLoadInterrupted(ctx); err != nil {
		return err
	}
	seeded, err := b.registerInactiveActivityStartup(ctx, channels)
	if err != nil {
		return err
	}

	logger.Info("Found %d enabled channels in configuration", len(channels))

	for _, ch := range channels {
		if err := persistentDataLoadInterrupted(ctx); err != nil {
			return err
		}
		if ch == nil || !ch.Enabled {
			continue
		}
		if _, open := b.captureCleanupTopology(ch.GuildID + ":" + ch.ChannelID); !open {
			continue
		}
		normalizedMode, err := normalizePersistedCleanupConfig(ch.Option, ch.Interval)
		if err != nil {
			if strings.EqualFold(strings.TrimSpace(ch.Option), CleanupModeTimer) && ch.Interval > models.TimerCleanupMaximumIntervalSeconds {
				var retired bool
				var retireErr error
				if b.db != nil {
					retired, retireErr = b.retireTimerPolicyWithLifetime(ctx, *ch)
				} else {
					retired, retireErr = b.retirePersistedTimerCleanupConfigWithGeneration(ch.GuildID, ch.ChannelID, ch.Interval, ch.ConfigGeneration)
				}
				if retireErr != nil {
					logger.Warn("Failed to retire timer cleanup config for channel ID %s during startup: %v", ch.ChannelID, retireErr)
					continue
				}
				if retired {
					logger.Warn("Channel ID %s has a timer cleanup interval above the supported maximum, retired during startup: %v", ch.ChannelID, err)
				} else {
					logger.Warn("Channel ID %s has a timer cleanup interval above the supported maximum, skipping startup restore: %v", ch.ChannelID, err)
				}
				continue
			}
			logger.Warn("Skipping invalid cleanup config for channel ID %s: %v", ch.ChannelID, err)
			continue
		}
		// READY can see unmanaged writes or a first setup's provisional
		// registration. Only committed managed membership authorizes restore.
		if seeded && !b.inactiveActivity.hasManagedPolicy(ch.GuildID, ch.ChannelID) {
			logger.Warn("Skipping startup restore for unmanaged cleanup policy in guild %s channel %s", ch.GuildID, ch.ChannelID)
			continue
		}

		if normalizedMode == CleanupModeTimer {
			b.launchTimerStartupRestore(ch.GuildID, ch.ChannelID, 0)
			logger.Info("Channel loaded: ID=%s, mode: %s, interval: %s (scheduled expiry queue recovery)", ch.ChannelID, normalizedMode, formatIntervalForLog(ch.Interval))
			continue
		}

		if ch.PermissionSuspendedAt != nil {
			continue
		}
		// Exact retirement can outlive the lookup that authorized it. Keep
		// both under the tracked restore, off the startup load path.
		if ch.LastActivity == nil || ch.DeniedRetryAt != nil || b.usesExactInactivePolicyRetirement() {
			b.launchInactiveStartupRestoreSnapshot(ch.GuildID, ch.ChannelID, newInactiveStartupRestoreSnapshot(ch))
			continue
		}

		// Only the legacy nil-fence fixtures reach this inline inactive lookup.
		topology, open := b.captureCleanupTopology(fmt.Sprintf("%s:%s", ch.GuildID, ch.ChannelID))
		if !open {
			continue
		}
		validation := inactiveCleanupInstallValidation{ctx: ctx, topology: topology}
		channel, err := b.lookupInactiveStartupCleanupChannelTarget(ctx, ch.ChannelID)
		if interrupted := persistentDataLoadInterrupted(ctx); interrupted != nil {
			return interrupted
		}
		if !b.inactiveCleanupValidationCurrent(validation) {
			continue
		}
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
			snapshot := newInactiveStartupRestoreSnapshot(ch)
			if classifyDiscordRequestFailure(err) == discordRequestFailureAccessDenied {
				snapshot.observedDenial = ch
			}
			b.launchInactiveStartupRestoreSnapshot(ch.GuildID, ch.ChannelID, snapshot)
			continue
		}

		if ch.LastActivity == nil {
			continue
		}
		config, matches, restoreErr := b.currentInactiveSnapshotConfigForPolicy(ctx, channel.GuildID, channel.ID, ch.Interval, ch.LastActivity, ch.ConfigGeneration, ch.PolicyRevision)
		if interrupted := persistentDataLoadInterrupted(ctx); interrupted != nil {
			return interrupted
		}
		if restoreErr != nil {
			logger.Warn("Failed to validate inactive cleanup startup restore for channel %s, scheduling retry: %v", ch.ChannelID, restoreErr)
			b.launchInactiveStartupRestoreSnapshot(ch.GuildID, ch.ChannelID, newInactiveStartupRestoreSnapshot(ch))
			continue
		}
		if matches && b.restoreInactiveCleanupRuntimeIfMissingWithValidation(ctx, validation, channel, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision) {
			logger.Info("Channel loaded: %s (ID: %s), mode: %s, interval: %s", channel.Name, ch.ChannelID, normalizedMode, formatIntervalForLog(ch.Interval))
		}
	}

	if err := persistentDataLoadInterrupted(ctx); err != nil {
		return err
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
	messageID = strings.TrimSpace(messageID)
	snapshot := messageCreateRecoverySnapshot{messageID: messageID}
	if messageID != "" {
		occurredAt, err := messageSnowflakeTimestamp(messageID)
		if err == nil {
			occurredAt = normalizeTimestamp(occurredAt)
			snapshot.occurredAt = &occurredAt
		}
	}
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

func (b *Bot) onMessageCreate(m *discordMessageCreate) {
	b.handleMessageCreateRoutingHandles(
		newMessageCreateHandleWithIdentity(m, b.ownedBotUserID()),
		newMusicURLMessageHandle(m),
		newTTSIngressMessageHandle(m),
	)
}

func (b *Bot) handleMessageCreateRoutingHandles(activity messageCreateHandle, musicURL musicURLMessageHandle, tts ttsIngressMessageHandle) {
	if fence := b.inactiveActivity; fence != nil {
		b.admitInactiveGatewayActivity(fence, activity, musicURL, tts)
		return
	}
	if !b.handleMessageCreateActivityHandle(&activity) {
		return
	}
	guildID := strings.TrimSpace(activity.guildID)
	if _, candidate := musicURLCandidateQuery(musicURL); candidate {
		reservation, err := b.admitMessageRouting(guildID, nil)
		if err != nil {
			logger.Warn("event=%q outcome=%q guild_id=%q channel_id=%q message_id=%q error=%q", "message_routing", "routing_overload", guildID, activity.channelID, activity.messageID, err)
			return
		}
		b.handleMusicURLMessageIngressHandle(musicURL, func(config *models.MusicChannel, nonMusic bool) {
			if !nonMusic {
				reservation.resolve(nil)
				return
			}
			reservation.resolve(func() {
				b.handleMusicPanelMessageCreateRepositionWithConfigHandle(&activity, config)
				b.handleTTSIngressHandle(tts)
			})
		})
		return
	}
	err := b.handleOrdinaryMessageCreateRoutingHandles(activity, tts)
	if err != nil {
		logger.Warn("event=%q outcome=%q guild_id=%q channel_id=%q message_id=%q error=%q", "message_routing", "routing_overload", guildID, activity.channelID, activity.messageID, err)
	}
}

func (b *Bot) handleMusicPanelMessageCreateRepositionWithConfigHandle(handle *messageCreateHandle, config *models.MusicChannel) {
	if b == nil || handle == nil || handle.authorIsBot {
		return
	}
	guildID := strings.TrimSpace(handle.guildID)
	channelID := strings.TrimSpace(handle.channelID)
	messageID := strings.TrimSpace(handle.messageID)
	if guildID == "" || channelID == "" || messageID == "" || config == nil || !config.Enabled || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != channelID || config.PanelMessageID == nil {
		return
	}
	panelMessageID := strings.TrimSpace(*config.PanelMessageID)
	if panelMessageID == "" || !musicPanelMessageIsNewer(messageID, panelMessageID) {
		return
	}
	b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: guildID, recreate: true, delay: 250 * time.Millisecond})
}

func musicPanelMessageIsNewer(messageID, panelMessageID string) bool {
	messageSnowflake, err := snowflake.Parse(strings.TrimSpace(messageID))
	if err != nil || messageSnowflake == 0 {
		return false
	}
	panelSnowflake, err := snowflake.Parse(strings.TrimSpace(panelMessageID))
	if err != nil || panelSnowflake == 0 {
		return false
	}
	return messageSnowflake > panelSnowflake
}

type messageCreateHandle struct {
	source      *discordMessageCreate
	guildID     string
	channelID   string
	messageID   string
	authorID    string
	authorIsBot bool
	selfUserID  string
}

func newMessageCreateHandleWithIdentity(message *discordMessageCreate, selfUserID string) messageCreateHandle {
	return messageCreateHandle{
		source:      message,
		guildID:     messageCreateGuildID(message),
		channelID:   messageCreateChannelID(message),
		messageID:   messageCreateID(message),
		authorID:    messageCreateAuthorID(message),
		authorIsBot: messageCreateAuthorIsBot(message),
		selfUserID:  strings.TrimSpace(selfUserID),
	}
}

func (b *Bot) handleMessageCreateActivityHandle(handle *messageCreateHandle) bool {
	if handle == nil {
		return false
	}
	guildID := strings.TrimSpace(handle.guildID)
	channelID := strings.TrimSpace(handle.channelID)
	if guildID == "" {
		channel, err := b.getChannel(channelID)
		if err != nil {
			logger.Error("Failed to get channel: %v", err)
			return false
		}
		guildID = channelGuildID(channel)
		if guildID == "" {
			logger.Warn("Skipping message activity handling for channel %s because guild ID is unavailable", channelID)
			return false
		}
		handle.guildID = guildID
	}
	if handle.authorIsBot {
		selfUserID := strings.TrimSpace(handle.selfUserID)
		if selfUserID == "" {
			selfUserID = b.ownedBotUserID()
		}
		if selfUserID != "" && handle.authorID == selfUserID {
			return false
		}
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		b.launchMessageCreateRecovery(guildID, channelID, handle.messageID)
		return false
	} else if config != nil && config.Enabled {
		normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
		if err != nil {
			logger.Warn("Skipping message activity handling for channel ID %s: %v", channelID, err)
		} else {
			switch normalizedMode {
			case CleanupModeInactive:
				if handle.authorIsBot {
					break
				}
				logger.Debug("Message received in inactive cleanup channel %s, resetting timer", channelID)
				now := normalizeTimestamp(time.Now())
				if err := b.refreshInactiveLastActivity(guildID, channelID, &now); err != nil {
					logger.Error("Failed to update last activity: %v", err)
				}
			case CleanupModeTimer:
				b.enqueueGuardedTimerExpiry(guildID, channelID, handle.messageID, models.MessageExpirySourceUserMessage, config.Interval, config.ConfigGeneration, config.PolicyRevision)
			}
		}
	}
	return true
}

func (b *Bot) onVoiceStateUpdate(voiceState *discordVoiceStateUpdate) {
	if manager := b.getTTSDisgoVoiceManager(); manager != nil {
		if update, ok := convertDiscordVoiceStateUpdate(voiceState); ok {
			manager.HandleVoiceStateUpdate(update)
		}
	}
	handle := newLiveVoiceStateHandle(voiceState)
	if !handle.membershipChanged {
		return
	}
	b.disconnectTTSSessionIfBotLeftAloneHandle(handle)
	b.stopMusicSessionIfVoiceChannelHasNoHumansHandle(handle)
	b.tryHydrateAndScheduleLiveGuildTTSAccessReconcileHandle(handle)
}

type liveVoiceStateHandle struct {
	source            *discordVoiceStateUpdate
	guildID           string
	userID            string
	previousChannelID string
	currentChannelID  string
	membershipChanged bool
	member            *discordMember
}

func newLiveVoiceStateHandle(voiceState *discordVoiceStateUpdate) liveVoiceStateHandle {
	guildID := ""
	currentChannelID := ""
	if hasVoiceStateUpdateVoiceState(voiceState) {
		guildID = voiceStateUpdateGuildID(voiceState)
		currentChannelID = voiceStateUpdateChannelID(voiceState)
	}
	previousChannelID := ""
	membershipChanged := false
	if hasVoiceStateBeforeUpdate(voiceState) {
		if guildID == "" {
			guildID = voiceStateGuildID(voiceStateBeforeUpdate(voiceState))
		}
		previousChannelID = voiceStateChannelID(voiceStateBeforeUpdate(voiceState))
		membershipChanged = previousChannelID != currentChannelID
	} else if guildID != "" {
		membershipChanged = true
	}
	var member *discordMember
	if hasVoiceStateUpdateVoiceState(voiceState) {
		member = voiceStateUpdateMember(voiceState)
	}
	userID := ""
	if hasVoiceStateUpdateVoiceState(voiceState) {
		userID = voiceStateUpdateUserID(voiceState)
	} else if hasVoiceStateBeforeUpdate(voiceState) {
		userID = voiceStateUserID(voiceStateBeforeUpdate(voiceState))
	}

	return liveVoiceStateHandle{
		source:            voiceState,
		guildID:           guildID,
		userID:            userID,
		previousChannelID: previousChannelID,
		currentChannelID:  currentChannelID,
		membershipChanged: membershipChanged,
		member:            member,
	}
}

func (b *Bot) onVoiceServerUpdate(update *discordVoiceServerUpdate) {
	if update == nil {
		b.handleVoiceServerUpdateHandle(voiceServerUpdateHandle{})
		return
	}
	b.handleVoiceServerUpdateHandle(voiceServerUpdateHandle{
		guildID:  strings.TrimSpace(update.GuildID),
		token:    strings.TrimSpace(update.Token),
		endpoint: voiceServerUpdateEndpoint(update),
	})
}

type voiceServerUpdateHandle struct {
	guildID  string
	token    string
	endpoint *string
}

func (b *Bot) handleVoiceServerUpdateHandle(handle voiceServerUpdateHandle) {
	if manager := b.getTTSDisgoVoiceManager(); manager != nil {
		guildID, err := snowflake.Parse(strings.TrimSpace(handle.guildID))
		if err != nil || guildID == 0 {
			return
		}
		manager.HandleVoiceServerUpdate(disgogateway.EventVoiceServerUpdate{
			GuildID:  guildID,
			Token:    strings.TrimSpace(handle.token),
			Endpoint: handle.endpoint,
		})
	}
}

func voiceServerUpdateEndpoint(update *discordVoiceServerUpdate) *string {
	if update == nil {
		return nil
	}
	endpoint := strings.TrimSpace(update.Endpoint)
	if endpoint == "" {
		return nil
	}
	return &endpoint
}

func convertDiscordVoiceStateUpdate(update *discordVoiceStateUpdate) (disgogateway.EventVoiceStateUpdate, bool) {
	if update == nil || update.VoiceState == nil {
		return disgogateway.EventVoiceStateUpdate{}, false
	}
	guildID, err := snowflake.Parse(strings.TrimSpace(update.GuildID))
	if err != nil || guildID == 0 {
		return disgogateway.EventVoiceStateUpdate{}, false
	}
	userID, err := snowflake.Parse(strings.TrimSpace(update.UserID))
	if err != nil || userID == 0 {
		return disgogateway.EventVoiceStateUpdate{}, false
	}
	var channelID *snowflake.ID
	if trimmedChannelID := strings.TrimSpace(update.ChannelID); trimmedChannelID != "" {
		parsedChannelID, parseErr := snowflake.Parse(trimmedChannelID)
		if parseErr != nil || parsedChannelID == 0 {
			return disgogateway.EventVoiceStateUpdate{}, false
		}
		channelID = &parsedChannelID
	}
	return disgogateway.EventVoiceStateUpdate{
		VoiceState: disgodiscord.VoiceState{
			GuildID:   guildID,
			ChannelID: channelID,
			UserID:    userID,
			SessionID: strings.TrimSpace(update.SessionID),
		},
	}, true
}

func (b *Bot) tryHydrateAndScheduleLiveGuildTTSAccessReconcileHandle(handle liveVoiceStateHandle) {
	if b.ttsAccessAutomaticReconcileDisabled() {
		return
	}
	guildID := strings.TrimSpace(handle.guildID)
	if guildID == "" {
		return
	}
	if strings.TrimSpace(handle.currentChannelID) == "" {
		b.discardLiveTTSAccessMemberRefresh(guildID, handle.userID)
	}
	shouldSchedule, shouldHydrate, err := b.shouldScheduleLiveGuildTTSAccessReconcile(guildID)
	if err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventAccess, ttsLogOutcomeFailure, ttsLogReasonConfigLookupFailed, mergeTTSLogFields(ttsAccessVoiceStateLogFields(handle), ttsLogErrorDiagnosticFields(err)))
		logger.Warn("Failed to load TTS access config for guild %s before live voice-state reconcile; scheduling retry with backoff: %v", guildID, err)
		if strings.TrimSpace(handle.currentChannelID) != "" && strings.TrimSpace(handle.userID) != "" {
			b.queueLiveTTSAccessMemberRefresh(handle)
		}
		b.scheduleGuildTTSAccessReconcile(guildID)
		return
	}
	if !shouldSchedule {
		logTTSEvent(ttsLogLevelDebug, ttsLogEventAccess, ttsLogOutcomeSkipped, ttsLogReasonConfigInactive, ttsAccessVoiceStateLogFields(handle))
		return
	}

	if shouldHydrate {
		b.queueLiveTTSAccessMemberRefresh(handle)
	}
	logTTSEvent(ttsLogLevelInfo, ttsLogEventAccess, ttsLogOutcomeScheduled, ttsLogReasonVoiceMembershipChanged, ttsAccessVoiceStateLogFields(handle))
	b.scheduleGuildTTSAccessReconcile(guildID)
}

func (b *Bot) hydrateLiveTTSAccessVoiceStateMemberHandle(handle liveVoiceStateHandle) (*discordMember, error) {
	guildID := strings.TrimSpace(handle.guildID)
	userID := strings.TrimSpace(handle.userID)
	channelID := strings.TrimSpace(handle.currentChannelID)
	if guildID == "" || userID == "" || channelID == "" {
		return nil, nil
	}

	if !b.hasOwnedDiscordState() {
		return nil, nil
	}

	var hydratedMember *discordMember
	var err error
	if b.getGuildMemberFn != nil {
		hydratedMember, err = b.getGuildMemberFn(guildID, userID)
	} else {
		runtime := b.resolveDiscordRuntime()
		if runtime == nil {
			err = fmt.Errorf("discord runtime is unavailable")
		} else if freshRuntime, ok := runtime.(discordFreshGuildMemberRuntime); ok {
			hydratedMember, err = freshRuntime.GuildMemberFresh(guildID, userID)
		} else {
			hydratedMember, err = runtime.GuildMember(guildID, userID)
		}
	}
	if err != nil {
		if !isDiscordRESTErrorCode(err, discordErrCodeUnknownMember) {
			logger.Warn("Failed to hydrate live TTS voice-state member %s in guild %s before reconcile: %v", userID, guildID, err)
			return nil, err
		}
		return nil, nil
	}
	if hydratedMember == nil || !memberHasIdentity(hydratedMember) {
		return nil, fmt.Errorf("discord returned an invalid member for live TTS access refresh in guild %s user %s", guildID, userID)
	}
	return hydratedMember, nil
}

type liveTTSAccessMemberRefreshKey struct {
	guildID string
	userID  string
}

func (b *Bot) queueLiveTTSAccessMemberRefresh(handle liveVoiceStateHandle) {
	if b == nil {
		return
	}
	guildID := strings.TrimSpace(handle.guildID)
	userID := strings.TrimSpace(handle.userID)
	if guildID == "" || userID == "" {
		return
	}
	key := liveTTSAccessMemberRefreshKey{guildID: guildID, userID: userID}
	b.liveTTSAccessMemberRefreshesMux.Lock()
	defer b.liveTTSAccessMemberRefreshesMux.Unlock()

	if b.liveTTSAccessMemberRefreshes == nil {
		b.liveTTSAccessMemberRefreshes = make(map[liveTTSAccessMemberRefreshKey]*liveVoiceStateHandle)
	}
	b.liveTTSAccessMemberRefreshes[key] = &handle
}

func (b *Bot) discardLiveTTSAccessMemberRefresh(guildID, userID string) {
	key := liveTTSAccessMemberRefreshKey{guildID: strings.TrimSpace(guildID), userID: strings.TrimSpace(userID)}
	if key.guildID == "" || key.userID == "" {
		return
	}
	b.liveTTSAccessMemberRefreshesMux.Lock()
	delete(b.liveTTSAccessMemberRefreshes, key)
	b.liveTTSAccessMemberRefreshesMux.Unlock()
}

func (b *Bot) pendingLiveTTSAccessMemberRefreshes(guildID string) []*liveVoiceStateHandle {
	guildID = strings.TrimSpace(guildID)
	if b == nil || guildID == "" {
		return nil
	}
	b.liveTTSAccessMemberRefreshesMux.Lock()
	defer b.liveTTSAccessMemberRefreshesMux.Unlock()

	handles := make([]*liveVoiceStateHandle, 0)
	for key, handle := range b.liveTTSAccessMemberRefreshes {
		if key.guildID == guildID {
			handles = append(handles, handle)
		}
	}
	return handles
}

type liveTTSAccessFreshMember struct {
	member         *discordMember
	cachedRoles    []string
	voiceChannelID string
	failedRefresh  *liveVoiceStateHandle
}

func (b *Bot) refreshPendingLiveTTSAccessMembers(guildID string, freshMembers map[string]liveTTSAccessFreshMember) error {
	// Failed snapshots protect only their own member during reconciliation.
	// Clear them before the next attempt so retained requests are retried.
	for userID, fresh := range freshMembers {
		if fresh.failedRefresh != nil {
			delete(freshMembers, userID)
		}
	}
	var refreshErr error
	for {
		handles := b.pendingLiveTTSAccessMemberRefreshes(guildID)
		if len(handles) == 0 {
			return nil
		}
		attempted := false
		for _, handle := range handles {
			if fresh := freshMembers[handle.userID]; fresh.failedRefresh == handle {
				continue
			}
			attempted = true
			config, err := b.getTTSChannelConfig(guildID)
			if err != nil {
				return &retryableTTSAccessConfigLookupError{guildID: guildID, err: err}
			}
			if active, _, _ := activeTTSAccessConfigIDs(config); !active {
				key := liveTTSAccessMemberRefreshKey{guildID: strings.TrimSpace(handle.guildID), userID: strings.TrimSpace(handle.userID)}
				b.liveTTSAccessMemberRefreshesMux.Lock()
				if b.liveTTSAccessMemberRefreshes[key] == handle {
					delete(b.liveTTSAccessMemberRefreshes, key)
				}
				b.liveTTSAccessMemberRefreshesMux.Unlock()
				continue
			}
			beforeMember := b.cachedLiveTTSAccessMember(guildID, handle.userID)
			beforeRoles := append([]string(nil), memberRoleIDs(beforeMember)...)
			member, err := b.hydrateLiveTTSAccessVoiceStateMemberHandle(*handle)
			key := liveTTSAccessMemberRefreshKey{guildID: strings.TrimSpace(handle.guildID), userID: strings.TrimSpace(handle.userID)}
			b.liveTTSAccessMemberRefreshesMux.Lock()
			if b.liveTTSAccessMemberRefreshes[key] != handle {
				b.liveTTSAccessMemberRefreshesMux.Unlock()
				continue
			}
			if !slices.Equal(beforeRoles, memberRoleIDs(b.cachedLiveTTSAccessMember(guildID, handle.userID))) {
				b.liveTTSAccessMemberRefreshes[key] = &liveVoiceStateHandle{guildID: handle.guildID, userID: handle.userID, currentChannelID: handle.currentChannelID}
				b.liveTTSAccessMemberRefreshesMux.Unlock()
				return &retryableLiveTTSAccessMemberRefreshError{guildID: guildID, err: fmt.Errorf("member roles changed during refresh")}
			}
			if err != nil {
				freshMembers[key.userID] = liveTTSAccessFreshMember{cachedRoles: beforeRoles, voiceChannelID: handle.currentChannelID, failedRefresh: handle}
				b.liveTTSAccessMemberRefreshesMux.Unlock()
				if refreshErr == nil {
					refreshErr = &retryableLiveTTSAccessMemberRefreshError{guildID: guildID, err: err}
				}
				continue
			}
			if freshMembers != nil {
				freshMembers[key.userID] = liveTTSAccessFreshMember{member: member, cachedRoles: beforeRoles, voiceChannelID: handle.currentChannelID}
			}
			delete(b.liveTTSAccessMemberRefreshes, key)
			b.liveTTSAccessMemberRefreshesMux.Unlock()
			if member != nil {
				logTTSEvent(ttsLogLevelInfo, ttsLogEventAccess, ttsLogOutcomeSuccess, ttsLogReasonMemberHydrated, ttsAccessVoiceStateLogFields(*handle))
			}
		}
		if !attempted {
			return refreshErr
		}
	}
}

func (b *Bot) cachedLiveTTSAccessMember(guildID, userID string) *discordMember {
	cache := b.resolveDiscordStateCache()
	if cached, ok := cache.(interface {
		MemberCached(guildID, userID string) (*discordMember, error)
	}); ok {
		member, _ := cached.MemberCached(guildID, userID)
		return member
	}
	return b.ownedGuildMemberState(guildID, userID)
}

type liveTTSAccessFreshMembersContextKey struct{}

func (b *Bot) checkPendingLiveTTSAccessMemberRefreshes(ctx context.Context, guildID string) error {
	freshMembers, ok := ctx.Value(liveTTSAccessFreshMembersContextKey{}).(map[string]liveTTSAccessFreshMember)
	if !ok {
		return nil
	}
	for userID, fresh := range freshMembers {
		if !slices.Equal(fresh.cachedRoles, memberRoleIDs(b.cachedLiveTTSAccessMember(guildID, userID))) {
			channelID := ""
			for _, voiceState := range guildVoiceStates(b.ownedGuildState(guildID)) {
				if voiceStateUserID(voiceState) == userID {
					channelID = voiceStateChannelID(voiceState)
					break
				}
			}
			if channelID != "" {
				b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: channelID})
			}
			delete(freshMembers, userID)
		}
	}
	for _, handle := range b.pendingLiveTTSAccessMemberRefreshes(guildID) {
		// A failed lookup defers only this exact request. A replacement event
		// must still fence mutations until its newer snapshot is processed.
		if fresh := freshMembers[handle.userID]; fresh.failedRefresh != handle {
			return &retryableLiveTTSAccessMemberRefreshError{guildID: guildID, err: errTTSAccessRefreshQueued}
		}
	}
	return nil
}

func (b *Bot) disconnectTTSSessionIfBotLeftAloneHandle(handle liveVoiceStateHandle) {
	guildID := strings.TrimSpace(handle.guildID)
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

	previousChannelID, currentChannelID := handle.previousChannelID, handle.currentChannelID
	isConnectedOrPlaying := state == ttsSessionStateConnected || state == ttsSessionStatePlaying
	selfUserID := b.ownedBotUserID()
	updatedUserID := strings.TrimSpace(handle.userID)
	if selfUserID != "" && updatedUserID == selfUserID && currentChannelID != targetVoiceChannelID && (previousChannelID == targetVoiceChannelID || isConnectedOrPlaying) {
		if manager.suppressesSelfVoiceLeave(guildID) {
			return
		}
		manager.CancelGuildWithReason(guildID, ttsSessionClearReasonBotAloneDisconnect)
		return
	}
	if previousChannelID != targetVoiceChannelID && currentChannelID != targetVoiceChannelID {
		return
	}
	if !isConnectedOrPlaying {
		return
	}
	if !b.ttsVoiceChannelHasOnlyBot(guildID, targetVoiceChannelID) {
		return
	}

	manager.CancelGuildWithReason(guildID, ttsSessionClearReasonBotAloneDisconnect)
}
func (b *Bot) musicVoiceChannelHasOnlyBots(guildID, channelID string) bool {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	if guildID == "" || channelID == "" || b == nil {
		return false
	}

	guild := b.ownedGuildState(guildID)
	if guild == nil {
		return false
	}

	musicBotUserID := b.readyMusicBotUserIDSnapshot()
	if musicBotUserID == "" {
		musicBotUserID = b.ownedBotUserID()
	}
	musicBotPresent := false
	for _, voiceState := range guildVoiceStates(guild) {
		if voiceState == nil || voiceStateChannelID(voiceState) != channelID {
			continue
		}
		userID := voiceStateUserID(voiceState)
		if userID == "" {
			return false
		}
		if musicBotUserID != "" && userID == musicBotUserID {
			musicBotPresent = true
			continue
		}
		member, unresolved, err := b.cachedGuildMemberForTTSAccess(guildID, voiceState, false)
		if err != nil || unresolved || !memberHasUser(member) {
			return false
		}
		if !memberUserIsBot(member) {
			return false
		}
		if musicBotUserID == "" || userID == musicBotUserID {
			musicBotPresent = true
		}
	}

	return musicBotPresent
}

func (b *Bot) ttsVoiceChannelHasOnlyBot(guildID, channelID string) bool {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	if guildID == "" || channelID == "" {
		return false
	}

	selfUserID := b.ownedBotUserID()
	if selfUserID == "" {
		return false
	}

	guild := b.ownedGuildState(guildID)
	if guild == nil {
		return false
	}

	botPresent := false
	for _, voiceState := range guildVoiceStates(guild) {
		if voiceState == nil || voiceStateChannelID(voiceState) != channelID {
			continue
		}
		if voiceStateUserID(voiceState) == selfUserID {
			botPresent = true
			break
		}
	}
	if !botPresent {
		return false
	}

	for _, voiceState := range guildVoiceStates(guild) {
		if voiceState == nil || voiceStateChannelID(voiceState) != channelID {
			continue
		}

		userID := voiceStateUserID(voiceState)
		if userID == "" {
			continue
		}
		if userID == selfUserID {
			continue
		}

		member, unresolved, err := b.cachedGuildMemberForTTSAccess(guildID, voiceState, false)
		if err != nil || unresolved || !memberHasUser(member) {
			return false
		}
		if !memberUserIsBot(member) {
			return false
		}
	}

	return true
}

func (b *Bot) onGuildCreate(guild *discordGuildCreate) {
	if !hasGuildCreateGuild(guild) {
		return
	}
	b.handleGuildSnapshotEvent(guildID(guildCreateGuild(guild)), guildCreateGuild(guild))
}

func (b *Bot) handleGuildSnapshotEvent(guildID string, snapshot *discordGuild) {
	if b.ttsAccessAutomaticReconcileDisabled() {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}
	b.ttsAccessInterestedGuildsMux.RLock()
	shouldSchedule := true
	if b.ttsAccessInterestedGuildsReady {
		state := b.ttsAccessInterestedGuilds[guildID]
		shouldSchedule = state.configInterestStale || state.hasConfig || state.hasTrackedGrant
	}
	b.ttsAccessInterestedGuildsMux.RUnlock()
	if !shouldSchedule {
		return
	}
	if snapshot != nil {
		b.scheduleGuildTTSAccessSnapshotReconcile(guildID, snapshot)
		return
	}
	b.scheduleGuildTTSAccessStartupReconcile(guildID)
}

func (b *Bot) shouldScheduleLiveGuildTTSAccessReconcile(guildID string) (bool, bool, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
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

func (b *Bot) getChannelConfig(guildID, channelID string) (*models.Channel, error) {
	if b.getChannelConfigFn != nil {
		return b.getChannelConfigFn(guildID, channelID)
	}
	if b.db == nil {
		return nil, nil
	}

	return b.db.GetChannelConfig(guildID, channelID)
}

func (b *Bot) getTimerRecoveryChannelConfig(ctx context.Context, guildID, channelID string, scope timerQueueRecoveryScope) (*models.Channel, error) {
	if scope.isScoped() && b.getScopedTimerChannelConfigFn != nil {
		return b.getScopedTimerChannelConfigFn(ctx, guildID, channelID)
	}
	if b.getChannelConfigFn == nil && b.db != nil {
		return b.db.GetChannelConfigContext(ctx, guildID, channelID)
	}
	return b.getChannelConfig(guildID, channelID)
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
	var voice *models.TTSUserVoice
	var err error
	if b.loadTTSUserVoiceUncachedFn != nil {
		voice, err = b.loadTTSUserVoiceUncachedFn(guildID, userID)
	} else if b.db == nil {
		voice = nil
	} else {
		voice, err = b.db.GetTTSUserVoice(guildID, userID)
	}
	if err != nil {
		return nil, err
	}
	b.ttsUserVoiceCache.set(guildID, userID, voice)
	return cloneTTSUserVoice(voice), nil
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

func (b *Bot) upsertMusicChannelID(guildID, channelID string) error {
	if b.upsertMusicChannelIDFn != nil {
		return b.upsertMusicChannelIDFn(guildID, channelID)
	}
	if b.db == nil {
		return fmt.Errorf("database is unavailable")
	}

	_, err := b.db.UpsertMusicChannelID(guildID, channelID)
	return err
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

func (b *Bot) getTTSDisgoVoiceManager() disgovoice.Manager {
	if b == nil {
		return nil
	}

	b.ttsDisgoVoiceManagerMux.Lock()
	defer b.ttsDisgoVoiceManagerMux.Unlock()

	return b.ttsDisgoVoiceManager
}

func (b *Bot) initTTSDisgoVoiceManager() error {
	if b == nil {
		return errTTSDisgoVoiceManagerUnavailable
	}

	b.ttsDisgoVoiceManagerMux.Lock()
	defer b.ttsDisgoVoiceManagerMux.Unlock()

	if b.ttsDisgoVoiceManager != nil {
		return nil
	}
	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil || runtime == nil {
		return errTTSDisgoVoiceManagerUnavailable
	}
	voiceSession := newDisgoVoiceGatewaySessionFromRuntime(runtime)
	if voiceSession == nil {
		return errTTSDisgoVoiceManagerUnavailable
	}
	selfUserID := b.ownedBotUserID()
	if selfUserID == "" {
		return errTTSDisgoVoiceManagerUnavailable
	}
	manager, err := disgovoice.NewManager(
		voiceSession,
		selfUserID,
		disgovoice.WithConnectionOwner(disgovoice.ConnectionOwnerTTS),
		disgovoice.WithGatewayCloseDiagnosticsObserver(b.logTTSVoiceGatewayCloseDiagnostics),
		disgovoice.WithLogger(newDisgoLoggerWithVoiceGatewayCloseObserver(b.configuredDiscordLogLevel(), b.logVoiceGatewayCloseDiagnosticsFromDependencyLog)),
	)
	if err != nil {
		return err
	}
	b.ttsDisgoVoiceManager = manager
	return nil
}

func (b *Bot) shutdownTTSDisgoVoiceManager(ctx context.Context) {
	if b == nil {
		return
	}

	b.ttsDisgoVoiceManagerMux.Lock()
	manager := b.ttsDisgoVoiceManager
	b.ttsDisgoVoiceManager = nil
	b.ttsDisgoVoiceManagerMux.Unlock()

	if manager != nil {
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
	if receipt == nil {
		return nil
	}
	normalizedReceipt := *receipt
	normalizedReceipt.GuildID = strings.TrimSpace(normalizedReceipt.GuildID)
	normalizedReceipt.UserID = strings.TrimSpace(normalizedReceipt.UserID)
	normalizedReceipt.RoleID = strings.TrimSpace(normalizedReceipt.RoleID)
	if normalizedReceipt.GuildID == "" || normalizedReceipt.UserID == "" || normalizedReceipt.RoleID == "" {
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
			receipts[idx] = &normalizedReceipt
			updated = true
			break
		}
	}
	if !updated {
		receipts = append(receipts, &normalizedReceipt)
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
	b.ttsAccessInterestedGuildsMux.Lock()
	b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	b.ttsAccessInterestedGuildsReady = false
	b.ttsAccessInterestedGuildsMux.Unlock()

	var configs []*models.TTSChannel
	var err error
	if b.listAllTTSChannelConfigsFn != nil {
		configs, err = b.listAllTTSChannelConfigsFn()
	} else if b.db == nil {
		configs = nil
	} else {
		configs, err = b.db.ListAllTTSChannelConfigs()
	}
	if err != nil {
		return fmt.Errorf("failed to list TTS access configs: %w", err)
	}
	var grantGuildIDs []string
	if b.listAllTTSRoleGrantGuildIDsFn != nil {
		grantGuildIDs, err = b.listAllTTSRoleGrantGuildIDsFn()
	} else if b.db == nil {
		grantGuildIDs = nil
	} else {
		grantGuildIDs, err = b.db.ListAllTTSRoleGrantGuildIDs()
	}
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant guild IDs: %w", err)
	}
	var recoveryGuildIDs []string
	if b.listAllTTSRoleGrantRecoveryGuildIDsFn != nil {
		recoveryGuildIDs, err = b.listAllTTSRoleGrantRecoveryGuildIDsFn()
	} else if b.db == nil {
		recoveryGuildIDs = nil
	} else {
		recoveryGuildIDs, err = b.db.ListAllTTSRoleGrantRecoveryGuildIDs()
	}
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant recovery guild IDs: %w", err)
	}
	var receiptGuildIDs []string
	if b.listAllTTSRoleGrantReceiptGuildIDsFn != nil {
		receiptGuildIDs, err = b.listAllTTSRoleGrantReceiptGuildIDsFn()
	} else if b.db == nil {
		receiptGuildIDs = nil
	} else {
		receiptGuildIDs, err = b.db.ListAllTTSRoleGrantReceiptGuildIDs()
	}
	if err != nil {
		return fmt.Errorf("failed to list TTS role grant receipt guild IDs: %w", err)
	}
	var journalGuildIDs []string
	if b.listAllTTSRoleGrantJournalGuildIDsFn != nil {
		journalGuildIDs, err = b.listAllTTSRoleGrantJournalGuildIDsFn()
	} else {
		b.ttsRoleGrantJournalMux.Lock()
		receipts, readErr := readTTSRoleGrantJournal(ttsRoleGrantJournalPath())
		b.ttsRoleGrantJournalMux.Unlock()
		if readErr != nil {
			err = readErr
		} else {
			set := make(map[string]struct{})
			journalGuildIDs = make([]string, 0)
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
				journalGuildIDs = append(journalGuildIDs, guildID)
			}
		}
	}
	if err != nil {
		logger.Warn("Failed to list TTS role grant journal guild IDs during persistent load; continuing without journal fallback markers: %v", err)
		journalGuildIDs = nil
	}
	interestedGuilds := buildTTSAccessInterestedGuilds(configs, grantGuildIDs, recoveryGuildIDs, receiptGuildIDs, journalGuildIDs)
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
	return b.reconcileGuildTTSAccessWithContextAndSkipSet(b.backgroundContext(), guildID, allowTrackedGrantCleanup, nil)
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
	desiredMembers := make(map[string]*discordMember)
	unresolvedDesiredUsers := make(map[string]struct{})
	desiredMemberResolutionIncomplete := false
	if active {
		desiredMembers, unresolvedDesiredUsers, _, desiredMemberResolutionIncomplete, err = b.computeDesiredTTSAccessMembers(ctx, guildID, externalBotUserID)
		if err != nil {
			if stdErrors.Is(err, errTTSAccessCachedGuildStateUnavailable) {
				if guild, guildErr := b.resolvedStateGuild(guildID); guildErr == nil && guild != nil {
					return &retryableTTSAccessMemberResolutionError{guildID: guildID}
				}
				runtime := b.resolveDiscordRuntime()
				if runtime != nil {
					if _, guildErr := runtime.Guild(guildID); isDiscordRESTErrorCode(guildErr, discordErrCodeUnknownGuild) {
						active = false
					} else {
						return &retryableTTSAccessMemberResolutionError{guildID: guildID}
					}
				} else {
					return &retryableTTSAccessMemberResolutionError{guildID: guildID}
				}
			} else {
				return err
			}
		}
		if active {
			logTTSEvent(ttsLogLevelInfo, ttsLogEventAccess, ttsLogOutcomeSuccess, ttsLogReasonCandidateSnapshot, ttsAccessReconcileLogFields(guildID, externalBotUserID, chatRoleID, desiredMembers, len(unresolvedDesiredUsers), desiredMemberResolutionIncomplete))
		}
	}
	if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
		return err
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
			if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
				return err
			}
			if freshMembers, ok := ctx.Value(liveTTSAccessFreshMembersContextKey{}).(map[string]liveTTSAccessFreshMember); ok {
				if fresh := freshMembers[userID]; fresh.failedRefresh != nil {
					continue
				}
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
				if existingGrant == nil {
					logTTSEvent(ttsLogLevelInfo, ttsLogEventAccess, ttsLogOutcomeSkipped, ttsLogReasonManualRoleAlreadyPresent, ttsAccessRoleLogFields(guildID, userID, chatRoleID, "", "resolved", nil))
				}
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
			if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
				return err
			}
			memberResolution := "resolved"
			if unresolved {
				memberResolution = "unresolved"
			}
			logTTSEvent(ttsLogLevelInfo, ttsLogEventAccess, ttsLogOutcomeScheduled, ttsLogReasonRoleAddAttempt, ttsAccessRoleLogFields(guildID, userID, chatRoleID, existingGrant.State, memberResolution, nil))
			if err := b.addMemberRole(guildID, userID, chatRoleID); err != nil {
				logTTSEvent(ttsLogLevelWarn, ttsLogEventAccess, ttsLogOutcomeFailure, ttsLogReasonRoleAddFailure, ttsAccessRoleLogFields(guildID, userID, chatRoleID, existingGrant.State, memberResolution, ttsLogErrorDiagnosticFields(err)))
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
			if freshMembers, ok := ctx.Value(liveTTSAccessFreshMembersContextKey{}).(map[string]liveTTSAccessFreshMember); ok {
				if fresh, exists := freshMembers[userID]; exists {
					observed := append([]string(nil), memberRoleIDs(b.cachedLiveTTSAccessMember(guildID, userID))...)
					observedSorted := slices.Clone(observed)
					expected := append(append([]string(nil), fresh.cachedRoles...), chatRoleID)
					slices.Sort(observedSorted)
					slices.Sort(expected)
					if slices.Equal(observedSorted, expected) {
						fresh.cachedRoles = observed
						freshMembers[userID] = fresh
					}
				}
			}
			logTTSEvent(ttsLogLevelInfo, ttsLogEventAccess, ttsLogOutcomeSuccess, ttsLogReasonRoleAddSuccess, ttsAccessRoleLogFields(guildID, userID, chatRoleID, existingGrant.State, memberResolution, nil))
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
		if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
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
		if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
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
	if active {
		logTTSEvent(ttsLogLevelInfo, ttsLogEventAccess, ttsLogOutcomeSuccess, ttsLogReasonReconcileCompleted, ttsAccessReconcileLogFields(guildID, externalBotUserID, chatRoleID, desiredMembers, len(unresolvedDesiredUsers), desiredMemberResolutionIncomplete))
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

func (b *Bot) resolveDiscordRuntime() discordRuntime {
	return b.runtime
}

func (b *Bot) rememberReadyBotUserID(userID string) {
	if b == nil {
		return
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return
	}
	b.readyBotUserIDMux.Lock()
	b.readyBotUserID = userID
	b.readyBotUserIDMux.Unlock()
}

func (b *Bot) readyBotUserIDSnapshot() string {
	if b == nil {
		return ""
	}
	b.readyBotUserIDMux.RLock()
	defer b.readyBotUserIDMux.RUnlock()
	return strings.TrimSpace(b.readyBotUserID)
}

func (b *Bot) resolvedApplicationID() string {
	// Prefer the real Discord application ID for application-scoped operations
	// like global command registration. Fall back to the resolved bot identity
	// only to preserve ready-time/runtime continuity in older seams that do not
	// surface ApplicationID directly.
	runtime := b.resolveDiscordRuntime()
	if disgoRuntime, ok := runtime.(*disgoRuntime); ok && disgoRuntime != nil && disgoRuntime.client != nil && disgoRuntime.client.ApplicationID != 0 {
		return disgoRuntime.client.ApplicationID.String()
	}
	return b.resolvedBotUserID()
}

func (b *Bot) ownedDiscordRuntimeOrError() (discordRuntime, error) {
	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		return nil, fmt.Errorf("discord runtime is unavailable")
	}
	return runtime, nil
}

func (b *Bot) ownedGuardedCleanupMessageRuntime() (discordGuardedCleanupMessageRuntime, error) {
	runtime, ok := b.resolveDiscordRuntime().(discordGuardedCleanupMessageRuntime)
	if !ok {
		return nil, fmt.Errorf("guarded Discord cleanup message runtime is unavailable")
	}
	return runtime, nil
}

func (b *Bot) resolveDiscordStateCache() discordStateCache {
	return b.stateCache
}

func (b *Bot) ownedDiscordStateCacheOrError() (discordStateCache, error) {
	cache := b.resolveDiscordStateCache()
	if cache == nil {
		return nil, fmt.Errorf("discord state is unavailable")
	}
	return cache, nil
}

func (b *Bot) resolvedStateGuild(guildID string) (*discordGuild, error) {
	cache := b.resolveDiscordStateCache()
	if cache == nil {
		return nil, errDiscordStateNotFound
	}
	return cache.Guild(guildID)
}

func (b *Bot) resolvedStateMember(guildID, userID string) (*discordMember, error) {
	cache := b.resolveDiscordStateCache()
	if cache == nil {
		return nil, errDiscordStateNotFound
	}
	return cache.Member(guildID, userID)
}

func (b *Bot) botHasGuildPermission(guildID string, member *discordMember, permission int64) (bool, error) {
	if !memberHasIdentity(member) {
		return false, fmt.Errorf("bot member is unavailable")
	}

	guild, err := b.resolvedStateGuild(guildID)
	if err != nil || guild == nil {
		runtime := b.resolveDiscordRuntime()
		if runtime == nil {
			return false, fmt.Errorf("failed to resolve guild %s while checking bot permissions: %w", guildID, fmt.Errorf("discord runtime is unavailable"))
		}
		guild, err = runtime.Guild(guildID)
		if err != nil {
			return false, fmt.Errorf("failed to resolve guild %s while checking bot permissions: %w", guildID, err)
		}
	}
	if guildOwnerID(guild) != "" && guildOwnerID(guild) == memberUserID(member) {
		return true, nil
	}

	guildRoles := guildRoles(guild)
	if len(guildRoles) == 0 {
		if b.getGuildRolesFn != nil {
			var err error
			guildRoles, err = b.getGuildRolesFn(guildID)
			if err != nil {
				return false, fmt.Errorf("failed to resolve guild roles for guild %s while checking bot permissions: %w", guildID, err)
			}
		} else {
			runtime := b.resolveDiscordRuntime()
			if runtime == nil {
				return false, fmt.Errorf("failed to resolve guild roles for guild %s while checking bot permissions: %w", guildID, fmt.Errorf("discord runtime is unavailable"))
			}
			var err error
			guildRoles, err = runtime.GuildRoles(guildID)
			if err != nil {
				return false, fmt.Errorf("failed to resolve guild roles for guild %s while checking bot permissions: %w", guildID, err)
			}
		}
	}
	rolesByID := make(map[string]*discordRole, len(guildRoles))
	for _, role := range guildRoles {
		if role != nil && strings.TrimSpace(role.ID) != "" {
			rolesByID[strings.TrimSpace(role.ID)] = role
		}
	}

	permissions := int64(0)
	for _, memberRoleID := range memberRoleIDs(member) {
		memberRole := rolesByID[strings.TrimSpace(memberRoleID)]
		if memberRole == nil {
			var err error
			memberRole, err = b.resolveGuildRole(guildID, memberRoleID)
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
	if permissions&discordPermissionAdministrator != 0 {
		return true, nil
	}

	return permissions&permission == permission, nil
}

func (b *Bot) canAssignRole(guildID string, role *discordRole) (bool, bool, error) {
	if role == nil {
		return false, false, fmt.Errorf("role is nil")
	}

	botUserID := b.resolvedBotUserID()
	if botUserID == "" {
		return false, false, fmt.Errorf("bot user is unavailable")
	}
	var member *discordMember
	var cachedMember *discordMember
	if cached, err := b.resolvedStateMember(guildID, botUserID); err == nil && memberHasAssignedRoles(cached) {
		member = cached
	} else if err == nil && cached != nil {
		cachedMember = cached
	}
	if member == nil {
		if guild, err := b.resolvedStateGuild(guildID); err == nil && guild != nil {
			for _, guildMember := range guildMembers(guild) {
				if memberMatchesUserID(guildMember, botUserID) && memberHasAssignedRoles(guildMember) {
					member = guildMember
					break
				}
				if cachedMember == nil && memberMatchesUserID(guildMember, botUserID) {
					cachedMember = guildMember
				}
			}
		}
	}
	if member == nil {
		if cachedMember != nil && b.getGuildMemberFn == nil {
			runtime := b.resolveDiscordRuntime()
			if runtime == nil || !runtime.SupportsGuildMemberHydration() {
				member = cachedMember
			}
		}
		if member == nil {
			var err error
			if b.getGuildMemberFn != nil {
				member, err = b.getGuildMemberFn(guildID, botUserID)
			} else {
				runtime := b.resolveDiscordRuntime()
				if runtime == nil {
					return false, false, fmt.Errorf("discord runtime is unavailable")
				}
				member, err = runtime.GuildMember(guildID, botUserID)
			}
			if err != nil {
				return false, false, err
			}
		}
	}

	hasManageRoles, err := b.botHasGuildPermission(guildID, member, discordPermissionManageRoles)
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
	for _, memberRoleID := range memberRoleIDs(member) {
		memberRole, err := b.resolveGuildRole(guildID, memberRoleID)
		if err != nil {
			return true, false, fmt.Errorf("failed to resolve bot role %s in guild %s: %w", memberRoleID, guildID, err)
		}
		if memberRole != nil && memberRole.Position > highestPosition {
			highestPosition = memberRole.Position
		}
	}

	return true, role.Position < highestPosition, nil
}

func (b *Bot) resolveGuildRole(guildID, roleID string) (*discordRole, error) {
	if b.getRoleFn != nil {
		return b.getRoleFn(guildID, roleID)
	}

	cache := b.resolveDiscordStateCache()
	if cache != nil {
		if role, err := cache.Role(guildID, roleID); err == nil {
			return role, nil
		}
	}

	var (
		roles []*discordRole
		err   error
	)
	if b.getGuildRolesFn != nil {
		roles, err = b.getGuildRolesFn(guildID)
	} else {
		runtime := b.resolveDiscordRuntime()
		if runtime == nil {
			return nil, fmt.Errorf("discord runtime is unavailable")
		}
		roles, err = runtime.GuildRoles(guildID)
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

func (b *Bot) computeDesiredTTSAccessMembers(ctx context.Context, guildID, externalBotUserID string) (map[string]*discordMember, map[string]struct{}, bool, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	externalBotUserID = strings.TrimSpace(externalBotUserID)
	if externalBotUserID == "" {
		return make(map[string]*discordMember), make(map[string]struct{}), false, false, nil
	}
	if !b.hasOwnedDiscordState() {
		return nil, nil, false, false, fmt.Errorf("%w for guild %s", errTTSAccessCachedGuildStateUnavailable, guildID)
	}

	guild := b.ownedGuildState(guildID)
	if guild == nil {
		return nil, nil, false, false, fmt.Errorf("%w for guild %s", errTTSAccessCachedGuildStateUnavailable, guildID)
	}

	// Intended TTS access model:
	// 1) Idle (configured external bot is not in voice): all human voice participants are eligible.
	// 2) External bot present in voice: eligibility narrows to humans in that same voice channel.
	// 3) External bot leaves voice: eligibility expands back to all human voice participants.
	// 4) When a human user leaves voice entirely, they become ineligible and their tracked access is revoked.
	// 5) Users with unresolved member state stay out of grant/cleanup decisions until hydration catches up.
	botChannelID := ""
	for _, voiceState := range guildVoiceStates(guild) {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, false, err
		}
		if voiceState == nil {
			continue
		}

		userID := voiceStateUserID(voiceState)
		channelID := voiceStateChannelID(voiceState)
		if userID == "" || channelID == "" {
			continue
		}
		if userID == externalBotUserID {
			botChannelID = channelID
			break
		}
	}

	allHumanOccupants := make(map[string]*discordMember)
	allHumanUnresolvedOccupants := make(map[string]struct{})
	channelHumanOccupants := make(map[string]map[string]*discordMember)
	channelHumanUnresolvedOccupants := make(map[string]map[string]struct{})
	memberResolutionIncomplete := false
	desiredMemberResolutionIncomplete := false
	for _, voiceState := range guildVoiceStates(guild) {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, false, err
		}
		if voiceState == nil {
			continue
		}

		userID := voiceStateUserID(voiceState)
		channelID := voiceStateChannelID(voiceState)
		if userID == "" || channelID == "" {
			continue
		}
		if userID == externalBotUserID {
			continue
		}

		allowHydration := botChannelID == "" || channelID == botChannelID
		var member *discordMember
		var unresolved bool
		freshMembers, hasFreshContext := ctx.Value(liveTTSAccessFreshMembersContextKey{}).(map[string]liveTTSAccessFreshMember)
		if fresh, exists := freshMembers[userID]; hasFreshContext && exists {
			member = fresh.member
			if member == nil {
				member = &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}
				unresolved = true
			}
		} else {
			var err error
			member, unresolved, err = b.cachedGuildMemberForTTSAccess(guildID, voiceState, allowHydration)
			if err != nil {
				return nil, nil, false, false, err
			}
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
		if !memberHasIdentity(member) {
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
		if memberUserIsBot(member) {
			continue
		}

		allHumanOccupants[userID] = member
		occupants := channelHumanOccupants[channelID]
		if occupants == nil {
			occupants = make(map[string]*discordMember)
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

	desiredMembers := make(map[string]*discordMember)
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

func (b *Bot) cachedGuildMember(guildID string, voiceState *discordVoiceState) (*discordMember, bool, error) {
	return b.cachedGuildMemberForTTSAccess(guildID, voiceState, true)
}

func (b *Bot) cachedGuildMemberForTTSAccess(guildID string, voiceState *discordVoiceState, allowHydration bool) (*discordMember, bool, error) {
	if voiceState == nil {
		return nil, false, fmt.Errorf("voice state is nil while reconciling guild %s", guildID)
	}

	userID := voiceStateUserID(voiceState)
	if userID == "" {
		return nil, false, fmt.Errorf("voice state is missing user ID in guild %s", guildID)
	}

	cachedMember := b.ownedGuildMemberState(guildID, userID)
	fallbackMember := cloneVoiceStateMember(voiceStateMember(voiceState), guildID)
	if cachedMember != nil {
		if memberHasAssignedRoles(fallbackMember) {
			return fallbackMember, false, nil
		}
		if allowHydration && len(cachedMember.Roles) == 0 && b.canHydrateSparseGuildMember() {
			var member *discordMember
			var err error
			if b.getGuildMemberFn != nil {
				member, err = b.getGuildMemberFn(guildID, userID)
			} else {
				runtime := b.resolveDiscordRuntime()
				if runtime == nil {
					err = fmt.Errorf("discord runtime is unavailable")
				} else {
					member, err = runtime.GuildMember(guildID, userID)
				}
			}
			if err != nil {
				if isDiscordRESTErrorCode(err, discordErrCodeUnknownMember) {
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
				if err := b.cacheOwnedGuildMemberState(guildID, member); err != nil {
					logger.Warn("Failed to refresh cached sparse guild member %s in guild %s during TTS reconciliation: %v", userID, guildID, err)
				}
				return member, false, nil
			}
		}
		return cachedMember, false, nil
	}
	if memberHasAssignedRoles(fallbackMember) {
		return fallbackMember, false, nil
	}
	if b.resolveDiscordRuntime() == nil {
		return nil, false, fmt.Errorf("discord runtime is unavailable for guild %s TTS reconciliation", guildID)
	}
	if allowHydration && b.canHydrateSparseGuildMember() {
		var member *discordMember
		var err error
		if b.getGuildMemberFn != nil {
			member, err = b.getGuildMemberFn(guildID, userID)
		} else {
			runtime := b.resolveDiscordRuntime()
			if runtime == nil {
				err = fmt.Errorf("discord runtime is unavailable")
			} else {
				member, err = runtime.GuildMember(guildID, userID)
			}
		}
		if err != nil {
			if isDiscordRESTErrorCode(err, discordErrCodeUnknownMember) {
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
			if err := b.cacheOwnedGuildMemberState(guildID, member); err != nil {
				logger.Warn("Failed to cache hydrated sparse guild member %s in guild %s during TTS reconciliation: %v", userID, guildID, err)
			}
			return member, false, nil
		}
	}
	if fallbackMember != nil {
		return fallbackMember, true, nil
	}

	return nil, true, nil
}

func (b *Bot) canHydrateSparseGuildMember() bool {
	if b.getGuildMemberFn != nil {
		return true
	}
	runtime := b.resolveDiscordRuntime()
	return runtime != nil && runtime.SupportsGuildMemberHydration()
}

func shouldRetryIncompleteTTSAccessMemberResolution(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	value, _ := ctx.Value(ttsAccessRetryIncompleteMemberResolutionContextKey{}).(bool)
	return value
}

func hasGuild(guild *discordGuild) bool {
	return guild != nil
}

func hasMember(member *discordMember) bool {
	return member != nil
}

func hasMessage(message *discordMessage) bool {
	return message != nil
}

func messageIDValue(message *discordMessage) string {
	if !hasMessage(message) {
		return ""
	}
	return message.ID
}

func messageID(message *discordMessage) string {
	return strings.TrimSpace(messageIDValue(message))
}

func hasMessageID(message *discordMessage) bool {
	return messageID(message) != ""
}

func messageAuthorValue(message *discordMessage) *discordUser {
	if !hasMessage(message) {
		return nil
	}
	return message.Author
}

func messageAuthor(message *discordMessage) *discordUser {
	return messageAuthorValue(message)
}

func hasMessageAuthor(message *discordMessage) bool {
	return messageAuthor(message) != nil
}

func messageAuthorID(message *discordMessage) string {
	return userID(messageAuthor(message))
}

func messageAuthorIsBot(message *discordMessage) bool {
	return userIsBot(messageAuthor(message))
}

func messageContentValue(message *discordMessage) string {
	if !hasMessage(message) {
		return ""
	}
	return message.Content
}

func messageEmbedsValue(message *discordMessage) []*discordMessageEmbed {
	if !hasMessage(message) {
		return nil
	}
	return message.Embeds
}

func messageHasEmbeds(message *discordMessage) bool {
	return len(messageEmbedsValue(message)) > 0
}

func messageStickerItemsValue(message *discordMessage) []*discordStickerItem {
	if !hasMessage(message) {
		return nil
	}
	return message.StickerItems
}

func messageHasStickerItems(message *discordMessage) bool {
	return len(messageStickerItemsValue(message)) > 0
}

func messageAttachmentsValue(message *discordMessage) []*discordMessageAttachment {
	if !hasMessage(message) {
		return nil
	}
	return message.Attachments
}

func messageHasAttachments(message *discordMessage) bool {
	return len(messageAttachmentsValue(message)) > 0
}

func messageMentionChannelsValue(message *discordMessage) []*discordChannel {
	if !hasMessage(message) {
		return nil
	}
	return message.MentionChannels
}

func messageMentionsValue(message *discordMessage) []*discordUser {
	if !hasMessage(message) {
		return nil
	}
	return message.Mentions
}

func messageCreateType(message *discordMessageCreate) ttsIngressMessageType {
	if !hasMessageCreate(message) {
		return ttsIngressMessageTypeUnknown
	}
	return messageCreateTypeValue(message)
}

func messageCreateMessageValue(message *discordMessageCreate) *discordMessage {
	if message == nil {
		return nil
	}
	return message.Message
}

func messageCreateMessage(message *discordMessageCreate) *discordMessage {
	return messageCreateMessageValue(message)
}

func hasMessageCreate(message *discordMessageCreate) bool {
	return message != nil && hasMessage(messageCreateMessage(message))
}

func messageCreateID(message *discordMessageCreate) string {
	if !hasMessageCreate(message) {
		return ""
	}
	return messageID(messageCreateMessage(message))
}

func messageCreateGuildID(message *discordMessageCreate) string {
	if !hasMessageCreate(message) {
		return ""
	}
	return strings.TrimSpace(messageCreateGuildIDValue(message))
}

func messageCreateChannelID(message *discordMessageCreate) string {
	if !hasMessageCreate(message) {
		return ""
	}
	return strings.TrimSpace(messageCreateChannelIDValue(message))
}

func messageCreateAuthor(message *discordMessageCreate) *discordUser {
	if !hasMessageCreate(message) {
		return nil
	}
	return messageCreateAuthorValue(message)
}

func hasMessageCreateAuthor(message *discordMessageCreate) bool {
	return messageCreateAuthor(message) != nil
}

func messageCreateAuthorID(message *discordMessageCreate) string {
	return userID(messageCreateAuthor(message))
}

func messageCreateAuthorIsBot(message *discordMessageCreate) bool {
	return userIsBot(messageCreateAuthor(message))
}

func messageCreateWebhookID(message *discordMessageCreate) string {
	if !hasMessageCreate(message) {
		return ""
	}
	return strings.TrimSpace(messageCreateWebhookIDValue(message))
}

func messageCreateTypeValue(message *discordMessageCreate) ttsIngressMessageType {
	if message == nil || message.Message == nil {
		return ttsIngressMessageTypeUnknown
	}
	return ttsIngressMessageTypeFromRaw(message.Type)
}

func messageCreateGuildIDValue(message *discordMessageCreate) string {
	if message == nil || message.Message == nil {
		return ""
	}
	return message.GuildID
}

func messageCreateChannelIDValue(message *discordMessageCreate) string {
	if message == nil || message.Message == nil {
		return ""
	}
	return message.ChannelID
}

func messageCreateAuthorValue(message *discordMessageCreate) *discordUser {
	if message == nil || message.Message == nil {
		return nil
	}
	return message.Author
}

func messageCreateWebhookIDValue(message *discordMessageCreate) string {
	if message == nil || message.Message == nil {
		return ""
	}
	return message.WebhookID
}

func hasChannel(channel *discordChannel) bool {
	return channel != nil
}

func channelIDValue(channel *discordChannel) string {
	if !hasChannel(channel) {
		return ""
	}
	return channel.ID
}

func channelID(channel *discordChannel) string {
	return strings.TrimSpace(channelIDValue(channel))
}

func channelGuildIDValue(channel *discordChannel) string {
	if !hasChannel(channel) {
		return ""
	}
	return channel.GuildID
}

func channelGuildID(channel *discordChannel) string {
	return strings.TrimSpace(channelGuildIDValue(channel))
}

func channelNameValue(channel *discordChannel) string {
	if !hasChannel(channel) {
		return ""
	}
	return channel.Name
}

func channelName(channel *discordChannel) string {
	return strings.TrimSpace(channelNameValue(channel))
}

func unknownChannelTypeRaw() discordChannelType {
	return discordChannelTypeUnknown
}

func channelTypeValue(channel *discordChannel) discordChannelType {
	if !hasChannel(channel) {
		return unknownChannelTypeRaw()
	}
	return channel.Type
}

func channelType(channel *discordChannel) discordChannelType {
	return channelTypeValue(channel)
}

func channelThreadValue(channel *discordChannel) bool {
	if !hasChannel(channel) {
		return false
	}
	return channel.IsThread()
}

func channelIsThread(channel *discordChannel) bool {
	return channelThreadValue(channel)
}

func guildTextChannelType() discordChannelType {
	return guildTextChannelTypeValue()
}

func guildTextChannelTypeValue() discordChannelType {
	return discordChannelTypeGuildText
}

func channelIsGuildText(channel *discordChannel) bool {
	return channelType(channel) == guildTextChannelType()
}

func guildVoiceChannelType() discordChannelType {
	return guildVoiceChannelTypeValue()
}

func guildVoiceChannelTypeValue() discordChannelType {
	return discordChannelTypeGuildVoice
}

func channelIsGuildVoice(channel *discordChannel) bool {
	return channelType(channel) == guildVoiceChannelType()
}

func guildStageVoiceChannelType() discordChannelType {
	return guildStageVoiceChannelTypeValue()
}

func guildStageVoiceChannelTypeValue() discordChannelType {
	return discordChannelTypeGuildStageVoice
}

func channelIsGuildStageVoice(channel *discordChannel) bool {
	return channelType(channel) == guildStageVoiceChannelType()
}

func hasVoiceState(voiceState *discordVoiceState) bool {
	return voiceState != nil
}

func voiceStateChannelIDValue(voiceState *discordVoiceState) string {
	if !hasVoiceState(voiceState) {
		return ""
	}
	return voiceState.ChannelID
}

func voiceStateChannelID(voiceState *discordVoiceState) string {
	return strings.TrimSpace(voiceStateChannelIDValue(voiceState))
}

func voiceStateGuildIDValue(voiceState *discordVoiceState) string {
	if !hasVoiceState(voiceState) {
		return ""
	}
	return voiceState.GuildID
}

func voiceStateGuildID(voiceState *discordVoiceState) string {
	return strings.TrimSpace(voiceStateGuildIDValue(voiceState))
}

func voiceStateUserIDValue(voiceState *discordVoiceState) string {
	if !hasVoiceState(voiceState) {
		return ""
	}
	return voiceState.UserID
}

func voiceStateUserID(voiceState *discordVoiceState) string {
	return strings.TrimSpace(voiceStateUserIDValue(voiceState))
}

func voiceStateMemberValue(voiceState *discordVoiceState) *discordMember {
	if !hasVoiceState(voiceState) {
		return nil
	}
	return voiceState.Member
}

func voiceStateMember(voiceState *discordVoiceState) *discordMember {
	return voiceStateMemberValue(voiceState)
}

func hasVoiceStateUpdate(voiceState *discordVoiceStateUpdate) bool {
	return voiceState != nil
}

func voiceStateUpdateVoiceStateValue(voiceState *discordVoiceStateUpdate) *discordVoiceState {
	if !hasVoiceStateUpdate(voiceState) {
		return nil
	}
	return voiceState.VoiceState
}

func voiceStateUpdateVoiceState(voiceState *discordVoiceStateUpdate) *discordVoiceState {
	return voiceStateUpdateVoiceStateValue(voiceState)
}

func hasVoiceStateUpdateVoiceState(voiceState *discordVoiceStateUpdate) bool {
	return hasVoiceState(voiceStateUpdateVoiceState(voiceState))
}

func voiceStateBeforeUpdateValue(voiceState *discordVoiceStateUpdate) *discordVoiceState {
	if !hasVoiceStateUpdate(voiceState) {
		return nil
	}
	return voiceState.BeforeUpdate
}

func voiceStateBeforeUpdate(voiceState *discordVoiceStateUpdate) *discordVoiceState {
	return voiceStateBeforeUpdateValue(voiceState)
}

func hasVoiceStateBeforeUpdate(voiceState *discordVoiceStateUpdate) bool {
	return hasVoiceState(voiceStateBeforeUpdate(voiceState))
}

func voiceStateUpdateMemberValue(voiceState *discordVoiceStateUpdate) *discordMember {
	if !hasVoiceStateUpdate(voiceState) {
		return nil
	}
	return voiceState.Member
}

func voiceStateUpdateMember(voiceState *discordVoiceStateUpdate) *discordMember {
	return voiceStateUpdateMemberValue(voiceState)
}

func voiceStateUpdateGuildIDValue(voiceState *discordVoiceStateUpdate) string {
	if !hasVoiceStateUpdate(voiceState) {
		return ""
	}
	return voiceState.GuildID
}

func voiceStateUpdateGuildID(voiceState *discordVoiceStateUpdate) string {
	if !hasVoiceStateUpdate(voiceState) || !hasVoiceStateUpdateVoiceState(voiceState) {
		return ""
	}
	return strings.TrimSpace(voiceStateUpdateGuildIDValue(voiceState))
}

func voiceStateUpdateUserIDValue(voiceState *discordVoiceStateUpdate) string {
	if !hasVoiceStateUpdate(voiceState) {
		return ""
	}
	return voiceState.UserID
}

func voiceStateUpdateUserID(voiceState *discordVoiceStateUpdate) string {
	if !hasVoiceStateUpdate(voiceState) || !hasVoiceStateUpdateVoiceState(voiceState) {
		return ""
	}
	return strings.TrimSpace(voiceStateUpdateUserIDValue(voiceState))
}

func voiceStateUpdateChannelIDValue(voiceState *discordVoiceStateUpdate) string {
	if !hasVoiceStateUpdate(voiceState) {
		return ""
	}
	return voiceState.ChannelID
}

func voiceStateUpdateChannelID(voiceState *discordVoiceStateUpdate) string {
	if !hasVoiceStateUpdate(voiceState) || !hasVoiceStateUpdateVoiceState(voiceState) {
		return ""
	}
	return strings.TrimSpace(voiceStateUpdateChannelIDValue(voiceState))
}

func cloneVoiceStateMember(member *discordMember, guildID string) *discordMember {
	if !hasMember(member) {
		return nil
	}

	clonedMember := *member
	if memberGuildID(&clonedMember) == "" {
		assignMemberGuildID(&clonedMember, guildID)
	}

	return &clonedMember
}

func memberUserValue(member *discordMember) *discordUser {
	if !hasMember(member) {
		return nil
	}
	return member.User
}

func memberUser(member *discordMember) *discordUser {
	return memberUserValue(member)
}

func memberHasUser(member *discordMember) bool {
	return memberUser(member) != nil
}

func userIDValue(user *discordUser) string {
	if user == nil {
		return ""
	}
	return user.ID
}

func userID(user *discordUser) string {
	return strings.TrimSpace(userIDValue(user))
}

func userUsernameValue(user *discordUser) string {
	if user == nil {
		return ""
	}
	return user.Username
}

func userUsername(user *discordUser) string {
	return strings.TrimSpace(userUsernameValue(user))
}

func userBotValue(user *discordUser) bool {
	return user != nil && user.Bot
}

func userIsBot(user *discordUser) bool {
	return userBotValue(user)
}

func memberUserID(member *discordMember) string {
	return strings.TrimSpace(userID(memberUser(member)))
}

func guildOwnerIDValue(guild *discordGuild) string {
	if !hasGuild(guild) {
		return ""
	}
	return guild.OwnerID
}

func guildOwnerID(guild *discordGuild) string {
	return strings.TrimSpace(guildOwnerIDValue(guild))
}

func guildIDValue(guild *discordGuild) string {
	if !hasGuild(guild) {
		return ""
	}
	return guild.ID
}

func guildID(guild *discordGuild) string {
	return strings.TrimSpace(guildIDValue(guild))
}

func guildUnavailableValue(guild *discordGuild) bool {
	return hasGuild(guild) && guild.Unavailable
}

func guildIsUnavailable(guild *discordGuild) bool {
	return guildUnavailableValue(guild)
}

func memberMatchesUserID(member *discordMember, userID string) bool {
	return memberUserID(member) != "" && memberUserID(member) == strings.TrimSpace(userID)
}

func memberHasIdentity(member *discordMember) bool {
	return memberUserID(member) != ""
}

func memberHasAssignedRoles(member *discordMember) bool {
	return len(memberRoleIDs(member)) > 0
}

func memberGuildIDValue(member *discordMember) string {
	if !hasMember(member) {
		return ""
	}
	return member.GuildID
}

func memberGuildID(member *discordMember) string {
	return strings.TrimSpace(memberGuildIDValue(member))
}

func assignMemberGuildID(member *discordMember, guildID string) {
	if !hasMember(member) {
		return
	}
	member.GuildID = strings.TrimSpace(guildID)
}

func guildMembersValue(guild *discordGuild) []*discordMember {
	if !hasGuild(guild) {
		return nil
	}
	return guild.Members
}

func guildMembers(guild *discordGuild) []*discordMember {
	return guildMembersValue(guild)
}

func guildRolesValue(guild *discordGuild) []*discordRole {
	if !hasGuild(guild) {
		return nil
	}
	return guild.Roles
}

func guildRoles(guild *discordGuild) []*discordRole {
	return guildRolesValue(guild)
}

func guildVoiceStatesValue(guild *discordGuild) []*discordVoiceState {
	if !hasGuild(guild) {
		return nil
	}
	return guild.VoiceStates
}

func guildVoiceStates(guild *discordGuild) []*discordVoiceState {
	return guildVoiceStatesValue(guild)
}

func guildHasVoiceStates(guild *discordGuild) bool {
	return guildVoiceStates(guild) != nil
}

func guildCreateGuildValue(guild *discordGuildCreate) *discordGuild {
	if guild == nil {
		return nil
	}
	return guild.Guild
}

func guildCreateGuild(guild *discordGuildCreate) *discordGuild {
	return guildCreateGuildValue(guild)
}

func hasGuildCreateGuild(guild *discordGuildCreate) bool {
	return hasGuild(guildCreateGuild(guild))
}

func memberRoleIDsRaw(member *discordMember) []string {
	if !hasMember(member) {
		return nil
	}
	return member.Roles
}

func memberRoleIDsValue(member *discordMember) []string {
	return memberRoleIDsRaw(member)
}

func memberRoleIDs(member *discordMember) []string {
	return memberRoleIDsValue(member)
}

func memberUsername(member *discordMember) string {
	return userUsername(memberUser(member))
}

func memberNickRaw(member *discordMember) string {
	if !hasMember(member) {
		return ""
	}
	return member.Nick
}

func memberNickValue(member *discordMember) string {
	return memberNickRaw(member)
}

func memberNick(member *discordMember) string {
	return strings.TrimSpace(memberNickValue(member))
}

func memberUserIsBot(member *discordMember) bool {
	return userIsBot(memberUser(member))
}

func memberHasRole(member *discordMember, roleID string) bool {
	if member == nil {
		return false
	}

	roleID = strings.TrimSpace(roleID)
	if roleID == "" {
		return false
	}

	for _, memberRoleID := range memberRoleIDs(member) {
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

func (b *Bot) scheduleGuildTTSAccessSnapshotReconcile(guildID string, snapshot *discordGuild) {
	guildID = strings.TrimSpace(guildID)
	if guildID != "" {
		if hydratedTTSAccessVoiceSnapshot(snapshot, guildID) {
			b.scheduleGuildTTSAccessReconcile(guildID)
			return
		}
		if b.hasOwnedDiscordState() {
			if guild := b.ownedGuildState(guildID); hydratedTTSAccessVoiceSnapshot(guild, guildID) {
				b.scheduleGuildTTSAccessReconcile(guildID)
				return
			}
		}
	}

	b.scheduleGuildTTSAccessStartupReconcile(guildID)
}

func hydratedTTSAccessVoiceSnapshot(guild *discordGuild, expectedGuildID string) bool {
	if !hasGuild(guild) || guildID(guild) != expectedGuildID || guildIsUnavailable(guild) {
		return false
	}

	return guildHasVoiceStates(guild)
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

func (b *Bot) runGuildTTSAccessReconcile(ctx context.Context, guildID string, allowTrackedGrantCleanup bool) error {
	failures := 0
	skippedTrackedGrantIDs := make(map[string]struct{})
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, ttsAccessRetryIncompleteMemberResolutionContextKey{}, true)
	freshMembers := make(map[string]liveTTSAccessFreshMember)
	ctx = context.WithValue(ctx, liveTTSAccessFreshMembersContextKey{}, freshMembers)

	for {
		err := b.refreshPendingLiveTTSAccessMembers(guildID, freshMembers)
		var memberRefreshErr *retryableLiveTTSAccessMemberRefreshError
		if err == nil || stdErrors.As(err, &memberRefreshErr) {
			if reconcileErr := b.reconcileGuildTTSAccessWithContextAndSkipSet(ctx, guildID, allowTrackedGrantCleanup, skippedTrackedGrantIDs); reconcileErr != nil {
				if err == nil {
					err = reconcileErr
				} else {
					err = stdErrors.Join(err, reconcileErr)
				}
			}
		}
		if err == nil || ctx.Err() != nil {
			return err
		}

		// Reconciliation recovery work must survive even when a joined refresh
		// failure takes precedence in the retry classification below.
		var retryableMemberResolutionErr *retryableTTSAccessMemberResolutionError
		if stdErrors.As(err, &retryableMemberResolutionErr) {
			for userID, fresh := range freshMembers {
				if fresh.member == nil && fresh.failedRefresh == nil {
					b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: fresh.voiceChannelID})
					delete(freshMembers, userID)
				}
			}
		}
		var retryableCleanupErr *retryableTTSRoleGrantCleanupError
		if stdErrors.As(err, &retryableCleanupErr) {
			for grantKey := range retryableCleanupErr.skippedTrackedGrantIDs {
				skippedTrackedGrantIDs[grantKey] = struct{}{}
			}
		}

		var retryableErr *retryableTTSAccessConfigLookupError
		var refreshErr *retryableLiveTTSAccessMemberRefreshError
		if stdErrors.As(err, &refreshErr) {
			if stdErrors.Is(err, errTTSAccessRefreshQueued) {
				continue
			}
			retryableErr = &retryableTTSAccessConfigLookupError{guildID: guildID, err: err}
		} else if stdErrors.As(err, &retryableErr) {
			if !allowTrackedGrantCleanup && len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) == 0 {
				return err
			}
		} else {
			if retryableMemberResolutionErr != nil {
				retryableErr = &retryableTTSAccessConfigLookupError{guildID: retryableMemberResolutionErr.guildID, err: retryableMemberResolutionErr}
			} else {
				var retryableGrantAddErr *retryableTTSRoleGrantAddError
				if stdErrors.As(err, &retryableGrantAddErr) {
					retryableErr = &retryableTTSAccessConfigLookupError{guildID: retryableGrantAddErr.guildID, err: retryableGrantAddErr}
				} else {
					if retryableCleanupErr == nil {
						return err
					}
					retryableErr = &retryableTTSAccessConfigLookupError{guildID: retryableCleanupErr.guildID, err: retryableCleanupErr.Unwrap()}
				}
			}
		}
		if failures >= maxLiveTTSAccessConfigLookupRetries {
			var configLookupErr *retryableTTSAccessConfigLookupError
			if refreshErr != nil || len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 || (allowTrackedGrantCleanup && stdErrors.As(err, &configLookupErr)) {
				b.scheduleDelayedGuildTTSAccessReconcile(guildID, allowTrackedGrantCleanup, computeTimerRetryDelay(failures))
				return nil
			}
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

func (b *Bot) enqueueGuardedTimerExpiry(guildID, channelID, messageID, source string, interval int, configGeneration, policyRevision int64) {
	createdAt, err := messageSnowflakeTimestamp(messageID)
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
	var changed bool
	if b.db != nil {
		// Generations restart when a retired channel policy is recreated.
		changed, err = b.db.EnsureMessageExpiryIfTimerPolicyMatches(b.backgroundContext(), expiry, interval, expectedGeneration, policyRevision)
	} else {
		changed, err = b.ensureMessageExpiryIfTimerConfigMatches(expiry, interval, expectedGeneration)
	}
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

func (b *Bot) scanExistingTimerMessagesForConfigTarget(channel cleanupChannelTarget, config *models.Channel, deleteOverdue bool) error {
	return b.scanTimerRecoveryMessages(b.backgroundContext(), channel, config, deleteOverdue, timerQueueRecoveryScope{})
}

func (b *Bot) scanTimerRecoveryMessages(ctx context.Context, channel cleanupChannelTarget, config *models.Channel, deleteOverdue bool, scope timerQueueRecoveryScope) error {
	topology, open := b.captureCleanupTopology(channel.taskKey())
	if !open {
		return context.Canceled
	}
	return b.scanTimerRecoveryMessagesWithTopology(ctx, channel, config, deleteOverdue, scope, topology)
}

func (b *Bot) scanTimerRecoveryMessagesWithTopology(ctx context.Context, channel cleanupChannelTarget, config *models.Channel, deleteOverdue bool, scope timerQueueRecoveryScope, topology cleanupTopologyWitness) error {
	if config == nil || !config.Enabled {
		return nil
	}

	if b.db != nil && !scope.isScoped() {
		scope = timerQueueRecoveryScope{
			policyRevision:   config.PolicyRevision,
			configGeneration: config.ConfigGeneration,
		}
		if scope.policyRevision <= 0 || scope.configGeneration <= 0 {
			return fmt.Errorf("timer recovery requires an exact persisted policy version")
		}
	}
	interval := time.Duration(config.Interval) * time.Second
	beforeID := ""
	deleteOnly := false
	snapshotInterval := config.Interval
	generation := normalizeTimerGeneration(config.ConfigGeneration)
	if scope.isScoped() {
		generation = scope.configGeneration
	}
	checkTopology := func() (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !b.cleanupTopologyMatches(topology) {
			return false, context.Canceled
		}
		return true, nil
	}
	validateConfig := func() (bool, error) {
		if ok, err := checkTopology(); !ok {
			return false, err
		}
		matches, err := b.validateExpectedTimerCleanupConfigForBackfill(ctx, config.GuildID, config.ChannelID, snapshotInterval, generation, config.PolicyRevision, scope)
		if ok, contextErr := checkTopology(); !ok {
			return false, contextErr
		}
		return matches, err
	}
	deleteDispatch := &cleanupMessageDispatch{ctx: ctx, checkPolicy: validateConfig}
	historyDispatch := deleteDispatch
	if !scope.isScoped() {
		historyDispatch = &cleanupMessageDispatch{ctx: ctx, checkPolicy: checkTopology}
	}

	for {
		if ok, err := checkTopology(); !ok {
			return err
		}
		messages, err := b.fetchChannelMessagesPageWithDispatch(historyDispatch, channel, beforeID)
		if err != nil {
			return fmt.Errorf("failed to fetch timer channel messages while scanning existing timer messages: %w", err)
		}
		if ok, err := checkTopology(); !ok {
			return err
		}
		if len(messages) == 0 {
			return nil
		}
		if scope.isScoped() {
			matches, err := validateConfig()
			if err != nil || !matches {
				return err
			}
		}
		if deleteOnly {
			if err := b.deleteOverdueTimerMessagesTarget(deleteDispatch, channel, messages, messages[0].ID, validateConfig); err != nil {
				return err
			}
		} else {
			now := normalizeTimestamp(b.cleanupNow())
			for _, message := range messages {
				if !hasMessageID(message) {
					continue
				}

				createdAt, err := messageSnowflakeTimestamp(messageID(message))
				if err != nil {
					logger.Warn("Skipping timer startup backfill for message %s in channel %s due to invalid snowflake timestamp: %v", messageID(message), config.ChannelID, err)
					continue
				}

				createdAt = normalizeTimestamp(createdAt)

				expiresAt := createdAt.Add(interval)
				if !expiresAt.After(now) {
					if !deleteOverdue {
						return nil
					}
					if err := b.deleteOverdueTimerMessagesTarget(deleteDispatch, channel, messages, messageID(message), validateConfig); err != nil {
						return err
					}
					deleteOnly = true
					break
				}

				source := models.MessageExpirySourceUserMessage
				if hasMessageAuthor(message) && messageAuthorIsBot(message) {
					if selfUserID := b.ownedBotUserID(); selfUserID != "" && messageAuthorID(message) == selfUserID {
						source = models.MessageExpirySourceBotFollowup
					}
				}
				if ok, err := checkTopology(); !ok {
					return err
				}
				if _, err := b.ensureTimerRecoveryExpiry(ctx, &models.MessageExpiry{
					GuildID:          config.GuildID,
					ChannelID:        config.ChannelID,
					MessageID:        messageID(message),
					Source:           source,
					CreatedAt:        createdAt,
					ExpiresAt:        expiresAt,
					AvailableAt:      expiresAt,
					ConfigGeneration: generation,
				}, snapshotInterval, scope); err != nil {
					return fmt.Errorf("failed to ensure timer expiry for message %s: %w", messageID(message), err)
				}
			}
		}

		matches, err := validateConfig()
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

func (b *Bot) ensureTimerRecoveryExpiry(ctx context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !scope.isScoped() {
		return b.ensureMessageExpiryIfTimerConfigMatches(expiry, interval, expiry.ConfigGeneration)
	}
	if b.ensureTimerRecoveryExpiryFn != nil {
		return b.ensureTimerRecoveryExpiryFn(ctx, expiry, interval, scope)
	}
	if b.db == nil {
		return false, fmt.Errorf("database is unavailable")
	}
	return b.db.EnsureMessageExpiryIfTimerPolicyMatches(ctx, expiry, interval, scope.configGeneration, scope.policyRevision)
}

func (b *Bot) deleteOverdueTimerMessagesForConfigTarget(channel cleanupChannelTarget, config *models.Channel, messages []*discordMessage, firstOverdueMessageID string, expectedInterval int, expectedGeneration int64) error {
	return b.deleteOverdueTimerMessagesTarget(nil, channel, messages, firstOverdueMessageID, func() (bool, error) {
		return b.validateExpectedTimerCleanupConfigForBackfill(context.Background(), config.GuildID, config.ChannelID, expectedInterval, expectedGeneration, config.PolicyRevision, timerQueueRecoveryScope{})
	})
}

func (b *Bot) deleteOverdueTimerMessagesTarget(dispatch *cleanupMessageDispatch, channel cleanupChannelTarget, messages []*discordMessage, firstOverdueMessageID string, validateConfig func() (bool, error)) error {
	matches, err := validateConfig()
	if err != nil {
		return fmt.Errorf("failed to verify timer cleanup config before deleting overdue messages for channel %s: %w", channel.ID, err)
	}
	if !matches {
		return nil
	}

	overdueIDs := make([]string, 0, len(messages))
	deleting := false
	for _, message := range messages {
		if !hasMessageID(message) {
			continue
		}
		if !deleting {
			if messageID(message) != firstOverdueMessageID {
				continue
			}
			deleting = true
		}
		overdueIDs = append(overdueIDs, messageID(message))
	}
	if len(overdueIDs) == 0 {
		return nil
	}

	if dispatch == nil && (b.deleteChannelMessagesDetailedTargetFn != nil || b.deleteChannelMessagesDetailedFn != nil) {
		return verifyOverdueTimerDeleteResults(overdueIDs, b.deleteChannelMessagesDetailedTarget(channel, overdueIDs))
	}

	ctx := context.Background()
	policy := singleMessageDeletePolicy{
		dispatch:            dispatch,
		stopAfterFailure:    true,
		needsManageMessages: b.messagesAuthoredByOthers(messageAuthorsOf(messages)),
	}
	if dispatch != nil {
		ctx = dispatch.ctx
	} else {
		policy.continueBefore = func(messageID string) (bool, error) {
			matches, err := validateConfig()
			if err != nil {
				return false, fmt.Errorf("failed to verify timer cleanup config before deleting overdue timer message %s for channel %s: %w", messageID, channel.ID, err)
			}
			return matches, nil
		}
	}
	report, err := b.executeMessageDeletesContext(ctx, channel, overdueIDs, policy)
	if err != nil {
		return err
	}
	if report.channelErr != nil {
		return fmt.Errorf("failed to delete overdue timer messages for channel %s: %w", channel.ID, report.channelErr)
	}

	attemptedIDs := make([]string, 0, len(report.results))
	for _, result := range report.results {
		attemptedIDs = append(attemptedIDs, result.messageID)
	}
	return verifyOverdueTimerDeleteResults(attemptedIDs, report.results)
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
			if result.err != nil {
				return fmt.Errorf("failed to delete overdue timer message %s: %w", messageID, result.err)
			}
			reason := strings.TrimSpace(result.errorReason)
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

func (b *Bot) validateExpectedTimerCleanupConfigForBackfill(ctx context.Context, guildID, channelID string, expectedInterval int, expectedGeneration, expectedPolicyRevision int64, scope timerQueueRecoveryScope) (bool, error) {
	if !scope.isScoped() && b.getChannelConfigFn == nil && b.db == nil {
		return true, nil
	}

	config, err := b.getTimerRecoveryChannelConfig(ctx, guildID, channelID, scope)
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
	if mode != CleanupModeTimer || config.Interval != expectedInterval || config.PolicyRevision != expectedPolicyRevision || !scope.matches(config) ||
		normalizeTimerGeneration(config.ConfigGeneration) != normalizeTimerGeneration(expectedGeneration) ||
		scope.isScoped() && (config.GuildID != guildID || config.ChannelID != channelID) {
		return false, nil
	}
	if config.PermissionSuspendedAt != nil || config.DeniedRetryAt != nil && config.DeniedRetryAt.After(b.cleanupNow()) {
		return false, errTimerQueueRecoveryPermissionHold
	}

	return true, nil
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

func (b *Bot) getCachedChannel(channelID string) (*discordChannel, error) {
	if b.getCachedChannelFn != nil {
		return b.getCachedChannelFn(channelID)
	}
	cache, err := b.ownedDiscordStateCacheOrError()
	if err != nil {
		return nil, err
	}

	return cache.Channel(channelID)
}

func (b *Bot) getChannel(channelID string) (*discordChannel, error) {
	if b.getChannelFn != nil {
		return b.getChannelFn(channelID)
	}
	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		return nil, fmt.Errorf("discord runtime is unavailable")
	}

	return runtime.Channel(channelID)
}

func (b *Bot) lookupCleanupChannelTarget(channelID string) (cleanupChannelTarget, error) {
	channel, err := b.getCachedChannel(channelID)
	if err == nil && channel != nil {
		return newCleanupChannelTarget(channel), nil
	}

	channel, err = b.getChannel(channelID)
	if err != nil {
		return cleanupChannelTarget{}, err
	}
	return newCleanupChannelTarget(channel), nil
}

func (b *Bot) lookupInactiveStartupCleanupChannelTarget(ctx context.Context, channelID string) (cleanupChannelTarget, error) {
	if err := ctx.Err(); err != nil {
		return cleanupChannelTarget{}, err
	}
	if b.getChannelFn != nil || !b.usesExactInactivePolicyRetirement() {
		return b.lookupCleanupChannelTarget(channelID)
	}
	if channel, err := b.getCachedChannel(channelID); err == nil && channel != nil {
		return newCleanupChannelTarget(channel), nil
	}
	if err := ctx.Err(); err != nil {
		return cleanupChannelTarget{}, err
	}
	runtime, ok := b.resolveDiscordRuntime().(discordContextChannelRuntime)
	if !ok {
		return cleanupChannelTarget{}, fmt.Errorf("contextual discord channel lookup is unavailable")
	}
	channel, err := runtime.channelWithContext(ctx, channelID)
	if err != nil {
		return cleanupChannelTarget{}, err
	}
	return newCleanupChannelTarget(channel), nil
}

func isTerminalChannelLookupError(err error) bool {
	return classifyDiscordRequestFailure(err) == discordRequestFailureChannelGone
}

func isTerminalTTSRoleRemovalError(err error) bool {
	if isDiscordRESTErrorCode(err, discordErrCodeUnknownGuild, discordErrCodeUnknownMember, discordErrCodeUnknownRole) {
		return true
	}
	return classifyDiscordAPIError(err).statusCodeIs(http.StatusNotFound)
}

func isRetryableTTSRoleRemovalError(err error) bool {
	if err == nil || isTerminalTTSRoleRemovalError(err) {
		return false
	}

	info := classifyDiscordAPIError(err)
	if !info.hasStatusCode {
		return true
	}

	switch info.statusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		return true
	default:
		return info.statusCodeAtLeast(http.StatusInternalServerError)
	}
}

func shouldPreservePendingTTSRoleGrantOnAddError(err error) bool {
	if err == nil {
		return false
	}
	if isDiscordRESTErrorCode(err, discordErrCodeMissingPermissions, discordErrCodeMissingAccess) {
		return false
	}

	info := classifyDiscordAPIError(err)
	if !info.hasStatusCode {
		return true
	}

	return !info.statusCodeIs(http.StatusForbidden)
}

func isDiscordRESTErrorCode(err error, codes ...int) bool {
	return classifyDiscordAPIError(err).hasCode(codes...)
}

// refreshInactiveLastActivity is reachable only from the nil-fence staging
// paths for gateway receipts and downtime history. The fenced paths use a
// contextual advance against an exact policy row instead.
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

func (b *Bot) replaceChannelConfig(ctx context.Context, config *models.ChannelConfig, now time.Time, version database.CleanupTopologyVersion) error {
	if b.replaceChannelConfigFn != nil {
		return b.replaceChannelConfigFn(config, now)
	}

	return b.db.ReplaceChannelConfig(ctx, config, now, version)
}

func (b *Bot) replaceTimerConfigAndRequeueMessageExpiries(ctx context.Context, config *models.ChannelConfig, version database.CleanupTopologyVersion) error {
	if b.replaceTimerConfigAndRequeueMessageExpiriesFn != nil {
		return b.replaceTimerConfigAndRequeueMessageExpiriesFn(config)
	}
	if b.db != nil {
		return b.db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, config, version)
	}
	now := time.Now().UTC()
	if err := b.replaceChannelConfig(ctx, config, now, version); err != nil {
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

func (b *Bot) removeChannelConfigIfVersionMatches(guildID, channelID string, expectedConfigGeneration, expectedPolicyRevision int64) (bool, error) {
	if b.removeChannelConfigIfVersionMatchesFn != nil {
		return b.removeChannelConfigIfVersionMatchesFn(guildID, channelID, expectedConfigGeneration, expectedPolicyRevision)
	}
	if b.db == nil {
		return false, nil
	}

	return b.db.RemoveChannelConfigIfVersionMatches(guildID, channelID, expectedConfigGeneration, expectedPolicyRevision)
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

func (b *Bot) fetchChannelMessagesPageTarget(channel cleanupChannelTarget, beforeID string) ([]*discordMessage, error) {
	return b.fetchChannelMessagesPageWithDispatch(nil, channel, beforeID)
}

func (b *Bot) fetchChannelMessagesPageWithDispatch(dispatch *cleanupMessageDispatch, channel cleanupChannelTarget, beforeID string) ([]*discordMessage, error) {
	if b.fetchChannelMessagesPageTargetFn != nil || b.fetchChannelMessagesPageFn != nil {
		if err := dispatch.validate(); err != nil {
			return nil, err
		}
		if b.fetchChannelMessagesPageTargetFn != nil {
			return b.fetchChannelMessagesPageTargetFn(channel, beforeID)
		}
		return b.fetchChannelMessagesPageFn(channel.ID, beforeID)
	}
	if dispatch != nil {
		runtime, err := b.ownedGuardedCleanupMessageRuntime()
		if err != nil {
			return nil, err
		}
		return runtime.channelMessagesWithDispatch(dispatch, channel.ID, MessageFetchBatchSize, beforeID, "", "")
	}
	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil {
		return nil, err
	}

	return runtime.ChannelMessages(channel.ID, MessageFetchBatchSize, beforeID, "", "")
}

func (b *Bot) bulkDeleteMessagesTarget(dispatch *cleanupMessageDispatch, channel cleanupChannelTarget, messageIDs []string) error {
	if b.bulkDeleteMessagesTargetFn != nil || b.bulkDeleteMessagesFn != nil {
		if err := dispatch.validate(); err != nil {
			return err
		}
		if b.bulkDeleteMessagesTargetFn != nil {
			return b.bulkDeleteMessagesTargetFn(channel, messageIDs)
		}
		return b.bulkDeleteMessagesFn(channel.ID, messageIDs)
	}
	if dispatch != nil {
		runtime, err := b.ownedGuardedCleanupMessageRuntime()
		if err != nil {
			return err
		}
		return runtime.channelMessagesBulkDeleteWithDispatch(dispatch, channel.ID, messageIDs)
	}
	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil {
		return err
	}

	return runtime.ChannelMessagesBulkDelete(channel.ID, messageIDs)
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

func (b *Bot) addMemberRole(guildID, userID, roleID string) error {
	if b.addMemberRoleFn != nil {
		return b.addMemberRoleFn(guildID, userID, roleID)
	}
	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil {
		return err
	}

	return runtime.GuildMemberRoleAdd(guildID, userID, roleID)
}

func (b *Bot) removeMemberRole(guildID, userID, roleID string) error {
	if b.removeMemberRoleFn != nil {
		return b.removeMemberRoleFn(guildID, userID, roleID)
	}
	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil {
		return err
	}

	return runtime.GuildMemberRoleRemove(guildID, userID, roleID)
}

func (b *Bot) respondToInteractionHandle(handle commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
	if handle.respondSpecFn != nil {
		return handle.respondSpecFn(spec, responseType)
	}
	if b.interactionRespondHandleFn != nil {
		return b.interactionRespondHandleFn(handle, spec, responseType)
	}
	return fmt.Errorf("interaction response handler is unavailable")
}

func (b *Bot) createFollowupMessageHandle(handle commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
	var (
		message *discordMessage
		err     error
	)

	if handle.followupSpecFn != nil {
		message, err = handle.followupSpecFn(spec)
	} else if b.createFollowupMessageHandleFn != nil {
		message, err = b.createFollowupMessageHandleFn(handle, wait, spec)
	} else {
		return nil, fmt.Errorf("followup message handler is unavailable")
	}
	if err != nil {
		return nil, err
	}

	b.enqueueTimerExpiryForFollowupHandle(handle, spec.discordWebhookParams(), message)

	return message, nil
}

func (b *Bot) enqueueTimerExpiryForFollowupHandle(handle commandInteractionHandle, params *discordWebhookParams, message *discordMessage) {
	if !hasMessage(message) {
		return
	}
	if params != nil && params.Flags&discordMessageFlagEphemeral != 0 {
		return
	}

	guildID := handle.guildID
	channelID := handle.channelID
	if channelID == "" {
		logger.Warn("Skipping timer expiry enqueue for followup %s because interaction channel ID is missing", messageID(message))
		return
	}
	if guildID == "" {
		channel, err := b.getChannel(channelID)
		if err != nil {
			logger.Warn("Skipping timer expiry enqueue for followup %s in channel %s because guild lookup failed: %v", messageID(message), channelID, err)
			return
		}
		guildID = channelGuildID(channel)
		if guildID == "" {
			logger.Warn("Skipping timer expiry enqueue for followup %s in channel %s because guild ID is unavailable", messageID(message), channelID)
			return
		}
	}

	config, err := b.getChannelConfig(guildID, channelID)
	if err != nil {
		logger.Error("Failed to get channel config for followup %s in channel %s: %v", messageID(message), channelID, err)
		b.launchTimerStartupRestore(guildID, channelID, 0)
		return
	}
	if config == nil || !config.Enabled {
		return
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		logger.Warn("Skipping timer expiry enqueue for followup %s in channel %s: %v", messageID(message), channelID, err)
		return
	}
	if normalizedMode != CleanupModeTimer {
		return
	}

	b.enqueueGuardedTimerExpiry(guildID, channelID, messageID(message), models.MessageExpirySourceBotFollowup, config.Interval, config.ConfigGeneration, config.PolicyRevision)
}

func (b *Bot) registerGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error) {
	if b.registerGlobalCommandsFn != nil {
		return b.registerGlobalCommandsFn(applicationID, commands)
	}
	if b.commandRegistrar != nil {
		return b.commandRegistrar.RegisterGlobalCommands(applicationID, commands)
	}

	runtime, err := b.ownedDiscordRuntimeOrError()
	if err != nil || runtime == nil {
		return nil, fmt.Errorf("discord runtime is unavailable")
	}

	registrar := newCommandRegistrarFromRuntime(runtime)
	if registrar == nil {
		return nil, fmt.Errorf("discord command registrar is unavailable")
	}

	return registrar.RegisterGlobalCommands(applicationID, commands)
}

func (b *Bot) backgroundContext() context.Context {
	if b.lifecycleCtx != nil {
		return b.lifecycleCtx
	}

	return context.Background()
}

func (b *Bot) getInactiveCleanupChannelConfig(ctx context.Context, guildID, channelID string) (*models.Channel, error) {
	if b.getInactiveCleanupChannelConfigFn != nil {
		return b.getInactiveCleanupChannelConfigFn(ctx, guildID, channelID)
	}
	if b.getChannelConfigFn == nil && b.db != nil {
		return b.db.GetChannelConfigContext(ctx, guildID, channelID)
	}
	return b.getChannelConfig(guildID, channelID)
}

func (b *Bot) currentInactiveSnapshotConfig(guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time, snapshotGeneration int64) (*models.Channel, bool, error) {
	return b.currentInactiveSnapshotConfigContext(context.Background(), guildID, channelID, snapshotInterval, snapshotLastActivity, snapshotGeneration)
}

func (b *Bot) currentInactiveSnapshotConfigContext(ctx context.Context, guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time, snapshotGeneration int64) (*models.Channel, bool, error) {
	return b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshotInterval, snapshotLastActivity, snapshotGeneration, 0)
}

func (b *Bot) currentInactiveSnapshotConfigForPolicy(ctx context.Context, guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time, snapshotGeneration, policyRevision int64) (*models.Channel, bool, error) {
	snapshotGeneration = normalizeInactiveCleanupGeneration(snapshotGeneration)

	config, err := b.getInactiveCleanupChannelConfig(ctx, guildID, channelID)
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
	if !timestampsEqual(config.LastActivity, snapshotLastActivity) {
		return nil, false, nil
	}
	if (policyRevision != 0 && config.PolicyRevision != policyRevision) ||
		normalizeInactiveCleanupGeneration(config.ConfigGeneration) != snapshotGeneration {
		return nil, false, nil
	}

	return config, true, nil
}

func (b *Bot) launchInactiveStartupRestoreWithGeneration(guildID, channelID string, interval int, lastActivity *time.Time, generation int64) {
	snapshot := newInactiveStartupRestoreSnapshotWithGeneration(interval, lastActivity, generation)
	b.launchInactiveStartupRestoreSnapshot(guildID, channelID, snapshot)
}

func (b *Bot) launchInactiveStartupRestoreSnapshot(guildID, channelID string, snapshot inactiveStartupRestoreSnapshot) {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	if attempt := b.tryBeginInactiveStartupRestore(taskKey, snapshot); attempt != nil {
		b.startInactiveStartupRestore(attempt, false)
	}
}

func (b *Bot) startInactiveStartupRestore(attempt *inactiveStartupRestoreAttempt, revalidate bool) {
	validation := inactiveCleanupInstallValidation{ctx: attempt.ctx, topology: attempt.topology, startup: attempt}
	scope := attempt.topology.scope
	snapshot := attempt.inactiveStartupRestoreSnapshot
	run := func() {
		defer b.completeInactiveStartupRestore(attempt)
		if !b.inactiveCleanupValidationCurrent(validation) ||
			revalidate && !b.shouldStartInactiveStartupRestoreSnapshot(validation, snapshot) {
			return
		}
		if b.launchInactiveStartupRestoreFn != nil {
			b.launchInactiveStartupRestoreFn(scope.guildID, scope.channelID, snapshot.interval, snapshot.lastActivity)
			return
		}
		if snapshot.observedDenial != nil && !b.recordInactiveStartupDenial(attempt.ctx, snapshot.observedDenial) {
			return
		}
		b.runInactiveStartupRestoreWithValidation(validation, snapshot)
	}
	if b.launchInactiveStartupRestoreFn != nil {
		run()
	} else if !b.goBackground("inactive_startup_restore", run) {
		b.completeInactiveStartupRestore(attempt)
	}
}

func (b *Bot) newInactiveStartupRestoreAttempt(taskKey string, topology cleanupTopologyWitness, snapshot inactiveStartupRestoreSnapshot) *inactiveStartupRestoreAttempt {
	ctx, cancel := context.WithCancel(b.backgroundContext())
	return &inactiveStartupRestoreAttempt{
		inactiveStartupRestoreSnapshot: snapshot,
		taskKey:                        taskKey,
		ctx:                            ctx,
		cancel:                         cancel,
		topology:                       topology,
	}
}

// The caller holds cleanupTasksMux. Supersession invalidates the exact
// attempt before its context is canceled, which happens outside both locks.
func (b *Bot) isInactiveStartupRestoreCurrentLocked(attempt *inactiveStartupRestoreAttempt) bool {
	b.inactiveStartupRestoresMux.Lock()
	defer b.inactiveStartupRestoresMux.Unlock()
	state := b.inactiveStartupRestores[attempt.taskKey]
	return state != nil && state.active == attempt && !state.superseded
}

func (b *Bot) endInactiveStartupRestoreIfConfigMovedOn(taskKey, guildID, channelID string) {
	if b.getInactiveCleanupChannelConfigFn == nil && b.getChannelConfigFn == nil && b.db == nil {
		return
	}

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	if state == nil || state.active == nil || state.superseded {
		b.inactiveStartupRestoresMux.Unlock()
		return
	}
	attempt := state.active
	b.inactiveStartupRestoresMux.Unlock()

	_, stillCurrent, err := b.currentInactiveSnapshotConfigForPolicy(attempt.ctx, guildID, channelID, attempt.interval, attempt.lastActivity, attempt.generation, attempt.policyRevision)
	if err != nil || stillCurrent {
		return
	}

	b.cleanupTasksMux.RLock()
	b.inactiveStartupRestoresMux.Lock()
	current := b.inactiveStartupRestores[taskKey]
	ownsAttempt := current != nil && current.active == attempt
	if ownsAttempt {
		current.superseded = true
	}
	b.inactiveStartupRestoresMux.Unlock()
	b.cleanupTasksMux.RUnlock()
	if ownsAttempt {
		attempt.cancel()
	}
}

func (b *Bot) tryBeginInactiveStartupRestore(taskKey string, snapshot inactiveStartupRestoreSnapshot) *inactiveStartupRestoreAttempt {
	b.cleanupTasksMux.RLock()
	topology, open := b.captureCleanupTopology(taskKey)
	if !open || b.backgroundContext().Err() != nil {
		b.cleanupTasksMux.RUnlock()
		return nil
	}
	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	var attempt *inactiveStartupRestoreAttempt
	var cancel context.CancelFunc
	if state == nil {
		attempt = b.newInactiveStartupRestoreAttempt(taskKey, topology, snapshot)
		if b.inactiveStartupRestores == nil {
			b.inactiveStartupRestores = make(map[string]*inactiveStartupRestoreState)
		}
		b.inactiveStartupRestores[taskKey] = &inactiveStartupRestoreState{active: attempt}
	} else if !state.active.equal(snapshot) &&
		(state.pending == nil && snapshot.supersedes(state.active.inactiveStartupRestoreSnapshot) ||
			state.pending != nil && snapshot.supersedes(*state.pending)) {
		state.pending = &snapshot
		state.superseded = true
		cancel = state.active.cancel
	}
	b.inactiveStartupRestoresMux.Unlock()
	b.cleanupTasksMux.RUnlock()
	if cancel != nil {
		cancel()
	}
	return attempt
}

func (b *Bot) completeInactiveStartupRestore(attempt *inactiveStartupRestoreAttempt) {
	if next := b.finishInactiveStartupRestore(attempt); next != nil {
		b.startInactiveStartupRestore(next, true)
	}
}

func (b *Bot) finishInactiveStartupRestore(attempt *inactiveStartupRestoreAttempt) *inactiveStartupRestoreAttempt {
	b.cleanupTasksMux.RLock()
	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[attempt.taskKey]
	var next *inactiveStartupRestoreAttempt
	if state != nil && state.active == attempt {
		if state.pending == nil || b.backgroundContext().Err() != nil {
			delete(b.inactiveStartupRestores, attempt.taskKey)
		} else if b.cleanupTopologyMatches(attempt.topology) {
			next = b.newInactiveStartupRestoreAttempt(attempt.taskKey, attempt.topology, *state.pending)
			b.inactiveStartupRestores[attempt.taskKey] = &inactiveStartupRestoreState{active: next}
		}
	}
	b.inactiveStartupRestoresMux.Unlock()
	b.cleanupTasksMux.RUnlock()
	attempt.cancel()
	return next
}

// Called with cleanupTasksMux held at removal publication. Detach old
// attempts before canceling so even a late completion cannot own the lane.
func (b *Bot) detachStaleInactiveStartupRestoresLocked() []context.CancelFunc {
	b.inactiveStartupRestoresMux.Lock()
	defer b.inactiveStartupRestoresMux.Unlock()
	var cancellations []context.CancelFunc
	for key, state := range b.inactiveStartupRestores {
		if !b.cleanupTopologyMatches(state.active.topology) {
			cancellations = append(cancellations, state.active.cancel)
			delete(b.inactiveStartupRestores, key)
		}
	}
	return cancellations
}

func (b *Bot) shouldStartInactiveStartupRestoreSnapshot(validation inactiveCleanupInstallValidation, snapshot inactiveStartupRestoreSnapshot) bool {
	scope := validation.topology.scope
	currentTask := b.currentCleanupTask(validation.startup.taskKey)
	if currentTask != nil && currentTask.Mode == CleanupModeInactive &&
		!shouldReplaceInactiveTask(currentTask, snapshot.interval, snapshot.lastActivity, snapshot.generation, snapshot.policyRevision) {
		logger.Debug("Skipping inactive cleanup startup restore launch for channel %s because equal or fresher inactive runtime already exists", scope.channelID)
		return false
	}
	if b.getInactiveCleanupChannelConfigFn == nil && b.getChannelConfigFn == nil && b.db == nil {
		return b.inactiveCleanupValidationCurrent(validation)
	}

	_, matches, err := b.currentInactiveSnapshotConfigForPolicy(validation.ctx, scope.guildID, scope.channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation, snapshot.policyRevision)
	if !b.inactiveCleanupValidationCurrent(validation) {
		return false
	}
	if err != nil {
		return true
	}
	if !matches {
		logger.Debug("Skipping inactive cleanup startup restore launch for channel %s because live config no longer matches startup snapshot", scope.channelID)
	}
	return matches
}

func (b *Bot) inactiveRuntimeSatisfiesSnapshot(taskKey string, config *models.Channel) bool {
	currentTask := b.currentCleanupTask(taskKey)
	if currentTask == nil || currentTask.Mode != CleanupModeInactive {
		return false
	}

	return !shouldReplaceInactiveTask(currentTask, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision)
}

func (b *Bot) runInactiveStartupRestore(ctx context.Context, guildID, channelID string, snapshotInterval int, snapshotLastActivity *time.Time, snapshotGeneration int64) {
	b.runInactiveStartupRestoreSnapshot(ctx, guildID, channelID, newInactiveStartupRestoreSnapshotWithGeneration(snapshotInterval, snapshotLastActivity, snapshotGeneration))
}

func (b *Bot) runInactiveStartupRestoreSnapshot(ctx context.Context, guildID, channelID string, snapshot inactiveStartupRestoreSnapshot) {
	topology, open := b.captureCleanupTopology(fmt.Sprintf("%s:%s", guildID, channelID))
	if open {
		b.runInactiveStartupRestoreWithValidation(inactiveCleanupInstallValidation{ctx: ctx, topology: topology}, snapshot)
	}
}

func (b *Bot) runInactiveStartupRestoreWithValidation(validation inactiveCleanupInstallValidation, snapshot inactiveStartupRestoreSnapshot) {
	if snapshot.lastActivity == nil {
		b.armSuspendedInactiveCleanupFromMissedActivityWithValidation(validation, snapshot)
		return
	}

	ctx := validation.ctx
	guildID, channelID := validation.topology.scope.guildID, validation.topology.scope.channelID
	failures := 0
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)

	for b.inactiveCleanupValidationCurrent(validation) {
		config, matches, err := b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation, snapshot.policyRevision)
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

		// Legacy restore requests carry only the arm/generation. Once a live
		// policy is read, do not switch revisions during this restore attempt.
		snapshot.policyRevision = config.PolicyRevision
		var observedInactiveTask *CleanupTask
		b.cleanupTasksMux.RLock()
		currentTask, exists := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if exists {
			if currentTask.Mode == CleanupModeInactive {
				if !shouldReplaceInactiveTask(currentTask, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision) {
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

		if config.PermissionSuspendedAt != nil || !b.inactiveCleanupValidationCurrent(validation) {
			return
		}
		if config.DeniedRetryAt != nil {
			if delay := config.DeniedRetryAt.Sub(b.cleanupNow()); delay > 0 {
				if !b.waitForCleanupDelay(ctx, delay) {
					return
				}
				continue
			}
		}

		observed := copyInactiveRetirementPolicy(*config)
		if b.inactiveStartupRetirementPending(observed) {
			return
		}
		channel, err := b.lookupInactiveStartupCleanupChannelTarget(ctx, channelID)
		if err == nil && (channel.GuildID != guildID || channel.ID != channelID) {
			err = fmt.Errorf("inactive cleanup startup lookup for %s returned a different channel", taskKey)
		}
		if err != nil {
			target := cleanupChannelTarget{GuildID: guildID, ID: channelID, Name: channelID}
			if !b.inactiveCleanupValidationCurrent(validation) || b.handoffTerminalInactiveCleanupRound(target, &observed, err) {
				return
			}
			failure := classifyInactiveCleanupRequestFailure(err)
			if failure == discordRequestFailureAccessDenied {
				if !b.recordInactiveStartupDenial(ctx, &observed) {
					return
				}
				continue
			}
			if failure == discordRequestFailureChannelGone {
				config, matches, refreshErr := b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation, snapshot.policyRevision)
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

				if !b.inactiveCleanupValidationCurrent(validation) {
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

		if !b.inactiveCleanupValidationCurrent(validation) {
			return
		}
		if b.afterInactiveStartupLookupFn != nil {
			b.afterInactiveStartupLookupFn(guildID, channelID, channel.discordChannel())
		}
		if !b.inactiveCleanupValidationCurrent(validation) {
			return
		}

		config, matches, err = b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation, snapshot.policyRevision)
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

		if !b.inactiveCleanupValidationCurrent(validation) || config.PermissionSuspendedAt != nil {
			return
		}
		if config.DeniedRetryAt != nil && config.DeniedRetryAt.After(b.cleanupNow()) {
			continue
		}
		if observedInactiveTask != nil {
			started, restartErr := b.restartInactiveCleanupRuntimeWithValidation(validation, channel, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision, observedInactiveTask)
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

		if b.restoreInactiveCleanupRuntimeIfMissingWithValidation(b.backgroundContext(), validation, channel, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision) {
			logger.Info("Restored inactive cleanup task for channel %s", channel.Name)
			return
		}
		if !b.inactiveCleanupValidationCurrent(validation) {
			return
		}

		config, matches, err = b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation, snapshot.policyRevision)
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
		if b.inactiveRuntimeSatisfiesSnapshot(taskKey, config) {
			logger.Debug("Stopping inactive cleanup startup restore for channel %s because equal or fresher inactive runtime won the final install race", channelID)
			return
		}

		logger.Debug("Retrying inactive cleanup startup restore for channel %s because runtime ownership changed during final install", channelID)
		continue
	}
}

// A later startup restore can be admitted as soon as the previous restore
// hands off its terminal result. Let recovery settle that exact policy first.
func (b *Bot) inactiveStartupRetirementPending(observed models.Channel) bool {
	if b.inactiveActivity == nil {
		return false
	}
	snapshot := b.inactiveActivity.snapshot(observed.ChannelID)
	if snapshot.guildID != observed.GuildID {
		return false
	}
	if snapshot.retired != nil && snapshot.retired.revision == observed.PolicyRevision {
		return true
	}
	block, ok := snapshot.recoveryBlock.(*inactiveActivityReconcileBlocked)
	return ok && block.isInactiveRetirement() && sameInactiveActivityArm(block.observed, observed) &&
		block.observed.DeniedAttempts == observed.DeniedAttempts && timestampsEqual(block.observed.DeniedRetryAt, observed.DeniedRetryAt) &&
		timestampsEqual(block.observed.PermissionSuspendedAt, observed.PermissionSuspendedAt)
}

func (b *Bot) recordInactiveStartupDenial(ctx context.Context, observed *models.Channel) bool {
	for failures := 0; ctx.Err() == nil; failures++ {
		updated, err := b.recordCleanupPermissionDenial(ctx, observed)
		if err == nil {
			return updated == nil || updated.PermissionSuspendedAt == nil
		}
		logger.Warn("Retrying permission denial persistence for inactive startup channel %s: %v", observed.ChannelID, err)
		if !b.waitForCleanupDelay(ctx, computeTimerRetryDelay(failures)) {
			return false
		}
	}
	return false
}

func (b *Bot) armSuspendedInactiveCleanupFromMissedActivity(ctx context.Context, guildID, channelID string, interval int, generation int64) {
	b.armSuspendedInactiveCleanupFromMissedActivitySnapshot(ctx, guildID, channelID, newInactiveStartupRestoreSnapshotWithGeneration(interval, nil, generation))
}

func (b *Bot) armSuspendedInactiveCleanupFromMissedActivitySnapshot(ctx context.Context, guildID, channelID string, snapshot inactiveStartupRestoreSnapshot) {
	topology, open := b.captureCleanupTopology(fmt.Sprintf("%s:%s", guildID, channelID))
	if open {
		b.armSuspendedInactiveCleanupFromMissedActivityWithValidation(inactiveCleanupInstallValidation{ctx: ctx, topology: topology}, snapshot)
	}
}

func (b *Bot) armSuspendedInactiveCleanupFromMissedActivityWithValidation(validation inactiveCleanupInstallValidation, snapshot inactiveStartupRestoreSnapshot) {
	ctx := validation.ctx
	guildID, channelID := validation.topology.scope.guildID, validation.topology.scope.channelID
	channel := cleanupChannelTarget{GuildID: guildID, ID: channelID, Name: channelID}
	failures := 0
	waitBeforeRetry := func() bool {
		delay := computeTimerRetryDelay(failures)
		failures++
		return b.waitForCleanupDelay(ctx, delay)
	}

	for b.inactiveCleanupValidationCurrent(validation) {
		if b.inactiveActivity != nil && !b.waitForCleanupTaskStopResolution(ctx, channel.taskKey(), nil) {
			return
		}
		config, matches, err := b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshot.interval, nil, snapshot.generation, snapshot.policyRevision)
		if err != nil {
			logger.Warn("Retrying suspended inactive cleanup restore for channel %s after config lookup failed: %v", channelID, err)
			if !waitBeforeRetry() {
				return
			}
			continue
		}
		if !matches || config.PermissionSuspendedAt != nil || !b.inactiveCleanupValidationCurrent(validation) {
			return
		}
		if config.DeniedRetryAt != nil {
			if delay := config.DeniedRetryAt.Sub(b.cleanupNow()); delay > 0 {
				if !b.waitForCleanupDelay(ctx, delay) {
					return
				}
				continue
			}
		}
		snapshot.policyRevision = config.PolicyRevision
		stillCurrent := func() (bool, error) {
			current, matches, err := b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshot.interval, nil, snapshot.generation, snapshot.policyRevision)
			if err != nil || !matches || !b.inactiveCleanupValidationCurrent(validation) || current.PolicyRevision != config.PolicyRevision {
				return false, err
			}
			if current.PermissionSuspendedAt != nil || current.DeniedAttempts != config.DeniedAttempts {
				return false, errInactiveCleanupDenialStateChanged
			}
			return true, nil
		}

		observed := copyInactiveRetirementPolicy(*config)
		if b.inactiveStartupRetirementPending(observed) {
			return
		}
		var missedActivity *time.Time
		if b.inactiveActivity != nil {
			_, err = b.verifyInactiveActivityHistory(ctx, channel, observed, func(scope *models.Channel) (bool, error) {
				if b.cleanupStopInProgress(channel.taskKey()) {
					return false, errInactiveCleanupStopOverlap
				}
				current, matches, err := b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, scope.Interval, nil, scope.ConfigGeneration, scope.PolicyRevision)
				if err != nil || !matches || ctx.Err() != nil || !sameInactiveActivityPolicy(current, scope) {
					return false, err
				}
				if b.cleanupStopInProgress(channel.taskKey()) {
					return false, errInactiveCleanupStopOverlap
				}
				if !b.inactiveCleanupValidationCurrent(validation) {
					return false, nil
				}
				err = b.checkInactiveCleanupRoundPolicy(current, scope)
				return err == nil, err
			})
			if err == nil {
				return
			}
		} else {
			// Nil-fence staging fixtures use the unscoped history seam.
			missedActivity, err = b.newestHumanActivityInChannel(ctx, channel, nil, nil, stillCurrent)
		}
		if !b.inactiveCleanupValidationCurrent(validation) || b.handoffTerminalInactiveCleanupRound(channel, &observed, err) {
			return
		}
		if stdErrors.Is(err, errInactiveCleanupDenialStateChanged) {
			continue
		}
		if stdErrors.Is(err, errInactiveActivityUnverified) {
			logger.Warn("Leaving inactive cleanup suspended for channel %s until its next activity: %v", channelID, err)
			return
		}
		if err != nil {
			failure := classifyInactiveCleanupRequestFailure(err)
			if failure == discordRequestFailureAccessDenied {
				if !b.recordInactiveStartupDenial(ctx, &observed) {
					return
				}
				continue
			}
			if failure == discordRequestFailureChannelGone {
				_, retireErr := b.retirePersistedInactiveCleanupConfigWithGeneration(guildID, channelID, snapshot.interval, nil, snapshot.generation)
				if retireErr == nil {
					logger.Warn("Stopping suspended inactive cleanup restore for channel %s and retiring its config because the channel no longer exists: %v", channelID, err)
					return
				}
				err = retireErr
			}
			logger.Warn("Retrying suspended inactive cleanup restore for channel %s: %v", channelID, err)
			if !waitBeforeRetry() {
				return
			}
			continue
		}
		if missedActivity == nil || ctx.Err() != nil {
			return
		}

		current, err := stillCurrent()
		if stdErrors.Is(err, errInactiveCleanupDenialStateChanged) {
			continue
		}
		if err != nil {
			if !waitBeforeRetry() {
				return
			}
			continue
		}
		if !current {
			return
		}
		if err := b.refreshInactiveLastActivity(guildID, channelID, missedActivity); err != nil {
			logger.Warn("Retrying suspended inactive cleanup restore for channel %s after last activity update failed: %v", channelID, err)
			if !waitBeforeRetry() {
				return
			}
			continue
		}
		return
	}
}

func (b *Bot) launchTimerStartupRestore(guildID, channelID string, firstSweepDelay time.Duration) {
	request := timerQueueRecoveryLaunchRequest{taskKey: fmt.Sprintf("%s:%s", guildID, channelID), guildID: guildID, channelID: channelID}
	if request, admitted := b.beginTimerQueueRecovery(request); admitted {
		b.dispatchTimerStartupRestore(request, firstSweepDelay)
	}
}

func (b *Bot) launchReactivatedTimerRestore(target cleanupChannelTarget, committed *models.Channel) {
	request := timerQueueRecoveryLaunchRequest{
		taskKey:   target.taskKey(),
		guildID:   target.GuildID,
		channelID: target.ID,
		scope:     timerQueueRecoveryScope{policyRevision: committed.PolicyRevision, configGeneration: committed.ConfigGeneration},
	}
	if request, admitted := b.beginTimerQueueRecovery(request); admitted {
		b.dispatchTimerStartupRestore(request, 0)
	}
}

func (b *Bot) dispatchTimerStartupRestore(request timerQueueRecoveryLaunchRequest, firstSweepDelay time.Duration) {
	if b.launchTimerStartupRestoreFn == nil {
		b.launchTimerQueueRecovery(request)
		return
	}

	for initial := true; request.owner != nil; initial = false {
		ctx := request.owner.ctx
		if b.timerQueueRecoveryContextErr(ctx, request.owner) == nil {
			matches := true
			if !initial && request.scope.isScoped() {
				config, err := b.getTimerRecoveryChannelConfig(ctx, request.guildID, request.channelID, request.scope)
				matches = err == nil && request.scope.matches(config) && config.Enabled && config.PermissionSuspendedAt == nil
			}
			if matches && b.timerQueueRecoveryContextErr(ctx, request.owner) == nil {
				b.launchTimerStartupRestoreFn(request.guildID, request.channelID, firstSweepDelay)
			}
		}
		firstSweepDelay = 0
		request = b.finishTimerQueueRecovery(request)
	}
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

func (b *Bot) launchTimerQueueRecovery(request timerQueueRecoveryLaunchRequest) {
	b.startTimerQueueRecoveryLaunchWorkers()
	b.startTimerQueueRecoveryDispatchWorker()

	if !b.tryScheduleTimerQueueRecovery(request) {
		b.signalTimerQueueRecoveryDispatch()
	}
}

func (b *Bot) runTimerQueueRecoveryLaunchWorker() {
	ctx := b.backgroundContext()

	for {
		select {
		case <-ctx.Done():
			return
		case request := <-b.timerQueueRecoveryLaunchQueue:
			b.signalTimerQueueRecoveryDispatch()
			if ctx.Err() != nil {
				return
			}
			if request.owner == nil {
				continue
			}
			outcome := b.runTimerQueueRecoveryRequest(request.owner.ctx, request)
			if ctx.Err() != nil {
				return
			}
			switch outcome {
			case timerQueueRecoveryRecheck:
				b.rescheduleTimerQueueRecovery(request)
			case timerQueueRecoveryRetryAfterBackoff:
				b.requeueTimerQueueRecoveryAfterBackoff(request)
			case timerQueueRecoverySettled:
				b.completeTimerQueueRecovery(request)
			}
		}
	}
}

func (b *Bot) beginTimerQueueRecovery(request timerQueueRecoveryLaunchRequest) (timerQueueRecoveryLaunchRequest, bool) {
	ctx, cancel := context.WithCancel(b.backgroundContext())
	// Publication cannot interleave witness capture and admission to the lane.
	b.cleanupTasksMux.RLock()
	topology, open := b.captureCleanupTopology(request.taskKey)
	if !open || ctx.Err() != nil {
		b.cleanupTasksMux.RUnlock()
		cancel()
		return timerQueueRecoveryLaunchRequest{}, false
	}
	request.owner = &timerQueueRecoveryOwner{ctx: ctx, cancel: cancel, topology: topology}
	b.timerQueueRecoveriesMux.Lock()
	if b.timerQueueRecoveries == nil {
		b.timerQueueRecoveries = make(map[string]*timerQueueRecoveryState)
	}
	admitted := false
	if state := b.timerQueueRecoveries[request.taskKey]; state != nil {
		// Keep a real unscoped request or the newest scoped request within the same topology.
		pending := state.pending
		if pending.owner == nil || pending.owner.topology != topology || !request.scope.isScoped() ||
			pending.scope.isScoped() && request.scope.policyRevision >= pending.scope.policyRevision {
			state.pending, request = request, pending
		}
	} else {
		b.timerQueueRecoveries[request.taskKey] = &timerQueueRecoveryState{request: request}
		admitted = true
	}
	b.timerQueueRecoveriesMux.Unlock()
	b.cleanupTasksMux.RUnlock()
	if admitted {
		return request, true
	}
	// On coalescing, request is the unused or superseded pending admission.
	if request.owner != nil {
		request.owner.cancel()
	}
	return timerQueueRecoveryLaunchRequest{}, false
}

// Only a full queue needs another dispatch signal. An obsolete reservation
// cannot release the schedule slot of its replacement.
func (b *Bot) tryScheduleTimerQueueRecovery(request timerQueueRecoveryLaunchRequest) bool {
	if !b.reserveTimerQueueRecoverySchedule(request) {
		return true
	}
	if b.timerQueueRecoveryContextErr(request.owner.ctx, request.owner) != nil {
		b.completeTimerQueueRecovery(request)
		return true
	}
	select {
	case b.timerQueueRecoveryLaunchQueue <- request:
		return true
	default:
		b.releaseTimerQueueRecoverySchedule(request)
		return false
	}
}

func (b *Bot) reserveTimerQueueRecoverySchedule(request timerQueueRecoveryLaunchRequest) bool {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	state, exists := b.timerQueueRecoveries[request.taskKey]
	if !exists || state == nil || state.scheduled || state.request != request {
		return false
	}

	state.scheduled = true
	return true
}

func (b *Bot) releaseTimerQueueRecoverySchedule(request timerQueueRecoveryLaunchRequest) bool {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	state := b.timerQueueRecoveries[request.taskKey]
	if state == nil || state.request != request {
		return false
	}
	state.scheduled = false
	return true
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

				if !b.tryScheduleTimerQueueRecovery(request) {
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

// Replace the active lane with its independently validated pending request.
// Only normal settlement within the same policy scope and topology carries
// denial evidence forward; a topology replacement starts a fresh attempt.
func (b *Bot) promoteTimerQueueRecoveryLocked(state *timerQueueRecoveryState, preserveAttempt bool) timerQueueRecoveryLaunchRequest {
	next := state.pending
	if next.owner == nil {
		delete(b.timerQueueRecoveries, state.request.taskKey)
	} else {
		successor := &timerQueueRecoveryState{request: next}
		if preserveAttempt && state.request.scope == next.scope && state.request.owner.topology == next.owner.topology {
			successor.attempt = state.attempt
		}
		b.timerQueueRecoveries[next.taskKey] = successor
	}
	return next
}

// Called after publishing the removal and releasing the topology locks.
// Do not cancel by key: admission after a later activation may already have
// queued a successor whose witness still matches.
func (b *Bot) cancelStaleTimerTopologyRecoveries() {
	var cancellations []context.CancelFunc
	var promoted []timerQueueRecoveryLaunchRequest
	b.cleanupTasksMux.RLock()
	b.timerQueueRecoveriesMux.Lock()
	for _, state := range b.timerQueueRecoveries {
		if pending := state.pending; pending.owner != nil && !b.cleanupTopologyMatches(pending.owner.topology) {
			cancellations = append(cancellations, pending.owner.cancel)
			state.pending = timerQueueRecoveryLaunchRequest{}
		}
		if !b.cleanupTopologyMatches(state.request.owner.topology) {
			cancellations = append(cancellations, state.request.owner.cancel)
			if next := b.promoteTimerQueueRecoveryLocked(state, false); next.owner != nil {
				promoted = append(promoted, next)
			}
		}
	}
	b.timerQueueRecoveriesMux.Unlock()
	b.cleanupTasksMux.RUnlock()
	for _, cancel := range cancellations {
		cancel()
	}
	for _, next := range promoted {
		b.launchTimerQueueRecovery(next)
	}
}

func (b *Bot) finishTimerQueueRecovery(request timerQueueRecoveryLaunchRequest) timerQueueRecoveryLaunchRequest {
	b.cleanupTasksMux.RLock()
	b.timerQueueRecoveriesMux.Lock()
	state := b.timerQueueRecoveries[request.taskKey]
	if state == nil || state.request != request {
		b.timerQueueRecoveriesMux.Unlock()
		b.cleanupTasksMux.RUnlock()
		return timerQueueRecoveryLaunchRequest{}
	}
	var discard context.CancelFunc
	if pending := state.pending; pending.owner != nil && b.timerQueueRecoveryContextErr(pending.owner.ctx, pending.owner) != nil {
		discard = pending.owner.cancel
		state.pending = timerQueueRecoveryLaunchRequest{}
	}
	active := b.timerQueueRecoveryContextErr(request.owner.ctx, request.owner) == nil
	var next timerQueueRecoveryLaunchRequest
	if active && state.pending.owner == nil && state.supersededWhileRunning && !request.scope.isScoped() {
		// Recheck this same request only when no real pending request won.
		state.scheduled = false
		state.failures = 0
		state.supersededWhileRunning = false
		next = request
	} else {
		next = b.promoteTimerQueueRecoveryLocked(state, active)
	}
	b.timerQueueRecoveriesMux.Unlock()
	b.cleanupTasksMux.RUnlock()
	if next != request {
		request.owner.cancel()
	}
	if discard != nil {
		discard()
	}
	return next
}

func (b *Bot) completeTimerQueueRecovery(request timerQueueRecoveryLaunchRequest) {
	if next := b.finishTimerQueueRecovery(request); next.owner != nil {
		// A rerun takes its turn behind other queued channels.
		b.launchTimerQueueRecovery(next)
	}
}

func (b *Bot) rescheduleTimerQueueRecovery(request timerQueueRecoveryLaunchRequest) {
	if b.timerQueueRecoveryContextErr(request.owner.ctx, request.owner) != nil {
		b.completeTimerQueueRecovery(request)
		return
	}
	if b.releaseTimerQueueRecoverySchedule(request) {
		b.launchTimerQueueRecovery(request)
	}
}

func (b *Bot) requeueTimerQueueRecoveryAfterBackoff(request timerQueueRecoveryLaunchRequest) {
	ctx := request.owner.ctx
	waitCtx, wake := context.WithCancel(ctx)
	delay, tracked := b.nextTimerQueueRecoveryRetryDelay(request, wake)
	if !tracked {
		wake()
		return
	}
	if b.timerQueueRecoveryContextErr(ctx, request.owner) != nil {
		wake()
		b.completeTimerQueueRecovery(request)
		return
	}
	if delay <= 0 {
		wake()
		b.rescheduleTimerQueueRecovery(request)
		return
	}

	go func() {
		defer wake()

		elapsed := b.waitForCleanupDelay(waitCtx, delay)
		b.clearTimerQueueRecoveryRetryWake(request)
		if ctx.Err() != nil || (!elapsed && waitCtx.Err() == nil) {
			b.completeTimerQueueRecovery(request)
			return
		}

		b.rescheduleTimerQueueRecovery(request)
	}()
}

func (b *Bot) nextTimerQueueRecoveryRetryDelay(request timerQueueRecoveryLaunchRequest, wake context.CancelFunc) (time.Duration, bool) {
	now := b.cleanupNow()
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	state := b.timerQueueRecoveries[request.taskKey]
	if state == nil || state.request != request {
		return 0, false
	}

	if state.supersededWhileRunning {
		return 0, true
	}
	if retryAt := state.attempt.retryAt; !retryAt.IsZero() {
		state.failures = 0
		delay := retryAt.Sub(now)
		if delay > 0 {
			state.wakeRetry = wake
		}
		return delay, true
	}

	state.wakeRetry = wake
	delay := computeTimerRetryDelay(state.failures)
	state.failures++
	return delay, true
}

func (b *Bot) clearTimerQueueRecoveryRetryWake(request timerQueueRecoveryLaunchRequest) {
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	if state := b.timerQueueRecoveries[request.taskKey]; state != nil && state.request == request {
		state.wakeRetry = nil
	}
}

func (b *Bot) supersedeCleanupRecoveryBackoff(guildID, channelID string) {
	taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
	b.restartTimerQueueRecoveryBackoff(taskKey)
	b.endInactiveStartupRestoreIfConfigMovedOn(taskKey, guildID, channelID)
}

func (b *Bot) restartTimerQueueRecoveryBackoff(taskKey string) {
	b.timerQueueRecoveriesMux.Lock()
	var wake context.CancelFunc
	if state := b.timerQueueRecoveries[taskKey]; state != nil {
		wake = state.wakeRetry
		state.wakeRetry = nil
		state.failures = 0
		state.supersededWhileRunning = wake == nil
	}
	b.timerQueueRecoveriesMux.Unlock()

	if wake != nil {
		wake()
	}
}

func (b *Bot) beginTimerQueueRecoveryAttempt(request timerQueueRecoveryLaunchRequest) *timerQueueRecoveryAttempt {
	if request.owner == nil {
		return &timerQueueRecoveryAttempt{}
	}
	b.timerQueueRecoveriesMux.Lock()
	defer b.timerQueueRecoveriesMux.Unlock()

	state := b.timerQueueRecoveries[request.taskKey]
	if state == nil || !state.scheduled || state.request != request {
		return nil
	}
	state.supersededWhileRunning = false
	state.attempt.retryAt = time.Time{}
	return &state.attempt
}

func (b *Bot) timerQueueRecoveryContextErr(ctx context.Context, owner *timerQueueRecoveryOwner) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if owner != nil && !b.cleanupTopologyMatches(owner.topology) {
		return context.Canceled
	}
	return nil
}

func (b *Bot) runTimerQueueRecovery(ctx context.Context, guildID, channelID string) timerQueueRecoveryOutcome {
	return b.runTimerQueueRecoveryRequest(ctx, timerQueueRecoveryLaunchRequest{guildID: guildID, channelID: channelID})
}

func (b *Bot) runTimerQueueRecoveryRequest(ctx context.Context, request timerQueueRecoveryLaunchRequest) timerQueueRecoveryOutcome {
	if b.timerQueueRecoveryContextErr(ctx, request.owner) != nil {
		return timerQueueRecoverySettled
	}

	guildID, channelID := request.guildID, request.channelID
	attempt := b.beginTimerQueueRecoveryAttempt(request)
	if attempt == nil || b.timerQueueRecoveryContextErr(ctx, request.owner) != nil {
		return timerQueueRecoverySettled
	}
	config, err := b.getTimerRecoveryChannelConfig(ctx, guildID, channelID, request.scope)
	if b.timerQueueRecoveryContextErr(ctx, request.owner) != nil {
		return timerQueueRecoverySettled
	}
	if err != nil {
		logger.Warn("Retrying timer expiry queue recovery for channel %s after config lookup failed: %v", channelID, err)
		return timerQueueRecoveryRetryAfterBackoff
	}
	if !request.scope.matches(config) {
		return timerQueueRecoverySettled
	}
	if observed := attempt.unrecordedDenial; observed != nil && (config == nil || !config.Enabled ||
		observed.PolicyRevision != config.PolicyRevision || observed.DeniedAttempts != config.DeniedAttempts) {
		attempt.unrecordedDenial = nil
	}
	if config == nil || !config.Enabled {
		logger.Debug("Stopping timer expiry queue recovery for channel %s because config is missing or disabled", channelID)
		return timerQueueRecoverySettled
	}
	if request.scope.isScoped() && (config.GuildID != guildID || config.ChannelID != channelID) {
		return timerQueueRecoverySettled
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		if strings.EqualFold(strings.TrimSpace(config.Option), CleanupModeTimer) && config.Interval > models.TimerCleanupMaximumIntervalSeconds {
			retired, retireErr := b.retireTimerQueueRecoveryConfig(ctx, request, config)
			if retireErr != nil {
				logger.Warn("Stopping timer expiry queue recovery for channel %s after discord interval retirement failed: %v", channelID, retireErr)
				return timerQueueRecoverySettled
			}
			if retired {
				logger.Warn("Stopping timer expiry queue recovery for channel %s after retiring discord interval above the supported maximum: %v", channelID, err)
			} else {
				logger.Warn("Stopping timer expiry queue recovery for channel %s after discord interval was already retired or changed: %v", channelID, err)
			}
			return timerQueueRecoverySettled
		}

		logger.Warn("Stopping timer expiry queue recovery for channel %s due to invalid config: %v", channelID, err)
		return timerQueueRecoverySettled
	}
	if normalizedMode != CleanupModeTimer {
		logger.Debug("Stopping timer expiry queue recovery for channel %s because mode is %s", channelID, normalizedMode)
		return timerQueueRecoverySettled
	}
	if config.PermissionSuspendedAt != nil {
		return timerQueueRecoverySettled
	}
	if config.DeniedRetryAt != nil && config.DeniedRetryAt.After(b.cleanupNow()) {
		attempt.retryAt = *config.DeniedRetryAt
		return timerQueueRecoveryRetryAfterBackoff
	}
	if b.timerQueueRecoveryContextErr(ctx, request.owner) != nil {
		return timerQueueRecoverySettled
	}
	if attempt.unrecordedDenial != nil {
		return b.persistTimerQueueRecoveryDenial(ctx, request.owner, attempt)
	}

	observed := *config
	target := cleanupChannelTarget{GuildID: observed.GuildID, ID: observed.ChannelID}
	if request.owner == nil {
		err = b.scanTimerRecoveryMessages(ctx, target, &observed, true, request.scope)
	} else {
		err = b.scanTimerRecoveryMessagesWithTopology(ctx, target, &observed, true, request.scope, request.owner.topology)
	}
	if err == nil || b.timerQueueRecoveryContextErr(ctx, request.owner) != nil {
		return timerQueueRecoverySettled
	}
	var rejected *cleanupMessageDispatchRejected
	if stdErrors.As(err, &rejected) && rejected.cause == nil {
		return timerQueueRecoverySettled
	}
	if stdErrors.Is(err, errTimerQueueRecoveryPermissionHold) {
		return timerQueueRecoveryRecheck
	}
	if request.scope.isScoped() {
		matches, checkErr := b.validateExpectedTimerCleanupConfigForBackfill(ctx, guildID, channelID, observed.Interval, observed.ConfigGeneration, observed.PolicyRevision, request.scope)
		if b.timerQueueRecoveryContextErr(ctx, request.owner) != nil {
			return timerQueueRecoverySettled
		}
		if stdErrors.Is(checkErr, errTimerQueueRecoveryPermissionHold) {
			return timerQueueRecoveryRecheck
		}
		if checkErr != nil {
			return timerQueueRecoveryRetryAfterBackoff
		}
		if !matches {
			return timerQueueRecoverySettled
		}
	}

	switch classifyDiscordRequestFailure(err) {
	case discordRequestFailureChannelGone:
		retired, retireErr := b.retireTimerQueueRecoveryConfig(ctx, request, &observed)
		if retireErr != nil {
			logger.Warn("Retrying timer expiry queue recovery for channel %s after terminal backfill retirement failed: %v", channelID, retireErr)
			return timerQueueRecoveryRetryAfterBackoff
		}
		if retired {
			logger.Warn("Stopping timer expiry queue recovery for channel %s after terminal backfill failure and retiring persisted config: %v", channelID, err)
		} else {
			logger.Warn("Stopping timer expiry queue recovery for channel %s after terminal backfill failure: %v", channelID, err)
		}
		return timerQueueRecoverySettled
	case discordRequestFailureAccessDenied:
		logger.Warn("Timer expiry queue recovery for channel %s was denied by Discord: %v", channelID, err)
		attempt.unrecordedDenial = &observed
		return b.persistTimerQueueRecoveryDenial(ctx, request.owner, attempt)
	}

	logger.Warn("Retrying timer expiry queue recovery for channel %s after backfill failed: %v", channelID, err)
	return timerQueueRecoveryRetryAfterBackoff
}

func (b *Bot) retireTimerQueueRecoveryConfig(ctx context.Context, request timerQueueRecoveryLaunchRequest, config *models.Channel) (bool, error) {
	if err := b.timerQueueRecoveryContextErr(ctx, request.owner); err != nil {
		return false, err
	}
	if config == nil || !request.scope.matches(config) {
		return false, nil
	}
	if b.db != nil {
		if config.GuildID != request.guildID || config.ChannelID != request.channelID {
			return false, nil
		}
		return b.retireTimerPolicyWithLifetime(ctx, *config)
	}
	if request.scope.isScoped() {
		return false, fmt.Errorf("database is unavailable")
	}
	return b.retirePersistedTimerCleanupConfigWithGeneration(request.guildID, request.channelID, config.Interval, config.ConfigGeneration)
}

func (b *Bot) persistTimerQueueRecoveryDenial(ctx context.Context, owner *timerQueueRecoveryOwner, attempt *timerQueueRecoveryAttempt) timerQueueRecoveryOutcome {
	if b.timerQueueRecoveryContextErr(ctx, owner) != nil {
		return timerQueueRecoverySettled
	}
	observed := attempt.unrecordedDenial
	updated, err := b.recordCleanupPermissionDenial(ctx, observed)
	if b.timerQueueRecoveryContextErr(ctx, owner) != nil {
		return timerQueueRecoverySettled
	}
	if err != nil {
		logger.Warn("Retrying permission denial persistence for timer channel %s: %v", observed.ChannelID, err)
		return timerQueueRecoveryRetryAfterBackoff
	}

	attempt.unrecordedDenial = nil
	if updated == nil {
		// A competing write won. Re-read the policy, but never charge this denial against it.
		return timerQueueRecoveryRecheck
	}
	if updated.PermissionSuspendedAt != nil {
		logger.Warn("Suspending timer expiry queue recovery for channel %s after %d permission denials", updated.ChannelID, updated.DeniedAttempts)
		return timerQueueRecoverySettled
	}
	if updated.DeniedRetryAt != nil {
		attempt.retryAt = *updated.DeniedRetryAt
		return timerQueueRecoveryRetryAfterBackoff
	}
	return timerQueueRecoveryRecheck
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

	channel, err := b.lookupCleanupChannelTarget(channelID)
	if err != nil {
		logger.Warn("Falling back to ID-only inactive cleanup channel for %s due to lookup failure: %v", channelID, err)
		channel = cleanupChannelTarget{GuildID: guildID, ID: channelID}
	}

	ctx := b.backgroundContext()
	config, matchesLiveConfig, err := b.currentInactiveSnapshotConfigContext(ctx, guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
	if err != nil {
		logger.Warn("Deferring inactive cleanup restart for channel %s because live config revalidation failed: %v", channelID, err)
		b.launchInactiveStartupRestoreWithGeneration(guildID, channelID, decision.Interval, lastActivity, decision.ConfigGeneration)
		return nil
	}
	if !matchesLiveConfig {
		logger.Debug("Skipping inactive cleanup restart for channel %s because live config changed after last activity update", channelID)
		return nil
	}
	snapshot := newInactiveStartupRestoreSnapshot(config)

	b.cleanupTasksMux.Lock()
	currentTask, exists := b.cleanupTasks[taskKey]
	if exists {
		if currentTask.Mode != CleanupModeInactive {
			b.cleanupTasksMux.Unlock()
			logger.Debug("Deferring inactive cleanup restart for channel %s because runtime mode changed to %s", channelID, currentTask.Mode)
			b.launchInactiveStartupRestoreSnapshot(guildID, channelID, snapshot)
			return nil
		}
		if currentTask != observedTask {
			if !shouldReplaceInactiveTask(currentTask, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision) {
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

	started, err := b.restartInactiveCleanupRuntimeForPolicy(ctx, channel, config.Interval, config.LastActivity, config.ConfigGeneration, config.PolicyRevision, observedTask)
	if err != nil {
		return err
	}
	if !started {
		_, matchesLiveConfig, revalidateErr := b.currentInactiveSnapshotConfigForPolicy(ctx, guildID, channelID, snapshot.interval, snapshot.lastActivity, snapshot.generation, snapshot.policyRevision)
		if revalidateErr != nil {
			logger.Warn("Deferring inactive cleanup restart for channel %s because final revalidation after restart miss failed: %v", channelID, revalidateErr)
			b.launchInactiveStartupRestoreSnapshot(guildID, channelID, snapshot)
			return nil
		}
		if !matchesLiveConfig {
			logger.Debug("Skipping inactive cleanup restart for channel %s because live config changed before recovery scheduling", channelID)
			return nil
		}
		if b.inactiveRuntimeSatisfiesSnapshot(taskKey, config) {
			logger.Debug("Skipping inactive cleanup restart for channel %s because equal or fresher inactive runtime already satisfies the snapshot", channelID)
			return nil
		}

		logger.Debug("Deferring inactive cleanup restart for channel %s because runtime ownership changed before restart", channelID)
		b.launchInactiveStartupRestoreSnapshot(guildID, channelID, snapshot)
		return nil
	}

	if observedTask != nil {
		logger.Debug("Restarting inactive cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(decision.Interval))
	} else {
		logger.Info("Resuming inactive cleanup task for channel %s with interval %s", channel.Name, formatIntervalForLog(decision.Interval))
	}

	return nil
}

func shouldReplaceInactiveTask(currentTask *CleanupTask, expectedInterval int, lastActivity *time.Time, expectedGeneration, policyRevision int64) bool {
	if currentTask.policyRevision != policyRevision {
		return true
	}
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

func newCleanupChannelTarget(channel *discordChannel) cleanupChannelTarget {
	return cleanupChannelTarget{
		raw:     channel,
		GuildID: channelGuildID(channel),
		ID:      channelID(channel),
		Name:    channelName(channel),
	}
}

func (t cleanupChannelTarget) discordChannel() *discordChannel {
	if channel, ok := t.raw.(*discordChannel); ok && channel != nil {
		return channel
	}
	return &discordChannel{
		GuildID: t.GuildID,
		ID:      t.ID,
		Name:    t.Name,
	}
}

func cleanupMessageSnapshotsFromMessages(messages []*discordMessage) []cleanupMessageSnapshot {
	snapshots := make([]cleanupMessageSnapshot, 0, len(messages))
	for _, message := range messages {
		snapshots = append(snapshots, cleanupMessageSnapshot{ID: messageID(message)})
	}
	return snapshots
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
