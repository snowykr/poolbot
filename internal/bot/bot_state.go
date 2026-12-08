package bot

import (
	"context"
	"sync"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/disgovoice"
	"poolbot/internal/models"
	"poolbot/internal/music"
)

// Bot owns Discord runtime state, cleanup workers, and voice feature sessions.
type Bot struct {
	config                           *config.Config
	db                               *database.Database
	runtime                          discordRuntime
	stateCache                       discordStateCache
	ttsDisgoVoiceManager             disgovoice.Manager
	musicRuntime                     discordRuntime
	musicDisgoVoiceManager           disgovoice.Manager
	cleanupTasks                     map[string]*CleanupTask
	cleanupTaskStops                 map[string]int
	cleanupTasksMux                  sync.RWMutex
	inactiveActivity                 *inactiveActivityFence
	inactiveActivityQueue            inactiveActivityQueue
	inactiveActivityRecovery         inactiveActivityRecovery
	removeInactivePolicyIfCurrentFn  func(context.Context, models.Channel) (bool, error)
	ensureTimerRecoveryExpiryFn      func(context.Context, *models.MessageExpiry, int, timerQueueRecoveryScope) (bool, error)
	inactiveActivityIngressMux       sync.Mutex // Gateway source ordering only; never under cleanupTasksMux or across I/O.
	guildTTSAccessReconciles         map[string]*guildTTSAccessReconcileState
	guildTTSAccessReconcilesMux      sync.Mutex
	liveTTSAccessMemberRefreshes     map[liveTTSAccessMemberRefreshKey]*liveVoiceStateHandle
	liveTTSAccessMemberRefreshesMux  sync.Mutex
	ttsAccessInterestedGuilds        map[string]ttsAccessInterestedGuildState
	ttsAccessInterestedGuildsReady   bool
	ttsAccessInterestedGuildsMux     sync.RWMutex
	inactiveStartupRestores          map[string]*inactiveStartupRestoreState
	inactiveStartupRestoresMux       sync.Mutex
	messageCreateRecoveries          map[string]*messageCreateRecoveryState
	messageCreateRecoveriesMux       sync.Mutex
	musicPanelEnsureMux              sync.Mutex
	musicPanelRefreshes              map[string]*musicPanelRefreshState
	musicPanelRefreshesMux           sync.Mutex
	musicPanelRefreshSuppressions    map[string]int
	musicPanelRefreshSuppressionsMux sync.Mutex
	musicPanelEphemerals             map[musicPanelEphemeralKey]*musicPanelEphemeralRecord
	musicPanelEphemeralsMux          sync.Mutex
	musicPlaybackFailureNotifiers    map[musicPlaybackFailureNotifierKey][]musicPlaybackFailureNotifier
	musicPlaybackFailureNotifiersMux sync.Mutex
	musicPanelSearchSessions         map[string]*musicPanelSearchSession
	musicPanelSearchSessionsMux      sync.Mutex
	persistentDataRecoveries         map[string]*persistentDataRecoveryState
	persistentDataRecoveriesMux      sync.Mutex
	timerQueueRecoveries             map[string]*timerQueueRecoveryState
	timerQueueRecoveriesMux          sync.Mutex
	ttsRoleGrantJournalMux           sync.Mutex
	timerQueueRecoveryLaunchQueue    chan timerQueueRecoveryLaunchRequest
	timerQueueRecoveryLaunchOnce     sync.Once
	timerQueueRecoveryDispatchSig    chan struct{}
	timerQueueRecoveryDispatchOnce   sync.Once
	ttsSessionManager                *ttsSessionManager
	musicSessionManager              *music.SessionManager
	ttsDisgoVoiceManagerMux          sync.Mutex
	musicDisgoVoiceManagerMux        sync.Mutex
	ttsSessionManagerMux             sync.Mutex
	musicSessionManagerMux           sync.Mutex
	musicMetadataResolutionMux       sync.Mutex
	musicMetadataResolutions         map[string]int
	musicDownloadSpoolMux            sync.Mutex
	musicDownloadSpools              map[string]int64
	voiceFeatureShutdownMux          sync.RWMutex
	voiceFeaturesStopping            bool
	ttsChannelConfigCache            *ttsChannelConfigCache
	ttsReadinessCache                *ttsReadinessCache
	ttsUserVoiceCache                *ttsUserVoiceCache
	readyBotUserID                   string
	readyMusicBotUserID              string
	readyBotUserIDMux                sync.RWMutex
	readyMusicBotUserIDMux           sync.RWMutex
	gatewayReadyStormGuard           *gatewayReadyStormGuard
	gatewayStormCloseMu              sync.Mutex
	gatewayStormClosed               map[string]bool
	fatalCh                          chan error
	fatalOnce                        sync.Once
	stopOnce                         sync.Once
	backgroundWork                   backgroundWork
	cleanupSetupPermissionMu         sync.Mutex
	cleanupSetupPermissionInFlight   int
	cleanupSetupPermissionCallers    map[string]struct{}
	gatewayBootstrap                 gatewayBootstrapState
	immediateCleanups                immediateCleanupFlights
	musicGuildWork                   musicGuildWorkLanes
	messageRouting                   messageRoutingState
	cartesiaVoiceCommandsEnabled     bool
	cartesiaVoiceCommandsMux         sync.RWMutex
	expiryWorkerMux                  sync.Mutex
	expiryWorkerStarted              bool
	expiryWorkerID                   string
	timezone                         *time.Location
	startupMu                        sync.Mutex
	startupCtx                       context.Context
	lifecycleCtx                     context.Context
	lifecycleCancel                  context.CancelFunc
	commandRegistrar                 commandRegistrar

	getAllEnabledChannelsFn                                  func() ([]*models.Channel, error)
	getChannelConfigFn                                       func(guildID, channelID string) (*models.Channel, error)
	getInactiveCleanupChannelConfigFn                        func(ctx context.Context, guildID, channelID string) (*models.Channel, error)
	getScopedTimerChannelConfigFn                            func(ctx context.Context, guildID, channelID string) (*models.Channel, error)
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
	getCachedChannelFn                                       func(channelID string) (*discordChannel, error)
	getChannelFn                                             func(channelID string) (*discordChannel, error)
	getGuildRolesFn                                          func(guildID string) ([]*discordRole, error)
	getGuildMemberFn                                         func(guildID, userID string) (*discordMember, error)
	startInactiveCleanupWorkerFn                             func(channel *discordChannel, interval int, lastActivity *time.Time) error
	startInactiveCleanupRuntimeFn                            func(channel *discordChannel, interval int, lastActivity *time.Time) error
	startTimerCleanupWorkerFn                                func(channel *discordChannel, interval int, firstSweepDelay time.Duration) error
	launchInactiveStartupRestoreFn                           func(guildID, channelID string, interval int, lastActivity *time.Time)
	launchTimerStartupRestoreFn                              func(guildID, channelID string, firstSweepDelay time.Duration)
	refreshInactiveLastActivityFn                            func(guildID, channelID string, lastActivity *time.Time) error
	updateInactiveLastActivityIfCurrentFn                    func(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error)
	replaceChannelConfigFn                                   func(config *models.ChannelConfig, now time.Time) error
	replaceTimerConfigAndRequeueMessageExpiriesFn            func(config *models.ChannelConfig) error
	freshCleanupReactivationPermissionsFn                    func(ctx context.Context, guildID, channelID, memberID string, memberRoleIDs []string) (int64, bool, error)
	reactivateCleanupPermissionSuspensionFn                  func(ctx context.Context, guildID, channelID string, policyRevision int64, now time.Time) (*models.Channel, error)
	removeChannelConfigFn                                    func(guildID, channelID string) error
	removeChannelConfigAndInvalidateMessageExpiriesFn        func(guildID, channelID string) error
	removeChannelConfigIfMatchesFn                           func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error)
	removeChannelConfigIfGenerationMatchesFn                 func(guildID, channelID string, expectedConfigGeneration int64) (bool, error)
	removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error)
	fetchChannelMessagesPageTargetFn                         func(channel cleanupChannelTarget, beforeID string) ([]*discordMessage, error)
	fetchChannelMessagesPageFn                               func(channelID, beforeID string) ([]*discordMessage, error)
	deleteChannelMessagesTargetFn                            func(channel cleanupChannelTarget, messageIDs []string) int
	deleteChannelMessagesFn                                  func(channelID string, messageIDs []string) int
	deleteChannelMessagesDetailedTargetFn                    func(channel cleanupChannelTarget, messageIDs []string) []messageDeleteResult
	deleteChannelMessagesDetailedFn                          func(channelID string, messageIDs []string) []messageDeleteResult
	deleteSingleMessageTargetFn                              func(channel cleanupChannelTarget, messageID string) error
	deleteSingleMessageFn                                    func(channelID, messageID string) error
	bulkDeleteMessagesTargetFn                               func(channel cleanupChannelTarget, messageIDs []string) error
	bulkDeleteMessagesFn                                     func(channelID string, messageIDs []string) error
	timerNowFn                                               func() time.Time
	cleanupNowFn                                             func() time.Time
	cleanupWaitFn                                            func(ctx context.Context, delay time.Duration) bool
	clearInactiveActivityIfCurrentFn                         func(ctx context.Context, expected models.Channel) (bool, error)
	recordCleanupPermissionDenialFn                          func(ctx context.Context, guildID, channelID string, policyRevision int64, observedAttempts int, retryAt time.Time) (*models.Channel, error)
	afterInactiveStartupDelayComputedFn                      func(taskKey string, task *CleanupTask, delay time.Duration)
	afterInactiveStartupLookupFn                             func(guildID, channelID string, channel *discordChannel)
	followUpWithEmbedHandleFn                                func(handle commandInteractionHandle, title, description string, color int)
	interactionRespondHandleFn                               func(handle commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error
	createFollowupMessageHandleFn                            func(handle commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error)
	getRoleFn                                                func(guildID, roleID string) (*discordRole, error)
	addMemberRoleFn                                          func(guildID, userID, roleID string) error
	removeMemberRoleFn                                       func(guildID, userID, roleID string) error
	registerGlobalCommandsFn                                 func(applicationID string, commands []commandSpec) ([]registeredCommand, error)
	probeCartesiaVoiceCommandsFn                             func(ctx context.Context) cartesiaCommandCapabilityOutcome
	executeImmediateCleanupFn                                func(ctx context.Context, channel *discordChannel, duration *time.Duration) (int, error)
	sessionOpenFn                                            func(context.Context) error
	sessionCloseFn                                           func() error
	loadPersistentTTSAccessDataFn                            func() error
	reconcileGuildTTSAccessFn                                func(guildID string, allowTrackedGrantCleanup bool) error
	scheduleGuildTTSAccessReconcileFn                        func(guildID string)
	scheduleGuildTTSAccessStartupReconcileFn                 func(guildID string)
	enqueueTTSIngressJobFn                                   func(job *ttsIngressJob) error
	currentTTSTargetVoiceChannelIDFn                         func(guildID string) string
	runTTSPlaybackJobFn                                      func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error
	newTTSVoiceAdapterFn                                     func() voiceAdapter
	newMusicVoiceAdapterFn                                   func() voiceAdapter
	musicBotVoiceChannelFn                                   func(guildID string) (channelID string, known bool)
	newTTSSynthClientFn                                      func() ttsSynthClient
	resolveMusicTrackFn                                      func(ctx context.Context, req musicResolveRequest) (music.Track, error)
	searchMusicTracksFn                                      func(ctx context.Context, query string) ([]music.Track, error)
	currentMusicUserVoiceChannelIDFn                         func(guildID, userID string) string
	enqueueMusicTrackFn                                      func(ctx context.Context, guildID string, track music.Track) error
	playMusicTrackFn                                         func(ctx context.Context, track music.Track) error
	upsertMusicChannelIDFn                                   func(guildID, channelID string) error
	getMusicPanelConfigFn                                    func(guildID string) (*models.MusicChannel, error)
	getMusicPanelConfigContextFn                             func(ctx context.Context, guildID string) (*models.MusicChannel, error)
	listAllMusicChannelConfigsFn                             func() ([]*models.MusicChannel, error)
	storeMusicPanelMessageIDFn                               func(config *models.MusicChannel, messageID string, repostAfter *time.Time) (bool, error)
	clearMusicPanelMessageIDFn                               func(config *models.MusicChannel, expected *string) (bool, error)
	encodeTTSAudioFn                                         func(ctx context.Context, wav []byte) ([]byte, error)
	parseTTSOpusPacketsFn                                    func(ogg []byte) ([][]byte, error)
	checkTTSPlaybackPermissionsFn                            func(guildID, channelID string) error
	afterBeginCleanupStopFn                                  func(taskKey string)
	afterConditionalCleanupTaskSetFn                         func(taskKey string, task *CleanupTask)
}
