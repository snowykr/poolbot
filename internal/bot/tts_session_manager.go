package bot

import (
	"context"
	stdErrors "errors"
	"strings"
	"sync"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/tts"
)

const (
	defaultTTSPlaybackIdleTimeout   = time.Hour
	defaultTTSQueueCapacityPerGuild = 32
)

var errTTSQueueFull = stdErrors.New("guild TTS queue is full")
var errTTSJobStale = stdErrors.New("guild TTS job is stale")
var errTTSVoiceChannelConflict = stdErrors.New("guild TTS session is locked to another voice channel")

type ttsSessionState string

const (
	ttsSessionStateIdle          ttsSessionState = "idle"
	ttsSessionStateReserved      ttsSessionState = "reserved"
	ttsSessionStateConnecting    ttsSessionState = "connecting"
	ttsSessionStateConnected     ttsSessionState = "connected"
	ttsSessionStatePlaying       ttsSessionState = "playing"
	ttsSessionStateDisconnecting ttsSessionState = "disconnecting"
)

type ttsPlaybackExecutor func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error

type ttsSessionManager struct {
	bot           *Bot
	idleTimeout   time.Duration
	queueCapacity int
	executor      ttsPlaybackExecutor

	mux      sync.Mutex
	sessions map[string]*guildTTSSession
}

type guildTTSSession struct {
	guildID                   string
	ctx                       context.Context
	cancel                    context.CancelFunc
	wakeCh                    chan struct{}
	queue                     []*ttsIngressJob
	lookahead                 *ttsPreparedPlaybackFuture
	currentJob                *ttsIngressJob
	state                     ttsSessionState
	targetVoiceChannelID      string
	configGeneration          int64
	voiceConn                 voiceConnection
	voiceConnGeneration       int64
	voiceConnectedAt          time.Time
	lastPlaybackAt            time.Time
	playedAudioForJob         bool
	deferredSpeakingStopAt    time.Time
	deferredSpeakingOwnsState bool
	clearing                  bool
	suppressSelfVoiceLeave    bool
}

type ttsSessionPlaybackControl struct {
	manager *ttsSessionManager
	guildID string
	job     *ttsIngressJob

	synthOverloadRetriesUsed int

	deferredBridgeMu     sync.Mutex
	deferredBridgeCancel context.CancelFunc
	deferredBridgeDone   chan struct{}
	deferredBridgeConn   voiceConnection
}

type ttsPreparedPlaybackFuture struct {
	job      *ttsIngressJob
	done     chan struct{}
	prepared *ttsPreparedPlayback
	err      error
	cancel   context.CancelFunc
}

func (b *Bot) ttsQueueCapacityPerGuild() int {
	if b != nil && b.config != nil && b.config.TTSQueueCapacityPerGuild > 0 {
		return b.config.TTSQueueCapacityPerGuild
	}
	return defaultTTSQueueCapacityPerGuild
}

func newTTSSessionManager(bot *Bot) *ttsSessionManager {
	manager := &ttsSessionManager{
		bot:           bot,
		idleTimeout:   defaultTTSPlaybackIdleTimeout,
		queueCapacity: bot.ttsQueueCapacityPerGuild(),
		sessions:      make(map[string]*guildTTSSession),
	}
	if bot != nil && bot.config != nil {
		if bot.config.TTSPlaybackIdleTimeout > 0 {
			manager.idleTimeout = bot.config.TTSPlaybackIdleTimeout
		}
	}
	manager.executor = manager.defaultExecutor
	if bot != nil && bot.runTTSPlaybackJobFn != nil {
		manager.executor = bot.runTTSPlaybackJobFn
	} else if bot != nil {
		manager.executor = bot.runTTSPlaybackJob
	}

	return manager
}

func (m *ttsSessionManager) defaultExecutor(_ context.Context, _ *ttsSessionPlaybackControl, _ *ttsIngressJob) error {
	return nil
}

func (m *ttsSessionManager) prewarmSynthReadiness(job *ttsIngressJob) {
	if m == nil || m.bot == nil || job == nil {
		return
	}
	synthClient := m.bot.ttsSynthClient()
	if synthClient == nil {
		return
	}
	voiceKey := strings.TrimSpace(ttsPlaybackSynthesizeRequest(job).VoiceKey)
	if voiceKey == "" {
		return
	}
	ctx := m.bot.backgroundContext()
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := m.bot.ttsReadyTimeout()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		go func() {
			defer cancel()
			_ = runTTSAsyncWithPanicRecovery("tts readiness prewarm panicked", func() error {
				return synthClient.WaitReady(ctx, voiceKey)
			})
		}()
		return
	}
	go func() {
		_ = runTTSAsyncWithPanicRecovery("tts readiness prewarm panicked", func() error {
			return synthClient.WaitReady(ctx, voiceKey)
		})
	}()
}

func (m *ttsSessionManager) CurrentTargetVoiceChannelID(guildID string) string {
	if m == nil {
		return ""
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return ""
	}

	m.mux.Lock()
	defer m.mux.Unlock()

	session := m.sessions[guildID]
	if session == nil {
		return ""
	}

	return strings.TrimSpace(session.targetVoiceChannelID)
}

func (m *ttsSessionManager) Shutdown() {
	if m == nil {
		return
	}

	m.mux.Lock()
	type sessionClear struct {
		guildID string
		session *guildTTSSession
		fields  map[string]string
	}
	clears := make([]sessionClear, 0, len(m.sessions))
	for guildID, session := range m.sessions {
		if session == nil || session.clearing {
			continue
		}
		fields := ttsSessionLogFields(guildID, session)
		session.clearing = true
		session.state = ttsSessionStateDisconnecting
		clears = append(clears, sessionClear{guildID: guildID, session: session, fields: fields})
	}
	m.mux.Unlock()

	for _, clear := range clears {
		logTTSEvent(ttsLogLevelInfo, ttsLogEventSession, ttsLogOutcomeSuccess, ttsSessionClearReasonValue(ttsSessionClearReasonShutdown), clear.fields)
		m.clearSessionResources(clear.guildID, clear.session, true)
	}
}

func (m *ttsSessionManager) CancelGuild(guildID string) {
	m.CancelGuildWithReason(guildID, ttsSessionClearReasonManualCancel)
}

func (m *ttsSessionManager) CancelGuildWithReason(guildID string, reason ttsSessionClearReason) {
	if m == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	m.mux.Lock()
	session := m.sessions[guildID]
	m.mux.Unlock()

	m.cancelSessionWithReason(guildID, session, reason)
}

func (m *ttsSessionManager) cancelSessionWithReason(guildID string, session *guildTTSSession, reason ttsSessionClearReason) {
	m.mux.Lock()
	if session == nil || m.sessions[guildID] != session || session.clearing {
		m.mux.Unlock()
		return
	}
	fields := ttsSessionLogFields(guildID, session)
	session.clearing = true
	session.state = ttsSessionStateDisconnecting
	m.mux.Unlock()

	logTTSEvent(ttsLogLevelInfo, ttsLogEventSession, ttsLogOutcomeSuccess, ttsSessionClearReasonValue(reason), fields)
	m.clearSessionResources(guildID, session, true)
}

func (m *ttsSessionManager) sessionSnapshot(guildID string) (ttsSessionState, string, int, int64, bool) {
	if m == nil {
		return "", "", 0, 0, false
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return "", "", 0, 0, false
	}

	m.mux.Lock()
	defer m.mux.Unlock()

	session := m.sessions[guildID]
	if session == nil {
		return "", "", 0, 0, false
	}

	return session.state, session.targetVoiceChannelID, len(session.queue), session.configGeneration, true
}

func (m *ttsSessionManager) ensureSessionLocked(guildID string) *guildTTSSession {
	guildID = strings.TrimSpace(guildID)
	if session := m.sessions[guildID]; session != nil {
		return session
	}

	ctx := context.Background()
	if m.bot != nil {
		ctx = m.bot.backgroundContext()
	}
	ctx, cancel := context.WithCancel(ctx)
	session := &guildTTSSession{
		guildID: guildID,
		ctx:     ctx,
		cancel:  cancel,
		wakeCh:  make(chan struct{}, 1),
		state:   ttsSessionStateIdle,
	}
	if m.sessions == nil {
		m.sessions = make(map[string]*guildTTSSession)
	}
	m.sessions[guildID] = session
	go m.runGuildWorker(guildID, session)

	return session
}

func (m *ttsSessionManager) runGuildWorker(guildID string, session *guildTTSSession) {
	for m.runNextGuildJob(guildID, session) {
	}
}

func (m *ttsSessionManager) runNextGuildJob(guildID string, session *guildTTSSession) (keepRunning bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err := ttsRecoveredPanicError("tts guild worker panicked", recovered)
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonTerminalPlaybackFailure, ttsSessionErrorLogFields(guildID, err, nil))
			m.clearSessionResources(guildID, session, true)
			keepRunning = false
		}
	}()

	job, ok := m.waitForNextJob(guildID, session)
	if !ok {
		return false
	}
	if err := m.reserveJob(guildID, session, job); err != nil {
		if stdErrors.Is(err, context.Canceled) || session.ctx.Err() != nil {
			return false
		}
		m.discardLookahead(guildID, job)
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
		m.setSessionIdleIfDrained(guildID, session)
		return true
	}

	control := &ttsSessionPlaybackControl{manager: m, guildID: guildID, job: cloneTTSIngressJob(job)}
	err := runTTSAsyncWithPanicRecovery("tts playback job panicked", func() error {
		return m.executor(session.ctx, control, cloneTTSIngressJob(job))
	})
	if err == nil {
		m.finishJob(guildID, session, job)
		return true
	}
	if stdErrors.Is(err, context.Canceled) || session.ctx.Err() != nil {
		m.cancelSessionWithReason(guildID, session, ttsSessionClearReasonPlaybackCanceled)
		return false
	}
	if classifyTTSPlaybackFailure(err) == ttsPlaybackFailureActionJobScoped {
		m.discardLookahead(guildID, job)
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
		m.finishJob(guildID, session, job)
		return !m.clearSessionIfBotLeftAlone(guildID, session)
	}
	logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonTerminalPlaybackFailure, ttsPlaybackErrorLogFields(job, err, nil))
	logger.Warn("Clearing TTS session for guild %s after terminal playback failure: %s", guildID, formatTTSProseErrorDiagnostic(err, ttsJobPrivateLogText(job)...))
	m.cancelSessionWithReason(guildID, session, ttsSessionClearReasonForTerminalPlaybackFailure(err))
	return false
}

func (m *ttsSessionManager) waitForNextJob(guildID string, session *guildTTSSession) (*ttsIngressJob, bool) {
	for {
		m.mux.Lock()
		liveSession := m.sessions[guildID]
		if liveSession != session || session.clearing {
			m.mux.Unlock()
			return nil, false
		}
		if session.ctx.Err() != nil {
			m.mux.Unlock()
			return nil, false
		}
		if len(session.queue) > 0 {
			job := session.queue[0]
			session.queue = session.queue[1:]
			now := time.Now()
			if job != nil {
				job.QueueWaitMS = durationMillisBetween(job.EnqueuedAt, now)
				job.InterJobGapMS = durationMillisBetween(session.lastPlaybackAt, now)
				job.PlaybackStartedAt = now
			}
			m.mux.Unlock()
			return cloneTTSIngressJob(job), true
		}
		wakeCh := session.wakeCh
		ctx := session.ctx
		idleWait := m.nextSessionWakeWaitLocked(session)
		m.mux.Unlock()

		timer := time.NewTimer(idleWait)
		select {
		case <-ctx.Done():
			stopTTSSessionTimer(timer)
			return nil, false
		case <-wakeCh:
			stopTTSSessionTimer(timer)
			continue
		case <-timer.C:
			if m.handleDeferredSpeakingTimer(guildID, session) {
				continue
			}
			if m.clearIdleSession(guildID, session) {
				return nil, false
			}
			continue
		}
	}
}

func (m *ttsSessionManager) nextSessionWakeWaitLocked(session *guildTTSSession) time.Duration {
	if session == nil || session.deferredSpeakingStopAt.IsZero() {
		return m.nextIdleWaitLocked(session)
	}
	graceWait := time.Until(session.deferredSpeakingStopAt)
	if graceWait <= 0 {
		return time.Millisecond
	}
	if graceWait > ttsPlaybackFrameDuration {
		graceWait = ttsPlaybackFrameDuration
	}
	return graceWait
}

func (m *ttsSessionManager) handleDeferredSpeakingTimer(guildID string, session *guildTTSSession) bool {
	if m == nil || session == nil {
		return false
	}

	m.mux.Lock()
	if m.sessions[guildID] != session || session.clearing || session.currentJob != nil || len(session.queue) > 0 || session.deferredSpeakingStopAt.IsZero() {
		m.mux.Unlock()
		return false
	}
	conn := session.voiceConn
	handlesOwnSpeaking := session.deferredSpeakingOwnsState
	ctx := session.ctx
	if conn == nil {
		session.deferredSpeakingStopAt = time.Time{}
		session.deferredSpeakingOwnsState = false
		m.mux.Unlock()
		return true
	}
	stopDue := !time.Now().Before(session.deferredSpeakingStopAt)
	if !stopDue {
		m.mux.Unlock()
		err := conn.SendOpusFrame(ctx, []byte{0xF8, 0xFF, 0xFE})
		if err == nil {
			return true
		}
		if ctx.Err() != nil || stdErrors.Is(err, context.Canceled) {
			return true
		}
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSendFailure, ttsSessionErrorLogFields(guildID, err, nil))
		m.dropDeferredSpeakingConnection(guildID, session, conn)
		return true
	}
	session.deferredSpeakingStopAt = time.Time{}
	session.deferredSpeakingOwnsState = false
	stopFields := ttsSessionLogFields(guildID, session)
	m.mux.Unlock()

	speakingEnabled := true
	connectionReusable, err := finalizeTTSPlaybackSpeakingCycle(ctx, conn, &speakingEnabled, handlesOwnSpeaking)
	if err == nil && connectionReusable {
		logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeSuccess, "speaking_idle_stop", stopFields)
		return true
	}
	if ctx.Err() != nil || stdErrors.Is(err, context.Canceled) {
		return true
	}
	fields := ttsSessionErrorLogFields(guildID, err, nil)
	logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSpeakFailure, fields)
	m.dropDeferredSpeakingConnection(guildID, session, conn)
	return true
}

func (m *ttsSessionManager) dropDeferredSpeakingConnection(guildID string, session *guildTTSSession, conn voiceConnection) {
	if m == nil || session == nil {
		return
	}
	m.mux.Lock()
	if m.sessions[guildID] == session && !session.clearing && session.voiceConn == conn {
		session.voiceConn = nil
		session.deferredSpeakingStopAt = time.Time{}
		session.deferredSpeakingOwnsState = false
		session.state = ttsSessionStateIdle
	}
	m.mux.Unlock()
	if conn == nil {
		return
	}
	if err := conn.Disconnect(); err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventSession, ttsLogOutcomeFailure, ttsLogReasonDisconnectFailure, ttsSessionErrorLogFields(guildID, err, nil))
	}
}

func stopTTSSessionTimer(timer *time.Timer) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (m *ttsSessionManager) reserveJob(guildID string, session *guildTTSSession, job *ttsIngressJob) error {
	if err := m.jobMatchesLiveSelfMode(job); err != nil {
		return err
	}

	m.mux.Lock()
	defer m.mux.Unlock()

	liveSession := m.sessions[guildID]
	if liveSession != session || session.clearing {
		return context.Canceled
	}

	session.currentJob = cloneTTSIngressJob(job)
	session.state = ttsSessionStateReserved
	session.targetVoiceChannelID = strings.TrimSpace(job.TargetVoiceChannelID)
	session.configGeneration = job.ConfigGeneration
	session.playedAudioForJob = false

	return nil
}

func (m *ttsSessionManager) finishJob(guildID string, session *guildTTSSession, job *ttsIngressJob) {
	m.mux.Lock()
	defer m.mux.Unlock()

	liveSession := m.sessions[guildID]
	if liveSession != session || session.clearing {
		return
	}
	if !session.matchesJob(job) {
		return
	}

	session.currentJob = nil
	if session.playedAudioForJob {
		session.lastPlaybackAt = time.Now()
	}
	session.playedAudioForJob = false
	if session.voiceConn != nil {
		session.state = ttsSessionStateConnected
		return
	}
	session.state = ttsSessionStateIdle
	if len(session.queue) == 0 {
		session.targetVoiceChannelID = ""
		session.configGeneration = 0
	}
}

func (m *ttsSessionManager) nextIdleWaitLocked(session *guildTTSSession) time.Duration {
	if m == nil || m.idleTimeout <= 0 {
		return time.Millisecond
	}
	if session == nil || session.voiceConn == nil {
		return m.idleTimeout
	}
	idleSince := session.lastPlaybackAt
	if idleSince.IsZero() {
		idleSince = session.voiceConnectedAt
	}
	if idleSince.IsZero() {
		return m.idleTimeout
	}

	remaining := time.Until(idleSince.Add(m.idleTimeout))
	if remaining <= 0 {
		return time.Millisecond
	}

	return remaining
}

func (m *ttsSessionManager) clearSessionIfBotLeftAlone(guildID string, session *guildTTSSession) bool {
	if m.bot == nil {
		return false
	}

	m.mux.Lock()
	connectedAndDrained := m.sessions[guildID] == session && !session.clearing && session.voiceConn != nil && session.currentJob == nil && len(session.queue) == 0
	targetVoiceChannelID := session.targetVoiceChannelID
	m.mux.Unlock()

	if !connectedAndDrained || !m.bot.ttsVoiceChannelHasOnlyBot(guildID, targetVoiceChannelID) {
		return false
	}
	return m.clearDrainedSession(guildID, session, ttsSessionClearReasonBotAloneDisconnect)
}

func (m *ttsSessionManager) clearIdleSession(guildID string, session *guildTTSSession) bool {
	return m.clearDrainedSession(guildID, session, ttsSessionClearReasonIdleDisconnect)
}

func (m *ttsSessionManager) clearDrainedSession(guildID string, session *guildTTSSession, reason ttsSessionClearReason) bool {
	m.mux.Lock()
	liveSession := m.sessions[guildID]
	if liveSession != session || session.clearing || session.currentJob != nil || len(session.queue) > 0 {
		m.mux.Unlock()
		return false
	}
	session.clearing = true
	fields := ttsSessionLogFields(guildID, session)
	m.mux.Unlock()

	logTTSEvent(ttsLogLevelInfo, ttsLogEventSession, ttsLogOutcomeSuccess, ttsSessionClearReasonValue(reason), fields)
	m.clearSessionResources(guildID, session, false)
	return true
}

func (m *ttsSessionManager) clearSessionResources(guildID string, session *guildTTSSession, markDisconnecting bool) {
	if session == nil {
		return
	}

	var disconnectConn voiceConnection

	m.mux.Lock()
	session.clearing = true
	session.queue = nil
	session.currentJob = nil
	if markDisconnecting {
		session.state = ttsSessionStateDisconnecting
	} else {
		session.state = ttsSessionStateIdle
	}
	disconnectConn = session.voiceConn
	session.voiceConn = nil
	session.deferredSpeakingStopAt = time.Time{}
	session.deferredSpeakingOwnsState = false
	session.lastPlaybackAt = time.Time{}
	targetWakeCh := session.wakeCh
	cancel := session.cancel
	lookaheadCancel := session.cancelLookaheadLocked()
	m.mux.Unlock()

	if cancel != nil {
		cancel()
	}
	if lookaheadCancel != nil {
		lookaheadCancel()
	}
	select {
	case targetWakeCh <- struct{}{}:
	default:
	}
	if disconnectConn != nil {
		if err := disconnectConn.Disconnect(); err != nil {
			logTTSEvent(ttsLogLevelWarn, ttsLogEventSession, ttsLogOutcomeFailure, ttsLogReasonDisconnectFailure, ttsSessionErrorLogFields(session.guildID, err, map[string]string{"target_voice_channel_id": strings.TrimSpace(disconnectConn.ChannelID())}))
			logger.Warn("Failed to disconnect active TTS voice connection for guild %s: %s", session.guildID, formatTTSProseErrorDiagnostic(err))
		}
	}

	m.mux.Lock()
	if m.sessions[guildID] == session {
		delete(m.sessions, guildID)
	}
	m.mux.Unlock()
}

func (m *ttsSessionManager) setSessionIdleIfDrained(guildID string, session *guildTTSSession) {
	m.mux.Lock()
	defer m.mux.Unlock()

	if m.sessions[guildID] != session || session.clearing {
		return
	}
	if session.currentJob != nil || len(session.queue) > 0 {
		return
	}
	if session.voiceConn != nil {
		session.state = ttsSessionStateConnected
		return
	}
	session.state = ttsSessionStateIdle
	session.targetVoiceChannelID = ""
	session.configGeneration = 0
}

func (m *ttsSessionManager) jobMatchesLiveSelfMode(job *ttsIngressJob) error {
	if m == nil || m.bot == nil || job == nil {
		return errTTSPlaybackSelectedBotUnavailable
	}

	config, lookupSource, err := m.bot.getTTSChannelConfigForRevalidation(strings.TrimSpace(job.GuildID), job.ConfigGeneration)
	job.ConfigLookupSource = lookupSource
	if err != nil {
		return errTTSPlaybackSelectedBotUnavailable
	}
	if config == nil || !config.Enabled {
		return errTTSPlaybackSelectedBotUnavailable
	}
	selfUserID := m.bot.ownedBotUserID()
	if selfUserID == "" {
		return errTTSPlaybackSelectedBotUnavailable
	}
	selectedBotUserID := normalizeOptionalString(config.ExternalBotUserID)
	if selectedBotUserID == "" || selectedBotUserID != selfUserID {
		return errTTSPlaybackSelectedBotUnavailable
	}
	if config.ConfigGeneration != job.ConfigGeneration {
		return errTTSPlaybackConfigGeneration
	}

	return nil
}

func (c *ttsSessionPlaybackControl) Job() *ttsIngressJob {
	if c == nil {
		return nil
	}

	return cloneTTSIngressJob(c.job)
}

func (c *ttsSessionPlaybackControl) StartBufferedLookahead() {
	if c == nil || c.manager == nil {
		return
	}

	c.manager.startBufferedLookahead(c.guildID, c.job)
}

func (c *ttsSessionPlaybackControl) ConsumeBufferedLookahead(ctx context.Context) (*ttsPreparedPlayback, bool, error) {
	if c == nil || c.manager == nil {
		return nil, false, nil
	}

	return c.manager.consumeBufferedLookahead(ctx, c.guildID, c.job)
}

func (c *ttsSessionPlaybackControl) State() ttsSessionState {
	if c == nil || c.manager == nil {
		return ""
	}

	state, _, _, _, _ := c.manager.sessionSnapshot(c.guildID)
	return state
}

func (c *ttsSessionPlaybackControl) SetConnecting() {
	c.setState(ttsSessionStateConnecting)
}

func (c *ttsSessionPlaybackControl) SetConnected(conn voiceConnection) bool {
	if c == nil || c.manager == nil {
		return true
	}
	if !c.attachVoiceConnection(conn) {
		return false
	}
	c.setState(ttsSessionStateConnected)
	return true
}

func (c *ttsSessionPlaybackControl) SetPlaying() {
	c.markPlayedAudio()
	c.setState(ttsSessionStatePlaying)
}

func (c *ttsSessionPlaybackControl) SetIdle() {
	c.setState(ttsSessionStateIdle)
}

func (c *ttsSessionPlaybackControl) SetDisconnecting() {
	c.setState(ttsSessionStateDisconnecting)
}

func (c *ttsSessionPlaybackControl) VoiceConnection() voiceConnection {
	if c == nil || c.manager == nil {
		return nil
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return nil
	}

	return session.voiceConn
}

func (c *ttsSessionPlaybackControl) VoiceConnectionGeneration() int64 {
	if c == nil || c.manager == nil {
		return 0
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return 0
	}

	return session.voiceConnGeneration
}

func (c *ttsSessionPlaybackControl) ClearVoiceConnection() {
	if c == nil || c.manager == nil {
		return
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return
	}
	session.voiceConn = nil
	session.deferredSpeakingStopAt = time.Time{}
	session.deferredSpeakingOwnsState = false
	if session.currentJob == nil {
		session.state = ttsSessionStateIdle
	}
}

func (c *ttsSessionPlaybackControl) DetachVoiceConnectionForDiagnosticReconnect() voiceConnection {
	if c == nil || c.manager == nil {
		return nil
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return nil
	}
	conn := session.voiceConn
	session.voiceConn = nil
	session.deferredSpeakingStopAt = time.Time{}
	session.deferredSpeakingOwnsState = false
	if conn != nil {
		session.suppressSelfVoiceLeave = true
	}
	return conn
}

func (c *ttsSessionPlaybackControl) RestoreVoiceConnectionAfterDiagnosticReconnect(conn voiceConnection) {
	if c == nil || c.manager == nil || conn == nil {
		return
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return
	}
	if session.voiceConn == nil {
		session.voiceConn = conn
	}
	session.suppressSelfVoiceLeave = false
}

func (c *ttsSessionPlaybackControl) markPlayedAudio() {
	if c == nil || c.manager == nil {
		return
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return
	}
	session.playedAudioForJob = true
}

func (c *ttsSessionPlaybackControl) DeferTTSPlaybackSpeakingStop(_ bool) bool {
	// Synthetic silence can race the next job's real Opus frames. End speaking
	// immediately after playback instead of keeping the transport warm.
	return false
}

func (c *ttsSessionPlaybackControl) StartDeferredSpeakingBridge() {
	if c == nil || c.manager == nil {
		return
	}

	c.deferredBridgeMu.Lock()
	defer c.deferredBridgeMu.Unlock()
	if c.deferredBridgeCancel != nil {
		return
	}

	c.manager.mux.Lock()
	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) || session.voiceConn == nil || session.deferredSpeakingStopAt.IsZero() {
		c.manager.mux.Unlock()
		return
	}
	conn := session.voiceConn
	bridgeCtx, cancel := context.WithCancel(session.ctx)
	done := make(chan struct{})
	c.deferredBridgeCancel = cancel
	c.deferredBridgeDone = done
	c.deferredBridgeConn = conn
	c.manager.mux.Unlock()

	go func() {
		defer close(done)
		for {
			if err := waitForTTSPlaybackFrame(bridgeCtx, ttsPlaybackFrameDuration); err != nil {
				return
			}
			err := conn.SendOpusFrame(bridgeCtx, []byte{0xF8, 0xFF, 0xFE})
			if err == nil {
				continue
			}
			if bridgeCtx.Err() != nil || stdErrors.Is(err, context.Canceled) {
				return
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSendFailure, ttsSessionErrorLogFields(c.guildID, err, nil))
			c.manager.dropDeferredSpeakingConnection(c.guildID, session, conn)
			return
		}
	}()
}

func (c *ttsSessionPlaybackControl) StopDeferredSpeakingBridge() error {
	if c == nil {
		return nil
	}

	c.deferredBridgeMu.Lock()
	cancel := c.deferredBridgeCancel
	done := c.deferredBridgeDone
	conn := c.deferredBridgeConn
	c.deferredBridgeCancel = nil
	c.deferredBridgeDone = nil
	c.deferredBridgeConn = nil
	c.deferredBridgeMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		timer := time.NewTimer(ttsDeferredSpeakingBridgeStopTimeout)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			c.dropDeferredSpeakingBridgeConnection(conn)
			return errTTSPlaybackSpeakingBridgeStop
		}
	}
	return nil
}

func (c *ttsSessionPlaybackControl) dropDeferredSpeakingBridgeConnection(conn voiceConnection) {
	if c == nil || c.manager == nil || conn == nil {
		return
	}

	guildID := strings.TrimSpace(c.guildID)
	c.manager.mux.Lock()
	session := c.manager.sessions[guildID]
	detached := false
	if session != nil && c.manager.sessions[guildID] == session && !session.clearing && session.voiceConn == conn {
		session.voiceConn = nil
		session.deferredSpeakingStopAt = time.Time{}
		session.deferredSpeakingOwnsState = false
		session.state = ttsSessionStateIdle
		detached = true
	}
	c.manager.mux.Unlock()
	if !detached {
		return
	}

	go func() {
		if err := conn.Disconnect(); err != nil {
			logTTSEvent(ttsLogLevelWarn, ttsLogEventSession, ttsLogOutcomeFailure, ttsLogReasonDisconnectFailure, ttsSessionErrorLogFields(c.guildID, err, nil))
		}
	}()
}

func (c *ttsSessionPlaybackControl) setState(state ttsSessionState) {
	if c == nil || c.manager == nil {
		return
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return
	}
	session.state = state
}

func (c *ttsSessionPlaybackControl) attachVoiceConnection(conn voiceConnection) bool {
	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return false
	}
	if conn != nil && session.voiceConn != conn {
		session.voiceConnGeneration++
		session.voiceConnectedAt = time.Now()
		session.deferredSpeakingStopAt = time.Time{}
		session.deferredSpeakingOwnsState = false
	}
	session.voiceConn = conn
	session.suppressSelfVoiceLeave = false
	return true
}

func (m *ttsSessionManager) suppressesSelfVoiceLeave(guildID string) bool {
	if m == nil {
		return false
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false
	}

	m.mux.Lock()
	defer m.mux.Unlock()

	session := m.sessions[guildID]
	return session != nil && session.suppressSelfVoiceLeave
}

func (s *guildTTSSession) matchesJob(job *ttsIngressJob) bool {
	if s == nil || s.currentJob == nil || job == nil {
		return false
	}

	return ttsJobsMatchIdentity(s.currentJob, job)
}

func (s *guildTTSSession) cancelLookaheadLocked() context.CancelFunc {
	if s == nil || s.lookahead == nil {
		return nil
	}
	cancel := s.lookahead.cancel
	s.lookahead = nil
	return cancel
}

func (m *ttsSessionManager) startBufferedLookahead(guildID string, currentJob *ttsIngressJob) {
	if m == nil || m.bot == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	var future *ttsPreparedPlaybackFuture
	var priorCancel context.CancelFunc

	m.mux.Lock()
	session := m.sessions[guildID]
	if session == nil || session.clearing || session.ctx.Err() != nil || session.currentJob == nil || session.state != ttsSessionStatePlaying || len(session.queue) == 0 {
		m.mux.Unlock()
		return
	}
	if currentJob != nil && !session.matchesJob(currentJob) {
		m.mux.Unlock()
		return
	}
	headJob := cloneTTSIngressJob(session.queue[0])
	if headJob == nil {
		m.mux.Unlock()
		return
	}
	if !tts.CanSpeculativelySynthesize(headJob.VoiceKey) {
		m.mux.Unlock()
		return
	}
	if session.lookahead != nil {
		if ttsJobsMatchIdentity(session.lookahead.job, headJob) {
			m.mux.Unlock()
			return
		}
		priorCancel = session.cancelLookaheadLocked()
	}
	lookaheadCtx, cancel := context.WithCancel(session.ctx)
	future = &ttsPreparedPlaybackFuture{job: headJob, done: make(chan struct{}), cancel: cancel}
	session.lookahead = future
	m.mux.Unlock()

	if priorCancel != nil {
		priorCancel()
	}

	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				future.err = ttsRecoveredPanicError("panic preparing buffered TTS playback", recovered)
			}
			close(future.done)
		}()
		prepared, err := m.bot.prepareBufferedTTSPlayback(lookaheadCtx, headJob)
		future.prepared = cloneTTSPreparedPlayback(prepared)
		future.err = err
	}()
}

func (m *ttsSessionManager) consumeBufferedLookahead(ctx context.Context, guildID string, job *ttsIngressJob) (*ttsPreparedPlayback, bool, error) {
	if m == nil {
		return nil, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" || job == nil {
		return nil, false, nil
	}

	for {
		m.mux.Lock()
		session := m.sessions[guildID]
		if session == nil || session.clearing {
			m.mux.Unlock()
			if ctx.Err() != nil {
				return nil, false, ctx.Err()
			}
			return nil, false, nil
		}
		future := session.lookahead
		if future == nil || !ttsJobsMatchIdentity(future.job, job) {
			m.mux.Unlock()
			return nil, false, nil
		}
		select {
		case <-future.done:
			cancel := future.cancel
			session.lookahead = nil
			prepared := cloneTTSPreparedPlayback(future.prepared)
			err := future.err
			m.mux.Unlock()
			if cancel != nil {
				cancel()
			}
			if err != nil {
				if ctx.Err() != nil {
					return nil, false, ctx.Err()
				}
				if stdErrors.Is(err, context.Canceled) {
					return nil, false, nil
				}
				logger.Debug("Discarding failed TTS lookahead for guild %s message %s: %s", guildID, strings.TrimSpace(job.MessageID), formatTTSProseErrorDiagnostic(err, ttsJobPrivateLogText(job)...))
				return nil, false, nil
			}
			if prepared == nil {
				return nil, false, nil
			}
			return prepared, true, nil
		default:
			done := future.done
			m.mux.Unlock()
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case <-done:
			}
		}
	}
}

func (m *ttsSessionManager) discardLookahead(guildID string, job *ttsIngressJob) {
	if m == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" || job == nil {
		return
	}

	var cancel context.CancelFunc
	m.mux.Lock()
	session := m.sessions[guildID]
	if session != nil && session.lookahead != nil && ttsJobsMatchIdentity(session.lookahead.job, job) {
		cancel = session.cancelLookaheadLocked()
	}
	m.mux.Unlock()
	if cancel != nil {
		cancel()
	}
}

func ttsJobsMatchIdentity(a, b *ttsIngressJob) bool {
	if a == nil || b == nil {
		return false
	}

	return strings.TrimSpace(a.GuildID) == strings.TrimSpace(b.GuildID) &&
		strings.TrimSpace(a.MessageID) == strings.TrimSpace(b.MessageID) &&
		strings.TrimSpace(a.AuthorID) == strings.TrimSpace(b.AuthorID) &&
		strings.TrimSpace(a.TargetVoiceChannelID) == strings.TrimSpace(b.TargetVoiceChannelID)
}

func cloneTTSIngressJob(job *ttsIngressJob) *ttsIngressJob {
	if job == nil {
		return nil
	}
	cloned := *job
	cloned.GuildID = strings.TrimSpace(cloned.GuildID)
	cloned.TextChannelID = strings.TrimSpace(cloned.TextChannelID)
	cloned.MessageID = strings.TrimSpace(cloned.MessageID)
	cloned.JobID = strings.TrimSpace(cloned.JobID)
	if cloned.JobID == "" && cloned.GuildID != "" && cloned.MessageID != "" {
		cloned.JobID = cloned.GuildID + ":" + cloned.MessageID
	}
	cloned.AuthorID = strings.TrimSpace(cloned.AuthorID)
	cloned.NormalizedText = strings.TrimSpace(cloned.NormalizedText)
	cloned.TargetVoiceChannelID = strings.TrimSpace(cloned.TargetVoiceChannelID)
	cloned.VoiceKey = strings.TrimSpace(cloned.VoiceKey)

	return &cloned
}
