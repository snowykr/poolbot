package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"poolbot/internal/logger"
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
	guildID                string
	ctx                    context.Context
	cancel                 context.CancelFunc
	wakeCh                 chan struct{}
	queue                  []*ttsIngressJob
	lookahead              *ttsPreparedPlaybackFuture
	currentJob             *ttsIngressJob
	state                  ttsSessionState
	targetVoiceChannelID   string
	configGeneration       int64
	voiceConn              voiceConnection
	voiceConnGeneration    int64
	lastPlaybackAt         time.Time
	playedAudioForJob      bool
	clearing               bool
	suppressSelfVoiceLeave bool
}

type ttsSessionPlaybackControl struct {
	manager *ttsSessionManager
	guildID string
	job     *ttsIngressJob
}

type ttsPreparedPlaybackFuture struct {
	job      *ttsIngressJob
	done     chan struct{}
	prepared *ttsPreparedPlayback
	err      error
	cancel   context.CancelFunc
}

func newTTSSessionManager(bot *Bot) *ttsSessionManager {
	manager := &ttsSessionManager{
		bot:           bot,
		idleTimeout:   defaultTTSPlaybackIdleTimeout,
		queueCapacity: defaultTTSQueueCapacityPerGuild,
		sessions:      make(map[string]*guildTTSSession),
	}
	if bot != nil && bot.config != nil {
		if bot.config.TTSPlaybackIdleTimeout > 0 {
			manager.idleTimeout = bot.config.TTSPlaybackIdleTimeout
		}
		if bot.config.TTSQueueCapacityPerGuild > 0 {
			manager.queueCapacity = bot.config.TTSQueueCapacityPerGuild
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

func (m *ttsSessionManager) Enqueue(job *ttsIngressJob) error {
	if m == nil {
		return fmt.Errorf("TTS session manager is unavailable")
	}
	job = cloneTTSIngressJob(job)
	if job == nil {
		return fmt.Errorf("TTS ingress job is nil")
	}
	if strings.TrimSpace(job.GuildID) == "" {
		return fmt.Errorf("TTS ingress job guild ID is required")
	}
	if err := m.jobMatchesLiveSelfMode(job); err != nil {
		return errTTSJobStale
	}

	jobVoiceChannelID := strings.TrimSpace(job.TargetVoiceChannelID)
	if m.bot != nil {
		unlock := m.bot.lockVoiceFeatureAdmission()
		defer unlock()
		lockedMusicVoiceChannelID := m.bot.currentMusicTargetVoiceChannelID(job.GuildID)
		if lockedMusicVoiceChannelID != "" && lockedMusicVoiceChannelID != jobVoiceChannelID {
			return errTTSVoiceChannelConflict
		}
	}

	m.mux.Lock()
	session := m.ensureSessionLocked(job.GuildID)
	if session.clearing {
		m.mux.Unlock()
		return errTTSJobStale
	}
	if session.targetVoiceChannelID == "" {
		session.targetVoiceChannelID = jobVoiceChannelID
	} else if session.targetVoiceChannelID != jobVoiceChannelID {
		m.mux.Unlock()
		return errTTSVoiceChannelConflict
	}
	if len(session.queue) >= m.queueCapacity {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventAdmission, ttsLogOutcomeDrop, ttsLogReasonQueueFull, ttsPlaybackLogFields(job, map[string]string{"queue_capacity": fmt.Sprintf("%d", m.queueCapacity), "queue_depth": fmt.Sprintf("%d", len(session.queue))}))
		m.mux.Unlock()
		return errTTSQueueFull
	}
	shouldPrewarm := session.currentJob != nil || len(session.queue) > 0
	session.queue = append(session.queue, job)
	session.configGeneration = job.ConfigGeneration
	wakeCh := session.wakeCh
	shouldPrimeLookahead := session.currentJob != nil && session.state == ttsSessionStatePlaying
	m.mux.Unlock()

	select {
	case wakeCh <- struct{}{}:
	default:
	}
	if shouldPrewarm {
		m.prewarmSynthReadiness(job)
	}
	if shouldPrimeLookahead {
		m.startBufferedLookahead(job.GuildID, nil)
	}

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
	sessions := make(map[string]*guildTTSSession, len(m.sessions))
	for guildID, session := range m.sessions {
		session.clearing = true
		session.state = ttsSessionStateDisconnecting
		sessions[guildID] = session
	}
	m.mux.Unlock()

	for guildID, session := range sessions {
		m.clearSessionResources(guildID, session, true)
	}
}

func (m *ttsSessionManager) CancelGuild(guildID string) {
	if m == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	m.mux.Lock()
	session := m.sessions[guildID]
	if session != nil {
		session.clearing = true
		session.state = ttsSessionStateDisconnecting
	}
	m.mux.Unlock()

	if session != nil {
		m.clearSessionResources(guildID, session, true)
	}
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
	for {
		job, ok := m.waitForNextJob(guildID, session)
		if !ok {
			return
		}
		if err := m.reserveJob(guildID, session, job); err != nil {
			if stdErrors.Is(err, context.Canceled) || session.ctx.Err() != nil {
				return
			}
			m.discardLookahead(guildID, job)
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
			m.setSessionIdleIfDrained(guildID, session)
			continue
		}

		control := &ttsSessionPlaybackControl{manager: m, guildID: guildID, job: cloneTTSIngressJob(job)}
		err := m.executor(session.ctx, control, cloneTTSIngressJob(job))
		if err != nil {
			if stdErrors.Is(err, context.Canceled) || session.ctx.Err() != nil {
				m.CancelGuild(guildID)
				return
			}
			if classifyTTSPlaybackFailure(err) == ttsPlaybackFailureActionJobScoped {
				m.discardLookahead(guildID, job)
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
				m.finishJob(guildID, session, job)
				continue
			}
			logger.Warn("Clearing TTS session for guild %s after terminal playback failure: %v", guildID, err)
			m.CancelGuild(guildID)
			return
		}

		m.finishJob(guildID, session, job)
	}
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
		idleWait := m.nextIdleWaitLocked(session)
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
			if m.clearIdleSession(guildID, session) {
				return nil, false
			}
			continue
		}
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
}

func (m *ttsSessionManager) nextIdleWaitLocked(session *guildTTSSession) time.Duration {
	if m == nil || m.idleTimeout <= 0 {
		return time.Millisecond
	}
	if session == nil || session.voiceConn == nil || session.lastPlaybackAt.IsZero() {
		return m.idleTimeout
	}

	remaining := time.Until(session.lastPlaybackAt.Add(m.idleTimeout))
	if remaining <= 0 {
		return time.Millisecond
	}

	return remaining
}

func (m *ttsSessionManager) clearIdleSession(guildID string, session *guildTTSSession) bool {
	m.mux.Lock()
	liveSession := m.sessions[guildID]
	if liveSession != session || session.clearing || session.currentJob != nil || len(session.queue) > 0 {
		m.mux.Unlock()
		return false
	}
	session.clearing = true
	fields := ttsSessionLogFields(guildID, session)
	m.mux.Unlock()

	logTTSEvent(ttsLogLevelInfo, ttsLogEventSession, ttsLogOutcomeSuccess, ttsLogReasonIdleDisconnect, fields)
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
			logger.Warn("Failed to disconnect active TTS voice connection for guild %s: %v", session.guildID, err)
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

func (c *ttsSessionPlaybackControl) SetConnected(conn voiceConnection) {
	c.setVoiceConnection(conn)
	c.setState(ttsSessionStateConnected)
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

func (c *ttsSessionPlaybackControl) setVoiceConnection(conn voiceConnection) {
	if c == nil || c.manager == nil {
		return
	}

	c.manager.mux.Lock()
	defer c.manager.mux.Unlock()

	session := c.manager.sessions[strings.TrimSpace(c.guildID)]
	if session == nil || !session.matchesJob(c.job) {
		return
	}
	if conn != nil && session.voiceConn != conn {
		session.voiceConnGeneration++
	}
	session.voiceConn = conn
	session.suppressSelfVoiceLeave = false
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
	if headJob == nil || canStreamTTSVoice(headJob.VoiceKey) {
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
				logger.Debug("Discarding failed TTS lookahead for guild %s message %s: %v", guildID, strings.TrimSpace(job.MessageID), err)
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
