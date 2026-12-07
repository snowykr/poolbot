package music

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ErrInvalidTrack reports a track that cannot enter a music session.
var ErrInvalidTrack = errors.New("music track is invalid")

// ErrQueueFull reports that a guild music queue has reached its configured capacity.
var ErrQueueFull = errors.New("music queue is full")

// ErrVoiceChannelConflict reports that a guild session is owned by another voice channel.
var ErrVoiceChannelConflict = errors.New("music session is locked to another voice channel")

// ErrStopInProgress reports that a track could not be queued because the guild
// session was still tearing down a stop when the caller gave up waiting.
var ErrStopInProgress = errors.New("music session stop is in progress")

// Track describes a resolved music item queued for playback.
type Track struct {
	GuildID        string
	URL            string
	Title          string
	Duration       string
	Thumbnail      string
	Uploader       string
	RequestedByID  string
	RequestedBy    string
	VoiceChannelID string
	IsLive         bool
	QueueItemID    string
}

// PlaybackControl is passed through playback contexts so frame delivery can
// backpressure while a session is paused without restarting the track.
type PlaybackControl interface {
	WaitIfPaused(context.Context) error
}

type playbackControlContextKey struct{}

// PlaybackControlFromContext returns the session-owned playback gate attached to ctx.
func PlaybackControlFromContext(ctx context.Context) PlaybackControl {
	if ctx == nil {
		return nil
	}
	control, _ := ctx.Value(playbackControlContextKey{}).(PlaybackControl)
	return control
}

// PlaybackFunc plays a resolved track until completion or context cancellation.
type PlaybackFunc func(context.Context, Track) error

// SessionEvent reports a guild session state mutation.
type SessionEvent struct {
	GuildID  string
	Snapshot SessionSnapshot
}

// SessionEventCallback observes state changes. It is invoked after mutation and outside manager locks.
type SessionEventCallback func(SessionEvent)

// SessionLogEvent reports operationally relevant music session transitions.
type SessionLogEvent struct {
	Event                string
	Action               string
	Outcome              string
	Reason               string
	GuildID              string
	VoiceChannelID       string
	RequestedByID        string
	QueueItemID          string
	TrackTitle           string
	TrackURL             string
	QueueLen             int
	HistoryLen           int
	ClearQueue           bool
	Error                error
	ResumeFromMS         int
	SentPackets          int
	ResumeAttempt        int
	Classification       string
	RetryMetadataPresent bool
	HiddenPending        bool
	RetryPending         bool
}

// SessionLogCallback observes session diagnostic events. It is invoked outside manager locks.
type SessionLogCallback func(SessionLogEvent)

// RecoverableRetryPolicy decides whether a recoverable transport failure should
// reconnect and retry playback for the same voice channel.
type RecoverableRetryPolicy func(guildID, voiceChannelID string) bool

// SessionSnapshot captures a guild session's current playback and queued tracks.
type SessionSnapshot struct {
	Current               *Track
	Queue                 []Track
	Playing               bool
	Paused                bool
	PreviousAvailable     bool
	RestartArmed          bool
	QueueGeneration       uint64
	CurrentStartedAt      time.Time
	CurrentEstimatedEndAt time.Time
}

// SessionManager owns music playback queues for Discord guilds.
type SessionManager struct {
	mu                           sync.Mutex
	sessions                     map[string]*guildSession
	playback                     PlaybackFunc
	voiceLifecycle               VoiceLifecycle
	trackPlayer                  TrackPlayer
	maxQueueSize                 int
	playbackTimeout              func(Track) time.Duration
	playbackTimeoutAdjustsResume bool
	now                          func() time.Time
	eventCallback                SessionEventCallback
	logCallback                  SessionLogCallback
	recoverableRetryPolicy       RecoverableRetryPolicy
	ownVoiceChannelFn            OwnVoiceChannelFunc
	stopTeardownEnqueueWait      time.Duration
}

type guildSession struct {
	queue                   *Queue
	playing                 bool
	current                 *Track
	currentCancel           context.CancelFunc
	currentStartedAt        time.Time
	currentEstimatedEndAt   time.Time
	currentPausedAt         time.Time
	currentTimeoutResumedAt time.Time
	loopCancel              context.CancelFunc
	done                    chan struct{}
	targetVoiceChannelID    string
	voiceConn               VoiceConnection
	voiceConnGeneration     uint64
	generation              uint64
	skipRequested           bool
	stopRequested           bool
	queueClearingTeardown   bool
	voiceTransportFailed    bool
	voiceLeaveObserved      bool
	previousRequested       bool
	paused                  bool
	restartArmed            bool
	history                 []Track
	returnSlot              *Track
	previousSlot            *Track
	retrySlot               *playbackAttempt
	terminalDiagnostics     sessionPendingDiagnostics
	queueGeneration         uint64
	nextQueueItemNumber     uint64
	selfVoiceLeaves         []*selfVoiceLeave
}

type sessionPlaybackControl struct {
	manager *SessionManager
	guildID string
	session *guildSession
}

func defaultPlaybackTimeout(Track) time.Duration { return unlimitedPlaybackTime }

// NewSessionManager creates a music session manager with optional queue and timeout settings.
func NewSessionManager(playback PlaybackFunc, options ...SessionOption) *SessionManager {
	if playback == nil {
		playback = func(context.Context, Track) error { return nil }
	}
	manager := &SessionManager{
		sessions:        make(map[string]*guildSession),
		playback:        playback,
		maxQueueSize:    defaultMaxQueueSize,
		playbackTimeout: defaultPlaybackTimeout,
		now:             time.Now,

		stopTeardownEnqueueWait: defaultStopTeardownEnqueueWait,
	}
	for _, option := range options {
		if option != nil {
			option(manager)
		}
	}
	return manager
}

// Enqueue adds a track to a guild session and starts playback when idle.
func (m *SessionManager) Enqueue(ctx context.Context, guildID string, track Track) error {
	if ctx == nil {
		return fmt.Errorf("music enqueue context is nil")
	}
	if err := validateTrack(track); err != nil {
		return err
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return fmt.Errorf("%w: guild id is empty", ErrInvalidTrack)
	}

	var event *SessionEvent
	session, err := m.lockSessionAcceptingTracks(ctx, normalizedGuildID)
	if err != nil {
		return err
	}
	previousTargetVoiceChannelID := session.targetVoiceChannelID
	trackVoiceChannelID := strings.TrimSpace(track.VoiceChannelID)
	if session.targetVoiceChannelID == "" {
		session.targetVoiceChannelID = trackVoiceChannelID
	} else if trackVoiceChannelID != "" && session.targetVoiceChannelID != trackVoiceChannelID {
		m.mu.Unlock()
		return ErrVoiceChannelConflict
	}
	if strings.TrimSpace(track.QueueItemID) == "" {
		session.nextQueueItemNumber++
		track.QueueItemID = fmt.Sprintf("q-%d", session.nextQueueItemNumber)
	}
	if err := session.queue.Enqueue(track); err != nil {
		session.targetVoiceChannelID = previousTargetVoiceChannelID
		m.mu.Unlock()
		return err
	}
	session.queueGeneration++
	event = m.newSessionEventLocked(normalizedGuildID, session)
	if session.playing {
		m.mu.Unlock()
		m.emitEvent(event)
		return nil
	}
	session.generation++
	session.skipRequested = false
	session.stopRequested = false
	session.queueClearingTeardown = false
	session.voiceTransportFailed = false
	session.voiceLeaveObserved = false
	session.previousRequested = false
	generation := session.generation
	session.playing = true
	loopCtx, loopCancel := context.WithCancel(ctx)
	session.loopCancel = loopCancel
	done := make(chan struct{})
	session.done = done
	event = m.newSessionEventLocked(normalizedGuildID, session)
	m.mu.Unlock()

	m.emitEvent(event)
	go m.playLoop(loopCtx, normalizedGuildID, session, generation, done)
	return nil
}

// Snapshot returns a copy of a guild session's current playback state.
func (m *SessionManager) Snapshot(guildID string) SessionSnapshot {
	if m == nil {
		return SessionSnapshot{}
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return SessionSnapshot{}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		return SessionSnapshot{}
	}
	return m.snapshotLocked(session)
}

func (m *SessionManager) playLoop(ctx context.Context, guildID string, session *guildSession, generation uint64, done chan struct{}) {
	defer close(done)
	for {
		m.mu.Lock()
		if m.sessions[guildID] != session || session.generation != generation {
			m.mu.Unlock()
			return
		}
		if ctx.Err() != nil {
			conn := session.takeVoiceConnectionLocked()
			terminalDiagnostics := session.pendingDiagnosticsLocked()
			session.prepareTerminalLocked(true)
			m.mu.Unlock()
			event, _ := m.disconnectThenFinishTerminal(guildID, session, generation, conn, true, false, terminalDiagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			return
		}
		attempt, ok := session.nextTrackLocked()
		diagnostics := session.pendingDiagnosticsLocked()
		if !ok {
			conn := session.takeVoiceConnectionLocked()
			terminalDiagnostics := session.pendingDiagnosticsLocked()
			session.prepareTerminalLocked(false)
			m.mu.Unlock()
			event, shouldContinue := m.disconnectThenFinishTerminal(guildID, session, generation, conn, false, true, terminalDiagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			if shouldContinue {
				continue
			}
			return
		}
		track := attempt.Track
		m.mu.Unlock()

		m.emitLog(SessionLogEvent{
			Event:          "music_session",
			Action:         "join",
			Outcome:        "start",
			GuildID:        guildID,
			VoiceChannelID: track.VoiceChannelID,
			RequestedByID:  track.RequestedByID,
			QueueItemID:    track.QueueItemID,
			TrackTitle:     track.Title,
			TrackURL:       track.URL,
			HiddenPending:  diagnostics.hiddenPending,
			RetryPending:   diagnostics.retryPending,
		})
		conn, joinErr := m.ensureVoiceConnection(ctx, guildID, session, generation, track)
		if joinErr != nil {
			m.mu.Lock()
			if m.sessions[guildID] != session || session.generation != generation {
				m.mu.Unlock()
				return
			}
			queueLen := session.queue.len()
			historyLen := len(session.history)
			diagnostics := session.pendingDiagnosticsLocked()
			m.mu.Unlock()
			m.emitLog(SessionLogEvent{
				Event:          "music_session",
				Action:         "join",
				Outcome:        "failure",
				Reason:         "join_error",
				GuildID:        guildID,
				VoiceChannelID: track.VoiceChannelID,
				RequestedByID:  track.RequestedByID,
				QueueItemID:    track.QueueItemID,
				TrackTitle:     track.Title,
				TrackURL:       track.URL,
				QueueLen:       queueLen,
				HistoryLen:     historyLen,
				ClearQueue:     false,
				Error:          joinErr,
				HiddenPending:  diagnostics.hiddenPending,
				RetryPending:   diagnostics.retryPending,
			})
			event, shouldContinue := m.disconnectThenFinishTerminal(guildID, session, generation, nil, false, true, diagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			if shouldContinue {
				continue
			}
			return
		}

		playCtx, cancel := m.playbackContext(ctx, guildID, session, attempt)
		current := track
		m.mu.Lock()
		if m.sessions[guildID] != session || session.generation != generation {
			m.mu.Unlock()
			cancel()
			return
		}
		session.current = &current
		session.currentCancel = cancel
		session.setCurrentTimingLocked(m.now, attempt)
		session.currentTimeoutResumedAt = time.Now()
		event := m.newSessionEventLocked(guildID, session)
		diagnostics = session.pendingDiagnosticsLocked()
		m.mu.Unlock()
		m.emitEvent(event)
		m.emitLog(SessionLogEvent{
			Event:          "music_session",
			Action:         "play_track",
			Outcome:        "start",
			GuildID:        guildID,
			VoiceChannelID: track.VoiceChannelID,
			RequestedByID:  track.RequestedByID,
			QueueItemID:    track.QueueItemID,
			TrackTitle:     track.Title,
			TrackURL:       track.URL,
			HiddenPending:  diagnostics.hiddenPending,
			RetryPending:   diagnostics.retryPending,
		})

		err := m.playTrack(playCtx, conn, track)
		cancel()

		m.mu.Lock()
		currentSession := m.sessions[guildID]
		if currentSession != session || session.generation != generation {
			m.mu.Unlock()
			return
		}
		skipped := session.skipRequested
		stopped := session.stopRequested
		previousRequested := session.previousRequested
		finishedTrack := copyTrackValue(session.current)
		session.clearCurrentLocked()
		session.skipRequested = false
		session.previousRequested = false
		if stopped {
			conn := session.takeVoiceConnectionLocked()
			session.stopRequested = false
			terminalDiagnostics := session.pendingDiagnosticsLocked()
			session.prepareTerminalLocked(true)
			m.mu.Unlock()
			event, _ := m.disconnectThenFinishTerminal(guildID, session, generation, conn, true, false, terminalDiagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			return
		}
		if ctx.Err() != nil {
			conn := session.takeVoiceConnectionLocked()
			terminalDiagnostics := session.pendingDiagnosticsLocked()
			session.prepareTerminalLocked(true)
			m.mu.Unlock()
			event, _ := m.disconnectThenFinishTerminal(guildID, session, generation, conn, true, false, terminalDiagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			return
		}
		var recoverable *RecoverableTransportPlaybackError
		retryAllowed := true
		if m.recoverableRetryPolicy != nil {
			retryAllowed = m.recoverableRetryPolicy(guildID, track.VoiceChannelID)
		}
		recoverableTransportFailure := err != nil && errors.As(err, &recoverable)
		removedFromVoiceChannel := false
		if recoverableTransportFailure {
			session.voiceTransportFailed = true
			removedFromVoiceChannel = m.removedFromVoiceChannelLocked(guildID, session)
		}
		if recoverableTransportFailure && !removedFromVoiceChannel && !skipped && !previousRequested && retryAllowed && m.voiceLifecycle != nil && attempt.ResumeAttempt == 0 && finishedTrack != nil {
			conn := session.takeVoiceConnectionLocked()
			session.installRetryLocked(*finishedTrack, attempt, recoverable)
			queueLen := session.queue.len()
			historyLen := len(session.history)
			diagnostics := session.pendingDiagnosticsLocked()
			retryLog := SessionLogEvent{
				Event:                "music_session",
				Action:               "play_track",
				Outcome:              "retrying",
				Reason:               "recoverable_voice_transport",
				GuildID:              guildID,
				VoiceChannelID:       track.VoiceChannelID,
				RequestedByID:        track.RequestedByID,
				QueueItemID:          track.QueueItemID,
				TrackTitle:           track.Title,
				TrackURL:             track.URL,
				QueueLen:             queueLen,
				HistoryLen:           historyLen,
				ClearQueue:           false,
				Error:                err,
				ResumeFromMS:         recoverable.ResumeMS,
				SentPackets:          recoverable.SentPackets,
				ResumeAttempt:        attempt.ResumeAttempt + 1,
				Classification:       recoverable.Classification,
				RetryMetadataPresent: true,
				HiddenPending:        diagnostics.hiddenPending,
				RetryPending:         diagnostics.retryPending,
			}
			m.mu.Unlock()
			m.disconnectSessionVoiceConnection(guildID, session, conn)
			m.emitLog(retryLog)
			continue
		}
		if recoverableTransportFailure && removedFromVoiceChannel {
			conn := session.takeVoiceConnectionLocked()
			queueLen := session.queue.len()
			historyLen := len(session.history)
			diagnostics := session.pendingDiagnosticsLocked()
			session.prepareTerminalLocked(true)
			m.mu.Unlock()
			m.emitLog(SessionLogEvent{
				Event:                "music_session",
				Action:               "play_track",
				Outcome:              "stopped",
				Reason:               SessionLogReasonRemovedFromVoiceChannel,
				GuildID:              guildID,
				VoiceChannelID:       track.VoiceChannelID,
				RequestedByID:        track.RequestedByID,
				QueueItemID:          track.QueueItemID,
				TrackTitle:           track.Title,
				TrackURL:             track.URL,
				QueueLen:             queueLen,
				HistoryLen:           historyLen,
				ClearQueue:           true,
				ResumeFromMS:         recoverable.ResumeMS,
				SentPackets:          recoverable.SentPackets,
				ResumeAttempt:        attempt.ResumeAttempt,
				Classification:       recoverable.Classification,
				RetryMetadataPresent: true,
				HiddenPending:        diagnostics.hiddenPending,
				RetryPending:         diagnostics.retryPending,
			})
			event, _ := m.disconnectThenFinishTerminal(guildID, session, generation, conn, true, false, diagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			return
		}
		if recoverableTransportFailure && !skipped && !previousRequested && !retryAllowed {
			conn := session.takeVoiceConnectionLocked()
			queueLen := session.queue.len()
			historyLen := len(session.history)
			diagnostics := session.pendingDiagnosticsLocked()
			session.prepareTerminalLocked(true)
			m.mu.Unlock()
			m.emitLog(SessionLogEvent{
				Event:                "music_session",
				Action:               "play_track",
				Outcome:              "failure",
				Reason:               "recoverable_voice_transport_retry_blocked",
				GuildID:              guildID,
				VoiceChannelID:       track.VoiceChannelID,
				RequestedByID:        track.RequestedByID,
				QueueItemID:          track.QueueItemID,
				TrackTitle:           track.Title,
				TrackURL:             track.URL,
				QueueLen:             queueLen,
				HistoryLen:           historyLen,
				ClearQueue:           true,
				Error:                err,
				ResumeFromMS:         recoverable.ResumeMS,
				SentPackets:          recoverable.SentPackets,
				ResumeAttempt:        attempt.ResumeAttempt,
				Classification:       recoverable.Classification,
				RetryMetadataPresent: true,
				HiddenPending:        diagnostics.hiddenPending,
				RetryPending:         diagnostics.retryPending,
			})
			event, _ := m.disconnectThenFinishTerminal(guildID, session, generation, conn, true, false, diagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			return
		}
		if finishedTrack != nil && !previousRequested && (err == nil || skipped) {
			session.addHistoryLocked(*finishedTrack)
			session.restartArmed = false
		}
		if skipped && !previousRequested {
			session.restartArmed = false
		}
		controlTransition := skipped || previousRequested
		terminalPlaybackError := err != nil && !controlTransition && m.voiceLifecycle != nil
		if err != nil && !skipped && m.voiceLifecycle == nil {
			terminalPlaybackError = session.queue.empty() && session.returnSlot == nil && session.previousSlot == nil
		}
		if terminalPlaybackError {
			conn := session.takeVoiceConnectionLocked()
			queueLen := session.queue.len()
			historyLen := len(session.history)
			diagnostics := session.pendingDiagnosticsLocked()
			session.prepareTerminalLocked(false)
			m.mu.Unlock()
			m.emitLog(SessionLogEvent{
				Event:          "music_session",
				Action:         "play_track",
				Outcome:        "failure",
				Reason:         "playback_error",
				GuildID:        guildID,
				VoiceChannelID: track.VoiceChannelID,
				RequestedByID:  track.RequestedByID,
				QueueItemID:    track.QueueItemID,
				TrackTitle:     track.Title,
				TrackURL:       track.URL,
				QueueLen:       queueLen,
				HistoryLen:     historyLen,
				ClearQueue:     false,
				Error:          err,
				HiddenPending:  diagnostics.hiddenPending,
				RetryPending:   diagnostics.retryPending,
			})
			event, shouldContinue := m.disconnectThenFinishTerminal(guildID, session, generation, conn, false, true, diagnostics)
			if event != nil {
				m.emitEvent(event)
			}
			if shouldContinue {
				m.emitLog(SessionLogEvent{
					Event:          "music_session",
					Action:         "rejoin",
					Outcome:        "retrying",
					Reason:         "pending_queue_after_playback_error",
					GuildID:        guildID,
					VoiceChannelID: track.VoiceChannelID,
					QueueLen:       queueLen,
					HistoryLen:     historyLen,
					HiddenPending:  diagnostics.hiddenPending,
					RetryPending:   diagnostics.retryPending,
				})
				continue
			}
			return
		}
		if err == nil {
			m.emitLog(SessionLogEvent{
				Event:          "music_session",
				Action:         "play_track",
				Outcome:        "success",
				GuildID:        guildID,
				VoiceChannelID: track.VoiceChannelID,
				RequestedByID:  track.RequestedByID,
				QueueItemID:    track.QueueItemID,
				TrackTitle:     track.Title,
				TrackURL:       track.URL,
				QueueLen:       session.queue.len(),
				HistoryLen:     len(session.history),
				HiddenPending:  session.hasHiddenPendingLocked(),
				RetryPending:   session.hasRetryPendingLocked(),
			})
		}
		event = m.newSessionEventLocked(guildID, session)
		m.mu.Unlock()
		m.emitEvent(event)
	}
}

func (m *SessionManager) playbackContext(ctx context.Context, guildID string, session *guildSession, attempt playbackAttempt) (context.Context, context.CancelFunc) {
	controlCtx := context.WithValue(ctx, playbackControlContextKey{}, &sessionPlaybackControl{manager: m, guildID: guildID, session: session})
	attemptCtx := context.WithValue(controlCtx, playbackAttemptContextKey{}, attempt.contextValue())
	var timeout time.Duration = unlimitedPlaybackTime
	if m.playbackTimeout != nil {
		timeout = m.playbackTimeout(attempt.Track)
	}
	unlimited := timeout == unlimitedPlaybackTime
	if m.playbackTimeoutAdjustsResume && !unlimited && attempt.ResumeMS > 0 {
		timeout -= time.Duration(attempt.ResumeMS) * time.Millisecond
		if timeout < 0 {
			timeout = 0
		}
	}
	if unlimited {
		return context.WithCancel(attemptCtx)
	}
	playCtx, cancel := context.WithCancel(attemptCtx)
	go m.cancelAfterActivePlaybackTimeout(playCtx, cancel, guildID, session, timeout)
	return playCtx, cancel
}

func (m *SessionManager) cancelAfterActivePlaybackTimeout(ctx context.Context, cancel context.CancelFunc, guildID string, session *guildSession, timeout time.Duration) {
	if timeout < 0 {
		cancel()
		return
	}
	ticker := time.NewTicker(activePlaybackTimeoutCheckInterval(timeout))
	defer ticker.Stop()

	remaining := timeout
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			m.mu.Lock()
			current := m.sessions[guildID] == session
			paused := current && session.paused
			resumedAt := session.currentTimeoutResumedAt
			m.mu.Unlock()
			if !current {
				return
			}
			if paused {
				last = now
				continue
			}
			if resumedAt.After(last) {
				last = resumedAt
			}
			if !now.After(last) {
				continue
			}
			remaining -= now.Sub(last)
			last = now
			if remaining <= 0 {
				cancel()
				return
			}
		}
	}
}

func activePlaybackTimeoutCheckInterval(timeout time.Duration) time.Duration {
	interval := timeout / 10
	if interval < time.Millisecond {
		return time.Millisecond
	}
	if interval > 10*time.Millisecond {
		return 10 * time.Millisecond
	}
	return interval
}

func (c *sessionPlaybackControl) WaitIfPaused(ctx context.Context) error {
	if c == nil || c.manager == nil || c.session == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.manager.mu.Lock()
		paused := c.manager.sessions[c.guildID] == c.session && c.session.paused
		c.manager.mu.Unlock()
		if !paused {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (s *guildSession) nextTrackLocked() (playbackAttempt, bool) {
	if s.retrySlot != nil {
		attempt := *s.retrySlot
		s.retrySlot = nil
		return attempt, true
	}
	if s.previousSlot != nil {
		track := *s.previousSlot
		s.previousSlot = nil
		return playbackAttempt{Track: track}, true
	}
	if s.returnSlot != nil {
		track := *s.returnSlot
		s.returnSlot = nil
		return playbackAttempt{Track: track}, true
	}
	track, ok := s.queue.popFront()
	if ok {
		s.queueGeneration++
	}
	return playbackAttempt{Track: track}, ok
}

func (s *guildSession) installRetryLocked(track Track, currentAttempt playbackAttempt, recoverable *RecoverableTransportPlaybackError) {
	if recoverable == nil {
		return
	}
	s.retrySlot = &playbackAttempt{
		Track:          track,
		ResumeMS:       recoverable.ResumeMS,
		ResumeAttempt:  currentAttempt.ResumeAttempt + 1,
		SentPackets:    recoverable.SentPackets,
		Classification: recoverable.Classification,
	}
}

func (s *guildSession) clearRetryLocked() {
	s.retrySlot = nil
}

func (s *guildSession) addHistoryLocked(track Track) {
	if strings.TrimSpace(track.URL) == "" {
		return
	}
	s.history = append(s.history, track)
	if len(s.history) > 25 {
		s.history = append([]Track(nil), s.history[len(s.history)-25:]...)
	}
}

func (m *SessionManager) snapshotLocked(session *guildSession) SessionSnapshot {
	return SessionSnapshot{
		Current:               copyTrackPtr(session.current),
		Queue:                 session.queue.Snapshot(),
		Playing:               session.playing,
		Paused:                session.paused,
		PreviousAvailable:     len(session.history) > 0 || session.current != nil,
		RestartArmed:          session.restartArmed,
		CurrentStartedAt:      session.currentStartedAt,
		CurrentEstimatedEndAt: session.currentEstimatedEndAt,
		QueueGeneration:       session.queueGeneration,
	}
}

func (s *guildSession) setCurrentTimingLocked(now func() time.Time, attempt playbackAttempt) {
	startedAt := now()
	estimatedEndAt := time.Time{}
	track := attempt.Track
	if !track.IsLive {
		if duration, ok := TrackDuration(track.Duration); ok {
			remaining := max(duration-time.Duration(attempt.ResumeMS)*time.Millisecond, 0)
			estimatedEndAt = startedAt.Add(remaining)
		}
	}
	s.currentStartedAt = startedAt
	s.currentEstimatedEndAt = estimatedEndAt
	if s.paused {
		s.currentPausedAt = startedAt
	} else {
		s.currentPausedAt = time.Time{}
	}
}

func (s *guildSession) clearCurrentLocked() {
	s.current = nil
	s.currentCancel = nil
	s.currentStartedAt = time.Time{}
	s.currentEstimatedEndAt = time.Time{}
	s.currentPausedAt = time.Time{}
	s.currentTimeoutResumedAt = time.Time{}
}

func (m *SessionManager) newSessionEventLocked(guildID string, session *guildSession) *SessionEvent {
	if m.eventCallback == nil {
		return nil
	}
	if session.current == nil && session.retrySlot != nil {
		return nil
	}
	snapshot := m.snapshotLocked(session)
	return &SessionEvent{GuildID: guildID, Snapshot: snapshot}
}

func (m *SessionManager) emitEvent(event *SessionEvent) {
	if m == nil || event == nil || m.eventCallback == nil {
		return
	}
	callback := m.eventCallback
	go callback(*event)
}

func (m *SessionManager) emitLog(event SessionLogEvent) {
	if m == nil || m.logCallback == nil {
		return
	}
	callback := m.logCallback
	go callback(event)
}

func copyTrackPtr(track *Track) *Track {
	if track == nil {
		return nil
	}
	copied := *track
	return &copied
}

func copyTrackValue(track *Track) *Track {
	return copyTrackPtr(track)
}

func validateTrack(track Track) error {
	if strings.TrimSpace(track.URL) == "" {
		return ErrInvalidTrack
	}
	return nil
}
