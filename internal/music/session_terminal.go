package music

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// RequestStop requests guild playback shutdown without waiting for disconnect completion.
func (m *SessionManager) RequestStop(guildID string) bool {
	_, stopped := m.requestStopIntent(guildID, false)
	return stopped
}

// RequestStopAfterObservedVoiceLeave is RequestStop for a stop caused by the
// music bot having already left its voice channel, so the teardown that
// follows produces no further leave of its own.
func (m *SessionManager) RequestStopAfterObservedVoiceLeave(guildID string) bool {
	_, stopped := m.requestStopIntent(guildID, true)
	return stopped
}

// Stop cancels guild playback, clears the pending queue, and waits for completion.
func (m *SessionManager) Stop(guildID string) bool {
	done, stopped := m.requestStopIntent(guildID, false)
	if !stopped {
		return false
	}
	waitSessionDone(done)
	return true
}

func (m *SessionManager) requestStopIntent(guildID string, voiceLeaveObserved bool) (<-chan struct{}, bool) {
	if m == nil {
		return nil, false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return nil, false
	}

	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		m.mu.Unlock()
		return nil, false
	}
	activeDone := session.activeDoneLocked()
	if voiceLeaveObserved {
		session.voiceLeaveObserved = true
	}
	if !session.hasActiveStopWorkLocked(activeDone) && !session.hasPendingTrackLocked() {
		m.mu.Unlock()
		return nil, false
	}

	hadPendingTracks := session.hasPendingTrackLocked()
	session.applyStopIntentLocked()
	if hadPendingTracks {
		session.queueGeneration++
	}
	cancel := session.currentCancel
	if cancel == nil && (session.playing || activeDone != nil) {
		cancel = session.loopCancel
	}
	if cancel == nil && activeDone == nil {
		session.playing = false
		session.current = nil
		session.currentCancel = nil
		session.loopCancel = nil
		session.targetVoiceChannelID = ""
	}
	event := m.newSessionEventLocked(normalizedGuildID, session)
	m.mu.Unlock()

	m.emitEvent(event)
	if cancel != nil {
		cancel()
	}
	return activeDone, true
}

type sessionPendingDiagnostics struct {
	hiddenPending bool
	retryPending  bool
}

func (m *SessionManager) disconnectThenFinishTerminal(guildID string, session *guildSession, generation uint64, conn VoiceConnection, clearQueue bool, allowContinue bool, diagnostics sessionPendingDiagnostics) (*SessionEvent, bool) {
	m.disconnectSessionVoiceConnection(guildID, session, conn)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sessions[guildID] != session || session.generation != generation {
		return nil, false
	}
	if allowContinue && session.hasPendingTrackLocked() {
		return m.newSessionEventLocked(guildID, session), true
	}
	queueLen := session.queue.len()
	historyLen := len(session.history)
	diagnostics = session.terminalDiagnosticsLocked(diagnostics)
	m.emitLog(SessionLogEvent{
		Event:          "music_session",
		Action:         "terminal_clear",
		Outcome:        "terminal",
		Reason:         "session_terminal",
		GuildID:        guildID,
		VoiceChannelID: session.targetVoiceChannelID,
		QueueLen:       queueLen,
		HistoryLen:     historyLen,
		ClearQueue:     clearQueue,
		HiddenPending:  diagnostics.hiddenPending,
		RetryPending:   diagnostics.retryPending,
	})
	session.finishTerminalLocked(clearQueue)
	session.targetVoiceChannelID = ""
	return m.newSessionEventLocked(guildID, session), false
}

func (s *guildSession) takeVoiceConnectionLocked() VoiceConnection {
	conn := s.voiceConn
	s.voiceConn = nil
	s.voiceConnGeneration = 0
	return conn
}

func (s *guildSession) finishTerminalLocked(clearQueue bool) {
	s.playing = false
	s.prepareTerminalLocked(clearQueue)
	s.queueClearingTeardown = false
	s.terminalDiagnostics = sessionPendingDiagnostics{}
}

func (s *guildSession) prepareTerminalLocked(clearQueue bool) {
	s.rememberTerminalDiagnosticsLocked(s.pendingDiagnosticsLocked())
	s.paused = false
	s.restartArmed = false
	s.currentStartedAt = time.Time{}
	s.currentEstimatedEndAt = time.Time{}
	s.currentPausedAt = time.Time{}
	s.currentTimeoutResumedAt = time.Time{}
	s.clearRetryLocked()
	if clearQueue {
		s.history = nil
	}
	s.returnSlot = nil
	s.previousSlot = nil
	if clearQueue {
		s.queueClearingTeardown = true
		s.queue.Clear()
		s.queueGeneration++
	}
}

func (s *guildSession) hasPendingTrackLocked() bool {
	return s.retrySlot != nil || !s.queue.empty() || s.returnSlot != nil || s.previousSlot != nil
}

func (s *guildSession) pendingDiagnosticsLocked() sessionPendingDiagnostics {
	return sessionPendingDiagnostics{
		hiddenPending: s.hasHiddenPendingLocked(),
		retryPending:  s.hasRetryPendingLocked(),
	}
}

func (s *guildSession) terminalDiagnosticsLocked(diagnostics sessionPendingDiagnostics) sessionPendingDiagnostics {
	return sessionPendingDiagnostics{
		hiddenPending: diagnostics.hiddenPending || s.terminalDiagnostics.hiddenPending,
		retryPending:  diagnostics.retryPending || s.terminalDiagnostics.retryPending,
	}
}

func (s *guildSession) rememberTerminalDiagnosticsLocked(diagnostics sessionPendingDiagnostics) {
	s.terminalDiagnostics = s.terminalDiagnosticsLocked(diagnostics)
}

func (s *guildSession) hasHiddenPendingLocked() bool {
	return s.retrySlot != nil || s.returnSlot != nil || s.previousSlot != nil
}

func (s *guildSession) hasRetryPendingLocked() bool {
	return s.retrySlot != nil
}

func (s *guildSession) activeDoneLocked() <-chan struct{} {
	if s.done == nil {
		return nil
	}
	select {
	case <-s.done:
		return nil
	default:
		return s.done
	}
}

func (s *guildSession) hasActiveStopWorkLocked(activeDone <-chan struct{}) bool {
	return s.playing || s.current != nil || s.currentCancel != nil || activeDone != nil
}

func (s *guildSession) applyStopIntentLocked() {
	s.rememberTerminalDiagnosticsLocked(s.pendingDiagnosticsLocked())
	s.stopRequested = true
	s.queueClearingTeardown = true
	s.skipRequested = false
	s.previousRequested = false
	s.paused = false
	s.restartArmed = false
	s.currentStartedAt = time.Time{}
	s.currentEstimatedEndAt = time.Time{}
	s.currentPausedAt = time.Time{}
	s.currentTimeoutResumedAt = time.Time{}
	s.history = nil
	s.returnSlot = nil
	s.previousSlot = nil
	s.clearRetryLocked()
	s.queue.Clear()
}

func (s *guildSession) queueClearingTeardownDoneLocked() <-chan struct{} {
	if !s.queueClearingTeardown {
		return nil
	}
	return s.activeDoneLocked()
}

func (m *SessionManager) lockSessionAcceptingTracks(ctx context.Context, guildID string) (*guildSession, error) {
	var waitLimit <-chan time.Time
	for {
		m.mu.Lock()
		session := m.sessions[guildID]
		if session == nil {
			session = &guildSession{queue: NewQueueWithCapacity(m.maxQueueSize)}
			m.sessions[guildID] = session
		}
		teardownDone := session.queueClearingTeardownDoneLocked()
		if teardownDone == nil {
			return session, nil
		}
		m.mu.Unlock()

		if waitLimit == nil {
			timer := time.NewTimer(m.stopTeardownEnqueueWait)
			defer timer.Stop()
			waitLimit = timer.C
		}
		select {
		case <-teardownDone:
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %w", ErrStopInProgress, ctx.Err())
		case <-waitLimit:
			return nil, ErrStopInProgress
		}
	}
}
