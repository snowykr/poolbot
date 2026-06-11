package music

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// CanEnqueue reports whether a track could currently enter the guild queue.
func (m *SessionManager) CanEnqueue(guildID, voiceChannelID string) error {
	if m == nil {
		return nil
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return fmt.Errorf("%w: guild id is empty", ErrInvalidTrack)
	}
	trackVoiceChannelID := strings.TrimSpace(voiceChannelID)

	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		return nil
	}
	if session.targetVoiceChannelID != "" && trackVoiceChannelID != "" && session.targetVoiceChannelID != trackVoiceChannelID {
		return ErrVoiceChannelConflict
	}
	if session.queue.full() {
		return ErrQueueFull
	}
	return nil
}

// CurrentTargetVoiceChannelID returns the voice channel currently owning a guild session.
func (m *SessionManager) CurrentTargetVoiceChannelID(guildID string) string {
	if m == nil {
		return ""
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return ""
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		return ""
	}
	return strings.TrimSpace(session.targetVoiceChannelID)
}

// Skip cancels the current guild track and continues with the next queued track.
func (m *SessionManager) Skip(guildID string) bool { return m.Next(guildID) }

// Next cancels the current guild track and continues with the next queued track.
func (m *SessionManager) Next(guildID string) bool {
	if m == nil {
		return false
	}
	cancel, event := m.markCurrentControl(guildID, true, false)
	if cancel == nil {
		return false
	}
	m.emitEvent(event)
	cancel()
	return true
}

// Previous restarts current playback on first press, then plays previous history on the next armed press.
func (m *SessionManager) Previous(guildID string) bool {
	if m == nil {
		return false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return false
	}
	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		m.mu.Unlock()
		return false
	}
	if session.current == nil || session.currentCancel == nil {
		if session.retrySlot == nil {
			m.mu.Unlock()
			return false
		}
		current := session.retrySlot.Track
		if session.restartArmed && len(session.history) > 0 {
			previousIndex := len(session.history) - 1
			previous := session.history[previousIndex]
			session.history = session.history[:previousIndex]
			session.previousSlot = &previous
			session.returnSlot = &current
		} else {
			session.returnSlot = &current
			session.restartArmed = true
		}
		session.clearRetryLocked()
		event := m.newSessionEventLocked(normalizedGuildID, session)
		m.mu.Unlock()
		m.emitEvent(event)
		return true
	}
	current := *session.current
	if session.restartArmed && len(session.history) > 0 {
		previousIndex := len(session.history) - 1
		previous := session.history[previousIndex]
		session.history = session.history[:previousIndex]
		session.previousSlot = &previous
		session.returnSlot = &current
	} else {
		session.returnSlot = &current
		session.restartArmed = true
	}
	session.previousRequested = true
	session.skipRequested = true
	cancel := session.currentCancel
	event := m.newSessionEventLocked(normalizedGuildID, session)
	m.mu.Unlock()
	m.emitEvent(event)
	cancel()
	return true
}

// TogglePause toggles paused playback for the current guild track.
func (m *SessionManager) TogglePause(guildID string) (paused bool, changed bool) {
	if m == nil {
		return false, false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return false, false
	}
	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil || (session.current == nil && session.retrySlot == nil) {
		m.mu.Unlock()
		return false, false
	}
	paused = !session.paused
	m.updatePausedTimingLocked(session, paused)
	session.paused = paused
	session.restartArmed = false
	event := m.newSessionEventLocked(normalizedGuildID, session)
	m.mu.Unlock()
	m.emitEvent(event)
	return paused, true
}

// Pause pauses current playback without losing position.
func (m *SessionManager) Pause(guildID string) bool {
	paused, changed := m.setPaused(guildID, true)
	return changed && paused
}

// Resume resumes paused playback.
func (m *SessionManager) Resume(guildID string) bool {
	paused, changed := m.setPaused(guildID, false)
	return changed && !paused
}

func (m *SessionManager) setPaused(guildID string, paused bool) (bool, bool) {
	if m == nil {
		return false, false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return false, false
	}
	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil || (session.current == nil && session.retrySlot == nil) || session.paused == paused {
		m.mu.Unlock()
		return paused, false
	}
	m.updatePausedTimingLocked(session, paused)
	session.paused = paused
	session.restartArmed = false
	event := m.newSessionEventLocked(normalizedGuildID, session)
	m.mu.Unlock()
	m.emitEvent(event)
	return paused, true
}

func (m *SessionManager) updatePausedTimingLocked(session *guildSession, paused bool) {
	now := m.now
	if now == nil {
		now = time.Now
	}
	timestamp := now()
	if paused {
		if session.currentPausedAt.IsZero() {
			session.currentPausedAt = timestamp
		}
		return
	}
	if session.currentPausedAt.IsZero() {
		return
	}
	if !session.currentEstimatedEndAt.IsZero() {
		session.currentEstimatedEndAt = session.currentEstimatedEndAt.Add(timestamp.Sub(session.currentPausedAt))
	}
	session.currentTimeoutResumedAt = time.Now()
	session.currentPausedAt = time.Time{}
}

// MoveQueuedTrack moves a pending queue item by delta positions within the guild queue.
func (m *SessionManager) MoveQueuedTrack(guildID, queueItemID string, delta int) bool {
	if m == nil || delta == 0 {
		return false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	normalizedQueueItemID := strings.TrimSpace(queueItemID)
	if normalizedGuildID == "" || normalizedQueueItemID == "" {
		return false
	}
	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil || !session.queue.moveByID(normalizedQueueItemID, delta) {
		m.mu.Unlock()
		return false
	}
	session.queueGeneration++
	event := m.newSessionEventLocked(normalizedGuildID, session)
	m.mu.Unlock()
	m.emitEvent(event)
	return true
}

// RemoveQueuedTrack removes a pending queue item from the guild queue.
func (m *SessionManager) RemoveQueuedTrack(guildID, queueItemID string) bool {
	if m == nil {
		return false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	normalizedQueueItemID := strings.TrimSpace(queueItemID)
	if normalizedGuildID == "" || normalizedQueueItemID == "" {
		return false
	}
	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		m.mu.Unlock()
		return false
	}
	if _, ok := session.queue.removeByID(normalizedQueueItemID); !ok {
		m.mu.Unlock()
		return false
	}
	session.queueGeneration++
	event := m.newSessionEventLocked(normalizedGuildID, session)
	m.mu.Unlock()
	m.emitEvent(event)
	return true
}

// Stop cancels guild playback and clears the pending queue.
func (m *SessionManager) Stop(guildID string) bool {
	if m == nil {
		return false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return false
	}

	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil || (!session.playing && session.current == nil && len(session.queue.Snapshot()) == 0) {
		m.mu.Unlock()
		return false
	}
	session.stopRequested = true
	session.skipRequested = false
	session.previousRequested = false
	session.paused = false
	session.restartArmed = false
	session.currentPausedAt = time.Time{}
	session.history = nil
	session.returnSlot = nil
	session.previousSlot = nil
	session.clearRetryLocked()
	session.queue.Clear()
	session.queueGeneration++
	cancel := session.currentCancel
	if cancel == nil {
		cancel = session.loopCancel
	}
	done := session.done
	if cancel == nil && done == nil {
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
	waitSessionDone(done)
	return true
}

// Shutdown stops all sessions and clears manager state.
func (m *SessionManager) Shutdown() {
	if m == nil {
		return
	}

	m.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(m.sessions)*2)
	voiceConnections := make([]VoiceConnection, 0, len(m.sessions))
	doneChannels := make([]chan struct{}, 0, len(m.sessions))
	for _, session := range m.sessions {
		if session == nil {
			continue
		}
		session.stopRequested = true
		session.skipRequested = false
		session.previousRequested = false
		session.paused = false
		session.restartArmed = false
		session.history = nil
		session.returnSlot = nil
		session.previousSlot = nil
		session.clearRetryLocked()
		session.queue.Clear()
		session.queueGeneration++
		if session.currentCancel != nil {
			cancels = append(cancels, session.currentCancel)
		}
		if session.loopCancel != nil {
			cancels = append(cancels, session.loopCancel)
		}
		if session.done != nil {
			doneChannels = append(doneChannels, session.done)
		}
		if session.voiceConn != nil {
			voiceConnections = append(voiceConnections, session.takeVoiceConnectionLocked())
		}
	}
	m.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	for _, conn := range voiceConnections {
		m.disconnectVoiceConnection(conn)
	}
	for _, done := range doneChannels {
		waitSessionDone(done)
	}

	m.mu.Lock()
	m.sessions = make(map[string]*guildSession)
	m.mu.Unlock()
}

func (m *SessionManager) markCurrentControl(guildID string, skip bool, previous bool) (context.CancelFunc, *SessionEvent) {
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		return nil, nil
	}
	if session.currentCancel == nil {
		if session.retrySlot == nil {
			return nil, nil
		}
		if skip && !previous {
			session.addHistoryLocked(session.retrySlot.Track)
		}
		session.clearRetryLocked()
		if !previous {
			session.restartArmed = false
		}
		return func() {}, m.newSessionEventLocked(normalizedGuildID, session)
	}
	if skip {
		session.skipRequested = true
	}
	if !previous {
		session.restartArmed = false
	}
	session.previousRequested = previous
	return session.currentCancel, m.newSessionEventLocked(normalizedGuildID, session)
}

func waitSessionDone(done <-chan struct{}) {
	if done == nil {
		return
	}
	<-done
}
