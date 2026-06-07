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
func (m *SessionManager) Skip(guildID string) bool {
	if m == nil {
		return false
	}
	cancel := m.markCurrentControl(guildID, true)
	if cancel == nil {
		return false
	}
	cancel()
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
	for session != nil && session.playing && session.currentCancel == nil && session.done != nil {
		done := session.done
		m.mu.Unlock()
		select {
		case <-done:
			return true
		case <-time.After(time.Millisecond):
		}
		m.mu.Lock()
		session = m.sessions[normalizedGuildID]
	}
	if session == nil || (!session.playing && session.current == nil && len(session.queue.Snapshot()) == 0) {
		m.mu.Unlock()
		return false
	}
	session.stopRequested = true
	session.skipRequested = false
	session.queue.Clear()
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
	m.mu.Unlock()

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
	cancels := make([]context.CancelFunc, 0, len(m.sessions))
	doneChannels := make([]chan struct{}, 0, len(m.sessions))
	for _, session := range m.sessions {
		if session.currentCancel != nil {
			cancels = append(cancels, session.currentCancel)
		} else if session.loopCancel != nil {
			cancels = append(cancels, session.loopCancel)
		}
		if session.done != nil {
			doneChannels = append(doneChannels, session.done)
		}
	}
	m.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	for _, done := range doneChannels {
		waitSessionDone(done)
	}

	m.mu.Lock()
	m.sessions = make(map[string]*guildSession)
	m.mu.Unlock()
}

func (m *SessionManager) markCurrentControl(guildID string, skip bool) context.CancelFunc {
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil || session.currentCancel == nil {
		return nil
	}
	if skip {
		session.skipRequested = true
	}
	return session.currentCancel
}

func waitSessionDone(done <-chan struct{}) {
	if done == nil {
		return
	}
	<-done
}
