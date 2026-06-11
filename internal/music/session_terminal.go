package music

import "time"

func (m *SessionManager) disconnectThenFinishTerminal(guildID string, session *guildSession, generation uint64, conn VoiceConnection, clearQueue bool, allowContinue bool) (*SessionEvent, bool) {
	m.disconnectVoiceConnection(conn)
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
}

func (s *guildSession) prepareTerminalLocked(clearQueue bool) {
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
		s.queue.Clear()
		s.queueGeneration++
	}
}

func (s *guildSession) hasPendingTrackLocked() bool {
	return s.retrySlot != nil || !s.queue.empty() || s.returnSlot != nil || s.previousSlot != nil
}
