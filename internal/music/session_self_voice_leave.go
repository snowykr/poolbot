package music

import (
	"slices"
	"strings"
	"time"
)

const selfVoiceLeaveGrace = 5 * time.Second

type selfVoiceLeave struct {
	channelID string
	expiresAt time.Time
}

// ConsumeSelfInitiatedVoiceLeave reports whether the music bot leaving
// channelID is a departure the guild session caused itself. Each departure is
// matched at most once and only for a bounded time, so any other leave is
// treated as external.
func (m *SessionManager) ConsumeSelfInitiatedVoiceLeave(guildID, channelID string) bool {
	if m == nil {
		return false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	normalizedChannelID := strings.TrimSpace(channelID)
	if normalizedGuildID == "" || normalizedChannelID == "" {
		return false
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		return false
	}
	session.dropExpiredSelfVoiceLeavesLocked(m.now())
	index := slices.IndexFunc(session.selfVoiceLeaves, func(leave *selfVoiceLeave) bool {
		return leave.channelID == normalizedChannelID
	})
	if index < 0 {
		return false
	}
	session.selfVoiceLeaves = slices.Delete(session.selfVoiceLeaves, index, index+1)
	return true
}

func (m *SessionManager) disconnectSessionVoiceConnection(session *guildSession, conn VoiceConnection) {
	if conn == nil {
		return
	}
	m.mu.Lock()
	leave := session.expectSelfVoiceLeaveLocked(conn.ChannelID(), m.now())
	m.mu.Unlock()
	m.disconnectVoiceConnection(conn)
	m.boundSelfVoiceLeave(leave)
}

func (s *guildSession) expectSelfVoiceLeaveLocked(channelID string, now time.Time) *selfVoiceLeave {
	if s.voiceTransportFailed {
		return nil
	}
	s.dropExpiredSelfVoiceLeavesLocked(now)
	leave := &selfVoiceLeave{channelID: strings.TrimSpace(channelID)}
	s.selfVoiceLeaves = append(s.selfVoiceLeaves, leave)
	return leave
}

func (m *SessionManager) boundSelfVoiceLeave(leave *selfVoiceLeave) {
	if leave == nil {
		return
	}
	m.mu.Lock()
	leave.expiresAt = m.now().Add(selfVoiceLeaveGrace)
	m.mu.Unlock()
}

func (s *guildSession) forgetSelfVoiceLeaveLocked(forgotten *selfVoiceLeave) {
	s.selfVoiceLeaves = slices.DeleteFunc(s.selfVoiceLeaves, func(leave *selfVoiceLeave) bool {
		return leave == forgotten
	})
}

func (s *guildSession) dropExpiredSelfVoiceLeavesLocked(now time.Time) {
	s.selfVoiceLeaves = slices.DeleteFunc(s.selfVoiceLeaves, func(leave *selfVoiceLeave) bool {
		return !leave.expiresAt.IsZero() && !now.Before(leave.expiresAt)
	})
}
