package music

import (
	"slices"
	"strings"
	"time"
)

const selfVoiceLeaveGrace = 5 * time.Second

// SessionLogReasonRemovedFromVoiceChannel marks a session that stopped because
// the music bot was no longer in its voice channel when the transport failed.
const SessionLogReasonRemovedFromVoiceChannel = "removed_from_voice_channel"

type selfVoiceLeave struct {
	channelID string
	expiresAt time.Time
}

// OwnVoiceChannelFunc reports the voice channel the music bot currently
// occupies in a guild. known is false when that cannot be determined.
type OwnVoiceChannelFunc func(guildID string) (channelID string, known bool)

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

func (m *SessionManager) ownVoiceChannel(guildID string) (string, bool) {
	if m.ownVoiceChannelFn == nil {
		return "", false
	}
	channelID, known := m.ownVoiceChannelFn(guildID)
	return strings.TrimSpace(channelID), known
}

func (m *SessionManager) removedFromVoiceChannelLocked(guildID string, session *guildSession) bool {
	if session.voiceConn == nil {
		return false
	}
	occupiedChannelID, known := m.ownVoiceChannel(guildID)
	return known && occupiedChannelID != strings.TrimSpace(session.voiceConn.ChannelID())
}

func (m *SessionManager) disconnectSessionVoiceConnection(guildID string, session *guildSession, conn VoiceConnection) {
	if conn == nil {
		return
	}
	leave := m.expectSelfVoiceLeave(guildID, session, conn.ChannelID(), true)
	m.disconnectVoiceConnection(conn)
	m.extendSelfVoiceLeave(session, leave)
}

func (m *SessionManager) expectSelfVoiceLeave(guildID string, session *guildSession, channelID string, connectionWasEstablished bool) *selfVoiceLeave {
	channelID = strings.TrimSpace(channelID)
	occupiedChannelID, known := m.ownVoiceChannel(guildID)

	m.mu.Lock()
	defer m.mu.Unlock()
	if session.voiceLeaveObserved {
		return nil
	}
	occupiesChannel := connectionWasEstablished && !session.voiceTransportFailed
	if known {
		occupiesChannel = occupiedChannelID == channelID
	}
	if !occupiesChannel {
		return nil
	}
	now := m.now()
	session.dropExpiredSelfVoiceLeavesLocked(now)
	leave := &selfVoiceLeave{channelID: channelID, expiresAt: now.Add(selfVoiceLeaveGrace)}
	session.selfVoiceLeaves = append(session.selfVoiceLeaves, leave)
	return leave
}

func (m *SessionManager) extendSelfVoiceLeave(session *guildSession, leave *selfVoiceLeave) {
	if leave == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if !slices.Contains(session.selfVoiceLeaves, leave) || !now.Before(leave.expiresAt) {
		return
	}
	leave.expiresAt = now.Add(selfVoiceLeaveGrace)
}

func (s *guildSession) dropExpiredSelfVoiceLeavesLocked(now time.Time) {
	s.selfVoiceLeaves = slices.DeleteFunc(s.selfVoiceLeaves, func(leave *selfVoiceLeave) bool {
		return !now.Before(leave.expiresAt)
	})
}
