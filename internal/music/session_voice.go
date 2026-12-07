package music

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// VoiceConnection is the minimal session-owned voice resource contract.
type VoiceConnection interface {
	GuildID() string
	ChannelID() string
	Disconnect() error
}

// VoiceLifecycle joins a guild voice channel for a music session.
type VoiceLifecycle interface {
	Join(context.Context, string, string) (VoiceConnection, error)
}

// JoinCleanupLeaveError is a VoiceLifecycle.Join failure whose cleanup
// disconnected the music bot from a voice channel that attempt had entered.
type JoinCleanupLeaveError struct {
	ChannelID string
	Err       error
}

func (e *JoinCleanupLeaveError) Error() string {
	return e.Err.Error()
}

func (e *JoinCleanupLeaveError) Unwrap() error {
	return e.Err
}

// VoiceLifecycleFunc adapts a function into a VoiceLifecycle.
type VoiceLifecycleFunc func(context.Context, string, string) (VoiceConnection, error)

// Join calls f(ctx, guildID, channelID).
func (f VoiceLifecycleFunc) Join(ctx context.Context, guildID, channelID string) (VoiceConnection, error) {
	return f(ctx, guildID, channelID)
}

// TrackPlayer plays a track through an already-owned voice connection.
type TrackPlayer interface {
	Play(context.Context, VoiceConnection, Track) error
}

// TrackPlayerFunc adapts a function into a TrackPlayer.
type TrackPlayerFunc func(context.Context, VoiceConnection, Track) error

// Play calls f(ctx, conn, track).
func (f TrackPlayerFunc) Play(ctx context.Context, conn VoiceConnection, track Track) error {
	return f(ctx, conn, track)
}

func (m *SessionManager) ensureVoiceConnection(ctx context.Context, guildID string, session *guildSession, generation uint64, track Track) (VoiceConnection, error) {
	if m.voiceLifecycle == nil {
		return nil, nil
	}
	m.mu.Lock()
	if m.sessions[guildID] != session || session.generation != generation {
		m.mu.Unlock()
		return nil, context.Canceled
	}
	if session.voiceConn != nil && session.voiceConnGeneration == generation {
		conn := session.voiceConn
		m.mu.Unlock()
		return conn, nil
	}
	channelID := strings.TrimSpace(session.targetVoiceChannelID)
	if channelID == "" {
		channelID = strings.TrimSpace(track.VoiceChannelID)
	}
	if channelID == "" {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: voice channel id is empty", ErrInvalidTrack)
	}
	m.mu.Unlock()

	conn, err := m.voiceLifecycle.Join(ctx, guildID, channelID)
	if err != nil {
		var cleanupLeave *JoinCleanupLeaveError
		if errors.As(err, &cleanupLeave) {
			m.expectSelfVoiceLeave(guildID, session, cleanupLeave.ChannelID, false)
		}
		return nil, err
	}

	m.mu.Lock()
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		m.disconnectSessionVoiceConnection(guildID, session, conn)
		return nil, err
	}
	if m.sessions[guildID] != session || session.generation != generation {
		m.mu.Unlock()
		m.disconnectSessionVoiceConnection(guildID, session, conn)
		return nil, context.Canceled
	}
	if session.voiceConn != nil {
		existing := session.voiceConn
		m.mu.Unlock()
		m.disconnectSessionVoiceConnection(guildID, session, conn)
		return existing, nil
	}
	session.voiceConn = conn
	session.voiceConnGeneration = generation
	session.voiceTransportFailed = false
	m.mu.Unlock()
	return conn, nil
}

func (m *SessionManager) playTrack(ctx context.Context, conn VoiceConnection, track Track) error {
	if m.voiceLifecycle == nil {
		return m.playback(ctx, track)
	}
	if m.trackPlayer == nil {
		return fmt.Errorf("music track player is unavailable")
	}
	return m.trackPlayer.Play(ctx, conn, track)
}

func (m *SessionManager) disconnectVoiceConnection(conn VoiceConnection) {
	if conn != nil {
		_ = conn.Disconnect()
	}
}
