package music

import "time"

const (
	defaultMaxQueueSize     = 25
	defaultPlaybackTimeout  = 2*time.Hour + time.Minute
	unlimitedPlaybackTime   = 0
	unlimitedMusicQueueSize = 0
)

// SessionOption configures a SessionManager.
type SessionOption func(*SessionManager)

// WithMaxQueueSize sets the maximum number of queued tracks per guild.
func WithMaxQueueSize(size int) SessionOption {
	return func(manager *SessionManager) {
		manager.maxQueueSize = size
	}
}

// WithPlaybackTimeout sets the per-track playback timeout.
func WithPlaybackTimeout(timeout time.Duration) SessionOption {
	return func(manager *SessionManager) {
		manager.playbackTimeout = timeout
	}
}

// WithEventCallback registers a callback for session state changes.
func WithEventCallback(callback SessionEventCallback) SessionOption {
	return func(manager *SessionManager) {
		manager.eventCallback = callback
	}
}

// WithLogCallback registers a callback for diagnostic session transitions.
func WithLogCallback(callback SessionLogCallback) SessionOption {
	return func(manager *SessionManager) {
		manager.logCallback = callback
	}
}

// WithVoiceLifecycle configures session-owned voice lifecycle and send-only track playback.
func WithVoiceLifecycle(lifecycle VoiceLifecycle, player TrackPlayer) SessionOption {
	return func(manager *SessionManager) {
		manager.voiceLifecycle = lifecycle
		manager.trackPlayer = player
	}
}
