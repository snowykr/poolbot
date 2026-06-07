package music

import "time"

const (
	defaultMaxQueueSize     = 32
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
