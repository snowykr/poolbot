package music

import "time"

const (
	defaultMaxQueueSize     = 32
	defaultPlaybackTimeout  = 2*time.Hour + time.Minute
	unlimitedPlaybackTime   = 0
	unlimitedMusicQueueSize = 0
)

type SessionOption func(*SessionManager)

func WithMaxQueueSize(size int) SessionOption {
	return func(manager *SessionManager) {
		manager.maxQueueSize = size
	}
}

func WithPlaybackTimeout(timeout time.Duration) SessionOption {
	return func(manager *SessionManager) {
		manager.playbackTimeout = timeout
	}
}
