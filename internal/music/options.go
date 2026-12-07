package music

import "time"

const (
	defaultMaxQueueSize     = 25
	unlimitedPlaybackTime   = 0
	unlimitedMusicQueueSize = 0

	defaultStopTeardownEnqueueWait = 20 * time.Second
)

// SessionOption configures a SessionManager.
type SessionOption func(*SessionManager)

// WithMaxQueueSize sets the maximum number of queued tracks per guild.
func WithMaxQueueSize(size int) SessionOption {
	return func(manager *SessionManager) {
		manager.maxQueueSize = size
	}
}

// WithPlaybackTimeout sets a fixed per-track playback timeout.
func WithPlaybackTimeout(timeout time.Duration) SessionOption {
	return func(manager *SessionManager) {
		manager.playbackTimeout = func(Track) time.Duration { return timeout }
		manager.playbackTimeoutAdjustsResume = false
	}
}

// WithPlaybackTimeoutFunc sets a per-track playback timeout policy where zero means no limit.
func WithPlaybackTimeoutFunc(timeout func(Track) time.Duration) SessionOption {
	return func(manager *SessionManager) {
		if timeout == nil {
			manager.playbackTimeout = defaultPlaybackTimeout
			manager.playbackTimeoutAdjustsResume = false
			return
		}
		manager.playbackTimeout = timeout
		manager.playbackTimeoutAdjustsResume = true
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

// WithRecoverableRetryPolicy decides whether a recoverable transport failure is retried.
func WithRecoverableRetryPolicy(policy RecoverableRetryPolicy) SessionOption {
	return func(manager *SessionManager) {
		manager.recoverableRetryPolicy = policy
	}
}

// WithOwnVoiceChannel reports where the music bot currently is in a guild.
func WithOwnVoiceChannel(ownVoiceChannel OwnVoiceChannelFunc) SessionOption {
	return func(manager *SessionManager) {
		manager.ownVoiceChannelFn = ownVoiceChannel
	}
}
