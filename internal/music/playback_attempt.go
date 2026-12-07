package music

import (
	"context"
	"fmt"
)

// RecoverableTransportPlaybackError reports a playback failure that a reconnect and seek can recover.
type RecoverableTransportPlaybackError struct {
	SentPackets    int
	ResumeMS       int
	ResumeAttempt  int
	Classification string
	Err            error
}

func (e *RecoverableTransportPlaybackError) Error() string {
	if e == nil {
		return "recoverable music transport playback error"
	}
	if e.Err == nil {
		return fmt.Sprintf("recoverable music transport playback error: sent_packets=%d resume_ms=%d attempt=%d classification=%s", e.SentPackets, e.ResumeMS, e.ResumeAttempt, e.Classification)
	}
	return fmt.Sprintf("recoverable music transport playback error: sent_packets=%d resume_ms=%d attempt=%d classification=%s: %v", e.SentPackets, e.ResumeMS, e.ResumeAttempt, e.Classification, e.Err)
}

func (e *RecoverableTransportPlaybackError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// PlaybackAttempt carries retry metadata for the active playback attempt.
type PlaybackAttempt struct {
	ResumeMS       int
	ResumeAttempt  int
	SentPackets    int
	Classification string
}

type playbackAttemptContextKey struct{}

type playbackAttempt struct {
	Track          Track
	ResumeMS       int
	ResumeAttempt  int
	SentPackets    int
	Classification string
}

func (a playbackAttempt) contextValue() PlaybackAttempt {
	return PlaybackAttempt{
		ResumeMS:       a.ResumeMS,
		ResumeAttempt:  a.ResumeAttempt,
		SentPackets:    a.SentPackets,
		Classification: a.Classification,
	}
}

// PlaybackAttemptFromContext returns the retry metadata attached to a playback context.
func PlaybackAttemptFromContext(ctx context.Context) (PlaybackAttempt, bool) {
	if ctx == nil {
		return PlaybackAttempt{}, false
	}
	attempt, ok := ctx.Value(playbackAttemptContextKey{}).(PlaybackAttempt)
	return attempt, ok
}
