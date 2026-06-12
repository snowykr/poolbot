package music

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSessionRecoverableTransportFailureRetriesSameTrackBeforeQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 3)
	attempts := make(chan PlaybackAttempt, 3)
	releaseFirstFailure := make(chan struct{})
	failedFirst := false
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		attempt, _ := PlaybackAttemptFromContext(playCtx)
		attempts <- attempt
		if track.Title == "first" && !failedFirst {
			failedFirst = true
			select {
			case <-releaseFirstFailure:
			case <-playCtx.Done():
				return playCtx.Err()
			}
			return &RecoverableTransportPlaybackError{SentPackets: 3118, ResumeMS: 59360, ResumeAttempt: attempt.ResumeAttempt, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", Duration: "3:00", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", Duration: "3:00", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	close(releaseFirstFailure)

	mustStartTrack(ctx, t, started, "first")
	mustStartTrack(ctx, t, started, "second")
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return !snapshot.Playing && snapshot.Current == nil && len(snapshot.Queue) == 0
	})

	firstAttempt := <-attempts
	retryAttempt := <-attempts
	if firstAttempt.ResumeAttempt != 0 || firstAttempt.ResumeMS != 0 {
		t.Fatalf("first attempt metadata = %#v, want zero metadata", firstAttempt)
	}
	if retryAttempt.ResumeAttempt != 1 || retryAttempt.ResumeMS != 59360 || retryAttempt.SentPackets != 3118 || retryAttempt.Classification != "udp_write" {
		t.Fatalf("retry attempt metadata = %#v, want resume attempt metadata", retryAttempt)
	}
	joins, disconnects := lifecycle.counts()
	if joins != 2 || disconnects != 2 {
		t.Fatalf("joins/disconnects = %d/%d, want 2/2", joins, disconnects)
	}
}
