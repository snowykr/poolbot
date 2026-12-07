package bot

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestMusicVoiceJoinDeadlineIsReportedAsVoiceConnectFailure(t *testing.T) {
	adapter := &stallFirstJoinMusicVoiceAdapter{stalledJoins: make(chan struct{}, 1)}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}
	joinFailures := make(chan error, 1)
	manager := music.NewSessionManager(nil,
		music.WithVoiceLifecycle(musicSessionVoiceLifecycle{bot: b, joinTimeout: time.Millisecond}, music.TrackPlayerFunc(func(ctx context.Context, _ music.VoiceConnection, _ music.Track) error {
			<-ctx.Done()
			return ctx.Err()
		})),
		music.WithLogCallback(func(event music.SessionLogEvent) {
			if event.Action == "join" && event.Outcome == "failure" {
				joinFailures <- event.Error
			}
		}),
	)
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/stalled", Title: "stalled", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	var joinErr error
	select {
	case joinErr = <-joinFailures:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the stalled join to be reported as a join failure")
	}
	if !errors.Is(joinErr, context.DeadlineExceeded) {
		t.Fatalf("join failure = %v, want it to keep wrapping context.DeadlineExceeded", joinErr)
	}
	if got := musicPlaybackFailureReasonClass(joinErr, ""); got != "music_voice_connect_failure" {
		t.Fatalf("failure class = %q, want music_voice_connect_failure", got)
	}
	if got := musicPlaybackFailureReasonMessage(joinErr, ""); got != musicPlaybackFailureVoiceConnectMessage {
		t.Fatalf("failure message = %q, want %q", got, musicPlaybackFailureVoiceConnectMessage)
	}
}

func TestMusicPlaybackDeadlineOutsideVoiceJoinKeepsDeadlineReason(t *testing.T) {
	err := fmt.Errorf("resolve music stream: %w", context.DeadlineExceeded)

	if got := musicPlaybackFailureReasonMessage(err, ""); got != musicPlaybackFailureDeadlineExceededMessage {
		t.Fatalf("failure message = %q, want %q", got, musicPlaybackFailureDeadlineExceededMessage)
	}
}
