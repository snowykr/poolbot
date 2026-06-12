package music

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSessionLogHiddenPendingRetryDiagnosticsExposeRetrySlot(t *testing.T) {
	// Given
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 2)
	logged := make(chan SessionLogEvent, 8)
	failedFirst := false
	manager := NewSessionManager(nil,
		WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(_ context.Context, _ VoiceConnection, track Track) error {
			started <- track
			if track.Title == "first" && !failedFirst {
				failedFirst = true
				return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 1000, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
			}
			return nil
		})),
		WithLogCallback(func(event SessionLogEvent) { logged <- event }),
	)

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	// When
	mustStartTrack(ctx, t, started, "first")
	event := waitSessionLog(ctx, t, logged, func(event SessionLogEvent) bool {
		return event.Reason == "recoverable_voice_transport"
	})

	// Then
	if !event.HiddenPending || !event.RetryPending {
		t.Fatalf("retry diagnostics = hidden:%t retry:%t, want true/true", event.HiddenPending, event.RetryPending)
	}
}

func TestSessionLogRetryPendingTerminalClearDiagnosticsExposeHiddenSlot(t *testing.T) {
	// Given
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &retryBlockingDisconnectLifecycle{disconnectStarted: make(chan struct{}), releaseDisconnect: make(chan struct{})}
	started := make(chan Track, 1)
	logged := make(chan SessionLogEvent, 8)
	manager := NewSessionManager(nil,
		WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(_ context.Context, _ VoiceConnection, track Track) error {
			started <- track
			return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 1000, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
		})),
		WithLogCallback(func(event SessionLogEvent) { logged <- event }),
	)

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	select {
	case <-lifecycle.disconnectStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for hidden retry disconnect gap")
	}

	// When
	if !manager.RequestStop("guild-1") {
		t.Fatal("RequestStop returned false during hidden retry gap")
	}
	close(lifecycle.releaseDisconnect)
	event := waitSessionLog(ctx, t, logged, func(event SessionLogEvent) bool {
		return event.Action == "terminal_clear" && event.Reason == "session_terminal"
	})

	// Then
	if !event.HiddenPending || !event.RetryPending {
		t.Fatalf("terminal diagnostics = hidden:%t retry:%t, want true/true", event.HiddenPending, event.RetryPending)
	}
}

func waitSessionLog(ctx context.Context, t *testing.T, logged <-chan SessionLogEvent, match func(SessionLogEvent) bool) SessionLogEvent {
	t.Helper()
	for {
		select {
		case event := <-logged:
			if match(event) {
				return event
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for session log event")
		}
	}
}
