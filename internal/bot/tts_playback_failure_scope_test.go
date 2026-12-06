package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"testing"
	"time"

	"poolbot/internal/tts"
)

func awaitTTSSessionKeptAfterJobDrop(t *testing.T, manager *ttsSessionManager, guildID string, want ttsSessionState) {
	t.Helper()
	settled := func() bool {
		manager.mux.Lock()
		defer manager.mux.Unlock()
		session := manager.sessions[guildID]
		if session == nil || session.clearing || session.currentJob != nil || len(session.queue) > 0 || session.state != want {
			return false
		}
		return want != ttsSessionStateIdle || session.targetVoiceChannelID == ""
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if settled() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	state, target, queueLen, _, ok := manager.sessionSnapshot(guildID)
	t.Fatalf("expected the dropped job to leave the session %s, got state=%s target=%q queue=%d exists=%t", want, state, target, queueLen, ok)
}

func TestTTSPlaybackFailureScopeForEverySentinel(t *testing.T) {
	cartesiaNotConfigured := &tts.HTTPStatusError{Operation: "readyz", StatusCode: 503, Provider: "cartesia", Code: "not_configured"}
	tests := []struct {
		name string
		err  error
		want ttsPlaybackFailureAction
	}{
		{name: "author left", err: fmt.Errorf("%w: author=user-1", errTTSPlaybackAuthorLeft), want: ttsPlaybackFailureActionJobScoped},
		{name: "author moved", err: fmt.Errorf("%w: author=user-1 current_channel=voice-2", errTTSPlaybackAuthorMoved), want: ttsPlaybackFailureActionJobScoped},
		{name: "author target channel is not a voice channel", err: fmt.Errorf("%w: channel=stage-1", errTTSPlaybackAuthorUnavailable), want: ttsPlaybackFailureActionJobScoped},
		{name: "config generation changed", err: fmt.Errorf("%w: expected 7", errTTSPlaybackConfigGeneration), want: ttsPlaybackFailureActionJobScoped},
		{name: "selected bot is not self", err: fmt.Errorf("%w: selected=other self=poolbot", errTTSPlaybackSelectedBotUnavailable), want: ttsPlaybackFailureActionJobScoped},
		{name: "ffmpeg failed", err: fmt.Errorf("%w: invalid data", errTTSPlaybackFFmpegFailed), want: ttsPlaybackFailureActionJobScoped},
		{name: "packet read failed", err: fmt.Errorf("%w: truncated page", errTTSPlaybackPacketReadFailed), want: ttsPlaybackFailureActionJobScoped},
		{name: "no opus packets", err: errTTSPlaybackNoPackets, want: ttsPlaybackFailureActionJobScoped},
		{name: "stream needs buffered fallback", err: errTTSPlaybackStreamNeedsFallback, want: ttsPlaybackFailureActionJobScoped},
		{name: "synth stream read failed mid-stream", err: fmt.Errorf("%w: %w: read tts synth stream: %w", errTTSPlaybackSynthFailed, tts.ErrSynthTransport, context.DeadlineExceeded), want: ttsPlaybackFailureActionJobScoped},
		{name: "synth response too large", err: fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, tts.ErrSynthResponseTooLarge), want: ttsPlaybackFailureActionJobScoped},
		{name: "ogg parse failed and wav fallback synth failed", err: fmt.Errorf("fast-path ogg parse failed (%w); wav fallback synth failed: %w", errTTSPlaybackPacketReadFailed, errTTSPlaybackSynthFailed), want: ttsPlaybackFailureActionJobScoped},
		{name: "sidecar not ready for a cartesia voice", err: fmt.Errorf("%w: %w", errTTSPlaybackSidecarNotReady, cartesiaNotConfigured), want: ttsPlaybackFailureActionJobScoped},

		{name: "sidecar not ready", err: fmt.Errorf("%w: %w", errTTSPlaybackSidecarNotReady, tts.ErrSynthServiceNotReady), want: ttsPlaybackFailureActionTerminalSession},
		{name: "generic synth failure", err: fmt.Errorf("%w: status 500", errTTSPlaybackSynthFailed), want: ttsPlaybackFailureActionTerminalSession},
		{name: "voice state unavailable", err: errTTSPlaybackVoiceStateUnavailable, want: ttsPlaybackFailureActionTerminalSession},
		{name: "voice channel changed", err: fmt.Errorf("%w: locked voice connection moved to voice-2", errTTSPlaybackVoiceChannelChanged), want: ttsPlaybackFailureActionTerminalSession},
		{name: "connect permission denied", err: errTTSPlaybackConnectPermission, want: ttsPlaybackFailureActionTerminalSession},
		{name: "speak permission denied", err: errTTSPlaybackSpeakPermission, want: ttsPlaybackFailureActionTerminalSession},
		{name: "connect failed", err: fmt.Errorf("%w: %w", errTTSPlaybackConnectFailed, context.DeadlineExceeded), want: ttsPlaybackFailureActionTerminalSession},
		{name: "connect failed outranks a job-scoped cause", err: fmt.Errorf("%w: %w", errTTSPlaybackConnectFailed, tts.ErrSynthTransport), want: ttsPlaybackFailureActionTerminalSession},
		{name: "speaking failed", err: fmt.Errorf("%w: gateway closed", errTTSPlaybackSpeakFailed), want: ttsPlaybackFailureActionTerminalSession},
		{name: "speaking stop failed", err: fmt.Errorf("%w: gateway closed", errTTSPlaybackSpeakStopFailed), want: ttsPlaybackFailureActionTerminalSession},
		{name: "speaking bridge did not stop", err: fmt.Errorf("%w: %w", errTTSPlaybackSpeakStopFailed, errTTSPlaybackSpeakingBridgeStop), want: ttsPlaybackFailureActionTerminalSession},
		{name: "opus send failed on the transport", err: fmt.Errorf("send opus packet 3: %w", stdErrors.New("udp write failed")), want: ttsPlaybackFailureActionTerminalSession},
		{name: "transport drain deadline", err: context.DeadlineExceeded, want: ttsPlaybackFailureActionTerminalSession},
		{name: "playback panic", err: ttsRecoveredPanicError("tts playback job panicked", "boom"), want: ttsPlaybackFailureActionTerminalSession},
		{name: "cancellation outranks a job-scoped cause", err: fmt.Errorf("%w: %w", errTTSPlaybackAuthorLeft, context.Canceled), want: ttsPlaybackFailureActionTerminalSession},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyTTSPlaybackFailure(tt.err); got != tt.want {
				t.Fatalf("classifyTTSPlaybackFailure(%v) = %s, want %s", tt.err, got, tt.want)
			}
		})
	}
}

func TestTTSSessionManagerPlaysQueuedJobsAfterAuthorLeftFailure(t *testing.T) {
	b, _, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
	setSessionGuildVoiceStates(t, testRuntimeSession(b.runtime), "guild-1",
		&discordVoiceState{GuildID: "guild-1", UserID: "author-b", ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "author-c", ChannelID: "voice-1"},
	)
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	type playbackResult struct {
		messageID string
		err       error
	}
	results := make(chan playbackResult, 3)
	authorLeftJobStarted := make(chan struct{})
	othersQueued := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID == "job-a" {
			close(authorLeftJobStarted)
			<-othersQueued
		}
		err := b.runTTSPlaybackJob(ctx, control, job)
		results <- playbackResult{messageID: job.MessageID, err: err}
		return err
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	enqueue := func(messageID, authorID string) {
		t.Helper()
		job := &ttsIngressJob{GuildID: "guild-1", MessageID: messageID, AuthorID: authorID, TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
		if err := manager.Enqueue(job); err != nil {
			t.Fatalf("enqueue %s returned error: %v", messageID, err)
		}
	}
	enqueue("job-a", "author-a")
	select {
	case <-authorLeftJobStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the author-left job to start")
	}
	enqueue("job-b", "author-b")
	enqueue("job-c", "author-c")
	close(othersQueued)

	for _, wantMessageID := range []string{"job-a", "job-b", "job-c"} {
		select {
		case result := <-results:
			if result.messageID != wantMessageID {
				t.Fatalf("expected %s to finish next, got %s", wantMessageID, result.messageID)
			}
			if wantMessageID == "job-a" {
				if !stdErrors.Is(result.err, errTTSPlaybackAuthorLeft) {
					t.Fatalf("expected job-a to fail with author-left, got %v", result.err)
				}
				continue
			}
			if result.err != nil {
				t.Fatalf("expected %s to play after job-a failed, got %v", wantMessageID, result.err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s after the author-left failure", wantMessageID)
		}
	}

	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateConnected)
	frames, _, disconnects := conn.snapshot()
	if want := 2 * (1 + ttsPlaybackTerminalSilenceFrameCount); len(frames) != want {
		t.Fatalf("expected both queued jobs to send their frames, got %d want %d", len(frames), want)
	}
	if adapter.joinCallCount() != 1 || disconnects != 0 {
		t.Fatalf("expected one join and no disconnect across the queue, got joins=%d disconnects=%d", adapter.joinCallCount(), disconnects)
	}
}
