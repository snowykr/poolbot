package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestTTSSessionManagerKeepsSessionAliveAfterSynthTransportFailure(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	completed := make(chan string, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		switch job.MessageID {
		case "job-reset":
			control.SetConnected(conn)
			control.SetPlaying()
			close(firstStarted)
			<-releaseFirst
			return fmt.Errorf("%w: send tts synth synthesis request: %w", errTTSPlaybackSynthFailed, tts.ErrSynthTransport)
		case "job-next":
			if control.VoiceConnection() != conn {
				t.Fatalf("expected next job to reuse the live voice connection")
			}
			control.SetPlaying()
			completed <- job.MessageID
			return nil
		default:
			t.Fatalf("unexpected job %s", job.MessageID)
			return nil
		}
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-reset", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue reset job returned error: %v", err)
	}
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for reset job to start")
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-next", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "다음"}); err != nil {
		t.Fatalf("enqueue next job returned error: %v", err)
	}
	close(releaseFirst)

	select {
	case got := <-completed:
		if got != "job-next" {
			t.Fatalf("expected next job to complete after synth reset, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for next job after synth reset")
	}

	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	state, targetVoiceChannelID, queueLen, _, ok := manager.sessionSnapshot("guild-1")
	if !ok {
		t.Fatal("expected synth reset to keep guild TTS session alive")
	}
	if state != ttsSessionStateConnected || targetVoiceChannelID != "voice-1" || queueLen != 0 {
		t.Fatalf("unexpected session after synth reset skip: state=%s target=%s queue=%d", state, targetVoiceChannelID, queueLen)
	}
	if conn.disconnectCalls.Load() != 0 {
		t.Fatalf("expected live connection to remain reusable after synth reset, got %d disconnects", conn.disconnectCalls.Load())
	}
}

func TestTTSPlaybackFailurePolicy(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want ttsPlaybackFailureAction
	}{
		{
			name: "synth transport failure is job scoped",
			err:  fmt.Errorf("%w: send tts synth synthesis request: %w", errTTSPlaybackSynthFailed, tts.ErrSynthTransport),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "text model rejection remains job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"code":"text_rejected"}`}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia provider failures are job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "not_configured"}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia auth failure is job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "provider_auth_failed"}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia voice access failure is job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "voice_access_failed"}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia request rejection is job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "provider_request_rejected"}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia rate limit is job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "rate_limited"}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia unavailable is job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "provider_unavailable"}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia invalid audio is job scoped",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "provider_invalid_response"}),
			want: ttsPlaybackFailureActionJobScoped,
		},
		{
			name: "cartesia malformed contract is terminal",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Provider: "cartesia", Code: "unexpected_code"}),
			want: ttsPlaybackFailureActionTerminalSession,
		},
		{
			name: "generic synth failure stays terminal",
			err:  fmt.Errorf("%w: synth exploded", errTTSPlaybackSynthFailed),
			want: ttsPlaybackFailureActionTerminalSession,
		},
		{
			name: "terminal voice failure stays terminal",
			err:  fmt.Errorf("%w: voice send failed", errTTSPlaybackSpeakFailed),
			want: ttsPlaybackFailureActionTerminalSession,
		},
		{
			name: "context cancellation stays terminal",
			err:  context.Canceled,
			want: ttsPlaybackFailureActionTerminalSession,
		},
		{
			name: "plain error stays terminal",
			err:  stdErrors.New("ffmpeg exploded"),
			want: ttsPlaybackFailureActionTerminalSession,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyTTSPlaybackFailure(tt.err); got != tt.want {
				t.Fatalf("classifyTTSPlaybackFailure() = %s, want %s", got, tt.want)
			}
		})
	}
}
