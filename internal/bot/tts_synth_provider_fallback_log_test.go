package bot

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

type ttsProviderReportingSynthClient struct {
	provider     string
	fallbackFrom string
}

func (c ttsProviderReportingSynthClient) WaitReady(context.Context, string) error { return nil }

func (c ttsProviderReportingSynthClient) Synthesize(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeResponse, error) {
	return &tts.SynthesizeResponse{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav", Provider: c.provider, FallbackFrom: c.fallbackFrom}, nil
}

func (c ttsProviderReportingSynthClient) SynthesizeStream(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
	body := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
	return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(body)), ContentType: "audio/ogg", Provider: c.provider, FallbackFrom: c.fallbackFrom}, nil
}

func TestTTSPlaybackWarnsOncePerFallbackServedSynthesis(t *testing.T) {
	tests := []struct {
		name         string
		voiceKey     string
		provider     string
		fallbackFrom string
		wantWarnings int
	}{
		{name: "buffered audio from the fallback provider", voiceKey: tts.VoiceKeyEdgeFemale, provider: "gtts", fallbackFrom: "edge", wantWarnings: 1},
		{name: "buffered audio from the requested provider", voiceKey: tts.VoiceKeyEdgeFemale, provider: "edge"},
		{name: "streamed audio from the fallback provider", voiceKey: tts.VoiceKeyGTTSKo, provider: "gtts", fallbackFrom: "edge", wantWarnings: 1},
		{name: "streamed audio from the requested provider", voiceKey: tts.VoiceKeyGTTSKo, provider: "gtts"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureBotLogs(t, func() {
				b, _, _, _, currentConfig := newPlaybackTestBot(t)
				setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
				b.newTTSSynthClientFn = func() ttsSynthClient {
					return ttsProviderReportingSynthClient{provider: tt.provider, fallbackFrom: tt.fallbackFrom}
				}
				b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
					return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
				}
				played := make(chan error, 1)
				b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
					err := b.runTTSPlaybackJob(ctx, control, job)
					played <- err
					return err
				}
				manager := b.getTTSSessionManager()
				defer manager.Shutdown()

				job := &ttsIngressJob{GuildID: "guild-1", MessageID: "message-fallback", JobID: "job-fallback", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tt.voiceKey, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
				if err := manager.Enqueue(job); err != nil {
					t.Fatalf("enqueue returned error: %v", err)
				}
				select {
				case err := <-played:
					if err != nil {
						t.Fatalf("expected the job to play, got %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for the job to play")
				}
			})

			var warnings []string
			for _, line := range strings.Split(logs, "\n") {
				if strings.Contains(line, `reason="synth_provider_fallback"`) {
					warnings = append(warnings, line)
				}
			}
			if len(warnings) != tt.wantWarnings {
				t.Fatalf("expected %d provider fallback warnings, got %d in:\n%s", tt.wantWarnings, len(warnings), logs)
			}
			for _, warning := range warnings {
				for _, want := range []string{"WARN", `event="tts_playback"`, `guild_id="guild-1"`, `message_id="message-fallback"`, `job_id="job-fallback"`, `voice_key="` + tt.voiceKey + `"`, `provider="` + tt.provider + `"`, `fallback_from="` + tt.fallbackFrom + `"`} {
					if !strings.Contains(warning, want) {
						t.Fatalf("expected the fallback warning to contain %s, got:\n%s", want, warning)
					}
				}
			}
		})
	}
}
