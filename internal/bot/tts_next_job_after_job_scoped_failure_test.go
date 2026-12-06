package bot

import (
	"bytes"
	"context"
	stdErrors "errors"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/tts"
)

type failingAfterFirstPacketStreamBody struct {
	reads int
}

func (b *failingAfterFirstPacketStreamBody) Read(p []byte) (int, error) {
	b.reads++
	if b.reads == 1 {
		firstPage := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return copy(p, firstPage), nil
	}
	return 0, io.ErrUnexpectedEOF
}

func (b *failingAfterFirstPacketStreamBody) Close() error { return nil }

func TestTTSSessionPlaysNextJobOnSameConnectionAfterJobScopedFailure(t *testing.T) {
	nextJobPacket := []byte{0x0A, 0x0B, 0x0C}
	tests := []struct {
		name               string
		failingJobVoiceKey string
		failFirstJob       func(b *Bot, synth *stubTTSSynthClient)
		wantFirstJobErr    error
		wantFirstJobFrames int
	}{
		{
			name:               "ffmpeg failure before any audio",
			failingJobVoiceKey: "kr-default",
			failFirstJob: func(b *Bot, _ *stubTTSSynthClient) {
				var encodes atomic.Int32
				b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
					if encodes.Add(1) == 1 {
						return nil, stdErrors.New("ffmpeg exploded")
					}
					return buildTestOggPage(1, 0, 0, []byte{3}, nextJobPacket), nil
				}
			},
			wantFirstJobErr:    errTTSPlaybackFFmpegFailed,
			wantFirstJobFrames: 0,
		},
		{
			name:               "synth stream read failure after the first packet",
			failingJobVoiceKey: tts.VoiceKeyGTTSKo,
			failFirstJob: func(b *Bot, synth *stubTTSSynthClient) {
				synth.streamResponseFn = func(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
					return &tts.SynthesizeStreamResponse{Body: &failingAfterFirstPacketStreamBody{}, ContentType: "audio/ogg"}, nil
				}
				b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
					return buildTestOggPage(1, 0, 0, []byte{3}, nextJobPacket), nil
				}
			},
			wantFirstJobErr:    tts.ErrSynthTransport,
			wantFirstJobFrames: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
			setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
			tt.failFirstJob(b, synth)
			results := make(chan error, 2)
			b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
				err := b.runTTSPlaybackJob(ctx, control, job)
				results <- err
				return err
			}
			manager := b.getTTSSessionManager()
			t.Cleanup(manager.Shutdown)

			playAndAwait := func(messageID, voiceKey string) error {
				t.Helper()
				if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: messageID, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: voiceKey, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
					t.Fatalf("enqueue %s returned error: %v", messageID, err)
				}
				select {
				case err := <-results:
					return err
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for %s to finish", messageID)
					return nil
				}
			}

			if err := playAndAwait("job-fails", tt.failingJobVoiceKey); !stdErrors.Is(err, tt.wantFirstJobErr) {
				t.Fatalf("expected the first job to fail with %v, got %v", tt.wantFirstJobErr, err)
			}
			if frames, _, _ := conn.snapshot(); len(frames) != tt.wantFirstJobFrames {
				t.Fatalf("expected %d frames from the failed job, got %d", tt.wantFirstJobFrames, len(frames))
			}
			if err := playAndAwait("job-next", "kr-default"); err != nil {
				t.Fatalf("expected the next job to play after a job-scoped failure, got %v", err)
			}
			frames, _, _ := conn.snapshot()
			if !slices.ContainsFunc(frames[tt.wantFirstJobFrames:], func(frame []byte) bool { return bytes.Equal(frame, nextJobPacket) }) {
				t.Fatalf("expected the next job's audio after the failed job's %d frames, got %v", tt.wantFirstJobFrames, frames)
			}
			if got := adapter.joinCallCount(); got != 1 {
				t.Fatalf("expected the next job to reuse the voice connection, got %d joins", got)
			}
			if got := conn.disconnectCount(); got != 0 {
				t.Fatalf("expected the voice connection to stay up, got %d disconnects", got)
			}
		})
	}
}
