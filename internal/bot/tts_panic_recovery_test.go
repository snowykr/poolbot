package bot

import (
	"context"
	stdErrors "errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestTTSRecoveredPanicIsLoggedOnceWithValueAndStack(t *testing.T) {
	var err error
	logs := captureBotLogs(t, func() {
		err = runTTSAsyncWithPanicRecovery("tts readiness wait panicked", func() error {
			panic("readiness exploded")
		})
	})

	if !stdErrors.Is(err, errTTSPanicRecovered) {
		t.Fatalf("expected the recovered panic sentinel, got %v", err)
	}
	var panicLines []string
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, `reason="panic_recovered"`) {
			panicLines = append(panicLines, line)
		}
	}
	if len(panicLines) != 1 {
		t.Fatalf("expected exactly one recovered-panic log line, got %d in:\n%s", len(panicLines), logs)
	}
	for _, want := range []string{`operation="tts readiness wait panicked"`, `panic="readiness exploded"`, "stack=", "TestTTSRecoveredPanicIsLoggedOnceWithValueAndStack"} {
		if !strings.Contains(panicLines[0], want) {
			t.Fatalf("expected the recovered-panic log line to contain %q, got:\n%s", want, panicLines[0])
		}
	}
}

func TestTTSGuildWorkerPanicOutsidePlaybackFailsOnlyTheSession(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(b *Bot)
	}{
		{
			name: "panic while reserving the job",
			prepare: func(b *Bot) {
				selectedBotUserID := "poolbot"
				var configLookups atomic.Int32
				b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
					if configLookups.Add(1) == 2 {
						panic("config lookup exploded while reserving the job")
					}
					return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
				}
			},
		},
		{
			name: "panic while disconnecting after a terminal failure",
			prepare: func(b *Bot) {
				conn := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
				conn.disconnectFn = func() error { panic("disconnect exploded while clearing the session") }
				playSecondJob := b.runTTSPlaybackJobFn
				var jobs atomic.Int32
				b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
					if jobs.Add(1) == 1 {
						control.SetConnected(conn)
						return errTTSPlaybackSpeakFailed
					}
					return playSecondJob(ctx, control, job)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTTSSessionLifecycleTestBot()
			completed := make(chan string, 1)
			b.runTTSPlaybackJobFn = func(_ context.Context, _ *ttsSessionPlaybackControl, job *ttsIngressJob) error {
				completed <- job.MessageID
				return nil
			}
			tt.prepare(b)
			manager := b.getTTSSessionManager()
			t.Cleanup(manager.Shutdown)

			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-worker-panics", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			awaitTTSSessionClear(t, manager, "guild-1")

			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-after-panic", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "다음"}); err != nil {
				t.Fatalf("expected a later message to be accepted after a worker panic, got %v", err)
			}
			select {
			case got := <-completed:
				if got != "job-after-panic" {
					t.Fatalf("expected the later message to play, got %s", got)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for the later message after a worker panic")
			}
		})
	}
}
