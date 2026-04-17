package bot

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/config"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

func captureBotLogsAtLevel(t *testing.T, level string, run func()) string {
	t.Helper()
	tempDir := t.TempDir()
	previousWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	if err := os.Chdir(tempDir); err != nil {
		t.Fatalf("failed to change working directory: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if err := os.Chdir(previousWD); err != nil {
			t.Fatalf("failed to restore working directory: %v", err)
		}
		if !closed {
			if err := logger.Close(); err != nil {
				t.Fatalf("failed to close logger: %v", err)
			}
		}
	})

	logger.Init(level)
	run()
	if err := logger.Close(); err != nil {
		t.Fatalf("failed to close logger: %v", err)
	}
	closed = true

	logBytes, err := os.ReadFile(filepath.Join(tempDir, "logs", "poolbot.log"))
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		t.Fatalf("failed to read log file: %v", err)
	}
	return string(logBytes)
}

func captureBotLogs(t *testing.T, run func()) string {
	t.Helper()
	return captureBotLogsAtLevel(t, "debug", run)
}

func requireTTSTimingFields(t *testing.T, logs string, additional ...string) {
	t.Helper()
	wants := []string{
		`ingress_ms="`,
		`queue_wait_ms="`,
		`ready_ms="`,
		`join_ms="`,
		`synth_ms="`,
		`sidecar_transcode_ms="`,
		`encode_ms="`,
		`packet_parse_ms="`,
		`time_to_first_send_ms="`,
		`inter_job_gap_ms="`,
		`job_id="`,
	}
	wants = append(wants, additional...)
	for _, want := range wants {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
}

func TestRunTTSPlaybackJobLogsPermissionDeniedDrops(t *testing.T) {
	tests := []struct {
		name       string
		permErr    error
		wantReason string
	}{
		{name: "connect permission", permErr: errTTSPlaybackConnectPermission, wantReason: "connect_permission_denied"},
		{name: "speak permission", permErr: errTTSPlaybackSpeakPermission, wantReason: "speak_permission_denied"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureBotLogs(t, func() {
				b, synth, adapter, _, currentConfig := newPlaybackTestBot(t)
				b.checkTTSPlaybackPermissionsFn = func(session *discordgo.Session, guildID, channelID string) error {
					return tc.permErr
				}

				job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-permission", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
				manager := b.getTTSSessionManager()
				defer manager.Shutdown()
				session := manager.ensureSessionLocked(job.GuildID)
				manager.mux.Lock()
				session.currentJob = cloneTTSIngressJob(job)
				session.targetVoiceChannelID = job.TargetVoiceChannelID
				session.configGeneration = job.ConfigGeneration
				manager.mux.Unlock()
				control := &ttsSessionPlaybackControl{manager: manager, guildID: job.GuildID, job: cloneTTSIngressJob(job)}

				if err := b.runTTSPlaybackJob(context.Background(), control, job); err == nil {
					t.Fatal("expected permission failure")
				}

				waitReadyCalls, _, synthCalls, _ := synth.snapshot()
				if waitReadyCalls != 1 || synthCalls != 0 {
					t.Fatalf("expected ready wait and no synth when permission check fails, got %d/%d", waitReadyCalls, synthCalls)
				}
				if adapter.joinCallCount() != 0 {
					t.Fatalf("expected no voice join when permission check fails, got %d", adapter.joinCallCount())
				}
			})

			if !strings.Contains(logs, `event="tts_playback"`) || !strings.Contains(logs, `outcome="drop"`) || !strings.Contains(logs, `reason="`+tc.wantReason+`"`) {
				t.Fatalf("expected structured playback permission drop log with reason %q, got %q", tc.wantReason, logs)
			}
			if !strings.Contains(logs, `config_lookup_source="db_fallback"`) {
				t.Fatalf("expected playback revalidation log to record config lookup source, got %q", logs)
			}
		})
	}
}

func TestTTSSessionManagerLogsStaleQueuedJobDrops(t *testing.T) {
	tests := []struct {
		name       string
		mutate     func(selectedBotUserID *string, configGeneration *int64)
		wantReason string
	}{
		{
			name: "config generation mismatch",
			mutate: func(_ *string, configGeneration *int64) {
				*configGeneration = 8
			},
			wantReason: ttsLogReasonConfigGenerationMismatch,
		},
		{
			name: "selected bot not self",
			mutate: func(selectedBotUserID *string, _ *int64) {
				*selectedBotUserID = "external-bot"
			},
			wantReason: ttsLogReasonSelectedBotNotSelf,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureBotLogs(t, func() {
				b := newTestBot()
				b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
				b.session = &discordgo.Session{State: discordgo.NewState()}
				b.session.State.User = &discordgo.User{ID: "poolbot", Username: "PoolBot"}

				selectedBotUserID := "poolbot"
				configGeneration := int64(7)
				b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
					return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: configGeneration, Enabled: true}, nil
				}

				started := make(chan string, 2)
				releaseFirst := make(chan struct{})
				b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
					started <- job.MessageID
					if job.MessageID == "job-1" {
						<-releaseFirst
						return nil
					}
					t.Fatalf("stale queued job %s should not execute", job.MessageID)
					return nil
				}

				manager := b.getTTSSessionManager()
				defer manager.Shutdown()

				if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: configGeneration, NormalizedText: "첫번째"}); err != nil {
					t.Fatalf("enqueue job-1 returned error: %v", err)
				}
				select {
				case got := <-started:
					if got != "job-1" {
						t.Fatalf("expected job-1 to start first, got %s", got)
					}
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for first job to start")
				}

				if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 7, NormalizedText: "두번째"}); err != nil {
					t.Fatalf("enqueue job-2 returned error: %v", err)
				}

				tc.mutate(&selectedBotUserID, &configGeneration)
				close(releaseFirst)

				deadline := time.Now().Add(time.Second)
				for time.Now().Before(deadline) {
					state, _, queueLen, _, ok := manager.sessionSnapshot("guild-1")
					if ok && state == ttsSessionStateIdle && queueLen == 0 {
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
				state, _, queueLen, _, ok := manager.sessionSnapshot("guild-1")
				t.Fatalf("expected session to settle after stale queued job drop, got state=%s queue=%d exists=%t", state, queueLen, ok)
			})

			if !strings.Contains(logs, `event="tts_playback"`) || !strings.Contains(logs, `outcome="drop"`) || !strings.Contains(logs, `reason="`+tc.wantReason+`"`) {
				t.Fatalf("expected structured stale queued job drop log with reason %q, got %q", tc.wantReason, logs)
			}
			if !strings.Contains(logs, `config_lookup_source="`) {
				t.Fatalf("expected stale queued job drop log to include config lookup source, got %q", logs)
			}
		})
	}
}

func TestHandleTTSIngressLogsAdmissionDropsAtDebugLevel(t *testing.T) {
	logs := captureBotLogs(t, func() {
		b, session := newTTSIngressTestBot(t)
		ttsChannelID := "tts-text"
		selectedBotUserID := "external-bot"
		b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
		}

		b.handleTTSIngress(session, &discordgo.MessageCreate{Message: &discordgo.Message{
			ID:        "message-1",
			GuildID:   "guild-1",
			ChannelID: "tts-text",
			Content:   "안녕",
			Author:    &discordgo.User{ID: "user-1", Username: "author"},
		}})
	})

	if !strings.Contains(logs, `DEBU`) || !strings.Contains(logs, `event="tts_admission"`) || !strings.Contains(logs, `reason="selected_bot_external"`) {
		t.Fatalf("expected debug-level structured admission drop log, got %q", logs)
	}
	if !strings.Contains(logs, `selected_bot_user_id="external-bot"`) || !strings.Contains(logs, `configured_tts_channel_id="tts-text"`) {
		t.Fatalf("expected structured admission drop log context, got %q", logs)
	}
}

func TestHandleTTSIngressSuppressesStructuredAdmissionDropsAtInfoLevel(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "info", func() {
		b, session := newTTSIngressTestBot(t)
		ttsChannelID := "tts-text"
		selectedBotUserID := "external-bot"
		b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
		}

		b.handleTTSIngress(session, &discordgo.MessageCreate{Message: &discordgo.Message{
			ID:        "message-1",
			GuildID:   "guild-1",
			ChannelID: "tts-text",
			Content:   "안녕",
			Author:    &discordgo.User{ID: "user-1", Username: "author"},
		}})
	})

	if strings.Contains(logs, `event="tts_admission"`) || strings.Contains(logs, `reason="selected_bot_external"`) {
		t.Fatalf("expected info-level logging to suppress structured admission drop logs, got %q", logs)
	}
}
