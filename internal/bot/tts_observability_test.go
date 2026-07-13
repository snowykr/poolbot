package bot

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/logger"
	"poolbot/internal/models"
	"poolbot/internal/tts"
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
		`sidecar_first_audible_ms="`,
		`sidecar_initial_low_energy_frames="`,
		`time_to_stream_open_ms="`,
		`stream_open_to_first_body_byte_ms="`,
		`first_body_byte_to_first_opus_packet_ms="`,
		`time_to_first_non_dtx_opus_packet_ms="`,
		`speaking_to_first_non_dtx_opus_packet_ms="`,
		`initial_dtx_packet_count="`,
		`first_packet_was_dtx="`,
		`first_send_opus_frame_ms="`,
		`sidecar_transcode_ms="`,
		`encode_ms="`,
		`packet_parse_ms="`,
		`time_to_speaking_signal_ms="`,
		`time_to_speaking_stop_ms="`,
		`time_to_first_send_ms="`,
		`time_to_first_transport_egress_ms="`,
		`time_to_last_transport_egress_ms="`,
		`speaking_to_first_transport_egress_ms="`,
		`transport_drain_ms="`,
		`transport_initial_pending_frames="`,
		`voice_connection_generation="`,
		`warm_voice_connection_reused="`,
		`diagnostic_voice_reconnect_before_attempt="`,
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
				b.checkTTSPlaybackPermissionsFn = func(guildID, channelID string) error {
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
				if waitReadyCalls != 0 || synthCalls != 0 {
					t.Fatalf("expected no ready wait and no synth when permission check fails, got %d/%d", waitReadyCalls, synthCalls)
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

func TestTTSPlaybackBufferedFallbackClearsStreamStartupMetricsFromLogs(t *testing.T) {
	logs := captureBotLogs(t, func() {
		b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
		synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			return &tts.SynthesizeStreamResponse{Body: io.NopCloser(strings.NewReader("broken-stream")), ContentType: "audio/ogg"}, nil
		}
		b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
			return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
		}
		synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}

		manager := b.getTTSSessionManager()
		defer manager.Shutdown()
		if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-fallback-metrics", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
			t.Fatalf("enqueue returned error: %v", err)
		}
		awaitPlaybackFramesCount(t, conn, 1+ttsPlaybackTerminalSilenceFrameCount)
		awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	})

	if !strings.Contains(logs, `reason="playback_sender_completion"`) {
		t.Fatalf("expected sender-local completion log, got %q", logs)
	}
	for _, want := range []string{
		`time_to_stream_open_ms="0"`,
		`stream_open_to_first_body_byte_ms="0"`,
		`first_body_byte_to_first_opus_packet_ms="0"`,
		`time_to_first_non_dtx_opus_packet_ms="0"`,
		`speaking_to_first_non_dtx_opus_packet_ms="0"`,
		`initial_dtx_packet_count="0"`,
		`first_packet_was_dtx="false"`,
		`first_send_opus_frame_ms="0"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in fallback completion logs %q", want, logs)
		}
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
				session := &discordSession{State: newDiscordState()}
				session.State.User = &discordUser{ID: "poolbot", Username: "PoolBot"}
				bindTestDiscordSession(b, session)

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
						time.Sleep(50 * time.Millisecond)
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
		b, _ := newTTSIngressTestBot(t)
		ttsChannelID := "tts-text"
		selectedBotUserID := "external-bot"
		b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
		}

		b.handleTTSIngress(&discordMessageCreate{Message: &discordMessage{
			ID:        "message-1",
			GuildID:   "guild-1",
			ChannelID: "tts-text",
			Content:   "안녕",
			Author:    &discordUser{ID: "user-1", Username: "author"},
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
		b, _ := newTTSIngressTestBot(t)
		ttsChannelID := "tts-text"
		selectedBotUserID := "external-bot"
		b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
		}

		b.handleTTSIngress(&discordMessageCreate{Message: &discordMessage{
			ID:        "message-1",
			GuildID:   "guild-1",
			ChannelID: "tts-text",
			Content:   "안녕",
			Author:    &discordUser{ID: "user-1", Username: "author"},
		}})
	})

	if strings.Contains(logs, `event="tts_admission"`) || strings.Contains(logs, `reason="selected_bot_external"`) {
		t.Fatalf("expected info-level logging to suppress structured admission drop logs, got %q", logs)
	}
}

func TestHandleTTSIngressVoiceLookupFailureLogsSanitizedDiagnostic(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "info", func() {
		b, _ := newTTSIngressTestBot(t)
		ttsChannelID := "tts-text"
		selectedBotUserID := "poolbot"
		b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
		b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
		}
		b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
			switch channelID {
			case "tts-text":
				return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
			case "voice-1":
				return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
			default:
				return nil, nil
			}
		}
		b.getTTSUserVoiceFn = func(string, string) (*models.TTSUserVoice, error) {
			return nil, errors.New("voice lookup failed https://example.com/private?token=SECRET path=/tmp/poolbot/private.sock")
		}

		b.handleTTSIngress(&discordMessageCreate{Message: &discordMessage{
			ID:        "message-1",
			GuildID:   "guild-1",
			ChannelID: "tts-text",
			Content:   "민감한 원문 https://example.com/watch?v=PRIVATE",
			Author:    &discordUser{ID: "user-1", Username: "author"},
		}})
	})

	for _, want := range []string{
		`event="tts_admission"`,
		`outcome="failure"`,
		`reason="voice_lookup_failed"`,
		`error_class="tts_error"`,
		`error_detail="voice lookup failed http://<redacted_url> path=<path>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, leaked := range []string{"SECRET", "PRIVATE", "example.com/private", "/tmp/poolbot/private.sock", "민감한 원문"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("logs leaked %q: %q", leaked, logs)
		}
	}
}

func TestHandleTTSIngressEnqueueFailureLogsSanitizedDiagnostic(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "info", func() {
		b, _ := newTTSIngressTestBot(t)
		ttsChannelID := "tts-text"
		selectedBotUserID := "poolbot"
		b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
		b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
		}
		b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
			switch channelID {
			case "tts-text":
				return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
			case "voice-1":
				return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
			default:
				return nil, nil
			}
		}
		b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
			return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tts.VoiceKeyGTTSKo}, nil
		}
		b.enqueueTTSIngressJobFn = func(*ttsIngressJob) error {
			return errors.New("enqueue failed https://example.com/private?token=SECRET path=/tmp/poolbot/private.sock")
		}

		b.handleTTSIngress(&discordMessageCreate{Message: &discordMessage{
			ID:        "message-1",
			GuildID:   "guild-1",
			ChannelID: "tts-text",
			Content:   "민감한 원문 https://example.com/watch?v=PRIVATE",
			Author:    &discordUser{ID: "user-1", Username: "author"},
		}})
	})

	for _, want := range []string{
		`event="tts_admission"`,
		`outcome="drop"`,
		`reason="enqueue_failed"`,
		`error_class="tts_error"`,
		`error_detail="enqueue failed http://<redacted_url> path=<path>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, leaked := range []string{"SECRET", "PRIVATE", "example.com/private", "/tmp/poolbot/private.sock", "민감한 원문"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("logs leaked %q: %q", leaked, logs)
		}
	}
}
