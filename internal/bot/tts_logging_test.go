package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"strings"
	"testing"

	"poolbot/internal/tts"
)

func TestTTSStructuredLogReasons(t *testing.T) {
	job := &ttsIngressJob{
		GuildID:                               "guild-1",
		TextChannelID:                         "text-1",
		MessageID:                             "message-1",
		JobID:                                 "guild-1:message-1",
		AuthorID:                              "author-1",
		TargetVoiceChannelID:                  "voice-1",
		VoiceKey:                              "kr-default",
		ConfigGeneration:                      7,
		IngressMS:                             1,
		QueueWaitMS:                           2,
		ReadyMS:                               3,
		JoinMS:                                4,
		SynthMS:                               5,
		SidecarFirstAudibleMS:                 6,
		SidecarInitialLowEnergyFrames:         4,
		TimeToStreamOpenMS:                    6,
		StreamOpenToFirstBodyByteMS:           7,
		FirstBodyByteToFirstOpusPacketMS:      8,
		TimeToFirstNonDTXOpusPacketMS:         9,
		InitialDTXPacketCount:                 2,
		FirstPacketWasDTX:                     true,
		FirstSendOpusFrameMS:                  10,
		SidecarTranscodeMS:                    7,
		EncodeMS:                              11,
		PacketParseMS:                         12,
		TimeToSpeakingSignalMS:                13,
		TimeToSpeakingStopMS:                  14,
		TimeToFirstSendMS:                     14,
		TimeToFirstTransportEgressMS:          15,
		TimeToLastTransportEgressMS:           16,
		SpeakingToFirstTransportEgressMS:      17,
		SpeakingToFirstNonDTXOpusPacketMS:     18,
		TransportDrainMS:                      19,
		TransportInitialPendingFrames:         20,
		InterJobGapMS:                         21,
		VoiceConnectionGeneration:             2,
		WarmVoiceConnectionReused:             true,
		DiagnosticVoiceReconnectBeforeAttempt: true,
	}

	t.Run("formats admission and lifecycle reason lines deterministically", func(t *testing.T) {
		cases := []struct {
			name    string
			event   string
			outcome string
			reason  string
			fields  map[string]string
			wants   []string
		}{
			{
				name:    "admission accept",
				event:   ttsLogEventAdmission,
				outcome: ttsLogOutcomeAccept,
				reason:  ttsLogReasonAccepted,
				fields:  ttsIngressLogFields(job),
				wants:   []string{`event="tts_admission"`, `outcome="accept"`, `reason="accepted"`, `guild_id="guild-1"`, `job_id="guild-1:message-1"`, `target_voice_channel_id="voice-1"`, `ingress_ms="1"`, `inter_job_gap_ms="21"`, `sidecar_first_audible_ms="6"`, `sidecar_initial_low_energy_frames="4"`, `time_to_stream_open_ms="6"`, `stream_open_to_first_body_byte_ms="7"`, `first_body_byte_to_first_opus_packet_ms="8"`, `time_to_first_non_dtx_opus_packet_ms="9"`, `speaking_to_first_non_dtx_opus_packet_ms="18"`, `initial_dtx_packet_count="2"`, `first_packet_was_dtx="true"`, `first_send_opus_frame_ms="10"`, `time_to_speaking_stop_ms="14"`, `time_to_first_transport_egress_ms="15"`, `time_to_last_transport_egress_ms="16"`, `voice_connection_generation="2"`, `warm_voice_connection_reused="true"`, `diagnostic_voice_reconnect_before_attempt="true"`},
			},
			{
				name:    "queue full drop",
				event:   ttsLogEventAdmission,
				outcome: ttsLogOutcomeDrop,
				reason:  ttsLogReasonQueueFull,
				fields:  ttsPlaybackLogFields(job, map[string]string{"queue_capacity": "32"}),
				wants:   []string{`reason="queue_full"`, `queue_capacity="32"`},
			},
			{
				name:    "synth success",
				event:   ttsLogEventPlayback,
				outcome: ttsLogOutcomeSuccess,
				reason:  ttsLogReasonSynthSuccess,
				fields:  ttsPlaybackLogFields(job, map[string]string{"wav_bytes": "1024"}),
				wants:   []string{`reason="synth_success"`, `wav_bytes="1024"`},
			},
			{
				name:    "playback sender completion",
				event:   ttsLogEventPlayback,
				outcome: ttsLogOutcomeSuccess,
				reason:  ttsLogReasonPlaybackSenderCompletion,
				fields:  ttsPlaybackLogFields(job, map[string]string{"completion_boundary": "sender_local", "packets_sent": "2"}),
				wants:   []string{`reason="playback_sender_completion"`, `completion_boundary="sender_local"`, `packets_sent="2"`},
			},
			{
				name:    "idle disconnect",
				event:   ttsLogEventSession,
				outcome: ttsLogOutcomeSuccess,
				reason:  ttsLogReasonIdleDisconnect,
				fields:  ttsSessionLogFields("guild-1", &guildTTSSession{targetVoiceChannelID: "voice-1"}),
				wants:   []string{`reason="idle_disconnect"`, `target_voice_channel_id="voice-1"`},
			},
			{
				name:    "bot alone disconnect",
				event:   ttsLogEventSession,
				outcome: ttsLogOutcomeSuccess,
				reason:  ttsLogReasonBotAloneDisconnect,
				fields:  map[string]string{"guild_id": "guild-1", "target_voice_channel_id": "voice-1"},
				wants:   []string{`reason="bot_alone_disconnect"`, `target_voice_channel_id="voice-1"`},
			},
			{
				name:    "access role add attempt",
				event:   ttsLogEventAccess,
				outcome: ttsLogOutcomeScheduled,
				reason:  ttsLogReasonRoleAddAttempt,
				fields:  ttsAccessRoleLogFields("guild-1", "user-1", "role-1", "intent_only", "resolved", nil),
				wants:   []string{`event="tts_access"`, `outcome="scheduled"`, `reason="role_add_attempt"`, `guild_id="guild-1"`, `user_id="user-1"`, `chat_role_id="role-1"`, `grant_state="intent_only"`, `member_resolution="resolved"`},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := formatTTSEvent(tc.event, tc.outcome, tc.reason, tc.fields)
				for _, want := range tc.wants {
					if !strings.Contains(got, want) {
						t.Fatalf("expected %q in log line %q", want, got)
					}
				}
			})
		}
	})

	t.Run("formats voice membership scheduling fields", func(t *testing.T) {
		fields := ttsAccessVoiceStateLogFields(liveVoiceStateHandle{
			guildID:           "guild-1",
			userID:            "user-1",
			previousChannelID: "voice-1",
			currentChannelID:  "voice-2",
			membershipChanged: true,
		})
		line := formatTTSEvent(ttsLogEventAccess, ttsLogOutcomeScheduled, ttsLogReasonVoiceMembershipChanged, fields)
		for _, want := range []string{`current_voice_channel_id="voice-2"`, `previous_voice_channel_id="voice-1"`, `membership_changed="true"`, `user_id="user-1"`} {
			if !strings.Contains(line, want) {
				t.Fatalf("expected %q in log line %q", want, line)
			}
		}
	})

	t.Run("formats aggregate desired-member snapshot without exposing roster", func(t *testing.T) {
		fields := ttsAccessReconcileLogFields("guild-1", "bot-1", "role-1", map[string]*discordMember{
			"user-2": nil,
			"user-1": nil,
			"   ":    nil,
		}, 1, true)
		line := formatTTSEvent(ttsLogEventAccess, ttsLogOutcomeSuccess, ttsLogReasonCandidateSnapshot, fields)
		for _, want := range []string{`desired_member_count="2"`, `unresolved_desired_member_count="1"`, `desired_member_resolution_incomplete="true"`} {
			if !strings.Contains(line, want) {
				t.Fatalf("expected %q in log line %q", want, line)
			}
		}
		if _, exists := fields["desired_user_ids"]; exists {
			t.Fatal("candidate snapshot must not contain the desired-member roster")
		}
		for _, privateValue := range []string{"user-1", "user-2"} {
			if strings.Contains(line, privateValue) {
				t.Fatalf("candidate snapshot exposes member ID %q: %q", privateValue, line)
			}
		}
	})

	t.Run("classifies playback drop and failure reasons", func(t *testing.T) {
		cases := []struct {
			name string
			err  error
			want string
		}{
			{name: "sidecar not ready", err: fmt.Errorf("wrap: %w", errTTSPlaybackSidecarNotReady), want: ttsLogReasonSidecarNotReady},
			{name: "connect permission", err: fmt.Errorf("wrap: %w", errTTSPlaybackConnectPermission), want: "connect_permission_denied"},
			{name: "speak permission", err: fmt.Errorf("wrap: %w", errTTSPlaybackSpeakPermission), want: "speak_permission_denied"},
			{name: "connect failure", err: fmt.Errorf("wrap: %w", errTTSPlaybackConnectFailed), want: ttsLogReasonConnectFailure},
			{name: "synth failure", err: fmt.Errorf("wrap: %w", errTTSPlaybackSynthFailed), want: ttsLogReasonSynthFailure},
			{name: "ffmpeg failure", err: fmt.Errorf("wrap: %w", errTTSPlaybackFFmpegFailed), want: ttsLogReasonFFmpegFailure},
			{name: "voice state unavailable", err: fmt.Errorf("wrap: %w", errTTSPlaybackVoiceStateUnavailable), want: "voice_state_unavailable"},
			{name: "author unavailable", err: fmt.Errorf("wrap: %w", errTTSPlaybackAuthorUnavailable), want: "author_unavailable"},
			{name: "author left", err: fmt.Errorf("wrap: %w", errTTSPlaybackAuthorLeft), want: ttsLogReasonAuthorLeft},
			{name: "author moved", err: fmt.Errorf("wrap: %w", errTTSPlaybackAuthorMoved), want: ttsLogReasonAuthorMoved},
			{name: "config generation mismatch", err: fmt.Errorf("wrap: %w", errTTSPlaybackConfigGeneration), want: ttsLogReasonConfigGenerationMismatch},
			{name: "selected bot not self", err: fmt.Errorf("wrap: %w", errTTSPlaybackSelectedBotUnavailable), want: ttsLogReasonSelectedBotNotSelf},
			{name: "playback canceled", err: context.Canceled, want: ttsLogReasonPlaybackCanceled},
			{name: "unknown fallback", err: stdErrors.New("unexpected playback failure"), want: "unknown"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if got := ttsPlaybackFailureReason(tc.err); got != tc.want {
					t.Fatalf("expected reason %q, got %q", tc.want, got)
				}
			})
		}
	})
}

func TestTTSEventFormatterRedactsSensitiveFieldValues(t *testing.T) {
	fields := ttsPlaybackLogFields(&ttsIngressJob{
		GuildID:              "guild-1",
		MessageID:            "message-1",
		TargetVoiceChannelID: "voice-1",
	}, ttsLogErrorDiagnosticFields(stdErrors.New("send failed https://stream.example/videoplayback?token=SECRET proxy=http://token@proxy.local:8080 path=/tmp/poolbot/SECRET.sock")))

	line := formatTTSEvent(ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSendFailure, fields)

	for _, leaked := range []string{"token=SECRET", "token@proxy.local", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("expected TTS event formatter to redact %q, got %s", leaked, line)
		}
	}
	for _, want := range []string{`error_class="tts_send_failure"`} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected TTS event formatter to include %q, got %s", want, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}

func TestTTSLogHTTPStatusDiagnosticPreservesSafeDetail(t *testing.T) {
	statusErr := &tts.HTTPStatusError{
		Operation:  "synthesize",
		StatusCode: 503,
		Body:       `{"code":"sidecar_unavailable","detail":"private user text SECRET token@proxy.local /tmp/poolbot/raw.wav"}`,
	}

	fields := ttsLogHTTPStatusDiagnosticFields(statusErr)
	line := formatTTSEvent(ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSynthFailure, fields)

	for _, want := range []string{
		`error_class="tts_sidecar_failure"`,
		`error_detail="status 503 code sidecar_unavailable"`,
		`status_code="503"`,
		`body_code="sidecar_unavailable"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected TTS status diagnostic log to include %q, got %s", want, line)
		}
	}
	for _, leaked := range []string{"private user text", "SECRET", "token@proxy.local", "/tmp/poolbot/raw.wav"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("expected TTS status diagnostic log to omit %q, got %s", leaked, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}

func TestTTSSafeDiagnosticFieldsPreserveDetailForTransportError(t *testing.T) {
	err := fmt.Errorf("send opus: %w", stdErrors.New("send failed https://stream.example/videoplayback?token=SECRET proxy=http://token@proxy.local:8080 path=/tmp/poolbot/SECRET.sock private user text"))

	fields := ttsLogHTTPStatusDiagnosticFields(err, "private user text")
	line := formatTTSEvent(ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSendFailure, fields)

	for _, want := range []string{
		`error_class="tts_send_failure"`,
		`error_detail="send opus: send failed http://<redacted_url> proxy=<redacted> path=<path> <redacted>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected TTS safe diagnostic log to include %q, got %s", want, line)
		}
	}
	for _, leaked := range []string{"SECRET", "token@proxy.local", "/tmp/poolbot/SECRET.sock", "private user text", "stream.example/videoplayback"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("expected TTS safe diagnostic log to omit %q, got %s", leaked, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}

func TestTTSEventFormatterPreservesSanitizedErrorDetail(t *testing.T) {
	fields := map[string]string{
		"error_class":       "tts synth synthesize returned status 400: code text_rejected",
		"error_detail":      "status 400 code text_rejected",
		"status_code":       "400",
		"body_code":         "text_rejected",
		"error_fingerprint": "sha256:0123456789abcdef",
	}

	line := formatTTSEvent(ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSynthFailure, fields)

	for _, want := range []string{
		`error_class="tts_synth_failure"`,
		`error_detail="status 400 code text_rejected"`,
		`status_code="400"`,
		`body_code="text_rejected"`,
		`error_fingerprint="sha256:0123456789abcdef"`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected formatter to preserve %q, got %s", want, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}

func assertNoLegacyTTSErrorField(t *testing.T, line string) {
	t.Helper()
	for _, field := range strings.Fields(line) {
		if strings.HasPrefix(field, `error=`) {
			t.Fatalf("expected TTS log line to use error_class instead of legacy error field, got %s", line)
		}
	}
}
