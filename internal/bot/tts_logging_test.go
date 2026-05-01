package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"strings"
	"testing"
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
				wants:   []string{`event="tts_admission"`, `outcome="accept"`, `reason="accepted"`, `guild_id="guild-1"`, `job_id="guild-1:message-1"`, `target_voice_channel_id="voice-1"`, `ingress_ms="1"`, `inter_job_gap_ms="21"`, `sidecar_first_audible_ms="6"`, `sidecar_initial_low_energy_frames="4"`, `time_to_stream_open_ms="6"`, `stream_open_to_first_body_byte_ms="7"`, `first_body_byte_to_first_opus_packet_ms="8"`, `time_to_first_non_dtx_opus_packet_ms="9"`, `speaking_to_first_non_dtx_opus_packet_ms="18"`, `initial_dtx_packet_count="2"`, `first_packet_was_dtx="true"`, `first_send_opus_frame_ms="10"`, `time_to_first_transport_egress_ms="15"`, `time_to_last_transport_egress_ms="16"`, `voice_connection_generation="2"`, `warm_voice_connection_reused="true"`, `diagnostic_voice_reconnect_before_attempt="true"`},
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
