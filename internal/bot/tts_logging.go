package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"poolbot/internal/logger"
)

const (
	ttsLogEventAdmission = "tts_admission"
	ttsLogEventPlayback  = "tts_playback"
	ttsLogEventSession   = "tts_session"

	ttsLogOutcomeAccept  = "accept"
	ttsLogOutcomeDrop    = "drop"
	ttsLogOutcomeSuccess = "success"
	ttsLogOutcomeFailure = "failure"

	ttsLogReasonAccepted                 = "accepted"
	ttsLogReasonQueueFull                = "queue_full"
	ttsLogReasonSynthSuccess             = "synth_success"
	ttsLogReasonSynthFailure             = "synth_failure"
	ttsLogReasonConnectFailure           = "connect_failure"
	ttsLogReasonDiagnosticVoiceReconnect = "diagnostic_voice_reconnect"
	ttsLogReasonPlaybackSenderCompletion = "playback_sender_completion"
	ttsLogReasonAuthorLeft               = "author_left"
	ttsLogReasonAuthorMoved              = "author_moved"
	ttsLogReasonConfigGenerationMismatch = "config_generation_mismatch"
	ttsLogReasonSelectedBotNotSelf       = "selected_bot_not_self"
	ttsLogReasonSidecarNotReady          = "sidecar_not_ready"
	ttsLogReasonConnectPermissionDenied  = "connect_permission_denied"
	ttsLogReasonSpeakPermissionDenied    = "speak_permission_denied"
	ttsLogReasonFFmpegFailure            = "ffmpeg_failure"
	ttsLogReasonIdleDisconnect           = "idle_disconnect"
	ttsLogReasonBotAloneDisconnect       = "bot_alone_disconnect"
	ttsLogReasonGatewayDisconnect        = "gateway_disconnect"
	ttsLogReasonManualCancel             = "manual_cancel"
	ttsLogReasonShutdown                 = "shutdown"
	ttsLogReasonTerminalPlaybackFailure  = "terminal_playback_failure"
	ttsLogReasonVoiceChannelChanged      = "voice_channel_changed"
	ttsLogReasonVoiceStateUnavailable    = "voice_state_unavailable"
	ttsLogReasonAuthorUnavailable        = "author_unavailable"
	ttsLogReasonPacketReadFailed         = "packet_read_failed"
	ttsLogReasonNoPackets                = "no_packets"
	ttsLogReasonSpeakFailure             = "speak_failure"
	ttsLogReasonSendFailure              = "send_failure"
	ttsLogReasonDisconnectFailure        = "disconnect_failure"
	ttsLogReasonPlaybackCanceled         = "playback_canceled"
	ttsLogReasonUnknown                  = "unknown"

	ttsLogLevelDebug ttsLogLevel = iota
	ttsLogLevelInfo
	ttsLogLevelWarn
)

type ttsLogLevel int

type ttsSessionClearReason string

const (
	ttsSessionClearReasonManualCancel            ttsSessionClearReason = ttsLogReasonManualCancel
	ttsSessionClearReasonShutdown                ttsSessionClearReason = ttsLogReasonShutdown
	ttsSessionClearReasonTerminalPlaybackFailure ttsSessionClearReason = ttsLogReasonTerminalPlaybackFailure
	ttsSessionClearReasonIdleDisconnect          ttsSessionClearReason = ttsLogReasonIdleDisconnect
	ttsSessionClearReasonBotAloneDisconnect      ttsSessionClearReason = ttsLogReasonBotAloneDisconnect
	ttsSessionClearReasonGatewayDisconnect       ttsSessionClearReason = ttsLogReasonGatewayDisconnect
	ttsSessionClearReasonVoiceChannelChanged     ttsSessionClearReason = ttsLogReasonVoiceChannelChanged
	ttsSessionClearReasonPlaybackCanceled        ttsSessionClearReason = ttsLogReasonPlaybackCanceled
)

func logTTSEvent(level ttsLogLevel, event, outcome, reason string, fields map[string]string) {
	line := formatTTSEvent(event, outcome, reason, fields)
	switch level {
	case ttsLogLevelWarn:
		logger.Warn("%s", line)
	case ttsLogLevelDebug:
		logger.Debug("%s", line)
	default:
		logger.Info("%s", line)
	}
}

func formatTTSEvent(event, outcome, reason string, fields map[string]string) string {
	normalized := map[string]string{
		"event":   strings.TrimSpace(event),
		"outcome": strings.TrimSpace(outcome),
		"reason":  strings.TrimSpace(reason),
	}
	for key, value := range fields {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		if key == "error" {
			key = "error_class"
		}
		normalized[key] = sanitizeTTSLogFieldValue(key, value)
	}

	keys := make([]string, 0, len(normalized))
	for key, value := range normalized {
		if value == "" {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%s=%q", key, normalized[key]))
	}

	return strings.Join(parts, " ")
}

func ttsIngressLogFields(job *ttsIngressJob) map[string]string {
	if job == nil {
		return ttsTimingLogFields(nil)
	}
	fields := map[string]string{
		"author_id":               strings.TrimSpace(job.AuthorID),
		"config_generation":       fmt.Sprintf("%d", job.ConfigGeneration),
		"guild_id":                strings.TrimSpace(job.GuildID),
		"job_id":                  strings.TrimSpace(job.JobID),
		"message_id":              strings.TrimSpace(job.MessageID),
		"target_voice_channel_id": strings.TrimSpace(job.TargetVoiceChannelID),
		"text_channel_id":         strings.TrimSpace(job.TextChannelID),
		"voice_key":               strings.TrimSpace(job.VoiceKey),
	}
	for key, value := range ttsTimingLogFields(job) {
		fields[key] = value
	}
	return fields
}

func ttsIngressMessageLogFields(handle ttsIngressMessageHandle) map[string]string {
	fields := map[string]string{}
	if guildID := strings.TrimSpace(handle.guildID); guildID != "" {
		fields["guild_id"] = guildID
	}
	if messageID := strings.TrimSpace(handle.messageID); messageID != "" {
		fields["message_id"] = messageID
	}
	if channelID := strings.TrimSpace(handle.channelID); channelID != "" {
		fields["text_channel_id"] = channelID
	}
	if authorID := strings.TrimSpace(handle.authorID); authorID != "" {
		fields["author_id"] = authorID
	}
	return fields
}

func ttsSessionLogFields(guildID string, session *guildTTSSession) map[string]string {
	fields := map[string]string{
		"guild_id": strings.TrimSpace(guildID),
	}
	if session == nil {
		return fields
	}
	fields["current_job_present"] = fmt.Sprintf("%t", session.currentJob != nil)
	fields["queue_depth"] = fmt.Sprintf("%d", len(session.queue))
	fields["state"] = string(session.state)
	fields["target_voice_channel_id"] = strings.TrimSpace(session.targetVoiceChannelID)
	fields["voice_connection_attached"] = fmt.Sprintf("%t", session.voiceConn != nil)
	return fields
}

func ttsSessionClearReasonValue(reason ttsSessionClearReason) string {
	value := strings.TrimSpace(string(reason))
	if value == "" {
		return ttsLogReasonUnknown
	}
	return value
}

func ttsSessionClearReasonForTerminalPlaybackFailure(err error) ttsSessionClearReason {
	if stdErrors.Is(err, errTTSPlaybackVoiceChannelChanged) {
		return ttsSessionClearReasonVoiceChannelChanged
	}
	return ttsSessionClearReasonTerminalPlaybackFailure
}

func (m *ttsSessionManager) activeSessionSnapshots() []map[string]string {
	if m == nil {
		return nil
	}

	m.mux.Lock()
	defer m.mux.Unlock()

	guildIDs := make([]string, 0, len(m.sessions))
	for guildID, session := range m.sessions {
		if session != nil {
			guildIDs = append(guildIDs, guildID)
		}
	}
	sort.Strings(guildIDs)

	snapshots := make([]map[string]string, 0, len(guildIDs))
	for _, guildID := range guildIDs {
		snapshots = append(snapshots, ttsSessionLogFields(guildID, m.sessions[guildID]))
	}
	return snapshots
}

func ttsPlaybackLogFields(job *ttsIngressJob, extras map[string]string) map[string]string {
	fields := ttsIngressLogFields(job)
	for key, value := range extras {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		fields[key] = value
	}
	return fields
}

func ttsPlaybackErrorLogFields(job *ttsIngressJob, err error, extras map[string]string) map[string]string {
	return ttsPlaybackLogFields(job, mergeTTSLogFields(ttsLogErrorDiagnosticFields(err, ttsJobPrivateLogText(job)...), extras))
}

func ttsIngressErrorLogFields(handle ttsIngressMessageHandle, err error) map[string]string {
	return mergeTTSLogFields(ttsIngressMessageLogFields(handle), ttsLogErrorDiagnosticFields(err, handle.payload.Content))
}

func ttsSessionErrorLogFields(guildID string, err error, extras map[string]string) map[string]string {
	fields := mergeTTSLogFields(map[string]string{"guild_id": strings.TrimSpace(guildID)}, ttsLogErrorDiagnosticFields(err))
	return mergeTTSLogFields(fields, extras)
}

func formatTTSProseErrorDiagnostic(err error, privateText ...string) string {
	fields := ttsLogErrorDiagnosticFields(err, privateText...)
	if len(fields) == 0 {
		return `error_class="tts_error"`
	}
	line := formatTTSEvent("", "", "", fields)
	parts := make([]string, 0)
	for _, field := range strings.Fields(line) {
		if strings.HasPrefix(field, `event=`) || strings.HasPrefix(field, `outcome=`) || strings.HasPrefix(field, `reason=`) {
			continue
		}
		parts = append(parts, field)
	}
	return strings.Join(parts, " ")
}

func mergeTTSLogFields(first, second map[string]string) map[string]string {
	fields := make(map[string]string, len(first)+len(second))
	for key, value := range first {
		fields[key] = value
	}
	for key, value := range second {
		fields[key] = value
	}
	return fields
}

func ttsJobPrivateLogText(job *ttsIngressJob) []string {
	if job == nil || strings.TrimSpace(job.NormalizedText) == "" {
		return nil
	}
	return []string{job.NormalizedText}
}

func ttsTimingLogFields(job *ttsIngressJob) map[string]string {
	fields := map[string]string{
		"encode_ms":                                 "0",
		"ingress_ms":                                "0",
		"inter_job_gap_ms":                          "0",
		"join_ms":                                   "0",
		"packet_parse_ms":                           "0",
		"queue_wait_ms":                             "0",
		"ready_ms":                                  "0",
		"sidecar_first_audible_ms":                  "0",
		"sidecar_initial_low_energy_frames":         "0",
		"sidecar_transcode_ms":                      "0",
		"stream_open_to_first_body_byte_ms":         "0",
		"speaking_to_first_non_dtx_opus_packet_ms":  "0",
		"speaking_to_first_transport_egress_ms":     "0",
		"synth_ms":                                  "0",
		"time_to_stream_open_ms":                    "0",
		"first_body_byte_to_first_opus_packet_ms":   "0",
		"first_packet_was_dtx":                      "false",
		"first_send_opus_frame_ms":                  "0",
		"initial_dtx_packet_count":                  "0",
		"time_to_first_transport_egress_ms":         "0",
		"time_to_first_non_dtx_opus_packet_ms":      "0",
		"time_to_last_transport_egress_ms":          "0",
		"time_to_speaking_signal_ms":                "0",
		"time_to_first_send_ms":                     "0",
		"transport_drain_ms":                        "0",
		"transport_initial_pending_frames":          "0",
		"voice_connection_generation":               "0",
		"warm_voice_connection_reused":              "false",
		"diagnostic_voice_reconnect_before_attempt": "false",
	}
	if job == nil {
		return fields
	}
	fields["ingress_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.IngressMS))
	fields["queue_wait_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.QueueWaitMS))
	fields["ready_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.ReadyMS))
	fields["join_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.JoinMS))
	fields["synth_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.SynthMS))
	fields["sidecar_first_audible_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.SidecarFirstAudibleMS))
	fields["sidecar_initial_low_energy_frames"] = fmt.Sprintf("%d", nonNegativeMillis(job.SidecarInitialLowEnergyFrames))
	fields["sidecar_transcode_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.SidecarTranscodeMS))
	fields["encode_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.EncodeMS))
	fields["packet_parse_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.PacketParseMS))
	fields["time_to_stream_open_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TimeToStreamOpenMS))
	fields["stream_open_to_first_body_byte_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.StreamOpenToFirstBodyByteMS))
	fields["first_body_byte_to_first_opus_packet_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.FirstBodyByteToFirstOpusPacketMS))
	fields["first_packet_was_dtx"] = fmt.Sprintf("%t", job.FirstPacketWasDTX)
	fields["first_send_opus_frame_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.FirstSendOpusFrameMS))
	fields["initial_dtx_packet_count"] = fmt.Sprintf("%d", nonNegativeMillis(job.InitialDTXPacketCount))
	fields["time_to_first_non_dtx_opus_packet_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TimeToFirstNonDTXOpusPacketMS))
	fields["speaking_to_first_non_dtx_opus_packet_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.SpeakingToFirstNonDTXOpusPacketMS))
	fields["time_to_speaking_signal_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TimeToSpeakingSignalMS))
	fields["time_to_first_send_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TimeToFirstSendMS))
	fields["time_to_first_transport_egress_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TimeToFirstTransportEgressMS))
	fields["time_to_last_transport_egress_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TimeToLastTransportEgressMS))
	fields["speaking_to_first_transport_egress_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.SpeakingToFirstTransportEgressMS))
	fields["transport_drain_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TransportDrainMS))
	fields["transport_initial_pending_frames"] = fmt.Sprintf("%d", nonNegativeMillis(job.TransportInitialPendingFrames))
	fields["inter_job_gap_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.InterJobGapMS))
	fields["voice_connection_generation"] = fmt.Sprintf("%d", nonNegativeMillis(job.VoiceConnectionGeneration))
	fields["warm_voice_connection_reused"] = fmt.Sprintf("%t", job.WarmVoiceConnectionReused)
	fields["diagnostic_voice_reconnect_before_attempt"] = fmt.Sprintf("%t", job.DiagnosticVoiceReconnectBeforeAttempt)
	if source := strings.TrimSpace(job.ConfigLookupSource); source != "" {
		fields["config_lookup_source"] = source
	}
	return fields
}

func nonNegativeMillis(value int64) int64 {
	if value < 0 {
		return 0
	}
	return value
}

func durationMillis(start time.Time) int64 {
	if start.IsZero() {
		return 0
	}
	return durationMillisBetween(start, time.Now())
}

func durationMillisBetween(start, end time.Time) int64 {
	if start.IsZero() || end.IsZero() || end.Before(start) {
		return 0
	}
	return int64(end.Sub(start) / time.Millisecond)
}

func ttsPlaybackFailureReason(err error) string {
	switch {
	case err == nil:
		return ""
	case stdErrors.Is(err, errTTSPlaybackConfigGeneration):
		return ttsLogReasonConfigGenerationMismatch
	case stdErrors.Is(err, errTTSPlaybackSelectedBotUnavailable):
		return ttsLogReasonSelectedBotNotSelf
	case stdErrors.Is(err, errTTSPlaybackSidecarNotReady):
		return ttsLogReasonSidecarNotReady
	case stdErrors.Is(err, errTTSPlaybackConnectPermission):
		return ttsLogReasonConnectPermissionDenied
	case stdErrors.Is(err, errTTSPlaybackSpeakPermission):
		return ttsLogReasonSpeakPermissionDenied
	case stdErrors.Is(err, errTTSPlaybackConnectFailed):
		return ttsLogReasonConnectFailure
	case stdErrors.Is(err, errTTSPlaybackSynthFailed):
		return ttsLogReasonSynthFailure
	case stdErrors.Is(err, errTTSPlaybackFFmpegFailed):
		return ttsLogReasonFFmpegFailure
	case stdErrors.Is(err, errTTSPlaybackVoiceStateUnavailable):
		return ttsLogReasonVoiceStateUnavailable
	case stdErrors.Is(err, errTTSPlaybackAuthorUnavailable):
		return ttsLogReasonAuthorUnavailable
	case stdErrors.Is(err, errTTSPlaybackPacketReadFailed):
		return ttsLogReasonPacketReadFailed
	case stdErrors.Is(err, errTTSPlaybackNoPackets):
		return ttsLogReasonNoPackets
	case stdErrors.Is(err, errTTSPlaybackSpeakFailed):
		return ttsLogReasonSpeakFailure
	case stdErrors.Is(err, errTTSPlaybackAuthorLeft):
		return ttsLogReasonAuthorLeft
	case stdErrors.Is(err, errTTSPlaybackAuthorMoved):
		return ttsLogReasonAuthorMoved
	case stdErrors.Is(err, errTTSPlaybackVoiceChannelChanged):
		return ttsLogReasonVoiceChannelChanged
	case stdErrors.Is(err, context.Canceled):
		return ttsLogReasonPlaybackCanceled
	default:
		return ttsLogReasonUnknown
	}
}
