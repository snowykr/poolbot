package bot

import (
	"fmt"
	"strings"
	"time"
)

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
		"time_to_speaking_stop_ms":                  "0",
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
	fields["time_to_speaking_stop_ms"] = fmt.Sprintf("%d", nonNegativeMillis(job.TimeToSpeakingStopMS))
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
