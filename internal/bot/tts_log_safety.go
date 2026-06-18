package bot

import (
	stdErrors "errors"
	"strconv"
	"strings"

	"poolbot/internal/tts"
)

func sanitizeTTSLogFieldValue(key, value string) string {
	if strings.TrimSpace(key) == "error_class" {
		return classifyTTSLogErrorString(value)
	}
	return sanitizeMusicLogString(value)
}

func classifyTTSLogErrorString(message string) string {
	normalized := strings.ToLower(strings.TrimSpace(message))
	if normalized == "" {
		return ""
	}
	switch {
	case strings.Contains(normalized, "context canceled"):
		return "context_canceled"
	case strings.Contains(normalized, "deadline exceeded") || strings.Contains(normalized, "timeout"):
		return "context_deadline_exceeded"
	case strings.Contains(normalized, "disconnect"):
		return "tts_disconnect_failure"
	case strings.Contains(normalized, "sidecar") || strings.Contains(normalized, "ready"):
		return "tts_sidecar_failure"
	case strings.Contains(normalized, "synth"):
		return "tts_synth_failure"
	case strings.Contains(normalized, "connect"):
		return "tts_connect_failure"
	case strings.Contains(normalized, "speak"):
		return "tts_speak_failure"
	case strings.Contains(normalized, "send"):
		return "tts_send_failure"
	case strings.Contains(normalized, "ffmpeg") || strings.Contains(normalized, "opus") || strings.Contains(normalized, "audio"):
		return "tts_audio_failure"
	case strings.Contains(normalized, "panic"):
		return "tts_panic_recovered"
	default:
		return "tts_error"
	}
}

func ttsLogHTTPStatusDiagnosticFields(err error, privateText ...string) map[string]string {
	return ttsLogErrorDiagnosticFields(err, privateText...)
}

func ttsLogErrorDiagnosticFields(err error, privateText ...string) map[string]string {
	if err == nil {
		return nil
	}

	var statusErr *tts.HTTPStatusError
	if !stdErrors.As(err, &statusErr) || statusErr == nil {
		raw := err.Error()
		fields := map[string]string{"error_class": classifyTTSLogErrorString(raw)}
		if detail := sanitizeOperatorErrorDetail(raw, privateText...); detail != "" {
			fields["error_detail"] = detail
		}
		if fingerprint := operatorErrorFingerprint(raw); fingerprint != "" {
			fields["error_fingerprint"] = fingerprint
		}
		return fields
	}

	fields := map[string]string{
		"error_class":  classifyTTSLogErrorString(statusErr.Error()),
		"error_detail": statusErr.ErrorDetail(),
	}
	if statusErr.StatusCode > 0 {
		fields["status_code"] = strconv.Itoa(statusErr.StatusCode)
	}
	if code := statusErr.BodyCode(); code != "" {
		fields["body_code"] = code
	}
	if fingerprint := statusErr.Fingerprint(); fingerprint != "" {
		fields["error_fingerprint"] = fingerprint
	}
	return fields
}
