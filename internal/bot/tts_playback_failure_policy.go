package bot

import (
	stdErrors "errors"

	"poolbot/internal/tts"
	"strings"
)

type ttsPlaybackFailureAction string

const (
	ttsPlaybackFailureActionTerminalSession ttsPlaybackFailureAction = "terminal_session"
	ttsPlaybackFailureActionJobScoped       ttsPlaybackFailureAction = "job_scoped"
)

func classifyTTSPlaybackFailure(err error) ttsPlaybackFailureAction {
	if isTTSJobScopedTextModelRejection(err) {
		return ttsPlaybackFailureActionJobScoped
	}
	if isTTSJobScopedCartesiaFailure(err) {
		return ttsPlaybackFailureActionJobScoped
	}
	if stdErrors.Is(err, tts.ErrSynthTransport) {
		return ttsPlaybackFailureActionJobScoped
	}
	return ttsPlaybackFailureActionTerminalSession
}
func isTTSJobScopedCartesiaFailure(err error) bool {
	var statusErr *tts.HTTPStatusError
	if !stdErrors.As(err, &statusErr) || statusErr == nil || !strings.EqualFold(strings.TrimSpace(statusErr.Provider), "cartesia") {
		return false
	}

	switch strings.TrimSpace(statusErr.Code) {
	case "not_configured", "provider_auth_failed", "voice_access_failed", "provider_request_rejected", "rate_limited", "provider_unavailable", "provider_invalid_response":
		return true
	default:
		return false
	}
}
