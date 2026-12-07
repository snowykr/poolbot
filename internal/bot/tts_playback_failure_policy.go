package bot

import (
	"context"
	stdErrors "errors"

	"poolbot/internal/tts"
	"strings"
)

type ttsPlaybackFailureAction string

const (
	ttsPlaybackFailureActionTerminalSession ttsPlaybackFailureAction = "terminal_session"
	ttsPlaybackFailureActionJobScoped       ttsPlaybackFailureAction = "job_scoped"
)

var ttsSessionScopedPlaybackFailures = []error{
	context.Canceled,
	errTTSPanicRecovered,
	errTTSPlaybackConnectFailed,
	errTTSPlaybackConnectPermission,
	errTTSPlaybackSpeakPermission,
	errTTSPlaybackSpeakFailed,
	errTTSPlaybackSpeakStopFailed,
	errTTSPlaybackSpeakingBridgeStop,
	errTTSPlaybackVoiceChannelChanged,
	errTTSPlaybackVoiceStateUnavailable,
}

var ttsJobScopedPlaybackFailures = []error{
	errTTSPlaybackAuthorLeft,
	errTTSPlaybackAuthorMoved,
	errTTSPlaybackAuthorUnavailable,
	errTTSPlaybackConfigGeneration,
	errTTSPlaybackSelectedBotUnavailable,
	errTTSPlaybackFFmpegFailed,
	errTTSPlaybackPacketReadFailed,
	errTTSPlaybackNoPackets,
	errTTSPlaybackStreamNeedsFallback,
	tts.ErrSynthTransport,
	tts.ErrSynthResponseTooLarge,
	tts.ErrSynthCapacityExhausted,
}

func classifyTTSPlaybackFailure(err error) ttsPlaybackFailureAction {
	if matchesAnyTTSPlaybackFailure(err, ttsSessionScopedPlaybackFailures) {
		return ttsPlaybackFailureActionTerminalSession
	}
	if isTTSJobScopedTextModelRejection(err) || isTTSJobScopedCartesiaFailure(err) || isTTSJobScopedSidecarSynthFailure(err) {
		return ttsPlaybackFailureActionJobScoped
	}
	if matchesAnyTTSPlaybackFailure(err, ttsJobScopedPlaybackFailures) {
		return ttsPlaybackFailureActionJobScoped
	}
	return ttsPlaybackFailureActionTerminalSession
}

func matchesAnyTTSPlaybackFailure(err error, failures []error) bool {
	for _, failure := range failures {
		if stdErrors.Is(err, failure) {
			return true
		}
	}
	return false
}

func isTTSJobScopedSidecarSynthFailure(err error) bool {
	var statusErr *tts.HTTPStatusError
	if !stdErrors.As(err, &statusErr) || statusErr == nil {
		return false
	}
	switch statusErr.Operation {
	case "synthesize", "synthesize-stream":
	default:
		return false
	}
	switch statusErr.BodyCode() {
	case tts.SynthCodeProviderUnavailable, tts.SynthCodeFailed:
		return true
	default:
		return false
	}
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
