package bot

import (
	stdErrors "errors"

	"poolbot/internal/tts"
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
	if stdErrors.Is(err, tts.ErrSynthTransport) {
		return ttsPlaybackFailureActionJobScoped
	}
	return ttsPlaybackFailureActionTerminalSession
}
