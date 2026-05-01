package bot

import (
	"encoding/json"
	stdErrors "errors"

	"poolbot/internal/tts"
)

const (
	ttsRejectionCodeTextRejected  = "text_rejected"
	ttsRejectionCodeModelRejected = "model_rejected"
)

func isTTSJobScopedTextModelRejection(err error) bool {
	var statusErr *tts.HTTPStatusError
	if !stdErrors.As(err, &statusErr) || statusErr == nil {
		return false
	}
	if statusErr.StatusCode != 400 {
		return false
	}
	switch statusErr.Operation {
	case "synthesize", "synthesize-stream":
	default:
		return false
	}

	var payload map[string]any
	if parseErr := json.Unmarshal([]byte(statusErr.Body), &payload); parseErr != nil {
		return false
	}
	code, ok := payload["code"].(string)
	if !ok {
		return false
	}
	switch code {
	case ttsRejectionCodeTextRejected, ttsRejectionCodeModelRejected:
		return true
	default:
		return false
	}
}
