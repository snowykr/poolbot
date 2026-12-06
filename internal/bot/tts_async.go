package bot

import (
	"errors"
	"fmt"
	"runtime/debug"

	"poolbot/internal/logger"
)

const ttsLogReasonPanicRecovered = "panic_recovered"

var errTTSPanicRecovered = errors.New("tts async worker panicked")

func ttsRecoveredPanicError(prefix string, recovered any) error {
	logger.Error("%s stack=%q", formatTTSEvent(ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonPanicRecovered, map[string]string{
		"operation": prefix,
		"panic":     fmt.Sprint(recovered),
	}), debug.Stack())
	return fmt.Errorf("%s: %w", prefix, errTTSPanicRecovered)
}

func runTTSAsyncWithPanicRecovery(prefix string, fn func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = ttsRecoveredPanicError(prefix, recovered)
		}
	}()
	if fn == nil {
		return nil
	}
	return fn()
}
