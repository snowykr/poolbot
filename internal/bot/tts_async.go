package bot

import (
	"errors"
	"fmt"
)

var errTTSPanicRecovered = errors.New("tts async worker panicked")

func ttsRecoveredPanicError(prefix string, _ any) error {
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
