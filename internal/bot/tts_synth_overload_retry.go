package bot

import (
	"context"
	stdErrors "errors"
	"strconv"
	"sync"
	"time"

	"poolbot/internal/tts"
)

const (
	ttsSynthOverloadMaxRetries     = 1
	ttsLogReasonSynthCapacityRetry = "synth_capacity_retry"
)

var ttsSynthOverloadRetryWait = waitForTTSPlaybackFrame
var ttsSynthOverloadRetryWaitMu sync.RWMutex

func currentTTSSynthOverloadRetryWait() func(context.Context, time.Duration) error {
	ttsSynthOverloadRetryWaitMu.RLock()
	defer ttsSynthOverloadRetryWaitMu.RUnlock()
	return ttsSynthOverloadRetryWait
}

func (b *Bot) waitToRetryTTSSynthAfterOverload(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob, synthErr error) (retry bool, stopErr error) {
	var statusErr *tts.HTTPStatusError
	if control == nil || control.synthOverloadRetriesUsed >= ttsSynthOverloadMaxRetries ||
		!stdErrors.Is(synthErr, tts.ErrSynthCapacityExhausted) || !stdErrors.As(synthErr, &statusErr) {
		return false, nil
	}
	control.synthOverloadRetriesUsed++
	delay := min(max(statusErr.RetryAfter, 0), tts.SynthCapacityRetryAfterMax)
	logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeScheduled, ttsLogReasonSynthCapacityRetry, ttsPlaybackErrorLogFields(job, synthErr, map[string]string{
		"retry_after_ms": strconv.FormatInt(delay.Milliseconds(), 10),
		"retry_attempt":  strconv.Itoa(control.synthOverloadRetriesUsed),
	}))
	if err := currentTTSSynthOverloadRetryWait()(ctx, delay); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := b.revalidateTTSPlaybackJob(job); err != nil {
		return false, err
	}
	return true, nil
}
