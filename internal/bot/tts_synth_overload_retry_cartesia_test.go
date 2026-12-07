package bot

import (
	"context"
	stdErrors "errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

const ttsCartesiaCapacityExhaustedBodyForTest = `{"code":"synth_capacity_exhausted","error":"synthesis capacity exhausted","provider":"cartesia","retryable":true,"upstream_status_class":"none","error_class":"capacity_exhausted","error_detail":"synthesis capacity exhausted"}`

type ttsSidecarAnswerForTest func(*http.Request) (*http.Response, error)

func (answer ttsSidecarAnswerForTest) Do(req *http.Request) (*http.Response, error) {
	return answer(req)
}

func ttsCartesiaCapacityExhaustedErrorForTest(t *testing.T) error {
	t.Helper()
	client := tts.NewSynthClient("http://tts-server.local", time.Second, ttsSidecarAnswerForTest(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{"Content-Type": []string{"application/json"}, "Retry-After": []string{"1"}},
			Body:       io.NopCloser(strings.NewReader(ttsCartesiaCapacityExhaustedBodyForTest)),
		}, nil
	}))
	_, err := client.Synthesize(context.Background(), tts.SynthesizeRequest{Text: "안녕하세요", VoiceKey: tts.VoiceKeyCartesiaHaeun, Speed: 1.0})
	if !stdErrors.Is(err, tts.ErrSynthCapacityExhausted) {
		t.Fatalf("expected the synth client to report the Cartesia capacity envelope as capacity exhaustion, got %v", err)
	}
	return err
}

func TestTTSPlaybackRetriesACartesiaJobAfterSynthOverload(t *testing.T) {
	overloaded := ttsCartesiaCapacityExhaustedErrorForTest(t)
	playback := newTTSOverloadTestPlayback(t, tts.VoiceKeyCartesiaHaeun, func(messageID string, call int) error {
		if messageID == "job-overloaded" && call == 1 {
			return overloaded
		}
		return nil
	})

	playback.enqueue(t, "job-overloaded")
	if delay := playback.awaitRetryWait(t); delay != time.Second {
		t.Fatalf("expected the retry to wait the reported retry-after, got %s", delay)
	}
	close(playback.endWait)

	if err := playback.awaitResult(t, "job-overloaded"); err != nil {
		t.Fatalf("expected the overloaded Cartesia job to play after one retry, got %v", err)
	}
	playback.assertPlayed(t, "job-overloaded")
	playback.assertVoiceConnectionKept(t)
	if synthCalls, streamCalls := playback.synth.calls("job-overloaded"); synthCalls != 2 || streamCalls != 0 {
		t.Fatalf("expected exactly two buffered requests for the retried job, got synth=%d stream=%d", synthCalls, streamCalls)
	}
}

func TestTTSPlaybackDropsOnlyTheCartesiaJobWhenSynthOverloadOutlastsItsRetries(t *testing.T) {
	overloaded := ttsCartesiaCapacityExhaustedErrorForTest(t)
	playback := newTTSOverloadTestPlayback(t, tts.VoiceKeyCartesiaHaeun, func(messageID string, _ int) error {
		if messageID == "job-overloaded" {
			return overloaded
		}
		return nil
	})

	playback.enqueue(t, "job-overloaded")
	playback.awaitRetryWait(t)
	playback.enqueue(t, "job-queued")
	close(playback.endWait)

	err := playback.awaitResult(t, "job-overloaded")
	if !stdErrors.Is(err, tts.ErrSynthCapacityExhausted) || !stdErrors.Is(err, errTTSPlaybackSynthFailed) {
		t.Fatalf("expected the exhausted retries to surface the synth overload, got %v", err)
	}
	if got := classifyTTSPlaybackFailure(err); got != ttsPlaybackFailureActionJobScoped {
		t.Fatalf("expected the exhausted overload to be job-scoped, got %s", got)
	}
	if err := playback.awaitResult(t, "job-queued"); err != nil {
		t.Fatalf("expected the queued job to survive the dropped job, got %v", err)
	}
	playback.assertPlayed(t, "job-queued")
	playback.assertVoiceConnectionKept(t)
	wantRequests := 1 + ttsSynthOverloadMaxRetries
	if synthCalls, streamCalls := playback.synth.calls("job-overloaded"); synthCalls != wantRequests || streamCalls != 0 {
		t.Fatalf("expected %d buffered requests for the dropped job, got synth=%d stream=%d", wantRequests, synthCalls, streamCalls)
	}
}
