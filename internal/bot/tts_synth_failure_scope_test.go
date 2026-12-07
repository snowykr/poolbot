package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

const (
	ttsSidecarProviderUnavailableBodyForTest = `{"code":"synth_provider_unavailable","error":"speech provider temporarily unavailable"}`
	ttsSidecarSynthFailedBodyForTest         = `{"code":"synth_failed","error":"failed to synthesize audio"}`
)

func ttsSidecarStatusErrorForTest(t *testing.T, operation string, status int, body string) error {
	t.Helper()
	client := tts.NewSynthClient("http://tts-server.local", time.Second, ttsSidecarAnswerForTest(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	}))
	req := tts.SynthesizeRequest{Text: "안녕하세요", VoiceKey: tts.VoiceKeyGTTSKo, Speed: 1.0}
	var err error
	switch operation {
	case "synthesize":
		_, err = client.Synthesize(context.Background(), req)
	case "synthesize-stream":
		_, err = client.SynthesizeStream(context.Background(), req)
	default:
		t.Fatalf("unknown synth operation %q", operation)
	}
	var statusErr *tts.HTTPStatusError
	if !stdErrors.As(err, &statusErr) || statusErr.Operation != operation || statusErr.StatusCode != status {
		t.Fatalf("expected the synth client to report %s status %d, got %v", operation, status, err)
	}
	return err
}

func TestTTSPlaybackFailureScopeForSidecarPerMessageFailures(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		want   ttsPlaybackFailureAction
	}{
		{name: "provider unavailable", status: http.StatusServiceUnavailable, body: ttsSidecarProviderUnavailableBodyForTest, want: ttsPlaybackFailureActionJobScoped},
		{name: "synthesis failed", status: http.StatusInternalServerError, body: ttsSidecarSynthFailedBodyForTest, want: ttsPlaybackFailureActionJobScoped},
		{name: "code-less 503", status: http.StatusServiceUnavailable, body: `{"error":"speech provider temporarily unavailable"}`, want: ttsPlaybackFailureActionTerminalSession},
		{name: "code-less 500", status: http.StatusInternalServerError, body: `{"error":"failed to synthesize audio"}`, want: ttsPlaybackFailureActionTerminalSession},
		{name: "unknown code", status: http.StatusServiceUnavailable, body: `{"code":"synth_exploded","error":"boom"}`, want: ttsPlaybackFailureActionTerminalSession},
	}

	for _, operation := range []string{"synthesize", "synthesize-stream"} {
		for _, tt := range tests {
			t.Run(operation+"/"+tt.name, func(t *testing.T) {
				err := fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, ttsSidecarStatusErrorForTest(t, operation, tt.status, tt.body))

				if got := classifyTTSPlaybackFailure(err); got != tt.want {
					t.Fatalf("expected %s, got %s", tt.want, got)
				}
			})
		}
	}
}

func TestTTSPlaybackFailureScopeKeepsReadinessFailuresTerminal(t *testing.T) {
	for _, body := range []string{ttsSidecarProviderUnavailableBodyForTest, ttsSidecarSynthFailedBodyForTest} {
		err := &tts.HTTPStatusError{Operation: "readyz", StatusCode: http.StatusServiceUnavailable, Body: body}

		if got := classifyTTSPlaybackFailure(err); got != ttsPlaybackFailureActionTerminalSession {
			t.Fatalf("expected a readyz status with body %s to stay terminal, got %s", body, got)
		}
	}
}

func TestTTSPlaybackDropsOnlyTheJobTheSidecarCouldNotSynthesize(t *testing.T) {
	failures := []struct {
		name   string
		status int
		body   string
	}{
		{name: "provider unavailable", status: http.StatusServiceUnavailable, body: ttsSidecarProviderUnavailableBodyForTest},
		{name: "synthesis failed", status: http.StatusInternalServerError, body: ttsSidecarSynthFailedBodyForTest},
	}

	for _, path := range ttsOverloadTestPaths {
		for _, failure := range failures {
			t.Run(path.name+"/"+failure.name, func(t *testing.T) {
				bufferedErr := ttsSidecarStatusErrorForTest(t, "synthesize", failure.status, failure.body)
				streamErr := ttsSidecarStatusErrorForTest(t, "synthesize-stream", failure.status, failure.body)
				nextJobQueued := make(chan struct{})
				answerWith := func(failed error) func(string, int) error {
					return func(messageID string, _ int) error {
						if messageID != "job-failed" {
							return nil
						}
						<-nextJobQueued
						return failed
					}
				}
				playback := newTTSOverloadTestPlayback(t, path.voiceKey, answerWith(bufferedErr))
				playback.synth.streamAnswer = answerWith(streamErr)

				playback.enqueue(t, "job-failed")
				playback.enqueue(t, "job-queued")
				close(nextJobQueued)

				err := playback.awaitResult(t, "job-failed")
				var statusErr *tts.HTTPStatusError
				if !stdErrors.Is(err, errTTSPlaybackSynthFailed) || !stdErrors.As(err, &statusErr) || statusErr.Operation != path.operation {
					t.Fatalf("expected the %s failure to end the job, got %v", path.operation, err)
				}
				if got := classifyTTSPlaybackFailure(err); got != ttsPlaybackFailureActionJobScoped {
					t.Fatalf("expected the sidecar failure to be job-scoped, got %s", got)
				}
				if err := playback.awaitResult(t, "job-queued"); err != nil {
					t.Fatalf("expected the queued job to survive the dropped job, got %v", err)
				}
				playback.assertPlayed(t, "job-queued")
				playback.assertVoiceConnectionKept(t)
				synthCalls, streamCalls := playback.synth.calls("job-failed")
				if synthCalls+streamCalls != 1 || path.requests(synthCalls, streamCalls) != 1 {
					t.Fatalf("expected a single %s request for the dropped job, got synth=%d stream=%d", path.operation, synthCalls, streamCalls)
				}
				if waits := len(playback.retryWaits); waits != 0 {
					t.Fatalf("expected no retry wait for a failure that is not capacity exhaustion, got %d", waits)
				}
			})
		}
	}
}
