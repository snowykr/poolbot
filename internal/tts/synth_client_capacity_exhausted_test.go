package tts

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

const synthCapacityExhaustedBodyForTest = `{"code": "synth_capacity_exhausted", "error": "synthesis capacity exhausted"}`

type synthRequestPathForTest struct {
	name      string
	operation string
	send      func(client *SynthClient, voiceKey string) error
}

var synthRequestPathsForTest = []synthRequestPathForTest{
	{
		name:      "buffered",
		operation: "synthesize",
		send: func(client *SynthClient, voiceKey string) error {
			_, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: voiceKey, Speed: 1.0})
			return err
		},
	},
	{
		name:      "stream",
		operation: "synthesize-stream",
		send: func(client *SynthClient, voiceKey string) error {
			_, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: voiceKey, Speed: 1.0})
			return err
		},
	},
}

func newSynthClientAnsweringForTest(status int, body string, headers map[string]string) *SynthClient {
	return NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(*http.Request) (*http.Response, error) {
		resp := newHTTPResponse(status, body)
		for name, value := range headers {
			resp.Header.Set(name, value)
		}
		return resp, nil
	}))
}

func TestSynthClientReportsCapacityExhaustionWithBoundedRetryAfter(t *testing.T) {
	tests := []struct {
		name           string
		retryAfter     string
		wantRetryAfter time.Duration
	}{
		{name: "sidecar contract value", retryAfter: "1", wantRetryAfter: time.Second},
		{name: "largest accepted value", retryAfter: "2", wantRetryAfter: 2 * time.Second},
		{name: "surrounding whitespace", retryAfter: " 2 ", wantRetryAfter: 2 * time.Second},
		{name: "missing header falls back to the default", retryAfter: "", wantRetryAfter: time.Second},
		{name: "zero is raised to the default", retryAfter: "0", wantRetryAfter: time.Second},
		{name: "long delay is clamped", retryAfter: "3600", wantRetryAfter: SynthCapacityRetryAfterMax},
		{name: "digits beyond int64 are clamped", retryAfter: "99999999999999999999999999", wantRetryAfter: SynthCapacityRetryAfterMax},
		{name: "seconds that overflow a duration are clamped", retryAfter: "9223372036854775807", wantRetryAfter: SynthCapacityRetryAfterMax},
		{name: "negative value is ignored", retryAfter: "-5", wantRetryAfter: time.Second},
		{name: "signed value is ignored", retryAfter: "+2", wantRetryAfter: time.Second},
		{name: "fractional value is ignored", retryAfter: "1.5", wantRetryAfter: time.Second},
		{name: "http date is ignored", retryAfter: "Wed, 21 Oct 2026 07:28:00 GMT", wantRetryAfter: time.Second},
		{name: "text is ignored", retryAfter: "soon", wantRetryAfter: time.Second},
	}

	for _, path := range synthRequestPathsForTest {
		for _, tt := range tests {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				headers := map[string]string{}
				if tt.retryAfter != "" {
					headers["Retry-After"] = tt.retryAfter
				}
				client := newSynthClientAnsweringForTest(http.StatusServiceUnavailable, synthCapacityExhaustedBodyForTest, headers)

				err := path.send(client, VoiceKeyGTTSKo)

				if !errors.Is(err, ErrSynthCapacityExhausted) {
					t.Fatalf("expected the capacity-exhausted sentinel, got %v", err)
				}
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) {
					t.Fatalf("expected an HTTP status error, got %T", err)
				}
				if statusErr.Operation != path.operation || statusErr.StatusCode != http.StatusServiceUnavailable || statusErr.Code != "synth_capacity_exhausted" || !statusErr.Retryable {
					t.Fatalf("unexpected capacity-exhausted error fields: %+v", statusErr)
				}
				if statusErr.RetryAfter != tt.wantRetryAfter {
					t.Fatalf("expected retry-after %s for header %q, got %s", tt.wantRetryAfter, tt.retryAfter, statusErr.RetryAfter)
				}
			})
		}
	}
}

func TestSynthClientLeavesOtherUnavailableResponsesUnchanged(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
	}{
		{name: "503 without a code", status: http.StatusServiceUnavailable, body: `{"error": "ffmpeg is required for audio transcoding"}`},
		{name: "503 with another known code", status: http.StatusServiceUnavailable, body: `{"code": "warming", "error": "warming"}`},
		{name: "503 with an unknown code", status: http.StatusServiceUnavailable, body: `{"code": "synth_capacity_exhausted_v2", "error": "nope"}`},
		{name: "503 with a non-JSON body", status: http.StatusServiceUnavailable, body: `synth_capacity_exhausted`},
		{name: "capacity code on another status", status: http.StatusInternalServerError, body: synthCapacityExhaustedBodyForTest},
	}

	for _, path := range synthRequestPathsForTest {
		for _, tt := range tests {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				client := newSynthClientAnsweringForTest(tt.status, tt.body, map[string]string{"Retry-After": "1"})

				err := path.send(client, VoiceKeyGTTSKo)

				if errors.Is(err, ErrSynthCapacityExhausted) {
					t.Fatalf("expected %s to stay a plain status error, got %v", tt.name, err)
				}
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) {
					t.Fatalf("expected an HTTP status error, got %T: %v", err, err)
				}
				if statusErr.StatusCode != tt.status || statusErr.Body != tt.body || statusErr.Code != "" || statusErr.Retryable || statusErr.RetryAfter != 0 {
					t.Fatalf("expected an unchanged status error, got %+v", statusErr)
				}
			})
		}
	}
}

func TestSynthClientReadinessDoesNotReportCapacityExhaustion(t *testing.T) {
	client := newSynthClientAnsweringForTest(http.StatusServiceUnavailable, synthCapacityExhaustedBodyForTest, map[string]string{"Retry-After": "1"})

	ready, err := client.checkReadyOnce(context.Background(), VoiceKeyGTTSKo)

	if ready || errors.Is(err, ErrSynthCapacityExhausted) {
		t.Fatalf("expected readiness to stay a plain not-ready status, got ready=%t err=%v", ready, err)
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.Operation != "readyz" || statusErr.Retryable || statusErr.RetryAfter != 0 || isTerminalReadyError(err) {
		t.Fatalf("expected a retryable-by-polling readyz status error, got %+v (%v)", statusErr, err)
	}
}

func TestSynthClientKeepsCartesiaProviderUnavailableOutOfTheCapacityPath(t *testing.T) {
	const cartesiaUnavailableBody = `{"code": "provider_unavailable", "error": "cartesia provider is unavailable", "provider": "cartesia", "retryable": true, "upstream_status_class": "transport", "error_class": "provider_unavailable", "error_detail": "cartesia provider is unavailable"}`
	client := newSynthClientAnsweringForTest(http.StatusServiceUnavailable, cartesiaUnavailableBody, nil)

	_, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyCartesiaHaeun, Speed: 1.0})

	if errors.Is(err, ErrSynthCapacityExhausted) {
		t.Fatalf("expected the Cartesia envelope instead of the capacity sentinel, got %v", err)
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("expected an HTTP status error, got %T: %v", err, err)
	}
	if statusErr.Code != "provider_unavailable" || statusErr.Provider != "cartesia" || !statusErr.Retryable || statusErr.UpstreamStatusClass != "transport" {
		t.Fatalf("expected the retryable provider_unavailable envelope, got %+v", statusErr)
	}
}
