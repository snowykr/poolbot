package tts

import (
	"errors"
	"net/http"
	"testing"
)

func TestSynthClientExposesSidecarPerMessageFailureCodes(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		body     string
		wantCode string
	}{
		{name: "provider unavailable", status: http.StatusServiceUnavailable, body: `{"code":"synth_provider_unavailable","error":"speech provider temporarily unavailable"}`, wantCode: SynthCodeProviderUnavailable},
		{name: "synthesis failed", status: http.StatusInternalServerError, body: `{"code":"synth_failed","error":"failed to synthesize audio"}`, wantCode: SynthCodeFailed},
		{name: "code-less provider failure", status: http.StatusServiceUnavailable, body: `{"error":"speech provider temporarily unavailable"}`, wantCode: ""},
		{name: "unknown code", status: http.StatusServiceUnavailable, body: `{"code":"synth_exploded","error":"boom"}`, wantCode: ""},
	}

	for _, path := range synthRequestPathsForTest {
		for _, tt := range tests {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				client := newSynthClientAnsweringForTest(tt.status, tt.body, map[string]string{"Retry-After": "1"})

				err := path.send(client, VoiceKeyGTTSKo)

				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) {
					t.Fatalf("expected an HTTP status error, got %T: %v", err, err)
				}
				if statusErr.Operation != path.operation || statusErr.StatusCode != tt.status || statusErr.BodyCode() != tt.wantCode {
					t.Fatalf("expected %s status %d with code %q, got %+v (code %q)", path.operation, tt.status, tt.wantCode, statusErr, statusErr.BodyCode())
				}
				if errors.Is(err, ErrSynthCapacityExhausted) || statusErr.Retryable || statusErr.RetryAfter != 0 {
					t.Fatalf("expected a failure that is never retried, got %+v", statusErr)
				}
			})
		}
	}
}
