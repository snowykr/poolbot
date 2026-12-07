package tts

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"
)

const cartesiaCapacityExhaustedBodyForTest = `{"code":"synth_capacity_exhausted","error":"synthesis capacity exhausted","provider":"cartesia","retryable":true,"upstream_status_class":"none","error_class":"capacity_exhausted","error_detail":"synthesis capacity exhausted"}`

func TestSynthClientReportsCartesiaCapacityExhaustionWithBoundedRetryAfter(t *testing.T) {
	tests := []struct {
		name           string
		retryAfter     string
		wantRetryAfter time.Duration
	}{
		{name: "sidecar contract value", retryAfter: "1", wantRetryAfter: time.Second},
		{name: "missing header falls back to the default", retryAfter: "", wantRetryAfter: time.Second},
		{name: "long delay is clamped", retryAfter: "3600", wantRetryAfter: SynthCapacityRetryAfterMax},
		{name: "text is ignored", retryAfter: "soon", wantRetryAfter: time.Second},
	}

	for _, path := range synthRequestPathsForTest {
		for _, tt := range tests {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				headers := map[string]string{}
				if tt.retryAfter != "" {
					headers["Retry-After"] = tt.retryAfter
				}
				client := newSynthClientAnsweringForTest(http.StatusServiceUnavailable, cartesiaCapacityExhaustedBodyForTest, headers)

				err := path.send(client, VoiceKeyCartesiaHaeun)

				if !errors.Is(err, ErrSynthCapacityExhausted) {
					t.Fatalf("expected the capacity sentinel for the Cartesia capacity envelope, got %v", err)
				}
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) {
					t.Fatalf("expected an HTTP status error, got %T: %v", err, err)
				}
				if statusErr.Operation != path.operation || statusErr.Code != "synth_capacity_exhausted" || statusErr.Provider != "cartesia" ||
					!statusErr.Retryable || statusErr.UpstreamStatusClass != "none" || statusErr.ErrorClass != "capacity_exhausted" {
					t.Fatalf("expected the parsed Cartesia capacity envelope, got %+v", statusErr)
				}
				if statusErr.RetryAfter != tt.wantRetryAfter {
					t.Fatalf("expected retry-after %s for header %q, got %s", tt.wantRetryAfter, tt.retryAfter, statusErr.RetryAfter)
				}
			})
		}
	}
}

func TestSynthClientRejectsContradictoryCartesiaCapacityEnvelopes(t *testing.T) {
	tests := []struct {
		name   string
		status int
		mutate func(map[string]any)
	}{
		{name: "not retryable", status: http.StatusServiceUnavailable, mutate: func(fields map[string]any) { fields["retryable"] = false }},
		{name: "another provider", status: http.StatusServiceUnavailable, mutate: func(fields map[string]any) { fields["provider"] = "sidecar" }},
		{name: "another error text", status: http.StatusServiceUnavailable, mutate: func(fields map[string]any) {
			fields["error"] = "cartesia provider is unavailable"
			fields["error_detail"] = "cartesia provider is unavailable"
		}},
		{name: "another upstream status class", status: http.StatusServiceUnavailable, mutate: func(fields map[string]any) { fields["upstream_status_class"] = "transport" }},
		{name: "another error class", status: http.StatusServiceUnavailable, mutate: func(fields map[string]any) { fields["error_class"] = "provider_unavailable" }},
		{name: "missing field", status: http.StatusServiceUnavailable, mutate: func(fields map[string]any) { delete(fields, "error_detail") }},
		{name: "another status", status: http.StatusInternalServerError, mutate: func(map[string]any) {}},
	}

	for _, path := range synthRequestPathsForTest {
		for _, tt := range tests {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				var fields map[string]any
				if err := json.Unmarshal([]byte(cartesiaCapacityExhaustedBodyForTest), &fields); err != nil {
					t.Fatalf("unmarshal envelope: %v", err)
				}
				tt.mutate(fields)
				body, err := json.Marshal(fields)
				if err != nil {
					t.Fatalf("marshal envelope: %v", err)
				}
				client := newSynthClientAnsweringForTest(tt.status, string(body), map[string]string{"Retry-After": "1"})

				err = path.send(client, VoiceKeyCartesiaHaeun)

				if errors.Is(err, ErrSynthCapacityExhausted) {
					t.Fatalf("expected %s to fail the contract, got %v", tt.name, err)
				}
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) || statusErr.Code != "sidecar_contract_invalid" || statusErr.Retryable || statusErr.RetryAfter != 0 {
					t.Fatalf("expected a contract error without a retry delay, got %+v (%v)", statusErr, err)
				}
			})
		}
	}
}

func TestSynthClientReadinessDoesNotAcceptTheCartesiaCapacityEnvelope(t *testing.T) {
	client := newSynthClientAnsweringForTest(http.StatusServiceUnavailable, cartesiaCapacityExhaustedBodyForTest, map[string]string{"Retry-After": "1"})

	ready, err := client.checkReadyOnce(context.Background(), VoiceKeyCartesiaHaeun)

	if ready || errors.Is(err, ErrSynthCapacityExhausted) {
		t.Fatalf("expected readiness to reject the capacity envelope, got ready=%t err=%v", ready, err)
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.Operation != "readyz" || statusErr.Code != "sidecar_contract_invalid" || statusErr.RetryAfter != 0 {
		t.Fatalf("expected a readyz contract error, got %+v (%v)", statusErr, err)
	}
}
