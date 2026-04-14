// Package tts provides the HTTP client seam for the synth service.
package tts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultReadyPollInterval = 250 * time.Millisecond
	defaultSynthesisSpeed    = 1.0
)

// ErrSynthServiceNotReady reports that the synth service failed to become ready before the caller's deadline.
var ErrSynthServiceNotReady = errors.New("tts synth service not ready")

// HTTPClient is the minimal HTTP transport interface used by the synth client.
type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// SynthesizeRequest is the fixed request payload for the `/synthesize` endpoint.
type SynthesizeRequest struct {
	Text     string
	VoiceKey string
	Speed    float64
}

// HTTPStatusError captures non-200 responses returned by the synth HTTP API.
type HTTPStatusError struct {
	Operation  string
	StatusCode int
	Body       string
}

func (e *HTTPStatusError) Error() string {
	if e == nil {
		return "tts synth http status error"
	}
	body := strings.TrimSpace(e.Body)
	if body == "" {
		return fmt.Sprintf("tts synth %s returned status %d", e.Operation, e.StatusCode)
	}
	return fmt.Sprintf("tts synth %s returned status %d: %s", e.Operation, e.StatusCode, body)
}

// SynthClient is the bounded HTTP client used by the playback runtime.
type SynthClient struct {
	baseURL      string
	synthTimeout time.Duration
	httpClient   HTTPClient
	pollInterval time.Duration
}

// NewSynthClient constructs a SynthClient for the configured synth-service base URL.
func NewSynthClient(baseURL string, synthTimeout time.Duration, httpClient HTTPClient) *SynthClient {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	return &SynthClient{
		baseURL:      baseURL,
		synthTimeout: synthTimeout,
		httpClient:   httpClient,
		pollInterval: defaultReadyPollInterval,
	}
}

// WaitReady polls `/readyz` until the synth service reports readiness for the requested voice or the context expires.
func (c *SynthClient) WaitReady(ctx context.Context, voiceKey string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validate(); err != nil {
		return err
	}
	voiceKey = strings.TrimSpace(voiceKey)
	if voiceKey == "" {
		return fmt.Errorf("tts synth ready voice key is required")
	}

	ticker := time.NewTicker(c.effectivePollInterval())
	defer ticker.Stop()

	var lastErr error
	for {
		ready, err := c.checkReadyOnce(ctx, voiceKey)
		if ready {
			return nil
		}
		if err != nil {
			if isTerminalReadyError(err) {
				return err
			}
			lastErr = err
		}

		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("%w: %v", ErrSynthServiceNotReady, lastErr)
			}
			return fmt.Errorf("%w: %v", ErrSynthServiceNotReady, ctx.Err())
		case <-ticker.C:
		}
	}
}

// Synthesize sends a bounded `/synthesize` request and returns the raw WAV payload.
func (c *SynthClient) Synthesize(ctx context.Context, req SynthesizeRequest) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	req.Text = strings.TrimSpace(req.Text)
	req.VoiceKey = strings.TrimSpace(req.VoiceKey)
	if req.Text == "" {
		return nil, fmt.Errorf("tts synth synthesis text is required")
	}
	if req.VoiceKey == "" {
		return nil, fmt.Errorf("tts synth synthesis voice key is required")
	}
	if req.Speed == 0 {
		req.Speed = defaultSynthesisSpeed
	}

	if c.synthTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.synthTimeout)
		defer cancel()
	}

	payload, err := json.Marshal(map[string]any{
		"text":      req.Text,
		"voice_key": req.VoiceKey,
		"speed":     req.Speed,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal tts synth synthesis request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/synthesize", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("build tts synth synthesis request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("send tts synth synthesis request: %w", err)
	}
	defer closeResponseBody(resp.Body)

	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, fmt.Errorf("read tts synth synthesis response: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &HTTPStatusError{Operation: "synthesize", StatusCode: resp.StatusCode, Body: string(body)}
	}

	return body, nil
}

func (c *SynthClient) checkReadyOnce(ctx context.Context, voiceKey string) (bool, error) {
	readyURL := c.baseURL + "/readyz?voice_key=" + url.QueryEscape(voiceKey)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, readyURL, nil)
	if err != nil {
		return false, fmt.Errorf("build tts synth ready request: %w", err)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return false, err
	}
	defer closeResponseBody(resp.Body)

	if resp.StatusCode == http.StatusOK {
		return true, nil
	}

	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return false, fmt.Errorf("read tts synth ready response: %w", readErr)
	}

	return false, &HTTPStatusError{Operation: "readyz", StatusCode: resp.StatusCode, Body: string(body)}
}

func isTerminalReadyError(err error) bool {
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		return false
	}
	return statusErr.Operation == "readyz" && statusErr.StatusCode >= http.StatusBadRequest && statusErr.StatusCode < http.StatusInternalServerError
}

func (c *SynthClient) effectivePollInterval() time.Duration {
	if c != nil && c.pollInterval > 0 {
		return c.pollInterval
	}
	return defaultReadyPollInterval
}

func (c *SynthClient) validate() error {
	if c == nil {
		return fmt.Errorf("tts synth client is nil")
	}
	if strings.TrimSpace(c.baseURL) == "" {
		return fmt.Errorf("tts synth base URL is required")
	}
	if _, err := url.ParseRequestURI(c.baseURL); err != nil {
		return fmt.Errorf("tts synth base URL is invalid: %w", err)
	}
	if c.httpClient == nil {
		return fmt.Errorf("tts synth http client is required")
	}
	return nil
}

func closeResponseBody(body io.Closer) {
	if body != nil {
		_ = body.Close()
	}
}
