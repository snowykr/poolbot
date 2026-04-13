// Package tts provides the HTTP client seam for the Melo TTS sidecar.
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

// ErrSidecarNotReady reports that the Melo sidecar failed to become ready before the caller's deadline.
var ErrSidecarNotReady = errors.New("melo tts sidecar not ready")

// HTTPClient is the minimal HTTP transport interface used by the Melo client.
type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// SynthesizeRequest is the fixed request payload for the Melo `/synthesize` endpoint.
type SynthesizeRequest struct {
	Text     string
	VoiceKey string
	Speed    float64
}

// HTTPStatusError captures non-200 responses returned by the Melo HTTP API.
type HTTPStatusError struct {
	Operation  string
	StatusCode int
	Body       string
}

func (e *HTTPStatusError) Error() string {
	if e == nil {
		return "melo tts http status error"
	}
	body := strings.TrimSpace(e.Body)
	if body == "" {
		return fmt.Sprintf("melo tts %s returned status %d", e.Operation, e.StatusCode)
	}
	return fmt.Sprintf("melo tts %s returned status %d: %s", e.Operation, e.StatusCode, body)
}

// MeloTTSClient is the bounded HTTP client used by the playback runtime.
type MeloTTSClient struct {
	baseURL      string
	synthTimeout time.Duration
	httpClient   HTTPClient
	pollInterval time.Duration
}

// NewMeloTTSClient constructs a MeloTTSClient for the configured sidecar base URL.
func NewMeloTTSClient(baseURL string, synthTimeout time.Duration, httpClient HTTPClient) *MeloTTSClient {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	return &MeloTTSClient{
		baseURL:      baseURL,
		synthTimeout: synthTimeout,
		httpClient:   httpClient,
		pollInterval: defaultReadyPollInterval,
	}
}

// WaitReady polls `/readyz` until the sidecar reports readiness for the requested voice or the context expires.
func (c *MeloTTSClient) WaitReady(ctx context.Context, voiceKey string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validate(); err != nil {
		return err
	}
	voiceKey = strings.TrimSpace(voiceKey)
	if voiceKey == "" {
		return fmt.Errorf("melo tts ready voice key is required")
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
			lastErr = err
		}

		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("%w: %v", ErrSidecarNotReady, lastErr)
			}
			return fmt.Errorf("%w: %v", ErrSidecarNotReady, ctx.Err())
		case <-ticker.C:
		}
	}
}

// Synthesize sends a bounded `/synthesize` request and returns the raw WAV payload.
func (c *MeloTTSClient) Synthesize(ctx context.Context, req SynthesizeRequest) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	req.Text = strings.TrimSpace(req.Text)
	req.VoiceKey = strings.TrimSpace(req.VoiceKey)
	if req.Text == "" {
		return nil, fmt.Errorf("melo tts synthesis text is required")
	}
	if req.VoiceKey == "" {
		return nil, fmt.Errorf("melo tts synthesis voice key is required")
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
		return nil, fmt.Errorf("marshal melo tts synthesis request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/synthesize", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("build melo tts synthesis request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("send melo tts synthesis request: %w", err)
	}
	defer closeResponseBody(resp.Body)

	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, fmt.Errorf("read melo tts synthesis response: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &HTTPStatusError{Operation: "synthesize", StatusCode: resp.StatusCode, Body: string(body)}
	}

	return body, nil
}

func (c *MeloTTSClient) checkReadyOnce(ctx context.Context, voiceKey string) (bool, error) {
	readyURL := c.baseURL + "/readyz?voice_key=" + url.QueryEscape(voiceKey)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, readyURL, nil)
	if err != nil {
		return false, fmt.Errorf("build melo tts ready request: %w", err)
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
		return false, fmt.Errorf("read melo tts ready response: %w", readErr)
	}

	return false, &HTTPStatusError{Operation: "readyz", StatusCode: resp.StatusCode, Body: string(body)}
}

func (c *MeloTTSClient) effectivePollInterval() time.Duration {
	if c != nil && c.pollInterval > 0 {
		return c.pollInterval
	}
	return defaultReadyPollInterval
}

func (c *MeloTTSClient) validate() error {
	if c == nil {
		return fmt.Errorf("melo tts client is nil")
	}
	if strings.TrimSpace(c.baseURL) == "" {
		return fmt.Errorf("melo tts base URL is required")
	}
	if _, err := url.ParseRequestURI(c.baseURL); err != nil {
		return fmt.Errorf("melo tts base URL is invalid: %w", err)
	}
	if c.httpClient == nil {
		return fmt.Errorf("melo tts http client is required")
	}
	return nil
}

func closeResponseBody(body io.Closer) {
	if body != nil {
		_ = body.Close()
	}
}
