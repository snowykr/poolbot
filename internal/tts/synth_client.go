// Package tts provides the HTTP client seam for the synth service.
package tts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	defaultReadyPollInterval      = 250 * time.Millisecond
	defaultSynthesisSpeed         = 1.0
	synthHeaderSidecarTranscodeMS = "X-PoolBot-Sidecar-Transcode-Ms"
	synthHeaderFirstAudibleMS     = "X-PoolBot-First-Audible-Ms"
	synthHeaderInitialLowEnergy   = "X-PoolBot-Initial-Low-Energy-Frames"
	httpStatusErrorDetailMaxBytes = 240
	httpStatusErrorCodeMaxBytes   = 64
)

// ErrSynthServiceNotReady reports that the synth service failed to become ready before the caller's deadline.
var ErrSynthServiceNotReady = errors.New("tts synth service not ready")

// ErrSynthTransport reports a transport-level failure while exchanging a synth request.
var ErrSynthTransport = errors.New("tts synth transport failed")

// HTTPClient is the minimal HTTP transport interface used by the synth client.
type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// SynthesizeRequest carries synth request payload fields plus response negotiation options.
type SynthesizeRequest struct {
	Text      string
	VoiceKey  string
	Speed     float64
	GuildID   string
	MessageID string
	JobID     string
	AcceptOgg bool
}

// SynthesizeResponse captures the synth payload and bounded timing metadata.
type SynthesizeResponse struct {
	Audio                  []byte
	ContentType            string
	SidecarTranscodeMS     int64
	FirstAudibleMS         int64
	InitialLowEnergyFrames int64
}

// SynthesizeStreamResponse captures streaming synth metadata and the caller-owned body.
type SynthesizeStreamResponse struct {
	Body                   io.ReadCloser
	ContentType            string
	SidecarTranscodeMS     int64
	FirstAudibleMS         int64
	InitialLowEnergyFrames int64
}

// HTTPStatusError captures non-200 responses returned by the synth HTTP API.
type HTTPStatusError struct {
	Operation          string
	StatusCode         int
	Body               string
	SidecarTranscodeMS int64
}

func (e *HTTPStatusError) Error() string {
	if e == nil {
		return "tts synth http status error"
	}
	message := fmt.Sprintf("tts synth %s returned status %d", strings.TrimSpace(e.Operation), e.StatusCode)
	if code := e.BodyCode(); code != "" {
		return message + ": code " + code
	}
	return message
}

// BodyCode returns the safe top-level JSON code from the response body, when present.
func (e *HTTPStatusError) BodyCode() string {
	if e == nil {
		return ""
	}
	var payload struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(e.Body), &payload); err != nil {
		return ""
	}
	return safeHTTPStatusBodyCode(payload.Code)
}

// ErrorDetail returns a bounded operator diagnostic without arbitrary response body text.
func (e *HTTPStatusError) ErrorDetail() string {
	if e == nil {
		return ""
	}
	detail := fmt.Sprintf("status %d", e.StatusCode)
	if code := e.BodyCode(); code != "" {
		detail += " code " + code
	}
	return truncateHTTPStatusErrorDetail(detail)
}

// Fingerprint returns a stable hash prefix of the raw response body.
func (e *HTTPStatusError) Fingerprint() string {
	if e == nil || e.Body == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(e.Body))
	return "sha256:" + hex.EncodeToString(sum[:])[:16]
}

func safeHTTPStatusBodyCode(raw string) string {
	code := strings.TrimSpace(raw)
	if code == "" || len([]byte(code)) > httpStatusErrorCodeMaxBytes {
		return ""
	}
	switch code {
	case "model_rejected", "rate_limited", "sidecar_unavailable", "text_rejected", "warming":
		return code
	default:
		return ""
	}
}

func truncateHTTPStatusErrorDetail(detail string) string {
	if len([]byte(detail)) <= httpStatusErrorDetailMaxBytes {
		return detail
	}
	limit := httpStatusErrorDetailMaxBytes
	for limit > 0 && !utf8.ValidString(detail[:limit]) {
		limit--
	}
	return strings.TrimSpace(detail[:limit])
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

// Synthesize sends a bounded `/synthesize` request and returns audio bytes plus negotiated response metadata.
func (c *SynthClient) Synthesize(ctx context.Context, req SynthesizeRequest) (*SynthesizeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	req.Text = strings.TrimSpace(req.Text)
	req.VoiceKey = strings.TrimSpace(req.VoiceKey)
	req.GuildID = strings.TrimSpace(req.GuildID)
	req.MessageID = strings.TrimSpace(req.MessageID)
	req.JobID = strings.TrimSpace(req.JobID)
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
		"text":       req.Text,
		"voice_key":  req.VoiceKey,
		"speed":      req.Speed,
		"guild_id":   req.GuildID,
		"message_id": req.MessageID,
		"job_id":     req.JobID,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal tts synth synthesis request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/synthesize", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("build tts synth synthesis request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	if req.AcceptOgg {
		httpReq.Header.Set("Accept", "audio/ogg")
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("%w: send tts synth synthesis request: %w", ErrSynthTransport, err)
	}
	defer closeResponseBody(resp.Body)

	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, fmt.Errorf("read tts synth synthesis response: %w", readErr)
	}
	sidecarTranscodeMS := parseTimingHeaderMillis(resp.Header, synthHeaderSidecarTranscodeMS)
	firstAudibleMS := parseTimingHeaderMillis(resp.Header, synthHeaderFirstAudibleMS)
	initialLowEnergyFrames := parseInitialLowEnergyFramesHeader(resp.Header)
	if resp.StatusCode != http.StatusOK {
		return nil, &HTTPStatusError{Operation: "synthesize", StatusCode: resp.StatusCode, Body: string(body), SidecarTranscodeMS: sidecarTranscodeMS}
	}
	contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if contentType == "" {
		contentType = "audio/wav"
	}

	return &SynthesizeResponse{Audio: body, ContentType: contentType, SidecarTranscodeMS: sidecarTranscodeMS, FirstAudibleMS: firstAudibleMS, InitialLowEnergyFrames: initialLowEnergyFrames}, nil
}

// SynthesizeStream sends a bounded `/synthesize-stream` request and returns the streaming response body.
func (c *SynthClient) SynthesizeStream(ctx context.Context, req SynthesizeRequest) (*SynthesizeStreamResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	req.Text = strings.TrimSpace(req.Text)
	req.VoiceKey = strings.TrimSpace(req.VoiceKey)
	req.GuildID = strings.TrimSpace(req.GuildID)
	req.MessageID = strings.TrimSpace(req.MessageID)
	req.JobID = strings.TrimSpace(req.JobID)
	if req.Text == "" {
		return nil, fmt.Errorf("tts synth synthesis text is required")
	}
	if req.VoiceKey == "" {
		return nil, fmt.Errorf("tts synth synthesis voice key is required")
	}
	if req.Speed == 0 {
		req.Speed = defaultSynthesisSpeed
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	setupTimeout := c.synthTimeout

	if setupTimeout > 0 {
		reqCtx, cancel = context.WithCancel(ctx)
	}

	payload, err := json.Marshal(map[string]any{
		"text":       req.Text,
		"voice_key":  req.VoiceKey,
		"speed":      req.Speed,
		"guild_id":   req.GuildID,
		"message_id": req.MessageID,
		"job_id":     req.JobID,
	})
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, fmt.Errorf("marshal tts synth stream request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/synthesize-stream", bytes.NewReader(payload))
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, fmt.Errorf("build tts synth stream request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "audio/ogg")

	resp, err := c.doSynthesizeStreamRequest(ctx, httpReq, cancel, setupTimeout)
	if err != nil {
		if resp != nil {
			closeResponseBody(resp.Body)
		}
		if cancel != nil {
			cancel()
		}
		return nil, fmt.Errorf("send tts synth stream request: %w", err)
	}

	sidecarTranscodeMS := parseTimingHeaderMillis(resp.Header, synthHeaderSidecarTranscodeMS)
	firstAudibleMS := parseTimingHeaderMillis(resp.Header, synthHeaderFirstAudibleMS)
	initialLowEnergyFrames := parseInitialLowEnergyFramesHeader(resp.Header)
	if resp.StatusCode != http.StatusOK {
		if cancel != nil {
			defer cancel()
		}
		defer closeResponseBody(resp.Body)
		body, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			return nil, fmt.Errorf("read tts synth stream response: %w", readErr)
		}
		return nil, &HTTPStatusError{Operation: "synthesize-stream", StatusCode: resp.StatusCode, Body: string(body), SidecarTranscodeMS: sidecarTranscodeMS}
	}

	contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if contentType == "" {
		contentType = "audio/ogg"
	}
	body := resp.Body
	if cancel != nil {
		body = &cancelOnCloseReadCloser{body: resp.Body, cancel: cancel}
	}

	return &SynthesizeStreamResponse{Body: body, ContentType: contentType, SidecarTranscodeMS: sidecarTranscodeMS, FirstAudibleMS: firstAudibleMS, InitialLowEnergyFrames: initialLowEnergyFrames}, nil
}

type synthStreamResult struct {
	resp *http.Response
	err  error
}

func (c *SynthClient) doSynthesizeStreamRequest(parentCtx context.Context, httpReq *http.Request, cancel context.CancelFunc, setupTimeout time.Duration) (*http.Response, error) {
	if setupTimeout <= 0 {
		return c.httpClient.Do(httpReq)
	}
	resultCh := make(chan synthStreamResult)
	abandonCh := make(chan struct{})
	var abandonOnce sync.Once
	abandon := func() {
		abandonOnce.Do(func() {
			if cancel != nil {
				cancel()
			}
			close(abandonCh)
		})
	}
	go func() {
		resp, err := c.httpClient.Do(httpReq)
		result := synthStreamResult{resp: resp, err: err}
		select {
		case resultCh <- result:
		case <-abandonCh:
			if result.resp != nil {
				closeResponseBody(result.resp.Body)
			}
		}
	}()

	timer := time.NewTimer(setupTimeout)
	defer timer.Stop()
	var parentDone <-chan struct{}
	if parentCtx != nil {
		parentDone = parentCtx.Done()
	}
	select {
	case result := <-resultCh:
		return result.resp, result.err
	case <-parentDone:
		abandon()
		return nil, parentCtx.Err()
	case <-timer.C:
		select {
		case result := <-resultCh:
			return result.resp, result.err
		case <-parentDone:
			abandon()
			return nil, parentCtx.Err()
		default:
			abandon()
			if parentCtx != nil && parentCtx.Err() != nil {
				return nil, parentCtx.Err()
			}
			return nil, context.DeadlineExceeded
		}
	}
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

type cancelOnCloseReadCloser struct {
	body   io.ReadCloser
	cancel context.CancelFunc
	once   sync.Once
}

func (r *cancelOnCloseReadCloser) Read(p []byte) (int, error) {
	if r == nil || r.body == nil {
		return 0, io.EOF
	}
	return r.body.Read(p)
}

func (r *cancelOnCloseReadCloser) Close() error {
	if r == nil {
		return nil
	}
	var err error
	r.once.Do(func() {
		if r.body != nil {
			err = r.body.Close()
		}
		if r.cancel != nil {
			r.cancel()
		}
	})
	return err
}

func parseTimingHeaderMillis(headers http.Header, name string) int64 {
	if headers == nil {
		return 0
	}
	value := strings.TrimSpace(headers.Get(name))
	if value == "" {
		return 0
	}
	parsed, err := time.ParseDuration(value + "ms")
	if err != nil {
		return 0
	}
	if parsed < 0 {
		return 0
	}
	return int64(parsed / time.Millisecond)
}

func parseInitialLowEnergyFramesHeader(headers http.Header) int64 {
	return parseNonNegativeIntHeader(headers, synthHeaderInitialLowEnergy)
}

func parseNonNegativeIntHeader(headers http.Header, name string) int64 {
	if headers == nil {
		return 0
	}
	value := strings.TrimSpace(headers.Get(name))
	if value == "" {
		return 0
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed < 0 {
		return 0
	}
	return parsed
}
