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
	"sync/atomic"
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
	synthAudioResponseMaxBytes    = 32 << 20
	synthErrorResponseMaxBytes    = 64 << 10
	synthStreamErrorBodyTimeout   = 5 * time.Second
	synthCodeCapacityExhausted    = "synth_capacity_exhausted"
	synthHeaderRetryAfter         = "Retry-After"
	synthHeaderProvider           = "X-PoolBot-Provider"
	synthHeaderFallbackFrom       = "X-PoolBot-Fallback-From"

	synthCapacityRetryAfterDefault = time.Second
)

// SynthCapacityRetryAfterMax is the longest retry delay the client reports for a capacity-exhausted synth response.
const SynthCapacityRetryAfterMax = 2 * time.Second

// Body codes the synth service gives a synthesis that failed for one message while the service itself stays usable.
const (
	SynthCodeProviderUnavailable = "synth_provider_unavailable"
	SynthCodeFailed              = "synth_failed"
)

// ErrSynthServiceNotReady reports that the synth service failed to become ready before the caller's deadline.
var ErrSynthServiceNotReady = errors.New("tts synth service not ready")

// ErrSynthTransport reports a transport-level failure while exchanging a synth request.
var ErrSynthTransport = errors.New("tts synth transport failed")

// ErrSynthResponseTooLarge reports a synth audio response larger than the client accepts.
var ErrSynthResponseTooLarge = errors.New("tts synth response exceeds size limit")

// ErrSynthCapacityExhausted reports that the synth service had no free synthesis slot and asked the caller to retry shortly.
var ErrSynthCapacityExhausted = errors.New("tts synth capacity exhausted")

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
	Provider               string
	FallbackFrom           string
}

// SynthesizeStreamResponse captures streaming synth metadata and the caller-owned body.
type SynthesizeStreamResponse struct {
	Body                   io.ReadCloser
	ContentType            string
	SidecarTranscodeMS     int64
	FirstAudibleMS         int64
	InitialLowEnergyFrames int64
	Provider               string
	FallbackFrom           string
}

// HTTPStatusError captures non-200 responses returned by the synth HTTP API.
type HTTPStatusError struct {
	Operation          string
	StatusCode         int
	Body               string
	SidecarTranscodeMS int64

	Code                string
	Provider            string
	Retryable           bool
	RetryAfter          time.Duration
	UpstreamStatusClass string
	ErrorClass          string
	SafeErrorDetail     string
	cartesiaEnvelope    bool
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

// Is reports whether the status error is the synth service's capacity-exhausted response.
func (e *HTTPStatusError) Is(target error) bool {
	return target == ErrSynthCapacityExhausted && e != nil &&
		e.StatusCode == http.StatusServiceUnavailable && e.Code == synthCodeCapacityExhausted
}

// BodyCode returns the safe top-level JSON code from the response body, when present.
func (e *HTTPStatusError) BodyCode() string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		return e.Code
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
	case "model_rejected", "rate_limited", "sidecar_unavailable", "text_rejected", "warming",
		"unsupported_voice", "streaming_not_supported", "ffmpeg_missing", "not_configured",
		"provider_auth_failed", "voice_access_failed", "provider_request_rejected",
		"provider_unavailable", "provider_invalid_response", "sidecar_contract_invalid",
		synthCodeCapacityExhausted, SynthCodeProviderUnavailable, SynthCodeFailed:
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

type cartesiaErrorEnvelope struct {
	Code                string `json:"code"`
	Error               string `json:"error"`
	Provider            string `json:"provider"`
	Retryable           bool   `json:"retryable"`
	UpstreamStatusClass string `json:"upstream_status_class"`
	ErrorClass          string `json:"error_class"`
	ErrorDetail         string `json:"error_detail"`
}

type cartesiaErrorContract struct {
	statusCode          int
	error               string
	provider            string
	retryable           bool
	upstreamStatusClass string
	errorClass          string
}

var cartesiaErrorContracts = map[string]cartesiaErrorContract{
	"unsupported_voice":         {http.StatusBadRequest, "unsupported voice", "sidecar", false, "none", "validation"},
	"streaming_not_supported":   {http.StatusBadRequest, "streaming is not supported for this voice", "sidecar", false, "none", "validation"},
	"ffmpeg_missing":            {http.StatusServiceUnavailable, "ffmpeg is required for audio transcoding", "sidecar", false, "none", "local_configuration"},
	"not_configured":            {http.StatusServiceUnavailable, "cartesia provider is not configured", "cartesia", false, "none", "local_configuration"},
	"provider_auth_failed":      {http.StatusServiceUnavailable, "cartesia provider authentication failed", "cartesia", false, "http_401", "provider_authentication"},
	"voice_access_failed":       {http.StatusServiceUnavailable, "cartesia voice is unavailable", "cartesia", false, "http_404", "provider_voice_access"},
	"rate_limited":              {http.StatusServiceUnavailable, "cartesia provider is rate limited", "cartesia", true, "http_429", "provider_rate_limited"},
	"provider_unavailable":      {http.StatusServiceUnavailable, "cartesia provider is unavailable", "cartesia", true, "http_5xx", "provider_unavailable"},
	"provider_invalid_response": {http.StatusServiceUnavailable, "cartesia provider returned invalid audio", "cartesia", false, "invalid_audio", "provider_invalid_response"},
}

func newCartesiaHTTPStatusError(operation string, statusCode int, body []byte, sidecarTranscodeMS int64) *HTTPStatusError {
	envelope, ok := parseCartesiaErrorEnvelope(body)
	if !ok {
		return invalidCartesiaContractError(operation, sidecarTranscodeMS)
	}
	contract, ok := cartesiaErrorContracts[envelope.Code]
	if !ok && envelope.Code == "provider_request_rejected" {
		switch envelope.UpstreamStatusClass {
		case "http_400", "http_413", "http_414", "http_422", "http_4xx_other":
			contract = cartesiaErrorContract{http.StatusServiceUnavailable, "cartesia provider rejected the request", "cartesia", false, envelope.UpstreamStatusClass, "provider_request_rejected"}
			ok = true
		}
	}
	if envelope.Code == "provider_auth_failed" && (envelope.UpstreamStatusClass == "http_401" || envelope.UpstreamStatusClass == "http_403") {
		contract.upstreamStatusClass = envelope.UpstreamStatusClass
	}
	if envelope.Code == "provider_unavailable" && (envelope.UpstreamStatusClass == "http_5xx" || envelope.UpstreamStatusClass == "transport" || envelope.UpstreamStatusClass == "timeout") {
		contract.upstreamStatusClass = envelope.UpstreamStatusClass
	}
	if !ok || statusCode != contract.statusCode || envelope.Error != contract.error ||
		envelope.Provider != contract.provider || envelope.Retryable != contract.retryable ||
		envelope.UpstreamStatusClass != contract.upstreamStatusClass || envelope.ErrorClass != contract.errorClass {
		return invalidCartesiaContractError(operation, sidecarTranscodeMS)
	}
	return &HTTPStatusError{
		Operation: operation, StatusCode: statusCode, Body: safeStatusBody(envelope.Code), SidecarTranscodeMS: sidecarTranscodeMS,
		Code: envelope.Code, Provider: envelope.Provider, Retryable: envelope.Retryable,
		UpstreamStatusClass: envelope.UpstreamStatusClass, ErrorClass: envelope.ErrorClass,
		SafeErrorDetail: envelope.ErrorDetail, cartesiaEnvelope: true,
	}
}

func parseCartesiaErrorEnvelope(body []byte) (cartesiaErrorEnvelope, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return cartesiaErrorEnvelope{}, false
	}
	required := []string{"code", "error", "provider", "retryable", "upstream_status_class", "error_class", "error_detail"}
	for _, field := range required {
		value, ok := fields[field]
		if !ok {
			return cartesiaErrorEnvelope{}, false
		}
		value = bytes.TrimSpace(value)
		if field == "retryable" {
			if !bytes.Equal(value, []byte("true")) && !bytes.Equal(value, []byte("false")) {
				return cartesiaErrorEnvelope{}, false
			}
			continue
		}
		if len(value) < 2 || value[0] != '"' {
			return cartesiaErrorEnvelope{}, false
		}
	}
	var envelope cartesiaErrorEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.Code == "" || envelope.Error == "" ||
		envelope.Provider == "" || envelope.UpstreamStatusClass == "" || envelope.ErrorClass == "" ||
		envelope.ErrorDetail != envelope.Error {
		return cartesiaErrorEnvelope{}, false
	}
	return envelope, true
}

func invalidCartesiaContractError(operation string, sidecarTranscodeMS int64) *HTTPStatusError {
	return &HTTPStatusError{
		Operation: operation, StatusCode: http.StatusServiceUnavailable, Body: safeStatusBody("sidecar_contract_invalid"),
		SidecarTranscodeMS: sidecarTranscodeMS, Code: "sidecar_contract_invalid",
		Provider: "sidecar", Retryable: false, UpstreamStatusClass: "none",
		ErrorClass: "local_configuration", SafeErrorDetail: "sidecar contract invalid", cartesiaEnvelope: true,
	}
}

func safeStatusBody(code string) string {
	body, err := json.Marshal(struct {
		Code string `json:"code"`
	}{Code: code})
	if err != nil {
		return ""
	}
	return string(body)
}

var cartesiaSynthCapacityContract = cartesiaErrorContract{http.StatusServiceUnavailable, "synthesis capacity exhausted", "cartesia", true, "none", "capacity_exhausted"}

func newCartesiaSynthCapacityError(operation string, resp *http.Response, body []byte, sidecarTranscodeMS int64) (*HTTPStatusError, bool) {
	envelope, ok := parseCartesiaErrorEnvelope(body)
	contract := cartesiaSynthCapacityContract
	if !ok || envelope.Code != synthCodeCapacityExhausted || resp.StatusCode != contract.statusCode ||
		envelope.Error != contract.error || envelope.Provider != contract.provider || envelope.Retryable != contract.retryable ||
		envelope.UpstreamStatusClass != contract.upstreamStatusClass || envelope.ErrorClass != contract.errorClass {
		return nil, false
	}
	return &HTTPStatusError{
		Operation: operation, StatusCode: resp.StatusCode, Body: safeStatusBody(envelope.Code), SidecarTranscodeMS: sidecarTranscodeMS,
		Code: envelope.Code, Provider: envelope.Provider, Retryable: envelope.Retryable,
		RetryAfter:          parseSynthCapacityRetryAfter(resp.Header),
		UpstreamStatusClass: envelope.UpstreamStatusClass, ErrorClass: envelope.ErrorClass,
		SafeErrorDetail: envelope.ErrorDetail, cartesiaEnvelope: true,
	}, true
}

func newSynthHTTPStatusError(operation, voiceKey string, resp *http.Response, body []byte, sidecarTranscodeMS int64) *HTTPStatusError {
	if IsCartesiaVoice(voiceKey) {
		if capacityErr, ok := newCartesiaSynthCapacityError(operation, resp, body, sidecarTranscodeMS); ok {
			return capacityErr
		}
		return newCartesiaHTTPStatusError(operation, resp.StatusCode, body, sidecarTranscodeMS)
	}
	statusErr := &HTTPStatusError{Operation: operation, StatusCode: resp.StatusCode, Body: string(body), SidecarTranscodeMS: sidecarTranscodeMS}
	if resp.StatusCode == http.StatusServiceUnavailable && statusErr.BodyCode() == synthCodeCapacityExhausted {
		statusErr.Code = synthCodeCapacityExhausted
		statusErr.Retryable = true
		statusErr.RetryAfter = parseSynthCapacityRetryAfter(resp.Header)
	}
	return statusErr
}

func parseSynthCapacityRetryAfter(headers http.Header) time.Duration {
	value := strings.TrimSpace(headers.Get(synthHeaderRetryAfter))
	if value == "" || strings.Trim(value, "0123456789") != "" {
		return synthCapacityRetryAfterDefault
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || seconds > int64(SynthCapacityRetryAfterMax/time.Second) {
		return SynthCapacityRetryAfterMax
	}
	return max(time.Duration(seconds)*time.Second, synthCapacityRetryAfterDefault)
}

// SynthClient is the bounded HTTP client used by the playback runtime.
type SynthClient struct {
	baseURL      string
	synthTimeout time.Duration
	httpClient   HTTPClient
	pollInterval time.Duration

	maxAudioResponseBytes int64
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

		maxAudioResponseBytes: synthAudioResponseMaxBytes,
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
				return errors.Join(ErrSynthServiceNotReady, lastErr)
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

	sidecarTranscodeMS := parseTimingHeaderMillis(resp.Header, synthHeaderSidecarTranscodeMS)
	firstAudibleMS := parseTimingHeaderMillis(resp.Header, synthHeaderFirstAudibleMS)
	initialLowEnergyFrames := parseInitialLowEnergyFramesHeader(resp.Header)
	if resp.StatusCode != http.StatusOK {
		body, readErr := readErrorResponseBody(resp.Body)
		if readErr != nil {
			return nil, fmt.Errorf("%w: read tts synth synthesis response: %w", ErrSynthTransport, readErr)
		}
		return nil, newSynthHTTPStatusError("synthesize", req.VoiceKey, resp, body, sidecarTranscodeMS)
	}
	body, readErr := readAudioResponseBody(resp.Body, c.maxAudioResponseBytes)
	if errors.Is(readErr, ErrSynthResponseTooLarge) {
		return nil, fmt.Errorf("read tts synth synthesis response: %w", readErr)
	}
	if readErr != nil {
		return nil, fmt.Errorf("%w: read tts synth synthesis response: %w", ErrSynthTransport, readErr)
	}
	contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if contentType == "" {
		contentType = "audio/wav"
	}

	return &SynthesizeResponse{
		Audio: body, ContentType: contentType, SidecarTranscodeMS: sidecarTranscodeMS, FirstAudibleMS: firstAudibleMS, InitialLowEnergyFrames: initialLowEnergyFrames,
		Provider: parseSynthProviderHeader(resp.Header, synthHeaderProvider), FallbackFrom: parseSynthProviderHeader(resp.Header, synthHeaderFallbackFrom),
	}, nil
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
		body, readErr := readErrorResponseBodyWithDeadline(resp.Body, c.streamErrorBodyTimeout())
		if readErr != nil {
			return nil, fmt.Errorf("read tts synth stream response: %w", readErr)
		}
		return nil, newSynthHTTPStatusError("synthesize-stream", req.VoiceKey, resp, body, sidecarTranscodeMS)
	}

	contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if contentType == "" {
		contentType = "audio/ogg"
	}
	body := resp.Body
	if cancel != nil {
		body = &cancelOnCloseReadCloser{body: resp.Body, cancel: cancel}
	}

	return &SynthesizeStreamResponse{
		Body: body, ContentType: contentType, SidecarTranscodeMS: sidecarTranscodeMS, FirstAudibleMS: firstAudibleMS, InitialLowEnergyFrames: initialLowEnergyFrames,
		Provider: parseSynthProviderHeader(resp.Header, synthHeaderProvider), FallbackFrom: parseSynthProviderHeader(resp.Header, synthHeaderFallbackFrom),
	}, nil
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
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, synthErrorResponseMaxBytes))
		return true, nil
	}

	body, readErr := readErrorResponseBody(resp.Body)
	if readErr != nil {
		return false, fmt.Errorf("read tts synth ready response: %w", readErr)
	}

	if IsCartesiaVoice(voiceKey) {
		return false, newCartesiaHTTPStatusError("readyz", resp.StatusCode, body, 0)
	}
	return false, &HTTPStatusError{Operation: "readyz", StatusCode: resp.StatusCode, Body: string(body)}
}

func isTerminalReadyError(err error) bool {
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		return false
	}
	return statusErr.Operation == "readyz" && ((statusErr.StatusCode >= http.StatusBadRequest && statusErr.StatusCode < http.StatusInternalServerError) ||
		(statusErr.cartesiaEnvelope && !statusErr.Retryable))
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

func (c *SynthClient) streamErrorBodyTimeout() time.Duration {
	if c.synthTimeout > 0 && c.synthTimeout < synthStreamErrorBodyTimeout {
		return c.synthTimeout
	}
	return synthStreamErrorBodyTimeout
}

func readAudioResponseBody(body io.Reader, maxBytes int64) ([]byte, error) {
	audio, err := io.ReadAll(io.LimitReader(body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(audio)) > maxBytes {
		return nil, fmt.Errorf("%w: more than %d bytes", ErrSynthResponseTooLarge, maxBytes)
	}
	return audio, nil
}

func readErrorResponseBody(body io.Reader) ([]byte, error) {
	return io.ReadAll(io.LimitReader(body, synthErrorResponseMaxBytes))
}

func readErrorResponseBodyWithDeadline(body io.ReadCloser, timeout time.Duration) ([]byte, error) {
	var deadlineExceeded atomic.Bool
	deadline := time.AfterFunc(timeout, func() {
		deadlineExceeded.Store(true)
		closeResponseBody(body)
	})
	defer deadline.Stop()

	data, err := readErrorResponseBody(body)
	if err != nil && deadlineExceeded.Load() {
		return nil, fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
	}
	return data, err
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

func parseSynthProviderHeader(headers http.Header, name string) string {
	switch provider := strings.ToLower(strings.TrimSpace(headers.Get(name))); provider {
	case "edge", "gtts", "cartesia":
		return provider
	default:
		return ""
	}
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
