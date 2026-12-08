package tts

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestHTTPStatusErrorErrorIsSafe(t *testing.T) {
	const rawBody = `{"code":"text_rejected","detail":"private user text SECRET token@proxy.local /tmp/poolbot/raw.wav"}`
	err := &HTTPStatusError{Operation: "synthesize", StatusCode: http.StatusBadRequest, Body: rawBody}

	message := err.Error()

	for _, want := range []string{"synthesize", "400", "text_rejected"} {
		if !strings.Contains(message, want) {
			t.Fatalf("expected safe error message to include %q, got %q", want, message)
		}
	}
	for _, leaked := range []string{"private user text", "SECRET", "token@proxy.local", "/tmp/poolbot/raw.wav", "detail"} {
		if strings.Contains(message, leaked) {
			t.Fatalf("expected safe error message to omit %q, got %q", leaked, message)
		}
	}
	if err.Body != rawBody {
		t.Fatalf("expected typed raw body field to remain available, got %q", err.Body)
	}
	if got := err.BodyCode(); got != "text_rejected" {
		t.Fatalf("expected safe body code, got %q", got)
	}
	if got := err.Fingerprint(); !strings.HasPrefix(got, "sha256:") || len(got) != len("sha256:0123456789abcdef") {
		t.Fatalf("expected bounded sha256 fingerprint, got %q", got)
	}
}

func TestHTTPStatusErrorRejectsUnknownBodyCode(t *testing.T) {
	const rawBody = `{"code":"SECRET_TOKEN_ABC123","detail":"private user text"}`
	err := &HTTPStatusError{Operation: "synthesize", StatusCode: http.StatusBadRequest, Body: rawBody}

	if got := err.BodyCode(); got != "" {
		t.Fatalf("expected unknown body code to be omitted, got %q", got)
	}
	for _, diagnostic := range []string{err.Error(), err.ErrorDetail()} {
		for _, leaked := range []string{"SECRET_TOKEN_ABC123", "private user text"} {
			if strings.Contains(diagnostic, leaked) {
				t.Fatalf("expected diagnostic %q to omit %q", diagnostic, leaked)
			}
		}
	}
}

func TestSynthClientWaitReadyPollsUntilReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const pollInterval = time.Millisecond
		const wantURI = "/readyz?voice_key=" + VoiceKeyGTTSKo
		var mu sync.Mutex
		var uris []string
		probeURIs := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), uris...)
		}
		client := NewSynthClient("http://tts-server.local", time.Second, &sequenceHTTPClient{
			onRequest: func(req *http.Request) {
				mu.Lock()
				uris = append(uris, req.URL.RequestURI())
				mu.Unlock()
			},
			responses: []*http.Response{
				newHTTPResponse(http.StatusServiceUnavailable, `{"status":"loading"}`),
				newHTTPResponse(http.StatusOK, `{"status":"ready"}`),
			},
		})
		client.pollInterval = pollInterval

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			result <- client.WaitReady(ctx, VoiceKeyGTTSKo)
		}()

		synctest.Wait()
		if gotURIs := probeURIs(); len(gotURIs) != 1 || gotURIs[0] != wantURI {
			t.Fatalf("expected one immediate readiness probe, got %q", gotURIs)
		}

		time.Sleep(pollInterval - time.Nanosecond)
		synctest.Wait()
		if gotURIs := probeURIs(); len(gotURIs) != 1 || gotURIs[0] != wantURI {
			t.Fatalf("expected no retry before the first poll tick, got %q", gotURIs)
		}
		select {
		case err := <-result:
			t.Fatalf("WaitReady returned before the first poll tick: %v", err)
		default:
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if gotURIs := probeURIs(); len(gotURIs) != 2 || gotURIs[0] != wantURI || gotURIs[1] != wantURI {
			t.Fatalf("at the first poll tick, expected two readiness probes to %q, got %q", wantURI, gotURIs)
		}
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("WaitReady returned error: %v", err)
			}
		default:
			t.Fatal("WaitReady did not return at the first poll tick")
		}
	})
}

func TestSynthClientWaitReadyTimesOutAsNotReady(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", time.Second, &sequenceHTTPClient{
		responses: []*http.Response{newHTTPResponse(http.StatusServiceUnavailable, `{"status":"loading"}`)},
	})
	client.pollInterval = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err := client.WaitReady(ctx, VoiceKeyGTTSKo)
	if !errors.Is(err, ErrSynthServiceNotReady) {
		t.Fatalf("expected ErrSynthServiceNotReady, got %v", err)
	}
}

func TestSynthClientWaitReadyTimeoutPreservesRetryableCartesiaError(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", time.Second, &sequenceHTTPClient{
		responses: []*http.Response{newHTTPResponse(http.StatusServiceUnavailable,
			`{"code":"rate_limited","error":"cartesia provider is rate limited","provider":"cartesia","retryable":true,"upstream_status_class":"http_429","error_class":"provider_rate_limited","error_detail":"cartesia provider is rate limited"}`)},
	})
	client.pollInterval = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err := client.WaitReady(ctx, VoiceKeyCartesiaHaeun)
	if !errors.Is(err, ErrSynthServiceNotReady) {
		t.Fatalf("expected ErrSynthServiceNotReady, got %v", err)
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || !statusErr.cartesiaEnvelope || !statusErr.Retryable {
		t.Fatalf("expected preserved retryable Cartesia status error, got %v", err)
	}
}

func TestSynthClientWaitReadyAllowsEdgeVoiceImmediately(t *testing.T) {
	var gotPath string
	client := NewSynthClient("http://tts-server.local", time.Second, &sequenceHTTPClient{
		onRequest: func(req *http.Request) {
			gotPath = req.URL.RequestURI()
		},
		responses: []*http.Response{newHTTPResponse(http.StatusOK, `{"status":"ready","edge":"ready"}`)},
	})

	if err := client.WaitReady(context.Background(), VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("WaitReady returned error for edge voice: %v", err)
	}
	if gotPath != "/readyz?voice_key="+VoiceKeyEdgeFemale {
		t.Fatalf("unexpected ready path: %s", gotPath)
	}
}

func TestSynthClientWaitReadyFailsFastOnTerminalClientError(t *testing.T) {
	const unsupportedVoiceKey = "unsupported-key"
	const boundedErrorBody = `{"error":"voice_key must be one of edge-female, edge-male, gtts-ko"}`
	reqCount := 0
	client := NewSynthClient("http://tts-server.local", time.Second, &sequenceHTTPClient{
		onRequest: func(req *http.Request) {
			reqCount++
		},
		responses: []*http.Response{
			newHTTPResponse(http.StatusBadRequest, boundedErrorBody),
			newHTTPResponse(http.StatusOK, `{"status":"ready"}`),
		},
	})
	client.pollInterval = time.Millisecond

	err := client.WaitReady(context.Background(), unsupportedVoiceKey)
	if err == nil {
		t.Fatal("expected WaitReady to fail fast on terminal client error")
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("expected HTTPStatusError, got %T (%v)", err, err)
	}
	if statusErr.Operation != "readyz" || statusErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("unexpected status error: %+v", statusErr)
	}
	if statusErr.Body != boundedErrorBody {
		t.Fatalf("expected bounded error body %q, got %q", boundedErrorBody, statusErr.Body)
	}
	if reqCount != 1 {
		t.Fatalf("expected WaitReady to stop after one terminal client error, got %d requests", reqCount)
	}
}

func TestSynthClientSynthesizePostsExpectedPayload(t *testing.T) {
	var gotMethod string
	var gotPath string
	var gotBody string
	var gotAccept string
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		gotMethod = req.Method
		gotPath = req.URL.Path
		gotBody = string(body)
		gotAccept = req.Header.Get("Accept")
		resp := newHTTPResponse(http.StatusOK, "RIFF-WAVE")
		resp.Header.Set(synthHeaderSidecarTranscodeMS, "17")
		resp.Header.Set(synthHeaderFirstAudibleMS, "80")
		resp.Header.Set(synthHeaderInitialLowEnergy, "4")
		resp.Header.Set("Content-Type", "audio/wav")
		return resp, nil
	}))

	result, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0, GuildID: "guild-1", MessageID: "message-1", JobID: "guild-1:message-1"})
	if err != nil {
		t.Fatalf("Synthesize returned error: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/synthesize" {
		t.Fatalf("unexpected request %s %s", gotMethod, gotPath)
	}
	if gotAccept != "" {
		t.Fatalf("expected default request to omit Accept override, got %q", gotAccept)
	}
	if !strings.Contains(gotBody, `"text":"안녕하세요"`) || !strings.Contains(gotBody, `"voice_key":"`+VoiceKeyGTTSKo+`"`) || !strings.Contains(gotBody, `"speed":1`) || !strings.Contains(gotBody, `"guild_id":"guild-1"`) || !strings.Contains(gotBody, `"message_id":"message-1"`) || !strings.Contains(gotBody, `"job_id":"guild-1:message-1"`) {
		t.Fatalf("unexpected request body: %s", gotBody)
	}
	if string(result.Audio) != "RIFF-WAVE" {
		t.Fatalf("unexpected audio payload: %q", string(result.Audio))
	}
	if result.SidecarTranscodeMS != 17 {
		t.Fatalf("expected sidecar transcode timing 17ms, got %d", result.SidecarTranscodeMS)
	}
	if result.FirstAudibleMS != 80 {
		t.Fatalf("expected first audible timing 80ms, got %d", result.FirstAudibleMS)
	}
	if result.InitialLowEnergyFrames != 4 {
		t.Fatalf("expected initial low-energy frames 4, got %d", result.InitialLowEnergyFrames)
	}
	if result.ContentType != "audio/wav" {
		t.Fatalf("expected audio/wav content type, got %q", result.ContentType)
	}
}

func TestSynthClientSynthesizeParsesInitialLowEnergyFramesAsInteger(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		resp := newHTTPResponse(http.StatusOK, "RIFF-WAVE")
		resp.Header.Set(synthHeaderInitialLowEnergy, "4.5")
		return resp, nil
	}))

	result, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
	if err != nil {
		t.Fatalf("Synthesize returned error: %v", err)
	}
	if result.InitialLowEnergyFrames != 0 {
		t.Fatalf("expected fractional frame count to be rejected, got %d", result.InitialLowEnergyFrames)
	}
}

func TestParseInitialLowEnergyFramesHeader(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int64
	}{
		{name: "missing", want: 0},
		{name: "empty", value: "", want: 0},
		{name: "valid integer", value: "4", want: 4},
		{name: "whitespace padded integer", value: " 4 ", want: 4},
		{name: "negative", value: "-1", want: 0},
		{name: "fractional", value: "4.5", want: 0},
		{name: "milliseconds unit rejected", value: "4ms", want: 0},
		{name: "overflow", value: "9223372036854775808", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			headers := make(http.Header)
			if tt.name != "missing" {
				headers.Set(synthHeaderInitialLowEnergy, tt.value)
			}

			if got := parseInitialLowEnergyFramesHeader(headers); got != tt.want {
				t.Fatalf("parseInitialLowEnergyFramesHeader() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestSynthClientSynthesizeRequestsOggWhenAsked(t *testing.T) {
	var gotAccept string
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotAccept = req.Header.Get("Accept")
		resp := newHTTPResponse(http.StatusOK, "OggS-data")
		resp.Header.Set("Content-Type", "audio/ogg")
		return resp, nil
	}))

	result, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0, AcceptOgg: true})
	if err != nil {
		t.Fatalf("Synthesize returned error: %v", err)
	}
	if gotAccept != "audio/ogg" {
		t.Fatalf("expected Accept audio/ogg, got %q", gotAccept)
	}
	if result.ContentType != "audio/ogg" {
		t.Fatalf("expected audio/ogg content type, got %q", result.ContentType)
	}
}

func TestSynthClientSynthesizeStreamReturnsStreamingBodyWithoutReadingAll(t *testing.T) {
	var gotMethod string
	var gotPath string
	var gotAccept string
	bodyClosed := false
	streamBody := &trackingReadCloser{Reader: strings.NewReader("OggS-stream-body"), onClose: func() { bodyClosed = true }}
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotMethod = req.Method
		gotPath = req.URL.Path
		gotAccept = req.Header.Get("Accept")
		headers := make(http.Header)
		headers.Set("Content-Type", "audio/ogg")
		headers.Set(synthHeaderSidecarTranscodeMS, "13")
		headers.Set(synthHeaderFirstAudibleMS, "60")
		headers.Set(synthHeaderInitialLowEnergy, "3")
		return &http.Response{StatusCode: http.StatusOK, Body: streamBody, Header: headers}, nil
	}))

	result, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
	if err != nil {
		t.Fatalf("SynthesizeStream returned error: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/synthesize-stream" {
		t.Fatalf("unexpected request %s %s", gotMethod, gotPath)
	}
	if gotAccept != "audio/ogg" {
		t.Fatalf("expected stream request to force audio/ogg accept, got %q", gotAccept)
	}
	if bodyClosed {
		t.Fatal("expected caller-owned stream body to remain open")
	}
	data, readErr := io.ReadAll(result.Body)
	if readErr != nil {
		t.Fatalf("failed to read stream body: %v", readErr)
	}
	if string(data) != "OggS-stream-body" {
		t.Fatalf("unexpected stream payload: %q", string(data))
	}
	if result.ContentType != "audio/ogg" {
		t.Fatalf("expected audio/ogg content type, got %q", result.ContentType)
	}
	if result.SidecarTranscodeMS != 13 {
		t.Fatalf("expected sidecar transcode timing 13ms, got %d", result.SidecarTranscodeMS)
	}
	if result.FirstAudibleMS != 60 {
		t.Fatalf("expected first audible timing 60ms, got %d", result.FirstAudibleMS)
	}
	if result.InitialLowEnergyFrames != 3 {
		t.Fatalf("expected initial low-energy frames 3, got %d", result.InitialLowEnergyFrames)
	}
	if err := result.Body.Close(); err != nil {
		t.Fatalf("close stream body: %v", err)
	}
	if !bodyClosed {
		t.Fatal("expected closing caller-owned body to close underlying response")
	}
}

func TestSynthClientSynthesizeStreamParsesInitialLowEnergyFramesAsInteger(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Set(synthHeaderInitialLowEnergy, "3.5")
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OggS-stream-body")), Header: headers}, nil
	}))

	result, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
	if err != nil {
		t.Fatalf("SynthesizeStream returned error: %v", err)
	}
	defer result.Body.Close()
	if result.InitialLowEnergyFrames != 0 {
		t.Fatalf("expected fractional frame count to be rejected, got %d", result.InitialLowEnergyFrames)
	}
}

func TestSynthClientSynthesizeStreamKeepsRequestContextAliveUntilCallerClosesBody(t *testing.T) {
	var streamCtx context.Context
	var streamBody *contextBoundReadCloser
	client := NewSynthClient("http://tts-server.local", 50*time.Millisecond, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		streamCtx = req.Context()
		streamBody = &contextBoundReadCloser{ctx: req.Context(), payload: []byte("streaming-data")}
		headers := make(http.Header)
		headers.Set("Content-Type", "audio/ogg")
		return &http.Response{StatusCode: http.StatusOK, Body: streamBody, Header: headers}, nil
	}))

	result, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
	if err != nil {
		t.Fatalf("SynthesizeStream returned error: %v", err)
	}
	if streamCtx == nil {
		t.Fatal("expected request context to be captured")
	}
	if err := streamCtx.Err(); err != nil {
		t.Fatalf("expected stream context to remain alive after return, got %v", err)
	}
	data, readErr := io.ReadAll(result.Body)
	if readErr != nil {
		t.Fatalf("expected streaming body to remain readable after return, got %v", readErr)
	}
	if string(data) != "streaming-data" {
		t.Fatalf("unexpected stream payload: %q", string(data))
	}
	if err := result.Body.Close(); err != nil {
		t.Fatalf("close stream body: %v", err)
	}
	if !streamBody.closed {
		t.Fatal("expected closing wrapper to close underlying body")
	}
	if err := streamCtx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected closing stream body to cancel request context, got %v", err)
	}
}

func TestSynthClientSynthesizeStreamRemainsReadableAfterSetupTimeoutElapses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const synthTimeout = 20 * time.Millisecond
		var streamCtx context.Context
		var streamBody *contextBoundReadCloser
		client := NewSynthClient("http://tts-server.local", synthTimeout, roundTripFunc(func(req *http.Request) (*http.Response, error) {
			streamCtx = req.Context()
			streamBody = &contextBoundReadCloser{ctx: req.Context(), payload: []byte("streaming-data")}
			headers := make(http.Header)
			headers.Set("Content-Type", "audio/ogg")
			return &http.Response{StatusCode: http.StatusOK, Body: streamBody, Header: headers}, nil
		}))

		result, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
		if err != nil {
			t.Fatalf("SynthesizeStream returned error: %v", err)
		}
		if streamCtx == nil {
			t.Fatal("expected request context to be captured")
		}

		time.Sleep(2 * synthTimeout)
		synctest.Wait()

		data, readErr := io.ReadAll(result.Body)
		if readErr != nil {
			t.Fatalf("expected streaming body to remain readable after setup timeout elapsed, got %v", readErr)
		}
		if string(data) != "streaming-data" {
			t.Fatalf("unexpected stream payload: %q", string(data))
		}
		if err := streamCtx.Err(); err != nil {
			t.Fatalf("expected request context to remain alive until caller closes body, got %v", err)
		}
		if err := result.Body.Close(); err != nil {
			t.Fatalf("close stream body: %v", err)
		}
		if !streamBody.closed {
			t.Fatal("expected closing wrapper to close underlying body")
		}
	})
}

func TestSynthClientSynthesizeStreamTimesOutWhileWaitingForInitialResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const synthTimeout = 20 * time.Millisecond
		transportStarted := make(chan struct{})
		stopTransport := make(chan struct{})
		defer close(stopTransport)
		client := NewSynthClient("http://tts-server.local", synthTimeout, roundTripFunc(func(req *http.Request) (*http.Response, error) {
			close(transportStarted)
			select {
			case <-req.Context().Done():
				return nil, req.Context().Err()
			case <-stopTransport:
				return nil, context.Canceled
			}
		}))

		returned := make(chan error, 1)
		go func() {
			_, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
			returned <- err
		}()
		synctest.Wait()
		select {
		case <-transportStarted:
		default:
			t.Fatal("expected stream setup to start the transport")
		}
		select {
		case err := <-returned:
			t.Fatalf("stream setup returned before the deadline: %v", err)
		default:
		}

		time.Sleep(synthTimeout)
		synctest.Wait()
		select {
		case err := <-returned:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected setup timeout to preserve deadline exceeded, got %v", err)
			}
		default:
			t.Fatal("stream setup did not return at the deadline while waiting for the initial response")
		}
	})
}

func TestSynthClientSynthesizeStreamAbandonsHeldTransport(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cancelParent bool
		wantErr      error
	}{
		{name: "setup timeout", wantErr: context.DeadlineExceeded},
		{name: "parent cancellation", cancelParent: true, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const synthTimeout = 20 * time.Millisecond
				transportStarted := make(chan struct{})
				allowResponse := make(chan struct{})
				releaseTransport := sync.OnceFunc(func() { close(allowResponse) })
				defer releaseTransport()
				bodyClosed := make(chan struct{})
				client := NewSynthClient("http://tts-server.local", synthTimeout, roundTripFunc(func(*http.Request) (*http.Response, error) {
					close(transportStarted)
					<-allowResponse
					return &http.Response{
						StatusCode: http.StatusOK,
						Body: &trackingReadCloser{
							Reader:  strings.NewReader("late-stream"),
							onClose: func() { close(bodyClosed) },
						},
						Header: make(http.Header),
					}, nil
				}))

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				returned := make(chan error, 1)
				go func() {
					_, err := client.SynthesizeStream(ctx, SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
					returned <- err
				}()
				synctest.Wait()
				select {
				case <-transportStarted:
				default:
					t.Fatal("expected stream setup to start the transport")
				}
				if !tc.cancelParent {
					time.Sleep(synthTimeout - time.Nanosecond)
					synctest.Wait()
				}
				select {
				case err := <-returned:
					t.Fatalf("stream setup returned before timeout or parent cancellation: %v", err)
				default:
				}

				if tc.cancelParent {
					cancel()
				} else {
					time.Sleep(time.Nanosecond)
				}
				// Wait for cancellation handling without advancing beyond this instant.
				synctest.Wait()
				select {
				case err := <-returned:
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("stream setup while transport is held: got %v, want %v", err, tc.wantErr)
					}
				default:
					t.Fatal("expected stream setup to return while the cancellation-ignoring transport is still held")
				}

				releaseTransport()
				synctest.Wait()
				select {
				case <-bodyClosed:
				default:
					t.Fatal("expected late successful response body to be closed after stream setup returned")
				}
			})
		})
	}
}

func TestSynthClientSynthesizeStreamReturnsHTTPStatusError(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Set(synthHeaderSidecarTranscodeMS, "5")
		return &http.Response{StatusCode: http.StatusConflict, Body: io.NopCloser(strings.NewReader(`{"error":"streaming not supported"}`)), Header: headers}, nil
	}))

	_, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyEdgeFemale, Speed: 1.0})
	if err == nil {
		t.Fatal("expected stream request to fail")
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("expected HTTPStatusError, got %T (%v)", err, err)
	}
	if statusErr.Operation != "synthesize-stream" || statusErr.StatusCode != http.StatusConflict {
		t.Fatalf("unexpected status error: %+v", statusErr)
	}
	if statusErr.SidecarTranscodeMS != 5 {
		t.Fatalf("expected sidecar transcode timing 5ms, got %d", statusErr.SidecarTranscodeMS)
	}
}

func TestSynthClientSynthesizeDefaultsContentTypeToWAVWhenMissing(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return newHTTPResponse(http.StatusOK, "RIFF-WAVE"), nil
	}))

	result, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
	if err != nil {
		t.Fatalf("Synthesize returned error: %v", err)
	}
	if result.ContentType != "audio/wav" {
		t.Fatalf("expected missing content type to default to audio/wav, got %q", result.ContentType)
	}
}

func TestSynthClientSynthesizePostsCanonicalSupportedVoiceKeys(t *testing.T) {
	tests := []struct {
		name     string
		voiceKey string
	}{
		{name: "edge female", voiceKey: VoiceKeyEdgeFemale},
		{name: "edge male", voiceKey: VoiceKeyEdgeMale},
		{name: "gtts ko", voiceKey: VoiceKeyGTTSKo},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotMethod string
			var gotPath string
			var gotBody string
			client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}
				gotMethod = req.Method
				gotPath = req.URL.Path
				gotBody = string(body)
				return newHTTPResponse(http.StatusOK, "RIFF-WAVE"), nil
			}))

			result, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: tt.voiceKey, Speed: 1.0})
			if err != nil {
				t.Fatalf("Synthesize returned error: %v", err)
			}
			if gotMethod != http.MethodPost || gotPath != "/synthesize" {
				t.Fatalf("unexpected request %s %s", gotMethod, gotPath)
			}
			if !strings.Contains(gotBody, `"text":"안녕하세요"`) || !strings.Contains(gotBody, `"voice_key":"`+tt.voiceKey+`"`) || !strings.Contains(gotBody, `"speed":1`) {
				t.Fatalf("unexpected request body: %s", gotBody)
			}
			if string(result.Audio) != "RIFF-WAVE" {
				t.Fatalf("unexpected audio payload: %q", string(result.Audio))
			}
		})
	}
}

func TestSynthClientSynthesize(t *testing.T) {
	TestSynthClientSynthesizePostsExpectedPayload(t)
}

func TestSynthClientSynthesizeUnsupportedVoiceReturnsHTTPStatusError(t *testing.T) {
	const boundedErrorBody = `{"detail":"voice_key must be one of edge-female, edge-male, gtts-ko"}`
	var gotBody string
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		gotBody = string(body)
		return newHTTPResponse(http.StatusBadRequest, boundedErrorBody), nil
	}))

	_, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: "unsupported-key", Speed: 1.0})
	if err == nil {
		t.Fatal("expected synthesize to fail for unsupported voice key")
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("expected HTTPStatusError, got %T (%v)", err, err)
	}
	if statusErr.Operation != "synthesize" || statusErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("unexpected status error: %+v", statusErr)
	}
	if statusErr.Body != boundedErrorBody {
		t.Fatalf("expected bounded error body %q, got %q", boundedErrorBody, statusErr.Body)
	}
	if len(statusErr.Body) > 128 {
		t.Fatalf("expected bounded error body length, got %d bytes", len(statusErr.Body))
	}
	if !strings.Contains(gotBody, `"voice_key":"unsupported-key"`) {
		t.Fatalf("expected unsupported voice key in request body, got %s", gotBody)
	}
}

func TestSynthClientSynthesizeHonorsTimeout(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", 5*time.Millisecond, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}))

	_, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
}

type sequenceHTTPClient struct {
	mux       sync.Mutex
	onRequest func(req *http.Request)
	responses []*http.Response
	index     int
}

func (c *sequenceHTTPClient) Do(req *http.Request) (*http.Response, error) {
	c.mux.Lock()
	defer c.mux.Unlock()
	if c.onRequest != nil {
		c.onRequest(req)
	}
	if len(c.responses) == 0 {
		return newHTTPResponse(http.StatusServiceUnavailable, `{"status":"loading"}`), nil
	}
	if c.index >= len(c.responses) {
		return cloneHTTPResponse(c.responses[len(c.responses)-1]), nil
	}
	resp := cloneHTTPResponse(c.responses[c.index])
	c.index++
	return resp, nil
}

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (f roundTripFunc) Do(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newHTTPResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func cloneHTTPResponse(resp *http.Response) *http.Response {
	if resp == nil {
		return nil
	}
	body := ""
	if resp.Body != nil {
		data, _ := io.ReadAll(resp.Body)
		body = string(data)
		resp.Body = io.NopCloser(strings.NewReader(body))
	}
	return newHTTPResponse(resp.StatusCode, body)
}

type trackingReadCloser struct {
	io.Reader
	onClose func()
}

func (r *trackingReadCloser) Close() error {
	if r != nil && r.onClose != nil {
		r.onClose()
	}
	return nil
}

type contextBoundReadCloser struct {
	ctx     context.Context
	payload []byte
	offset  int
	closed  bool
}

func (r *contextBoundReadCloser) Read(p []byte) (int, error) {
	if r == nil {
		return 0, io.EOF
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.offset >= len(r.payload) {
		return 0, io.EOF
	}
	n := copy(p, r.payload[r.offset:])
	r.offset += n
	return n, nil
}

func (r *contextBoundReadCloser) Close() error {
	if r != nil {
		r.closed = true
	}
	return nil
}
func TestCartesiaErrorEnvelopeContracts(t *testing.T) {
	for code, contract := range cartesiaErrorContracts {
		t.Run(code, func(t *testing.T) {
			body, err := json.Marshal(cartesiaErrorEnvelope{
				Code: code, Error: contract.error, Provider: contract.provider, Retryable: contract.retryable,
				UpstreamStatusClass: contract.upstreamStatusClass, ErrorClass: contract.errorClass, ErrorDetail: contract.error,
			})
			if err != nil {
				t.Fatalf("marshal envelope: %v", err)
			}
			statusErr := newCartesiaHTTPStatusError("readyz", contract.statusCode, body, 0)
			if statusErr.Code != code || statusErr.StatusCode != contract.statusCode || statusErr.Retryable != contract.retryable {
				t.Fatalf("unexpected status error: %+v", statusErr)
			}
			if strings.Contains(statusErr.Body, contract.error) || strings.Contains(statusErr.Error(), contract.error) {
				t.Fatalf("raw provider error leaked: %+v", statusErr)
			}
		})
	}
}

func TestCartesiaErrorEnvelopeRejectsMalformedAndContradictoryResponses(t *testing.T) {
	valid := cartesiaErrorEnvelope{
		Code: "not_configured", Error: "cartesia provider is not configured", Provider: "cartesia",
		Retryable: false, UpstreamStatusClass: "none", ErrorClass: "local_configuration",
		ErrorDetail: "cartesia provider is not configured",
	}
	tests := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"missing field", func(fields map[string]any) { delete(fields, "provider") }},
		{"wrong string type", func(fields map[string]any) { fields["error"] = false }},
		{"wrong bool type", func(fields map[string]any) { fields["retryable"] = "false" }},
		{"error detail mismatch", func(fields map[string]any) { fields["error_detail"] = "different" }},
		{"status mismatch", func(fields map[string]any) {}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body, err := json.Marshal(valid)
			if err != nil {
				t.Fatalf("marshal envelope: %v", err)
			}
			var fields map[string]any
			if err := json.Unmarshal(body, &fields); err != nil {
				t.Fatalf("unmarshal envelope: %v", err)
			}
			tt.mutate(fields)
			body, err = json.Marshal(fields)
			if err != nil {
				t.Fatalf("marshal malformed envelope: %v", err)
			}
			statusCode := http.StatusServiceUnavailable
			if tt.name == "status mismatch" {
				statusCode = http.StatusBadRequest
			}
			statusErr := newCartesiaHTTPStatusError("readyz", statusCode, body, 0)
			if statusErr.Code != "sidecar_contract_invalid" || statusErr.Retryable || !isTerminalReadyError(statusErr) {
				t.Fatalf("expected terminal contract error, got %+v", statusErr)
			}
		})
	}
}
