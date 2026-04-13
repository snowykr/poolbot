package tts

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMeloTTSClientWaitReadyPollsUntilReady(t *testing.T) {
	var gotPath string
	client := NewMeloTTSClient("http://melotts.local", time.Second, &sequenceHTTPClient{
		onRequest: func(req *http.Request) {
			gotPath = req.URL.RequestURI()
		},
		responses: []*http.Response{
			newHTTPResponse(http.StatusServiceUnavailable, `{"status":"loading"}`),
			newHTTPResponse(http.StatusOK, `{"status":"ready"}`),
		},
	})
	client.pollInterval = time.Millisecond

	if err := client.WaitReady(context.Background(), VoiceKeyMeloFemale); err != nil {
		t.Fatalf("WaitReady returned error: %v", err)
	}
	if gotPath != "/readyz?voice_key="+VoiceKeyMeloFemale {
		t.Fatalf("unexpected ready path: %s", gotPath)
	}
}

func TestMeloTTSClientWaitReadyTimesOutAsNotReady(t *testing.T) {
	client := NewMeloTTSClient("http://melotts.local", time.Second, &sequenceHTTPClient{
		responses: []*http.Response{newHTTPResponse(http.StatusServiceUnavailable, `{"status":"loading"}`)},
	})
	client.pollInterval = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err := client.WaitReady(ctx, VoiceKeyMeloFemale)
	if !errors.Is(err, ErrSidecarNotReady) {
		t.Fatalf("expected ErrSidecarNotReady, got %v", err)
	}
}

func TestMeloTTSClientWaitReadyAllowsEdgeVoiceImmediately(t *testing.T) {
	var gotPath string
	client := NewMeloTTSClient("http://melotts.local", time.Second, &sequenceHTTPClient{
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

func TestMeloTTSClientSynthesizePostsExpectedPayload(t *testing.T) {
	var gotMethod string
	var gotPath string
	var gotBody string
	client := NewMeloTTSClient("http://melotts.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		gotMethod = req.Method
		gotPath = req.URL.Path
		gotBody = string(body)
		return newHTTPResponse(http.StatusOK, "RIFF-WAVE"), nil
	}))

	audio, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: "kr-default", Speed: 1.0})
	if err != nil {
		t.Fatalf("Synthesize returned error: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/synthesize" {
		t.Fatalf("unexpected request %s %s", gotMethod, gotPath)
	}
	if !strings.Contains(gotBody, `"text":"안녕하세요"`) || !strings.Contains(gotBody, `"voice_key":"kr-default"`) || !strings.Contains(gotBody, `"speed":1`) {
		t.Fatalf("unexpected request body: %s", gotBody)
	}
	if string(audio) != "RIFF-WAVE" {
		t.Fatalf("unexpected audio payload: %q", string(audio))
	}
}

func TestMeloTTSClientSynthesizePostsCanonicalSupportedVoiceKeys(t *testing.T) {
	tests := []struct {
		name     string
		voiceKey string
	}{
		{name: "edge female", voiceKey: VoiceKeyEdgeFemale},
		{name: "edge male", voiceKey: VoiceKeyEdgeMale},
		{name: "melo female", voiceKey: VoiceKeyMeloFemale},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotMethod string
			var gotPath string
			var gotBody string
			client := NewMeloTTSClient("http://melotts.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}
				gotMethod = req.Method
				gotPath = req.URL.Path
				gotBody = string(body)
				return newHTTPResponse(http.StatusOK, "RIFF-WAVE"), nil
			}))

			audio, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: tt.voiceKey, Speed: 1.0})
			if err != nil {
				t.Fatalf("Synthesize returned error: %v", err)
			}
			if gotMethod != http.MethodPost || gotPath != "/synthesize" {
				t.Fatalf("unexpected request %s %s", gotMethod, gotPath)
			}
			if !strings.Contains(gotBody, `"text":"안녕하세요"`) || !strings.Contains(gotBody, `"voice_key":"`+tt.voiceKey+`"`) || !strings.Contains(gotBody, `"speed":1`) {
				t.Fatalf("unexpected request body: %s", gotBody)
			}
			if string(audio) != "RIFF-WAVE" {
				t.Fatalf("unexpected audio payload: %q", string(audio))
			}
		})
	}
}

func TestMeloTTSClientSynthesize(t *testing.T) {
	TestMeloTTSClientSynthesizePostsExpectedPayload(t)
}

func TestMeloTTSClientSynthesizeUnsupportedVoiceReturnsHTTPStatusError(t *testing.T) {
	const boundedErrorBody = `{"detail":"voice_key must be one of edge-female, edge-male, melo-female"}`
	var gotBody string
	client := NewMeloTTSClient("http://melotts.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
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

func TestMeloTTSClientSynthesizeHonorsTimeout(t *testing.T) {
	client := NewMeloTTSClient("http://melotts.local", 5*time.Millisecond, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}))

	_, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: "kr-default", Speed: 1.0})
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
