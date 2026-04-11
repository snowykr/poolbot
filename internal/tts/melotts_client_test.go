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
	client := NewMeloTTSClient("http://melotts.local", time.Second, &sequenceHTTPClient{
		responses: []*http.Response{
			newHTTPResponse(http.StatusServiceUnavailable, `{"status":"loading"}`),
			newHTTPResponse(http.StatusOK, `{"status":"ready"}`),
		},
	})
	client.pollInterval = time.Millisecond

	if err := client.WaitReady(context.Background()); err != nil {
		t.Fatalf("WaitReady returned error: %v", err)
	}
}

func TestMeloTTSClientWaitReadyTimesOutAsNotReady(t *testing.T) {
	client := NewMeloTTSClient("http://melotts.local", time.Second, &sequenceHTTPClient{
		responses: []*http.Response{newHTTPResponse(http.StatusServiceUnavailable, `{"status":"loading"}`)},
	})
	client.pollInterval = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err := client.WaitReady(ctx)
	if !errors.Is(err, ErrSidecarNotReady) {
		t.Fatalf("expected ErrSidecarNotReady, got %v", err)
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

func TestMeloTTSClientSynthesize(t *testing.T) {
	TestMeloTTSClientSynthesizePostsExpectedPayload(t)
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
	responses []*http.Response
	index     int
}

func (c *sequenceHTTPClient) Do(*http.Request) (*http.Response, error) {
	c.mux.Lock()
	defer c.mux.Unlock()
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
