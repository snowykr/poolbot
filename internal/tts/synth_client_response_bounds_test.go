package tts

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

func TestSynthClientSynthesizeWrapsBodyReadErrorAsTransport(t *testing.T) {
	bodyErr := errors.New("unexpected EOF from sidecar")
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(iotest.ErrReader(bodyErr)), Header: make(http.Header)}, nil
	}))

	_, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyEdgeFemale, Speed: 1.0})
	if !errors.Is(err, ErrSynthTransport) {
		t.Fatalf("expected body read failure to carry the synth transport sentinel, got %v", err)
	}
	if !errors.Is(err, bodyErr) {
		t.Fatalf("expected body read failure to keep its cause, got %v", err)
	}
}

func TestSynthClientSynthesizeBoundsResponseBodies(t *testing.T) {
	const audioLimit = 8
	tests := []struct {
		name          string
		status        int
		bodyBytes     int
		wantErr       error
		wantAudio     int
		wantErrorBody int
	}{
		{name: "audio at the limit is returned whole", status: http.StatusOK, bodyBytes: audioLimit, wantAudio: audioLimit},
		{name: "audio over the limit is rejected instead of truncated", status: http.StatusOK, bodyBytes: audioLimit + 1, wantErr: ErrSynthResponseTooLarge},
		{name: "error body over the limit is truncated", status: http.StatusInternalServerError, bodyBytes: synthErrorResponseMaxBytes + 512, wantErrorBody: synthErrorResponseMaxBytes},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(*http.Request) (*http.Response, error) {
				return newHTTPResponse(tt.status, strings.Repeat("a", tt.bodyBytes)), nil
			}))
			client.maxAudioResponseBytes = audioLimit

			resp, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyEdgeFemale, Speed: 1.0})
			switch {
			case tt.wantErr != nil:
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("expected %v, got resp=%v err=%v", tt.wantErr, resp, err)
				}
			case tt.wantErrorBody > 0:
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) {
					t.Fatalf("expected HTTPStatusError, got %T (%v)", err, err)
				}
				if len(statusErr.Body) != tt.wantErrorBody {
					t.Fatalf("expected error body bounded to %d bytes, got %d", tt.wantErrorBody, len(statusErr.Body))
				}
			default:
				if err != nil {
					t.Fatalf("Synthesize returned error: %v", err)
				}
				if len(resp.Audio) != tt.wantAudio {
					t.Fatalf("expected %d audio bytes, got %d", tt.wantAudio, len(resp.Audio))
				}
			}
		})
	}
}

func TestSynthClientSynthesizeStreamBoundsErrorBodyRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const synthTimeout = 20 * time.Millisecond
		reader, sidecar := io.Pipe()
		// Release the blocked read on failure even if the client never closes the body.
		defer func() { _ = sidecar.Close() }()
		body := &readSignalingPipeBody{PipeReader: reader, started: make(chan struct{})}
		client := NewSynthClient("http://tts-server.local", synthTimeout, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: body, Header: make(http.Header)}, nil
		}))

		result := make(chan error, 1)
		go func() {
			_, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyEdgeFemale, Speed: 1.0})
			result <- err
		}()

		synctest.Wait()
		select {
		case <-body.started:
		default:
			t.Fatal("expected the stream error body read to start")
		}

		time.Sleep(synthTimeout - time.Nanosecond)
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("stalled error body read finished before the deadline: %v", err)
		default:
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected a stalled error body to end with a deadline error, got %v", err)
			}
		default:
			t.Fatal("stalled error body read did not finish at the deadline")
		}
	})
}

type readSignalingPipeBody struct {
	*io.PipeReader
	started chan struct{}
	once    sync.Once
}

func (b *readSignalingPipeBody) Read(p []byte) (int, error) {
	b.once.Do(func() { close(b.started) })
	return b.PipeReader.Read(p)
}

func TestSynthClientWaitReadyReusesConnectionAfterReadyResponse(t *testing.T) {
	var newConnections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"status":"ready","voice_key":"edge-female"}`)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConnections.Add(1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	client := NewSynthClient(server.URL, time.Second, server.Client())

	for range 3 {
		if err := client.WaitReady(context.Background(), VoiceKeyEdgeFemale); err != nil {
			t.Fatalf("WaitReady returned error: %v", err)
		}
	}
	if got := newConnections.Load(); got != 1 {
		t.Fatalf("expected ready polls to reuse one connection, got %d connections", got)
	}
}
