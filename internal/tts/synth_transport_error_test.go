package tts

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestSynthClientSynthesizeWrapsTransportErrors(t *testing.T) {
	client := NewSynthClient("http://tts-server.local", time.Second, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New("read: connection reset by peer")
	}))

	_, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyEdgeFemale, Speed: 1.0})
	if !errors.Is(err, ErrSynthTransport) {
		t.Fatalf("expected synth transport sentinel, got %v", err)
	}
}
