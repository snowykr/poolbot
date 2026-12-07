package tts

import (
	"context"
	"net/http"
	"testing"
)

func TestSynthClientRecordsProviderAndFallbackHeaders(t *testing.T) {
	tests := []struct {
		name             string
		headers          map[string]string
		wantProvider     string
		wantFallbackFrom string
	}{
		{name: "primary provider", headers: map[string]string{"X-PoolBot-Provider": "edge"}, wantProvider: "edge"},
		{name: "fallback provider", headers: map[string]string{"X-PoolBot-Provider": "gtts", "X-PoolBot-Fallback-From": "edge"}, wantProvider: "gtts", wantFallbackFrom: "edge"},
		{name: "cartesia provider", headers: map[string]string{"X-PoolBot-Provider": "cartesia"}, wantProvider: "cartesia"},
		{name: "case and whitespace are normalised", headers: map[string]string{"X-PoolBot-Provider": " GTTS ", "X-PoolBot-Fallback-From": "Edge"}, wantProvider: "gtts", wantFallbackFrom: "edge"},
		{name: "headers absent", headers: nil},
		{name: "unknown provider is ignored", headers: map[string]string{"X-PoolBot-Provider": "polly", "X-PoolBot-Fallback-From": "edge"}, wantFallbackFrom: "edge"},
		{name: "unknown fallback source is ignored", headers: map[string]string{"X-PoolBot-Provider": "gtts", "X-PoolBot-Fallback-From": "edge; drop table"}, wantProvider: "gtts"},
	}

	for _, tt := range tests {
		t.Run("buffered/"+tt.name, func(t *testing.T) {
			client := newSynthClientAnsweringForTest(http.StatusOK, "RIFF....WAVE", tt.headers)

			resp, err := client.Synthesize(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyEdgeFemale, Speed: 1.0})
			if err != nil {
				t.Fatalf("Synthesize returned error: %v", err)
			}
			if resp.Provider != tt.wantProvider || resp.FallbackFrom != tt.wantFallbackFrom {
				t.Fatalf("expected provider=%q fallback_from=%q, got provider=%q fallback_from=%q", tt.wantProvider, tt.wantFallbackFrom, resp.Provider, resp.FallbackFrom)
			}
		})
		t.Run("stream/"+tt.name, func(t *testing.T) {
			client := newSynthClientAnsweringForTest(http.StatusOK, "OggS", tt.headers)

			resp, err := client.SynthesizeStream(context.Background(), SynthesizeRequest{Text: "안녕하세요", VoiceKey: VoiceKeyGTTSKo, Speed: 1.0})
			if err != nil {
				t.Fatalf("SynthesizeStream returned error: %v", err)
			}
			defer closeResponseBody(resp.Body)
			if resp.Provider != tt.wantProvider || resp.FallbackFrom != tt.wantFallbackFrom {
				t.Fatalf("expected provider=%q fallback_from=%q, got provider=%q fallback_from=%q", tt.wantProvider, tt.wantFallbackFrom, resp.Provider, resp.FallbackFrom)
			}
		})
	}
}
