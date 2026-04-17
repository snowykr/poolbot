package bot

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"poolbot/internal/tts"
)

func TestSynthClientReadyCacheSkipsRepeatedWarmProbe(t *testing.T) {
	cache := newTTSReadinessCache()
	client := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	wrapped := newCachedTTSSynthClient(client, "http://tts-server.local", cache)

	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("first WaitReady returned error: %v", err)
	}
	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("second WaitReady returned error: %v", err)
	}

	waitReadyCalls, _, _, _ := client.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected one ready probe for repeated warm playback, got %d", waitReadyCalls)
	}
}

func TestSynthClientReadyCacheCoalescesConcurrentProbes(t *testing.T) {
	cache := newTTSReadinessCache()
	release := make(chan struct{})
	client := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	client.waitReadyFn = func(_ context.Context, _ string) error {
		<-release
		return nil
	}
	wrapped := newCachedTTSSynthClient(client, "http://tts-server.local", cache)

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo)
		}()
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("coalesced WaitReady returned error: %v", err)
		}
	}
	waitReadyCalls, _, _, _ := client.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected one coalesced ready probe, got %d", waitReadyCalls)
	}
}

func TestSynthClientReadyCacheInvalidatesOnFailure(t *testing.T) {
	cache := newTTSReadinessCache()
	client := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	wrapped := newCachedTTSSynthClient(client, "http://tts-server.local", cache)

	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("first WaitReady returned error: %v", err)
	}
	client.synthErr = errors.New("transport failed")
	if _, err := wrapped.Synthesize(context.Background(), tts.SynthesizeRequest{Text: "안녕", VoiceKey: tts.VoiceKeyGTTSKo}); err == nil {
		t.Fatal("expected synth failure to invalidate readiness cache")
	}
	client.synthErr = nil
	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("second WaitReady returned error: %v", err)
	}

	waitReadyCalls, _, _, _ := client.snapshot()
	if waitReadyCalls != 2 {
		t.Fatalf("expected synth failure to force a fresh ready probe, got %d calls", waitReadyCalls)
	}
}

func TestSynthClientReadyCacheKeepsTerminalClientErrorsOutOfInvalidationPath(t *testing.T) {
	cache := newTTSReadinessCache()
	client := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	wrapped := newCachedTTSSynthClient(client, "http://tts-server.local", cache)

	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("first WaitReady returned error: %v", err)
	}
	client.synthErr = &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: "bad request"}
	if _, err := wrapped.Synthesize(context.Background(), tts.SynthesizeRequest{Text: "안녕", VoiceKey: tts.VoiceKeyGTTSKo}); err == nil {
		t.Fatal("expected synth status error")
	}
	client.synthErr = nil
	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("second WaitReady returned error: %v", err)
	}

	waitReadyCalls, _, _, _ := client.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected terminal 4xx synth error to preserve cached ready state, got %d calls", waitReadyCalls)
	}
}

func TestSynthClientReadyCacheInvalidatesOnStreamingFailure(t *testing.T) {
	cache := newTTSReadinessCache()
	client := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	wrapped := newCachedTTSSynthClient(client, "http://tts-server.local", cache)

	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("first WaitReady returned error: %v", err)
	}
	client.streamErr = errors.New("stream transport failed")
	if _, err := wrapped.SynthesizeStream(context.Background(), tts.SynthesizeRequest{Text: "안녕", VoiceKey: tts.VoiceKeyGTTSKo}); err == nil {
		t.Fatal("expected streaming synth failure to invalidate readiness cache")
	}
	client.streamErr = nil
	if err := wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("second WaitReady returned error: %v", err)
	}

	waitReadyCalls, _, _, _ := client.snapshot()
	if waitReadyCalls != 2 {
		t.Fatalf("expected stream failure to force a fresh ready probe, got %d calls", waitReadyCalls)
	}
}

func TestTTSReadinessCachePurgesExpiredEntries(t *testing.T) {
	base := time.Unix(1700000000, 0)
	cache := newTTSReadinessCache()
	cache.ttl = time.Second
	cache.now = func() time.Time { return base }
	key := ttsReadinessCacheKey("http://tts-server.local", tts.VoiceKeyGTTSKo)
	loaderCalls := 0
	loader := func(context.Context) error {
		loaderCalls++
		return nil
	}

	if err := cache.wait(context.Background(), key, loader); err != nil {
		t.Fatalf("first readiness cache wait returned error: %v", err)
	}
	cache.now = func() time.Time { return base.Add(2 * time.Second) }
	if err := cache.wait(context.Background(), key, loader); err != nil {
		t.Fatalf("second readiness cache wait returned error: %v", err)
	}
	if loaderCalls != 2 {
		t.Fatalf("expected expiry to trigger a fresh readiness probe, got %d calls", loaderCalls)
	}
}
