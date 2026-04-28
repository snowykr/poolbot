package bot

import (
	"context"
	"errors"
	"strings"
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

func TestSynthClientReadyCacheProbeIgnoresInitiatorCancellationForOtherWaiters(t *testing.T) {
	cache := newTTSReadinessCache()
	cache.probeTimeout = time.Second
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	client := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	client.waitReadyFn = func(ctx context.Context, _ string) error {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	wrapped := newCachedTTSSynthClient(client, "http://tts-server.local", cache)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 2)
	go func() {
		errCh <- wrapped.WaitReady(ctx, tts.VoiceKeyGTTSKo)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for coalesced readiness probe to start")
	}
	go func() {
		errCh <- wrapped.WaitReady(context.Background(), tts.VoiceKeyGTTSKo)
	}()
	cancel()
	close(release)

	firstErr := <-errCh
	secondErr := <-errCh
	if !errors.Is(firstErr, context.Canceled) && !errors.Is(secondErr, context.Canceled) {
		t.Fatalf("expected one waiter to observe its own cancellation, got %v and %v", firstErr, secondErr)
	}
	if firstErr != nil && secondErr != nil {
		t.Fatalf("expected non-canceled waiter to succeed, got %v and %v", firstErr, secondErr)
	}
	waitReadyCalls, _, _, _ := client.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected one shared ready probe despite initiator cancellation, got %d", waitReadyCalls)
	}
}

func TestTTSReadinessCacheRecoversLoaderPanicAndAllowsRetry(t *testing.T) {
	cache := newTTSReadinessCache()
	key := ttsReadinessCacheKey("http://tts-server.local", tts.VoiceKeyGTTSKo)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := cache.wait(ctx, key, func(context.Context) error {
		panic(context.Canceled)
	})
	if err == nil || !strings.Contains(err.Error(), "tts readiness loader panicked") {
		t.Fatalf("expected recovered readiness loader panic error, got %v", err)
	}
	if !errors.Is(err, errTTSPanicRecovered) {
		t.Fatalf("expected recovered readiness loader panic to wrap panic sentinel, got %v", err)
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("expected recovered readiness loader panic not to unwrap panic payload as cancellation, got %v", err)
	}

	cache.mu.Lock()
	_, inflight := cache.inflight[key]
	_, cached := cache.entries[key]
	cache.mu.Unlock()
	if inflight {
		t.Fatal("expected panicked readiness probe to clear inflight entry")
	}
	if cached {
		t.Fatal("expected panicked readiness probe not to populate ready cache")
	}

	retryCalls := 0
	if err := cache.wait(context.Background(), key, func(context.Context) error {
		retryCalls++
		return nil
	}); err != nil {
		t.Fatalf("retry after recovered readiness loader panic returned error: %v", err)
	}
	if retryCalls != 1 {
		t.Fatalf("expected retry after recovered panic to run a fresh loader, got %d calls", retryCalls)
	}
}

func TestTTSReadinessCacheRecoversLoaderPanicForCoalescedWaiters(t *testing.T) {
	cache := newTTSReadinessCache()
	key := ttsReadinessCacheKey("http://tts-server.local", tts.VoiceKeyGTTSKo)
	started := make(chan struct{})
	release := make(chan struct{})
	firstErr := make(chan error, 1)

	go func() {
		firstErr <- cache.wait(context.Background(), key, func(context.Context) error {
			close(started)
			<-release
			panic("probe exploded")
		})
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for readiness probe to start")
	}

	cache.mu.Lock()
	probe := cache.inflight[key]
	cache.mu.Unlock()
	if probe == nil {
		t.Fatal("expected readiness probe to be inflight")
	}

	secondErr := make(chan error, 1)
	go func() {
		secondErr <- waitForTTSReadinessProbe(context.Background(), probe)
	}()
	close(release)

	for name, errCh := range map[string]<-chan error{"first": firstErr, "second": secondErr} {
		select {
		case err := <-errCh:
			if err == nil || !errors.Is(err, errTTSPanicRecovered) {
				t.Fatalf("expected %s waiter to receive recovered panic error, got %v", name, err)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for %s coalesced waiter after recovered panic", name)
		}
	}

	cache.mu.Lock()
	_, inflight := cache.inflight[key]
	cache.mu.Unlock()
	if inflight {
		t.Fatal("expected recovered coalesced panic to clear inflight entry")
	}
}

func TestSynthClientReadyCacheWaitReadyNormalizesNilContext(t *testing.T) {
	cache := newTTSReadinessCache()
	client := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	wrapped := newCachedTTSSynthClient(client, "http://tts-server.local", cache)
	var nilCtx context.Context

	if err := wrapped.WaitReady(nilCtx, tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("WaitReady returned error for nil context: %v", err)
	}
	waitReadyCalls, _, _, _ := client.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected nil context to still issue one ready probe, got %d", waitReadyCalls)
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

func TestTTSReadinessCacheWaitAllowsNilLoader(t *testing.T) {
	cache := newTTSReadinessCache()
	if err := cache.wait(context.Background(), "", nil); err != nil {
		t.Fatalf("expected nil loader with blank key to be ignored, got %v", err)
	}
}

func TestTTSReadinessCacheWaitIgnoresWhitespaceKeyWithoutLoading(t *testing.T) {
	cache := newTTSReadinessCache()
	called := false

	err := cache.wait(context.Background(), " \t\n ", func(context.Context) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("expected whitespace-only key to be ignored, got %v", err)
	}
	if called {
		t.Fatal("expected whitespace-only key to skip loader")
	}
}

func TestTTSReadinessCacheWaitRejectsNilLoaderForNonEmptyKey(t *testing.T) {
	cache := newTTSReadinessCache()
	key := ttsReadinessCacheKey("http://tts-server.local", tts.VoiceKeyGTTSKo)

	err := cache.wait(context.Background(), key, nil)
	if err == nil {
		t.Fatal("expected nil loader with non-empty key to return an error")
	}
	if !strings.Contains(err.Error(), "tts readiness loader is nil") {
		t.Fatalf("expected nil loader error, got %v", err)
	}
}

func TestTTSReadinessCacheWaitWithoutCacheRunsLoader(t *testing.T) {
	var cache *ttsReadinessCache
	key := ttsReadinessCacheKey("http://tts-server.local", tts.VoiceKeyGTTSKo)
	called := false

	err := cache.wait(context.Background(), key, func(context.Context) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("expected nil cache to run loader without error, got %v", err)
	}
	if !called {
		t.Fatal("expected nil cache to run loader")
	}
}
