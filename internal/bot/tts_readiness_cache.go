package bot

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"poolbot/internal/tts"
)

const (
	ttsReadyCacheTTL        = 60 * time.Second
	ttsReadyCacheMaxEntries = 256
	ttsReadyProbeTimeout    = 60 * time.Second
)

type ttsReadinessCacheEntry struct {
	expiresAt time.Time
	seq       uint64
}

type ttsReadinessProbe struct {
	done chan struct{}
	err  error
}

type ttsReadinessCache struct {
	mu           sync.Mutex
	entries      map[string]ttsReadinessCacheEntry
	inflight     map[string]*ttsReadinessProbe
	ttl          time.Duration
	maxEntries   int
	probeTimeout time.Duration
	now          func() time.Time
	sequenceNum  uint64
}

type cachedTTSSynthClient struct {
	base           ttsSynthClient
	baseURL        string
	readinessCache *ttsReadinessCache
}

func newTTSReadinessCache() *ttsReadinessCache {
	return &ttsReadinessCache{
		entries:      make(map[string]ttsReadinessCacheEntry),
		inflight:     make(map[string]*ttsReadinessProbe),
		ttl:          ttsReadyCacheTTL,
		maxEntries:   ttsReadyCacheMaxEntries,
		probeTimeout: ttsReadyProbeTimeout,
		now:          time.Now,
	}
}

func newCachedTTSSynthClient(base ttsSynthClient, baseURL string, readinessCache *ttsReadinessCache) ttsSynthClient {
	if base == nil {
		return nil
	}
	if readinessCache == nil {
		return base
	}
	return &cachedTTSSynthClient{base: base, baseURL: strings.TrimSpace(baseURL), readinessCache: readinessCache}
}

func (c *cachedTTSSynthClient) WaitReady(ctx context.Context, voiceKey string) error {
	if c == nil || c.base == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := ttsReadinessCacheKey(c.baseURL, voiceKey)
	if c.readinessCache == nil || key == "" {
		return c.base.WaitReady(ctx, voiceKey)
	}
	return c.readinessCache.wait(ctx, key, func(waitCtx context.Context) error {
		return c.base.WaitReady(waitCtx, voiceKey)
	})
}

func (c *cachedTTSSynthClient) Synthesize(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeResponse, error) {
	if c == nil || c.base == nil {
		return nil, nil
	}
	resp, err := c.base.Synthesize(ctx, req)
	if err == nil {
		return resp, nil
	}
	c.invalidateOnSynthError(req.VoiceKey, err)
	return nil, err
}

func (c *cachedTTSSynthClient) SynthesizeStream(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
	if c == nil || c.base == nil {
		return nil, nil
	}
	resp, err := c.base.SynthesizeStream(ctx, req)
	if err == nil {
		return resp, nil
	}
	c.invalidateOnSynthError(req.VoiceKey, err)
	return nil, err
}

func (c *cachedTTSSynthClient) invalidateOnSynthError(voiceKey string, err error) {
	if c == nil || c.readinessCache == nil || err == nil {
		return
	}
	key := ttsReadinessCacheKey(c.baseURL, voiceKey)
	var statusErr *tts.HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode >= 500 {
		c.readinessCache.invalidate(key)
	}
}

func ttsReadinessCacheKey(baseURL, voiceKey string) string {
	baseURL = strings.TrimSpace(baseURL)
	voiceKey = strings.TrimSpace(voiceKey)
	if baseURL == "" || voiceKey == "" {
		return ""
	}
	return baseURL + "\x00" + voiceKey
}

func (c *ttsReadinessCache) wait(ctx context.Context, key string, loader func(context.Context) error) error {
	key = strings.TrimSpace(key)
	if key == "" {
		return nil
	}
	if loader == nil {
		return errors.New("tts readiness loader is nil")
	}
	if c == nil {
		return loader(ctx)
	}
	now := c.currentTime()
	c.mu.Lock()
	c.purgeExpiredLocked(now)
	if entry, ok := c.entries[key]; ok && entry.expiresAt.After(now) {
		c.mu.Unlock()
		return nil
	}
	if probe, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		return waitForTTSReadinessProbe(ctx, probe)
	}
	probe := &ttsReadinessProbe{done: make(chan struct{})}
	c.inflight[key] = probe
	c.mu.Unlock()

	probeCtx := context.Background()
	probeCancel := func() {}
	if c.probeTimeout > 0 {
		probeCtx, probeCancel = context.WithTimeout(context.Background(), c.probeTimeout)
	}
	go func() {
		defer probeCancel()
		var err error
		defer func() {
			now := c.currentTime()
			c.mu.Lock()
			delete(c.inflight, key)
			if err == nil {
				c.sequenceNum++
				c.entries[key] = ttsReadinessCacheEntry{expiresAt: now.Add(c.ttl), seq: c.sequenceNum}
				c.evictOverflowLocked()
			}
			probe.err = err
			close(probe.done)
			c.mu.Unlock()
		}()
		err = runTTSAsyncWithPanicRecovery("tts readiness loader panicked", func() error {
			return loader(probeCtx)
		})
	}()
	return waitForTTSReadinessProbe(ctx, probe)
}

func waitForTTSReadinessProbe(ctx context.Context, probe *ttsReadinessProbe) error {
	if probe == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-probe.done:
		return probe.err
	}
}

func (c *ttsReadinessCache) invalidate(key string) {
	if c == nil || strings.TrimSpace(key) == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
}

func (c *ttsReadinessCache) currentTime() time.Time {
	if c != nil && c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *ttsReadinessCache) purgeExpiredLocked(now time.Time) {
	for key, entry := range c.entries {
		if !entry.expiresAt.After(now) {
			delete(c.entries, key)
		}
	}
}

func (c *ttsReadinessCache) evictOverflowLocked() {
	if c.maxEntries <= 0 {
		c.entries = map[string]ttsReadinessCacheEntry{}
		return
	}
	for len(c.entries) > c.maxEntries {
		oldestKey := ""
		var oldestSeq uint64
		for key, entry := range c.entries {
			if oldestKey == "" || entry.seq < oldestSeq {
				oldestKey = key
				oldestSeq = entry.seq
			}
		}
		if oldestKey == "" {
			return
		}
		delete(c.entries, oldestKey)
	}
}
