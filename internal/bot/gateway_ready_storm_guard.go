package bot

import (
	"strings"
	"sync"
	"time"

	"poolbot/internal/logger"
)

const (
	// gatewayReadyStormWindow is the rolling window used to detect a gateway
	// READY loop. A healthy bot produces one READY per start and occasional
	// reconnects; repeated READY events within this window mean the gateway is
	// re-identifying far too often.
	gatewayReadyStormWindow = 5 * time.Minute
	// gatewayReadyStormThreshold is the maximum number of READY events allowed
	// inside gatewayReadyStormWindow before the gateway is closed.
	gatewayReadyStormThreshold = 10
)

// gatewayReadyStormGuard tracks READY events per Discord bot and trips once a
// bot exceeds the configured threshold inside the rolling window.
type gatewayReadyStormGuard struct {
	mu        sync.Mutex
	window    time.Duration
	threshold int
	now       func() time.Time
	events    map[string][]time.Time
	tripped   map[string]bool
}

func newGatewayReadyStormGuard(window time.Duration, threshold int) *gatewayReadyStormGuard {
	if window <= 0 {
		window = gatewayReadyStormWindow
	}
	if threshold <= 0 {
		threshold = gatewayReadyStormThreshold
	}
	return &gatewayReadyStormGuard{
		window:    window,
		threshold: threshold,
		now:       time.Now,
		events:    map[string][]time.Time{},
		tripped:   map[string]bool{},
	}
}

// Record records one READY event for key and reports the number of events in
// the current window plus whether the storm threshold has been exceeded.
func (g *gatewayReadyStormGuard) Record(key string) (int, bool) {
	if g == nil {
		return 0, false
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return 0, false
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.now()
	cutoff := now.Add(-g.window)
	events := g.events[key]
	first := 0
	for first < len(events) && !events[first].After(cutoff) {
		first++
	}
	events = append(events[first:], now)
	g.events[key] = events

	if g.tripped[key] {
		return len(events), true
	}
	if len(events) > g.threshold {
		g.tripped[key] = true
		return len(events), true
	}
	return len(events), false
}

// Reset clears the recorded events and trip state for key.
func (g *gatewayReadyStormGuard) Reset(key string) {
	if g == nil {
		return
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.events, key)
	delete(g.tripped, key)
}

// closeGatewayOnReadyStorm records a READY event and, when the storm threshold
// is exceeded, closes the bot gateway exactly once. It returns true when the
// caller must stop processing the READY event.
func (b *Bot) closeGatewayOnReadyStorm(botKey string, runtime discordRuntime) bool {
	if b == nil || b.gatewayReadyStormGuard == nil {
		return false
	}
	count, tripped := b.gatewayReadyStormGuard.Record(botKey)
	if !tripped {
		return false
	}

	b.gatewayStormCloseMu.Lock()
	if b.gatewayStormClosed == nil {
		b.gatewayStormClosed = map[string]bool{}
	}
	alreadyClosed := b.gatewayStormClosed[botKey]
	b.gatewayStormClosed[botKey] = true
	b.gatewayStormCloseMu.Unlock()

	logger.Error(
		"event=%q bot=%q readies=%d window=%s action=%q",
		"gateway_ready_storm",
		botKey,
		count,
		gatewayReadyStormWindow,
		"close_gateway",
	)

	if alreadyClosed || runtime == nil {
		return true
	}
	go func() {
		if err := runtime.Close(); err != nil {
			logger.Error(
				"event=%q bot=%q action=%q error=%q",
				"gateway_ready_storm",
				botKey,
				"close_gateway_failed",
				sanitizeMusicLogString(err.Error()),
			)
		}
	}()
	return true
}
