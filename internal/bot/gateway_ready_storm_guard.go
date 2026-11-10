package bot

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"poolbot/internal/logger"
)

// gatewayReadyStormThreshold is the number of consecutive READY events without
// an intervening RESUMED that indicates a fresh-IDENTIFY loop. A healthy bot
// produces one READY per process start and resumes subsequent reconnects.
const (
	gatewayReadyStormThreshold = 3
	// gatewayReadyStormMaxElapsed prevents rare fresh IDENTIFYs spread over a
	// long period from accumulating into a false positive.
	gatewayReadyStormMaxElapsed = 10 * time.Minute
)

type gatewayReadyStormState struct {
	consecutive  int
	firstReadyAt time.Time
	tripped      bool
}

// gatewayReadyStormGuard tracks consecutive READY events per Discord bot.
// RESUMED resets the counter because it proves the gateway resumed the
// existing session instead of burning another IDENTIFY.
type gatewayReadyStormGuard struct {
	mu        sync.Mutex
	threshold int
	now       func() time.Time
	states    map[string]*gatewayReadyStormState
}

func newGatewayReadyStormGuard(threshold int) *gatewayReadyStormGuard {
	if threshold <= 0 {
		threshold = gatewayReadyStormThreshold
	}
	return &gatewayReadyStormGuard{
		threshold: threshold,
		now:       time.Now,
		states:    map[string]*gatewayReadyStormState{},
	}
}

// RecordReady records one READY event for key and reports the consecutive
// READY count, the elapsed time since the first READY in the streak, and
// whether the storm threshold has been reached.
func (g *gatewayReadyStormGuard) RecordReady(key string) (int, time.Duration, bool) {
	if g == nil {
		return 0, 0, false
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return 0, 0, false
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	state := g.states[key]
	if state == nil {
		state = &gatewayReadyStormState{}
		g.states[key] = state
	}
	if state.tripped {
		return state.consecutive, g.now().Sub(state.firstReadyAt), true
	}

	now := g.now()
	if state.consecutive > 0 && now.Sub(state.firstReadyAt) > gatewayReadyStormMaxElapsed {
		state.consecutive = 0
		state.firstReadyAt = time.Time{}
	}
	state.consecutive++
	if state.consecutive == 1 {
		state.firstReadyAt = now
	}
	if state.consecutive >= g.threshold {
		state.tripped = true
		return state.consecutive, now.Sub(state.firstReadyAt), true
	}
	return state.consecutive, 0, false
}

// RecordResumed resets the consecutive READY streak for key.
func (g *gatewayReadyStormGuard) RecordResumed(key string) {
	if g == nil {
		return
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if state := g.states[key]; state != nil && state.tripped {
		return
	}
	delete(g.states, key)
}

// recordGatewayResumed resets the READY streak after a successful resume.
func (b *Bot) recordGatewayResumed(botKey string) {
	if b == nil || b.gatewayReadyStormGuard == nil {
		return
	}
	b.gatewayReadyStormGuard.RecordResumed(botKey)
}

// closeGatewayOnReadyStorm records a READY event and, when the storm threshold
// is reached, reports a fatal error and shuts the bot down. It returns true
// when the caller must stop processing the READY event.
func (b *Bot) closeGatewayOnReadyStorm(botKey string) bool {
	if b == nil || b.gatewayReadyStormGuard == nil {
		return false
	}

	b.gatewayStormCloseMu.Lock()
	if b.gatewayStormClosed[botKey] {
		b.gatewayStormCloseMu.Unlock()
		return true
	}
	b.gatewayStormCloseMu.Unlock()

	count, elapsed, tripped := b.gatewayReadyStormGuard.RecordReady(botKey)
	if !tripped {
		return false
	}

	b.gatewayStormCloseMu.Lock()
	if b.gatewayStormClosed == nil {
		b.gatewayStormClosed = map[string]bool{}
	}
	if b.gatewayStormClosed[botKey] {
		b.gatewayStormCloseMu.Unlock()
		return true
	}
	b.gatewayStormClosed[botKey] = true
	b.gatewayStormCloseMu.Unlock()

	logger.Error(
		"event=%q bot=%q readies=%d elapsed=%s action=%q",
		"gateway_ready_storm",
		botKey,
		count,
		elapsed,
		"terminate",
	)

	// The terminal action is process exit: reportFatal wakes the main
	// orchestration select and Stop closes both runtimes. Closing only the
	// gateway is not sufficient because disgo's reconnect goroutine is not
	// cancelled by Client.Close.
	stormErr := fmt.Errorf(
		"gateway READY storm detected for %s bot: %d consecutive READY events within %s",
		botKey,
		count,
		elapsed,
	)
	b.reportFatal(stormErr)
	go b.Stop()
	return true
}
