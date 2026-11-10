package bot

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGatewayReadyStormGuardTripsAfterThreshold(t *testing.T) {
	now := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	guard := newGatewayReadyStormGuard(time.Minute, 2)
	guard.now = func() time.Time { return now }

	if count, tripped := guard.Record("main"); tripped || count != 1 {
		t.Fatalf("first READY = (%d, %t), want (1, false)", count, tripped)
	}
	if count, tripped := guard.Record("main"); tripped || count != 2 {
		t.Fatalf("second READY = (%d, %t), want (2, false)", count, tripped)
	}
	if count, tripped := guard.Record("main"); !tripped || count != 3 {
		t.Fatalf("third READY = (%d, %t), want (3, true)", count, tripped)
	}
	if count, tripped := guard.Record("main"); !tripped || count != 4 {
		t.Fatalf("tripped guard must stay tripped, got (%d, %t)", count, tripped)
	}
}

func TestGatewayReadyStormGuardPrunesExpiredEvents(t *testing.T) {
	now := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	guard := newGatewayReadyStormGuard(time.Minute, 2)
	guard.now = func() time.Time { return now }

	guard.Record("main")
	guard.Record("main")
	now = now.Add(2 * time.Minute)

	if count, tripped := guard.Record("main"); tripped || count != 1 {
		t.Fatalf("READY after window = (%d, %t), want (1, false)", count, tripped)
	}
}

func TestGatewayReadyStormGuardResetClearsState(t *testing.T) {
	guard := newGatewayReadyStormGuard(time.Minute, 1)
	guard.Record("main")
	guard.Record("main")
	if _, tripped := guard.Record("main"); !tripped {
		t.Fatal("expected guard to trip")
	}

	guard.Reset("main")
	if count, tripped := guard.Record("main"); tripped || count != 1 {
		t.Fatalf("READY after reset = (%d, %t), want (1, false)", count, tripped)
	}
}

type gatewayStormRuntime struct {
	*stubDiscordRuntime
	closeCalls atomic.Int32
	closeCh    chan struct{}
}

func (r *gatewayStormRuntime) Close() error {
	r.closeCalls.Add(1)
	if r.closeCh != nil {
		select {
		case r.closeCh <- struct{}{}:
		default:
		}
	}
	return nil
}

func TestCloseGatewayOnReadyStormClosesRuntimeOnce(t *testing.T) {
	guard := newGatewayReadyStormGuard(time.Minute, 1)
	runtime := &gatewayStormRuntime{
		stubDiscordRuntime: &stubDiscordRuntime{},
		closeCh:            make(chan struct{}, 1),
	}
	bot := &Bot{
		gatewayReadyStormGuard: guard,
		gatewayStormClosed:     map[string]bool{},
		runtime:                runtime,
	}

	if bot.closeGatewayOnReadyStorm("main", runtime) {
		t.Fatal("first READY must not trip the guard")
	}
	if !bot.closeGatewayOnReadyStorm("main", runtime) {
		t.Fatal("second READY must trip the guard")
	}
	select {
	case <-runtime.closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected runtime close after READY storm")
	}

	if !bot.closeGatewayOnReadyStorm("main", runtime) {
		t.Fatal("tripped guard must keep returning true")
	}
	time.Sleep(50 * time.Millisecond)
	if got := runtime.closeCalls.Load(); got != 1 {
		t.Fatalf("runtime close calls = %d, want 1", got)
	}
}

func TestHandleReadyEventStopsSideEffectsWhenStormTripped(t *testing.T) {
	guard := newGatewayReadyStormGuard(time.Minute, 1)
	guard.threshold = 0
	runtime := &gatewayStormRuntime{
		stubDiscordRuntime: &stubDiscordRuntime{},
		closeCh:            make(chan struct{}, 1),
	}
	bot := &Bot{
		gatewayReadyStormGuard: guard,
		gatewayStormClosed:     map[string]bool{},
		runtime:                runtime,
	}

	bot.handleReadyEvent("poolbot", "1234", 1)

	if got := bot.readyBotUserIDSnapshot(); got != "" {
		t.Fatalf("ready bot user id = %q, want empty after storm trip", got)
	}
	select {
	case <-runtime.closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected runtime close after READY storm")
	}
}

func TestDisgoLoggerIncludesGatewayParseCauseWithoutPayload(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "error", func() {
		disgoLogger := newDisgoLogger("error")
		disgoLogger.Error(
			"error while parsing gateway message",
			slog.Any("err", fmt.Errorf(
				"failed to unmarshal event data: %s: %w",
				`{"secret":"do-not-log"}`,
				errors.New("unknown channel with type 99 received"),
			)),
			slog.String("name", "secret-name"),
		)
	})

	if !strings.Contains(logs, "cause=unknown channel with type 99 received") {
		t.Fatalf("expected gateway parse cause in logs, got:\n%s", logs)
	}
	if strings.Contains(logs, "do-not-log") || strings.Contains(logs, "secret-name") {
		t.Fatalf("expected gateway parse log to redact payload and attrs, got:\n%s", logs)
	}
}
