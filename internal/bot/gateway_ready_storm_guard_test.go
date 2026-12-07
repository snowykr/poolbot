package bot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func TestGatewayReadyStormGuardTripsAfterConsecutiveReadies(t *testing.T) {
	now := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	guard := newGatewayReadyStormGuard(3)
	guard.now = func() time.Time { return now }

	if count, _, tripped := guard.RecordReady("main"); tripped || count != 1 {
		t.Fatalf("first READY = (%d, %t), want (1, false)", count, tripped)
	}
	now = now.Add(30 * time.Second)
	if count, _, tripped := guard.RecordReady("main"); tripped || count != 2 {
		t.Fatalf("second READY = (%d, %t), want (2, false)", count, tripped)
	}
	now = now.Add(30 * time.Second)
	if count, elapsed, tripped := guard.RecordReady("main"); !tripped || count != 3 || elapsed != time.Minute {
		t.Fatalf("third READY = (%d, %s, %t), want (3, 1m0s, true)", count, elapsed, tripped)
	}
}

func TestGatewayReadyStormGuardResumedResetsStreak(t *testing.T) {
	guard := newGatewayReadyStormGuard(3)
	guard.RecordReady("main")
	guard.RecordReady("main")
	guard.RecordResumed("main")

	if count, _, tripped := guard.RecordReady("main"); tripped || count != 1 {
		t.Fatalf("READY after RESUMED = (%d, %t), want (1, false)", count, tripped)
	}
}

func TestGatewayReadyStormGuardResetsSlowAccumulation(t *testing.T) {
	now := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	guard := newGatewayReadyStormGuard(3)
	guard.now = func() time.Time { return now }

	guard.RecordReady("main")
	now = now.Add(gatewayReadyStormMaxElapsed + time.Second)

	if count, _, tripped := guard.RecordReady("main"); tripped || count != 1 {
		t.Fatalf("slow READY = (%d, %t), want (1, false)", count, tripped)
	}
}

func TestGatewayReadyStormGuardStaysTripped(t *testing.T) {
	guard := newGatewayReadyStormGuard(2)
	guard.RecordReady("main")
	if _, _, tripped := guard.RecordReady("main"); !tripped {
		t.Fatal("expected guard to trip")
	}
	guard.RecordResumed("main")
	if count, _, tripped := guard.RecordReady("main"); !tripped || count != 2 {
		t.Fatalf("tripped guard after RESUMED = (%d, %t), want (2, true)", count, tripped)
	}
}

type gatewayStormRuntime struct {
	*stubDiscordRuntime
	closeCalls atomic.Int32
	closeCh    chan struct{}
}

func (r *gatewayStormRuntime) Close(context.Context) error {
	r.closeCalls.Add(1)
	if r.closeCh != nil {
		select {
		case r.closeCh <- struct{}{}:
		default:
		}
	}
	return nil
}

func TestCloseGatewayOnReadyStormReportsFatalAndStops(t *testing.T) {
	runtime := &gatewayStormRuntime{
		stubDiscordRuntime: &stubDiscordRuntime{},
		closeCh:            make(chan struct{}, 1),
	}
	bot := newTestBot()
	bot.gatewayReadyStormGuard = newGatewayReadyStormGuard(2)
	bot.gatewayStormClosed = map[string]bool{}
	bot.fatalCh = make(chan error, 1)
	bot.runtime = runtime

	if bot.closeGatewayOnReadyStorm("main") {
		t.Fatal("first READY must not trip the guard")
	}
	if !bot.closeGatewayOnReadyStorm("main") {
		t.Fatal("second READY must trip the guard")
	}

	select {
	case err := <-bot.FatalErrors():
		if err == nil || !strings.Contains(err.Error(), "gateway READY storm detected") {
			t.Fatalf("fatal error = %v, want gateway READY storm", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected fatal error after READY storm")
	}
	select {
	case <-runtime.closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected runtime close after READY storm")
	}
}

func TestHandleReadyEventStopsSideEffectsWhenStormTripped(t *testing.T) {
	runtime := &gatewayStormRuntime{
		stubDiscordRuntime: &stubDiscordRuntime{},
		closeCh:            make(chan struct{}, 1),
	}
	bot := newTestBot()
	bot.gatewayReadyStormGuard = newGatewayReadyStormGuard(1)
	bot.gatewayStormClosed = map[string]bool{}
	bot.fatalCh = make(chan error, 1)
	bot.runtime = runtime

	bot.handleReadyEvent("poolbot", "1234", 1)

	if got := bot.readyBotUserIDSnapshot(); got != "" {
		t.Fatalf("ready bot user id = %q, want empty after storm trip", got)
	}
	select {
	case err := <-bot.FatalErrors():
		if err == nil || !strings.Contains(err.Error(), "gateway READY storm detected") {
			t.Fatalf("fatal error = %v, want gateway READY storm", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected fatal error after READY storm")
	}
	select {
	case <-runtime.closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected runtime close after READY storm")
	}
}

func TestHandleMusicReadyEventStopsSideEffectsWhenStormTripped(t *testing.T) {
	runtime := &gatewayStormRuntime{
		stubDiscordRuntime: &stubDiscordRuntime{},
		closeCh:            make(chan struct{}, 1),
	}
	bot := newTestBot()
	bot.gatewayReadyStormGuard = newGatewayReadyStormGuard(1)
	bot.gatewayStormClosed = map[string]bool{}
	bot.fatalCh = make(chan error, 1)
	bot.runtime = runtime
	bot.musicRuntime = nil

	bot.handleMusicReadyEvent("poolbot-music", "5678", 1)

	if got := bot.readyMusicBotUserIDSnapshot(); got != "" {
		t.Fatalf("ready music bot user id = %q, want empty after storm trip", got)
	}
	select {
	case err := <-bot.FatalErrors():
		if err == nil || !strings.Contains(err.Error(), "gateway READY storm detected") {
			t.Fatalf("fatal error = %v, want gateway READY storm", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected fatal error after READY storm")
	}
	select {
	case <-runtime.closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected runtime close after READY storm")
	}
}

func TestDiscordGatewayParseErrorCauseTruncatesOnRuneBoundary(t *testing.T) {
	record := slog.NewRecord(time.Time{}, slog.LevelError, "error while parsing gateway message", 0)
	record.AddAttrs(slog.Any("err", errors.New(strings.Repeat("가", 300))))

	cause := discordGatewayParseErrorCause(record)
	if cause == "" {
		t.Fatal("expected non-empty cause")
	}
	if !utf8.ValidString(cause) {
		t.Fatalf("expected valid UTF-8 cause, got %q", cause)
	}
	if runes := []rune(cause); len(runes) > 203 {
		t.Fatalf("expected cause bounded to 203 runes, got %d", len(runes))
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

	if !strings.Contains(logs, `cause="unknown channel with type 99 received"`) {
		t.Fatalf("expected gateway parse cause in logs, got:\n%s", logs)
	}
	if strings.Contains(logs, "do-not-log") || strings.Contains(logs, "secret-name") {
		t.Fatalf("expected gateway parse log to redact payload and attrs, got:\n%s", logs)
	}
}
