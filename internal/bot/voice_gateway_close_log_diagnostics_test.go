package bot

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestGatewayCloseDiagnosticsObservedFromDisgoReconnectLog(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	logs := captureBotLogsAtLevel(t, "info", func() {
		handler := poolbotDisgoLogHandler{
			minLevel:                  slog.LevelWarn,
			voiceGatewayCloseObserver: b.logVoiceGatewayCloseDiagnosticsFromDependencyLog,
		}
		record := slog.NewRecord(time.Now(), slog.LevelWarn, "voice gateway close received", 0)
		record.AddAttrs(
			slog.Bool("reconnect", true),
			slog.Int("code", 4015),
			slog.String("error", "server crashed"),
		)

		if err := handler.Handle(context.Background(), record); err != nil {
			t.Fatalf("dependency log handler returned error: %v", err)
		}
	})

	requireLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="tts"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="tts-voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	requireLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="music"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="music-voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	requireGatewayDiagnosticsPrivacy(t, logs)
	if strings.Contains(logs, "server crashed") {
		t.Fatalf("expected reconnect close log handling to avoid raw disgo close error text, got logs:\n%s", logs)
	}
}

func TestGatewayCloseDiagnosticsObservedFromPrimaryDisgoReconnectLog(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	logs := captureBotLogsAtLevel(t, "info", func() {
		handler := poolbotDisgoLogHandler{
			minLevel:                  slog.LevelWarn,
			voiceGatewayCloseObserver: b.logVoiceGatewayCloseDiagnosticsFromDependencyLog,
		}
		record := slog.NewRecord(time.Now(), slog.LevelWarn, "gateway close received", 0)
		record.AddAttrs(
			slog.Bool("reconnect", true),
			slog.Int("code", 4015),
			slog.String("error", "server crashed"),
		)

		if err := handler.Handle(context.Background(), record); err != nil {
			t.Fatalf("dependency log handler returned error: %v", err)
		}
	})

	requireLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="tts"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="tts-voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	requireLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="music"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="music-voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	requireGatewayDiagnosticsPrivacy(t, logs)
	if strings.Contains(logs, "server crashed") {
		t.Fatalf("expected primary reconnect close log handling to avoid raw disgo close error text, got logs:\n%s", logs)
	}
}

func TestGatewayCloseDiagnosticsObservedFromDisgoReconnectLogAtErrorLevelSuppressesDependencyLine(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	logs := captureBotLogsAtLevel(t, "info", func() {
		handler := poolbotDisgoLogHandler{
			minLevel:                  slog.LevelError,
			voiceGatewayCloseObserver: b.logVoiceGatewayCloseDiagnosticsFromDependencyLog,
		}
		disgoLog := slog.New(handler)
		disgoLog.LogAttrs(
			context.Background(),
			slog.LevelWarn,
			"voice gateway close received",
			slog.Bool("reconnect", true),
			slog.Int("code", 4015),
			slog.String("error", "server crashed"),
		)
	})

	requireLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="tts"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="tts-voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	requireLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="music"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="music-voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	requireGatewayDiagnosticsPrivacy(t, logs)
	if strings.Contains(logs, "disgo[warn] voice gateway close received") {
		t.Fatalf("expected warn-level dependency close log to remain suppressed at error level, got logs:\n%s", logs)
	}
	if strings.Contains(logs, "server crashed") {
		t.Fatalf("expected error-level reconnect close handling to avoid raw disgo close error text, got logs:\n%s", logs)
	}
}

func TestGatewayCloseDependencyLogSuppressesUnsafeCloseAttrs(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "info", func() {
		handler := poolbotDisgoLogHandler{minLevel: slog.LevelWarn}
		disgoLog := slog.New(handler).With(
			slog.String("session", "private https://voice.example/session?token=SECRET"),
		)

		disgoLog.LogAttrs(
			context.Background(),
			slog.LevelWarn,
			"gateway close received",
			slog.Bool("reconnect", true),
			slog.Int("code", 4015),
			slog.String("detail", "raw close detail /tmp/poolbot/voice.sock token=SECRET"),
		)
	})

	for _, leaked := range []string{"token=SECRET", "voice.example/session", "/tmp/poolbot/voice.sock", "raw close detail", "detail="} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected dependency close log to suppress unsafe attr %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{"disgo[warn] gateway close received", "reconnect=true", "code=4015"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in sanitized dependency close log, got logs:\n%s", want, logs)
		}
	}
}

func TestDisgoLoggerPreservesSanitizedNonCloseDependencyMessage(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "info", func() {
		disgoLog := slog.New(poolbotDisgoLogHandler{minLevel: slog.LevelDebug})

		disgoLog.Warn("voice dependency user user-123 opened session raw prose token=SECRET https://voice.example/session/abc")
	})

	if !strings.Contains(logs, "disgo[warn] voice dependency opened session") {
		t.Fatalf("expected unsafe non-close dependency message to keep sanitized operator detail, got logs:\n%s", logs)
	}
	for _, leaked := range []string{"user-123", "raw prose", "token=SECRET", "voice.example/session", "session/abc"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected unsafe non-close dependency message to suppress %q, got logs:\n%s", leaked, logs)
		}
	}
}
