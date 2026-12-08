package bot

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/disgoorg/disgo"
	botlogger "poolbot/internal/logger"
)

func TestShouldSuppressDiscordLogSuppressesLowValueInfoNoise(t *testing.T) {
	tests := []struct {
		name     string
		level    int
		message  string
		expected bool
	}{
		{name: "suppress called info", level: discordLogInformational, message: "called", expected: true},
		{name: "suppress done info", level: discordLogInformational, message: "done", expected: true},
		{name: "suppress exiting info", level: discordLogInformational, message: "exiting", expected: true},
		{name: "suppress voice channel start time update warning", level: discordLogWarning, message: "unknown event: Op: 0, Seq: 14, Type: VOICE_CHANNEL_START_TIME_UPDATE, Data: {\"voice_start_time\":null}", expected: true},
		{name: "suppress voice channel status update warning", level: discordLogWarning, message: "unknown event: Op: 0, Seq: 15, Type: VOICE_CHANNEL_STATUS_UPDATE, Data: {\"status\":null}", expected: true},
		{name: "keep other unknown event warnings", level: discordLogWarning, message: "unknown event: Op: 0, Seq: 16, Type: SOME_FUTURE_EVENT, Data: {}", expected: false},
		{name: "keep informative voice log", level: discordLogInformational, message: "connecting to voice endpoint wss://example.discord.media", expected: false},
		{name: "keep debug logs untouched", level: discordLogDebug, message: "called", expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldSuppressDiscordGatewayLog(tt.level, tt.message); got != tt.expected {
				t.Fatalf("shouldSuppressDiscordGatewayLog(%d, %q) = %t, want %t", tt.level, tt.message, got, tt.expected)
			}
		})
	}
}

func TestDisgoLoggerRespectsConfiguredLevel(t *testing.T) {
	tests := []struct {
		name         string
		configured   string
		enabledLevel slog.Level
		expected     bool
	}{
		{name: "debug enables debug", configured: "debug", enabledLevel: slog.LevelDebug, expected: true},
		{name: "trace aliases debug", configured: "trace", enabledLevel: slog.LevelDebug, expected: true},
		{name: "info suppresses debug", configured: "info", enabledLevel: slog.LevelDebug, expected: false},
		{name: "warning suppresses info", configured: "warning", enabledLevel: slog.LevelInfo, expected: false},
		{name: "warning enables warning", configured: "warning", enabledLevel: slog.LevelWarn, expected: true},
		{name: "error suppresses warning", configured: "error", enabledLevel: slog.LevelWarn, expected: false},
		{name: "invalid falls back to info", configured: "verbose", enabledLevel: slog.LevelInfo, expected: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := newDisgoLogger(tt.configured)
			if got := logger.Enabled(context.Background(), tt.enabledLevel); got != tt.expected {
				t.Fatalf("logger.Enabled(%s, %s) = %t, want %t", tt.configured, tt.enabledLevel, got, tt.expected)
			}
		})
	}
}

func TestProductionDisgoClientOptionsInstallConfiguredLogger(t *testing.T) {
	client, err := disgo.New("MQ.cHJvb2Y.c2ln", productionDisgoClientOptions("debug")...)
	if err != nil {
		t.Fatalf("disgo.New returned error: %v", err)
	}
	t.Cleanup(func() { client.Close(context.Background()) })

	if client.Logger == nil {
		t.Fatal("expected production disgo options to install a logger")
	}
	if !client.Logger.Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("expected production disgo logger to honor DISCORD_LOG_LEVEL=debug")
	}
}

func TestProductionDisgoClientOptionsObserverSeesGatewayCloseReceived(t *testing.T) {
	observed := false
	client, err := disgo.New("MQ.cHJvb2Y.c2ln", productionDisgoClientOptionsWithObserver("error", func(reconnect bool, err error) {
		observed = true
		if !reconnect {
			t.Fatal("expected reconnect=true")
		}
		if err == nil {
			t.Fatal("expected bounded gateway close error")
		}
	})...)
	if err != nil {
		t.Fatalf("disgo.New returned error: %v", err)
	}
	t.Cleanup(func() { client.Close(context.Background()) })

	client.Logger.Warn("gateway close received", slog.Bool("reconnect", true), slog.String("error", "server crashed"))

	if !observed {
		t.Fatal("expected production disgo logger observer to see gateway close received")
	}
}

func TestDisgoLoggerBypassesGlobalLogLevel(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}
	botlogger.Init("warn")
	defer func() { _ = botlogger.Close() }()

	logger := newDisgoLogger("debug")
	logger.Debug("gateway detail")

	logData, err := os.ReadFile(filepath.Join(tmpDir, "logs", "poolbot.log"))
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	if !strings.Contains(string(logData), "disgo[debug] gateway detail") {
		t.Fatalf("expected disgo debug log to bypass global warn level, got %q", string(logData))
	}
}

func TestDisgoLogHandlerKeepsExistingAttrsOutOfLaterGroups(t *testing.T) {
	base := poolbotDisgoLogHandler{minLevel: slog.LevelDebug}
	withName := base.WithAttrs([]slog.Attr{slog.String("name", "bot")})
	grouped := withName.WithGroup("gateway")
	record := slog.NewRecord(time.Time{}, slog.LevelInfo, "connected", 0)
	record.AddAttrs(slog.String("shard", "0"))

	fields := grouped.(poolbotDisgoLogHandler).formatAttrs(record, "connected")
	if fields != "name=<redacted> gateway.shard=0" {
		t.Fatalf("formatted fields = %q, want %q", fields, "name=<redacted> gateway.shard=0")
	}
}

func TestDisgoLoggerRedactsStructuredAttrSecrets(t *testing.T) {
	handler := poolbotDisgoLogHandler{minLevel: slog.LevelDebug}
	disgoLog := slog.New(handler).With(
		slog.String("proxy", "http://token@proxy.local:8080"),
		slog.Group("nested", slog.String("path", "/tmp/poolbot/SECRET.sock")),
	)

	logs := captureBotLogsAtLevel(t, "info", func() {
		disgoLog.Warn("dependency detail", slog.String("url", "https://stream.example/videoplayback?token=SECRET"), slog.String("title", "private song title"), slog.String("query", "private search query"))
	})

	for _, leaked := range []string{"token@proxy.local", "/tmp/poolbot/SECRET.sock", "token=SECRET", "stream.example/videoplayback", "private song title", "private search query"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected disgo dependency attrs to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{"proxy=<redacted>", "nested=<redacted>", "url=<redacted>", "title=<redacted>", "query=<redacted>"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected disgo dependency attrs to contain %q, got logs:\n%s", want, logs)
		}
	}
}

func TestDisgoLoggerRedactsMessageSecrets(t *testing.T) {
	disgoLog := slog.New(poolbotDisgoLogHandler{minLevel: slog.LevelDebug})

	logs := captureBotLogsAtLevel(t, "info", func() {
		disgoLog.Warn("dependency failed https://stream.example/videoplayback?token=SECRET path=/tmp/poolbot/SECRET.sock")
	})

	for _, leaked := range []string{"token=SECRET", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected disgo dependency message to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{"disgo[warn] dependency failed http://<redacted_url> path=<path>"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected disgo dependency message to contain %q, got logs:\n%s", want, logs)
		}
	}
}

func TestDisgoLoggerPreservesSafeNonCloseDependencyMessageDetail(t *testing.T) {
	disgoLog := slog.New(poolbotDisgoLogHandler{minLevel: slog.LevelDebug})

	logs := captureBotLogsAtLevel(t, "info", func() {
		disgoLog.Warn("gateway heartbeat delayed: seq=44 latency=250ms")
	})

	for _, want := range []string{"disgo[warn] gateway heartbeat delayed: seq=44 latency=250ms"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected disgo dependency message to contain %q, got logs:\n%s", want, logs)
		}
	}
}
