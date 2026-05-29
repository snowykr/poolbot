package bot

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"poolbot/internal/logger"
)

func newDisgoLogger(level string) *slog.Logger {
	return slog.New(poolbotDisgoLogHandler{minLevel: discordSlogLevel(level)})
}

type poolbotDisgoLogHandler struct {
	minLevel slog.Level
	fields   []string
	groups   []string
}

func (h poolbotDisgoLogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.minLevel
}

func (h poolbotDisgoLogHandler) Handle(_ context.Context, record slog.Record) error {
	message := strings.TrimSpace(record.Message)
	if message == "" || shouldSuppressDiscordGatewayLog(discordLogLevelForSlog(record.Level), message) {
		return nil
	}

	fields := h.formatAttrs(record)
	if fields != "" {
		message = message + " " + fields
	}

	level := discordLogLevelName(discordLogLevelForSlog(record.Level))
	logger.LogUnfiltered(level, "disgo[%s] %s", level, message)
	return nil
}

func (h poolbotDisgoLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := h
	next.fields = append([]string(nil), h.fields...)
	for _, attr := range attrs {
		next.fields = appendFormattedSlogAttr(next.fields, h.groups, attr)
	}
	return next
}

func (h poolbotDisgoLogHandler) WithGroup(name string) slog.Handler {
	if strings.TrimSpace(name) == "" {
		return h
	}
	next := h
	next.groups = append(append([]string(nil), h.groups...), name)
	return next
}

func (h poolbotDisgoLogHandler) formatAttrs(record slog.Record) string {
	fields := append([]string(nil), h.fields...)
	record.Attrs(func(attr slog.Attr) bool {
		fields = appendFormattedSlogAttr(fields, h.groups, attr)
		return true
	})
	return strings.Join(fields, " ")
}

func appendFormattedSlogAttr(fields []string, groups []string, attr slog.Attr) []string {
	attr.Value = attr.Value.Resolve()
	if attr.Equal(slog.Attr{}) {
		return fields
	}
	key := attr.Key
	if len(groups) > 0 && key != "" {
		parts := append(append([]string(nil), groups...), key)
		key = strings.Join(parts, ".")
	}
	if key == "" {
		return fields
	}
	return append(fields, fmt.Sprintf("%s=%s", key, attr.Value.String()))
}

func discordSlogLevel(value string) slog.Level {
	switch discordLogLevel(value) {
	case discordLogDebug:
		return slog.LevelDebug
	case discordLogWarning:
		return slog.LevelWarn
	case discordLogError:
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func discordLogLevel(value string) int {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "debug", "trace":
		return discordLogDebug
	case "info", "":
		return discordLogInformational
	case "warn", "warning":
		return discordLogWarning
	case "error", "fatal", "panic":
		return discordLogError
	default:
		return discordLogInformational
	}
}

func discordLogLevelForSlog(level slog.Level) int {
	switch {
	case level >= slog.LevelError:
		return discordLogError
	case level >= slog.LevelWarn:
		return discordLogWarning
	case level <= slog.LevelDebug:
		return discordLogDebug
	default:
		return discordLogInformational
	}
}

func discordLogLevelName(level int) string {
	switch level {
	case discordLogError:
		return "error"
	case discordLogWarning:
		return "warn"
	case discordLogInformational:
		return "info"
	case discordLogDebug:
		return "debug"
	default:
		return fmt.Sprintf("level-%d", level)
	}
}
