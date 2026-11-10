package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"log/slog"
	"strings"

	"poolbot/internal/logger"
)

func newDisgoLogger(level string) *slog.Logger {
	return newDisgoLoggerWithVoiceGatewayCloseObserver(level, nil)
}

func newDisgoLoggerWithVoiceGatewayCloseObserver(level string, observer voiceGatewayCloseLogObserver) *slog.Logger {
	return slog.New(poolbotDisgoLogHandler{
		minLevel:                  discordSlogLevel(level),
		voiceGatewayCloseObserver: observer,
	})
}

type voiceGatewayCloseLogObserver func(reconnect bool, err error)

type poolbotDisgoLogHandler struct {
	minLevel                  slog.Level
	voiceGatewayCloseObserver voiceGatewayCloseLogObserver
	fields                    []string
	groups                    []string
}

func (h poolbotDisgoLogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.minLevel || (h.voiceGatewayCloseObserver != nil && level >= slog.LevelWarn)
}

func (h poolbotDisgoLogHandler) Handle(_ context.Context, record slog.Record) error {
	message := strings.TrimSpace(record.Message)
	if message == "" || shouldSuppressDiscordGatewayLog(discordLogLevelForSlog(record.Level), message) {
		return nil
	}

	h.observeVoiceGatewayCloseLog(message, record)

	if record.Level < h.minLevel {
		return nil
	}

	displayMessage := sanitizeDiscordDependencyLogMessage(message)
	if message == "error while parsing gateway message" {
		if cause := discordGatewayParseErrorCause(record); cause != "" {
			displayMessage = displayMessage + fmt.Sprintf(" cause=%q", cause)
		}
	}
	fields := h.formatAttrs(record, message)
	if fields != "" {
		displayMessage = displayMessage + " " + fields
	}

	level := discordLogLevelName(discordLogLevelForSlog(record.Level))
	logger.LogUnfiltered(level, "disgo[%s] %s", level, displayMessage)
	return nil
}

func (h poolbotDisgoLogHandler) observeVoiceGatewayCloseLog(message string, record slog.Record) {
	if h.voiceGatewayCloseObserver == nil || !isDiscordGatewayCloseDiagnosticMessage(message) {
		return
	}

	reconnect, ok := recordBoolAttr(record, "reconnect")
	if !ok {
		return
	}

	h.voiceGatewayCloseObserver(reconnect, sanitizedVoiceGatewayCloseLogError(record))
}

func discordGatewayParseErrorCause(record slog.Record) string {
	var parseErr error
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key != "err" {
			return true
		}
		attr.Value = attr.Value.Resolve()
		if attr.Value.Kind() != slog.KindAny {
			return false
		}
		if err, ok := attr.Value.Any().(error); ok {
			parseErr = err
		}
		return false
	})
	if parseErr == nil {
		return ""
	}

	// disgo wraps decode errors with the full gateway payload. Only keep the
	// deepest cause so the log stays useful without leaking raw Discord data.
	for {
		next := stdErrors.Unwrap(parseErr)
		if next == nil {
			break
		}
		parseErr = next
	}

	cause := sanitizeDiscordDependencyMessageDetail(parseErr.Error())
	const maxGatewayParseCauseLength = 200
	if runes := []rune(cause); len(runes) > maxGatewayParseCauseLength {
		cause = string(runes[:maxGatewayParseCauseLength]) + "..."
	}
	return cause
}

func recordBoolAttr(record slog.Record, key string) (bool, bool) {
	var value bool
	var found bool
	record.Attrs(func(attr slog.Attr) bool {
		attr.Value = attr.Value.Resolve()
		if attr.Key == key && attr.Value.Kind() == slog.KindBool {
			value = attr.Value.Bool()
			found = true
			return false
		}
		return true
	})
	return value, found
}

func sanitizedVoiceGatewayCloseLogError(record slog.Record) error {
	hasCloseDetail := false
	record.Attrs(func(attr slog.Attr) bool {
		switch attr.Key {
		case "code", "error", "err":
			hasCloseDetail = true
			return false
		default:
			return true
		}
	})
	if !hasCloseDetail {
		return nil
	}
	return stdErrors.New("gateway close received")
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

func (h poolbotDisgoLogHandler) formatAttrs(record slog.Record, message string) string {
	if isDiscordGatewayCloseDiagnosticMessage(message) {
		return strings.Join(formatDiscordGatewayCloseAttrs(record), " ")
	}

	fields := append([]string(nil), h.fields...)
	record.Attrs(func(attr slog.Attr) bool {
		fields = appendFormattedSlogAttr(fields, h.groups, attr)
		return true
	})
	return strings.Join(fields, " ")
}

func formatDiscordGatewayCloseAttrs(record slog.Record) []string {
	fields := make([]string, 0, 2)
	record.Attrs(func(attr slog.Attr) bool {
		attr.Value = attr.Value.Resolve()
		switch attr.Key {
		case "reconnect":
			if attr.Value.Kind() == slog.KindBool {
				fields = append(fields, fmt.Sprintf("reconnect=%t", attr.Value.Bool()))
			}
		case "code":
			fields = append(fields, fmt.Sprintf("code=%s", sanitizeMusicLogString(attr.Value.String())))
		}
		return true
	})
	return fields
}

func isDiscordGatewayCloseDiagnosticMessage(message string) bool {
	switch strings.TrimSpace(message) {
	case "gateway close received", "voice gateway close received":
		return true
	default:
		return false
	}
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
	return append(fields, fmt.Sprintf("%s=%s", key, formatDiscordLogAttrValue(key, attr.Value)))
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
