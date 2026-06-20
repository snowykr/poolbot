package bot

import (
	"log/slog"
	"regexp"
	"strings"
	"time"
)

const redactedDiscordDependencyLogValue = "<redacted>"

var (
	discordDependencyUserPattern     = regexp.MustCompile(`(?i)\buser\s+\S+`)
	discordDependencyRawProsePattern = regexp.MustCompile(`(?i)\braw prose\b`)
)

func sanitizeDiscordDependencyLogMessage(message string) string {
	if isDiscordGatewayCloseDiagnosticMessage(message) {
		message = sanitizeMusicLogString(message)
		if message != "" {
			return message
		}
	}
	message = sanitizeDiscordDependencyMessageDetail(message)
	if message == "" {
		return "dependency_event"
	}
	return message
}

func formatDiscordLogAttrValue(key string, value slog.Value) string {
	value = value.Resolve()
	switch value.Kind() {
	case slog.KindBool:
		if value.Bool() {
			return "true"
		}
		return "false"
	case slog.KindInt64:
		return value.String()
	case slog.KindUint64:
		return value.String()
	case slog.KindFloat64:
		return value.String()
	case slog.KindDuration:
		return value.Duration().String()
	case slog.KindTime:
		return value.Time().UTC().Format(time.RFC3339)
	case slog.KindString:
		return formatDiscordLogStringAttrValue(key, value.String())
	default:
		return redactedDiscordDependencyLogValue
	}
}

func formatDiscordLogStringAttrValue(key, value string) string {
	if value == "" {
		return redactedDiscordDependencyLogValue
	}
	switch discordLogAttrBaseKey(key) {
	case "component", "event", "level", "module", "op", "shard", "state", "status":
		return sanitizeMusicLogString(value)
	default:
		return redactedDiscordDependencyLogValue
	}
}

func sanitizeDiscordDependencyMessageDetail(message string) string {
	message = sanitizeMusicLogString(message)
	message = discordDependencyUserPattern.ReplaceAllString(message, "")
	message = discordDependencyRawProsePattern.ReplaceAllString(message, "")
	return strings.Join(strings.Fields(message), " ")
}

func discordLogAttrBaseKey(key string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return ""
	}
	if idx := strings.LastIndex(key, "."); idx >= 0 {
		return key[idx+1:]
	}
	return key
}
