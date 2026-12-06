package bot

import (
	stdErrors "errors"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	disgorest "github.com/disgoorg/disgo/rest"
)

const (
	redactedDiscordDependencyLogValue    = "<redacted>"
	maxDiscordDependencyErrorCauseLength = 200
)

var (
	discordDependencyUserPattern         = regexp.MustCompile(`(?i)\buser\s+\S+`)
	discordDependencyRawProsePattern     = regexp.MustCompile(`(?i)\braw prose\b`)
	discordDependencyBotAuthPattern      = regexp.MustCompile(`(?i)\b(bot)\s+[a-z0-9._-]{24,}`)
	discordDependencyTokenPattern        = regexp.MustCompile(`[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{20,}`)
	discordDependencyWebsocketURLPattern = regexp.MustCompile(`(?i)\b(wss?://)[^\s"']+`)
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
	case slog.KindAny:
		return formatDiscordLogErrorAttrValue(key, value.Any())
	default:
		return redactedDiscordDependencyLogValue
	}
}

func formatDiscordLogErrorAttrValue(key string, value any) string {
	err, ok := value.(error)
	if !ok || err == nil {
		return redactedDiscordDependencyLogValue
	}
	switch discordLogAttrBaseKey(key) {
	case "err", "error":
	default:
		return redactedDiscordDependencyLogValue
	}
	cause := sanitizedInnermostErrorCause(err)
	if cause == "" {
		return redactedDiscordDependencyLogValue
	}
	return strconv.Quote(cause)
}

func sanitizedInnermostErrorCause(err error) string {
	cause := sanitizeDiscordDependencyMessageDetail(innermostErrorCauseWithoutPayload(err))
	if runes := []rune(cause); len(runes) > maxDiscordDependencyErrorCauseLength {
		cause = string(runes[:maxDiscordDependencyErrorCauseLength]) + "..."
	}
	return cause
}

func innermostErrorCauseWithoutPayload(err error) string {
	var restErr *disgorest.Error
	if stdErrors.As(err, &restErr) && restErr != nil {
		return restErrorCauseWithoutBody(restErr)
	}
	return innermostErrorKeepingNetworkOperation(err).Error()
}

func restErrorCauseWithoutBody(restErr *disgorest.Error) string {
	if restErr.Code != 0 {
		return fmt.Sprintf("%d: %s", restErr.Code, restErr.Message)
	}
	if restErr.Response != nil {
		return "Status: " + restErr.Response.Status
	}
	return "REST request failed"
}

func innermostErrorKeepingNetworkOperation(err error) error {
	for {
		if _, isNetworkOperation := err.(*net.OpError); isNetworkOperation {
			return err
		}
		next := stdErrors.Unwrap(err)
		if next == nil {
			return err
		}
		err = next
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
	message = discordDependencyBotAuthPattern.ReplaceAllString(message, "$1 "+redactedDiscordDependencyLogValue)
	message = sanitizeMusicLogString(message)
	message = discordDependencyTokenPattern.ReplaceAllString(message, redactedDiscordDependencyLogValue)
	message = discordDependencyWebsocketURLPattern.ReplaceAllString(message, "${1}<redacted_url>")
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
