package bot

import (
	"fmt"
	"sort"
	"strings"

	"poolbot/internal/logger"
)

func logTTSEvent(level ttsLogLevel, event, outcome, reason string, fields map[string]string) {
	line := formatTTSEvent(event, outcome, reason, fields)
	switch level {
	case ttsLogLevelWarn:
		logger.Warn("%s", line)
	case ttsLogLevelDebug:
		logger.Debug("%s", line)
	default:
		logger.Info("%s", line)
	}
}

func formatTTSEvent(event, outcome, reason string, fields map[string]string) string {
	eventFields := map[string]string{
		"event":   strings.TrimSpace(event),
		"outcome": strings.TrimSpace(outcome),
		"reason":  strings.TrimSpace(reason),
	}
	for key, value := range fields {
		eventFields[key] = value
	}
	return formatTTSLogFields(eventFields)
}

func formatTTSLogFields(fields map[string]string) string {
	normalized := make(map[string]string, len(fields))
	for key, value := range fields {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		if key == "error" {
			key = "error_class"
		}
		normalized[key] = sanitizeTTSLogFieldValue(key, value)
	}

	keys := make([]string, 0, len(normalized))
	for key, value := range normalized {
		if value == "" {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%s=%q", key, normalized[key]))
	}
	return strings.Join(parts, " ")
}

func formatTTSProseErrorDiagnostic(err error, privateText ...string) string {
	fields := ttsLogErrorDiagnosticFields(err, privateText...)
	if len(fields) == 0 {
		return `error_class="tts_error"`
	}
	return formatTTSLogFields(fields)
}
