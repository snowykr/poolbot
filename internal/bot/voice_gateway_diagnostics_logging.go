package bot

import (
	"fmt"
	"sort"
	"strings"

	"poolbot/internal/disgovoice"
	"poolbot/internal/logger"
)

func addVoiceGatewayCloseDiagnosticFields(fields map[string]string, closeDiagnostics voiceGatewayCloseDiagnostics) {
	if !closeDiagnostics.present {
		return
	}
	fields["reconnect"] = fmt.Sprintf("%t", closeDiagnostics.reconnect)
	fields["close_error_present"] = fmt.Sprintf("%t", closeDiagnostics.err != nil)
	fields["close_error_class"] = disgovoice.GatewayCloseErrorClass(closeDiagnostics.err)
}

func logVoiceGatewayDiagnosticFields(fields map[string]string) {
	keys := make([]string, 0, len(fields))
	for key := range fields {
		if strings.TrimSpace(key) != "" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%s=%q", key, strings.TrimSpace(fields[key])))
	}
	if len(parts) > 0 {
		logger.Info("%s", strings.Join(parts, " "))
	}
}
