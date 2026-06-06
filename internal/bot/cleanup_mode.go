package bot

import (
	"fmt"
	"strings"
)

const (
	// CleanupModeInactive removes messages after a period of inactivity.
	CleanupModeInactive = "inactive"
	// CleanupModeTimer removes messages after a fixed TTL.
	CleanupModeTimer           = "timer"
	discordCleanupModePeriodic = "periodic"
)

// NormalizeCleanupMode normalizes supported cleanup mode values and discord aliases.
func NormalizeCleanupMode(raw string) (string, error) {
	normalized := strings.TrimSpace(strings.ToLower(raw))
	if normalized == "" {
		return "", fmt.Errorf("cleanup mode is empty")
	}

	switch normalized {
	case discordCleanupModePeriodic:
		return CleanupModeInactive, nil
	case CleanupModeInactive, CleanupModeTimer:
		return normalized, nil
	default:
		return "", fmt.Errorf("unknown cleanup mode: %q", normalized)
	}
}
