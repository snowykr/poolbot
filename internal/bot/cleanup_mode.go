package bot

import (
	"fmt"
	"strings"
)

const (
	CleanupModeInactive       = "inactive"
	CleanupModeTimer          = "timer"
	legacyCleanupModePeriodic = "periodic"
)

func NormalizeCleanupMode(raw string) (string, error) {
	normalized := strings.TrimSpace(strings.ToLower(raw))
	if normalized == "" {
		return "", fmt.Errorf("cleanup mode is empty")
	}

	switch normalized {
	case legacyCleanupModePeriodic:
		return CleanupModeInactive, nil
	case CleanupModeInactive, CleanupModeTimer:
		return normalized, nil
	default:
		return "", fmt.Errorf("unknown cleanup mode: %s", normalized)
	}
}
