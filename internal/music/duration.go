package music

import (
	"strings"
	"time"
)

// TrackDuration parses a track duration returned by yt-dlp metadata.
// It accepts whole seconds, MM:SS, and HH:MM:SS. Unknown, empty,
// malformed, negative, or non-decimal values return false.
func TrackDuration(value string) (time.Duration, bool) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return 0, false
	}
	if seconds, ok := parseTrackDurationPart(trimmed); ok {
		return time.Duration(seconds) * time.Second, true
	}
	parts := strings.Split(trimmed, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, false
	}
	total := int64(0)
	for _, part := range parts {
		n, ok := parseTrackDurationPart(part)
		if !ok {
			return 0, false
		}
		total = total*60 + n
	}
	return time.Duration(total) * time.Second, true
}

func parseTrackDurationPart(value string) (int64, bool) {
	if value == "" {
		return 0, false
	}
	var total int64
	for _, r := range value {
		if r < '0' || r > '9' {
			return 0, false
		}
		total = total*10 + int64(r-'0')
	}
	return total, true
}
