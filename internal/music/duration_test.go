package music

import (
	"testing"
	"time"
)

func TestTrackDuration(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  time.Duration
		ok    bool
	}{
		{name: "seconds", value: "36000", want: 10 * time.Hour, ok: true},
		{name: "hours minutes seconds", value: "10:00:00", want: 10 * time.Hour, ok: true},
		{name: "minutes seconds", value: "03:05", want: 3*time.Minute + 5*time.Second, ok: true},
		{name: "empty", value: "", ok: false},
		{name: "live", value: "LIVE", ok: false},
		{name: "malformed", value: "1:xx", ok: false},
		{name: "negative", value: "-1", ok: false},
		{name: "decimal", value: "1.5", ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := TrackDuration(tt.value)
			if ok != tt.ok || got != tt.want {
				t.Fatalf("TrackDuration(%q) = %v/%v, want %v/%v", tt.value, got, ok, tt.want, tt.ok)
			}
		})
	}
}
