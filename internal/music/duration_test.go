package music

import (
	"testing"
	"time"
)

func TestTrackDuration(t *testing.T) {
	tests := []struct {
		value string
		want  time.Duration
		ok    bool
	}{
		{value: "36000", want: 10 * time.Hour, ok: true},
		{value: "0", ok: true},
		{value: "10:00:00", want: 10 * time.Hour, ok: true},
		{value: "03:05", want: 3*time.Minute + 5*time.Second, ok: true},
		{value: " 3:05 ", want: 3*time.Minute + 5*time.Second, ok: true},
		{value: "1:02:03", want: time.Hour + 2*time.Minute + 3*time.Second, ok: true},
		{value: ""},
		{value: "   "},
		{value: "LIVE"},
		{value: "1:xx"},
		{value: "-1"},
		{value: "+5"},
		{value: "1.5"},
		{value: "1:2:3:4"},
		{value: ":30"},
		{value: "1::2"},
		{value: "3:05:"},
		{value: "1: 30"},
	}
	for _, tt := range tests {
		got, ok := TrackDuration(tt.value)
		if ok != tt.ok || got != tt.want {
			t.Errorf("TrackDuration(%q) = %v, %t; want %v, %t", tt.value, got, ok, tt.want, tt.ok)
		}
	}
}
