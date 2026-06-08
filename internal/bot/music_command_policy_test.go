package bot

import (
	"errors"
	"testing"

	"poolbot/internal/music"
)

func TestMusicTrackPolicyRejectsLiveTrack(t *testing.T) {
	err := validateMusicTrackPolicy(music.Track{IsLive: true})
	if !errors.Is(err, errMusicLiveTrackUnsupported) {
		t.Fatalf("expected live-track policy error, got %v", err)
	}
}

func TestMusicTrackPolicyRejectsOverlongTrack(t *testing.T) {
	err := validateMusicTrackPolicy(music.Track{Duration: "2:00:01"})
	if !errors.Is(err, errMusicTrackTooLong) {
		t.Fatalf("expected overlong-track policy error, got %v", err)
	}
}
