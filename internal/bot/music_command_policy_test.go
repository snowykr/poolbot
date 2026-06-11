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

func TestMusicTrackPolicyAllowsLongFiniteTrack(t *testing.T) {
	if err := validateMusicTrackPolicy(music.Track{Duration: "10:00:00"}); err != nil {
		t.Fatalf("expected long finite track to be allowed, got %v", err)
	}
}
