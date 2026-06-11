package bot

import (
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/music"
)

func TestMusicSessionPlaybackTimeoutUsesTrackDurationPlusGrace(t *testing.T) {
	b := &Bot{config: &config.Config{MusicPlaybackTimeoutGrace: 2 * time.Second}}
	got := b.musicPlaybackTimeoutForTrack(music.Track{Duration: "03:05"})
	want := 3*time.Minute + 7*time.Second
	if got != want {
		t.Fatalf("musicPlaybackTimeoutForTrack = %v, want %v", got, want)
	}
}

func TestMusicSessionPlaybackTimeoutUnknownDurationIsCancelOnly(t *testing.T) {
	b := &Bot{config: &config.Config{MusicPlaybackTimeoutGrace: 2 * time.Second}}
	for _, value := range []string{"", "LIVE", "1:xx"} {
		if got := b.musicPlaybackTimeoutForTrack(music.Track{Duration: value}); got != 0 {
			t.Fatalf("musicPlaybackTimeoutForTrack(%q) = %v, want cancel-only 0", value, got)
		}
	}
}

func TestMusicSessionPlaybackTimeoutNilConfigUsesDefaultGrace(t *testing.T) {
	b := &Bot{}
	got := b.musicPlaybackTimeoutForTrack(music.Track{Duration: "1"})
	want := 10*time.Minute + time.Second
	if got != want {
		t.Fatalf("musicPlaybackTimeoutForTrack nil config = %v, want %v", got, want)
	}
}
