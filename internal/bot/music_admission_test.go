package bot

import (
	"context"
	"testing"

	"poolbot/internal/music"
)

func TestMusicPanelAdmissionReportsQueueFullAfterFinalEnqueueRace(t *testing.T) {
	b := &Bot{}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{
			URL:   "https://www.youtube.com/watch?v=track",
			Title: "resolved track",
		}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}

	err := runMusicPanelAdmission(t, b, "guild-1", "user-1", "race")
	if err == nil {
		t.Fatal("expected queue-full error")
	}
	if description := musicAddTrackErrorMessage(err); description != "대기열이 가득 찼습니다." {
		t.Fatalf("admission error description = %q, want queue-full message", description)
	}
}
