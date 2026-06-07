package bot

import (
	"context"
	"testing"

	"poolbot/internal/music"
)

func TestMusicCommandPlayReportsQueueFullAfterFinalEnqueueRace(t *testing.T) {
	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{
			URL:   "https://www.youtube.com/watch?v=track",
			Title: "resolved track",
		}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}

	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, gotDescription string, _ int) {
		description = gotDescription
	}

	runMusicPlayCommand(t, b, "guild-1", "user-1", "race")
	if description != "대기열이 가득 찼습니다." {
		t.Fatalf("followup description = %q, want queue-full message", description)
	}
}
