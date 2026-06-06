package bot

import (
	"context"
	"strings"
	"testing"

	"poolbot/internal/music"
)

func TestMusicCommandPlayRejectsLiveTrack(t *testing.T) {
	b := newMusicPolicyTestBot(t, music.Track{
		URL:    "https://www.youtube.com/watch?v=live",
		Title:  "live track",
		IsLive: true,
	})

	title, description := runMusicPolicyCommand(t, b)
	if title != "❌ 오류" || !strings.Contains(description, "라이브") {
		t.Fatalf("expected live-track rejection, got %q %q", title, description)
	}
}

func TestMusicCommandPlayRejectsOverlongTrack(t *testing.T) {
	b := newMusicPolicyTestBot(t, music.Track{
		URL:      "https://www.youtube.com/watch?v=long",
		Title:    "long track",
		Duration: "2:00:01",
	})

	title, description := runMusicPolicyCommand(t, b)
	if title != "❌ 오류" || !strings.Contains(description, "2시간") {
		t.Fatalf("expected duration rejection, got %q %q", title, description)
	}
}

func newMusicPolicyTestBot(t *testing.T, track music.Track) *Bot {
	t.Helper()
	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(_ context.Context, _ musicResolveRequest) (music.Track, error) {
		return track, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("enqueue must not be called for rejected tracks")
		return nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	return b
}

func runMusicPolicyCommand(t *testing.T, b *Bot) (string, string) {
	t.Helper()
	var title string
	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{
		GuildID:      "guild-1",
		MemberUserID: "user-1",
	}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "재생",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newStringOption("검색어", "lofi radio"),
		}),
	})
	return title, description
}
