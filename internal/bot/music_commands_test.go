package bot

import (
	"context"
	"strings"
	"testing"

	"poolbot/internal/music"
)

func TestCommandSchemaIncludesMusicCommands(t *testing.T) {
	root := commandDefinitions[0]
	var musicGroup *commandOptionSpec
	for index := range root.Options {
		if root.Options[index].Name == "음악" {
			musicGroup = &root.Options[index]
			break
		}
	}
	if musicGroup == nil {
		t.Fatal("expected 음악 command group to exist")
	}
	if musicGroup.Type != commandOptionTypeSubCommandGroup {
		t.Fatalf("expected 음악 to be subcommand group, got %s", musicGroup.Type)
	}

	subcommands := map[string]commandOptionSpec{}
	for _, option := range musicGroup.Options {
		subcommands[option.Name] = option
	}
	for _, name := range []string{"재생", "정지", "건너뛰기", "대기열", "현재곡"} {
		if _, ok := subcommands[name]; !ok {
			t.Fatalf("expected 음악 %s subcommand", name)
		}
	}

	play := subcommands["재생"]
	if len(play.Options) != 1 {
		t.Fatalf("expected 재생 to have one option, got %+v", play.Options)
	}
	query := play.Options[0]
	if query.Type != commandOptionTypeString || query.Name != "검색어" || !query.Required {
		t.Fatalf("unexpected 재생 검색어 option: %+v", query)
	}
}

func TestMusicCommandRejectsEmptyQuery(t *testing.T) {
	b := &Bot{}
	var title string
	var description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, _ commandInteractionResponseType) error {
		if len(spec.Embeds) == 1 {
			title = spec.Embeds[0].Title
			description = spec.Embeds[0].Description
		}
		return nil
	}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1"}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "재생",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newStringOption("검색어", "   "),
		}),
	})

	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "검색어") {
		t.Fatalf("expected query validation message, got %q", description)
	}
}

func TestMusicCommandPlayQueuesAndStartsPlayback(t *testing.T) {
	b := &Bot{}
	var resolvedQuery string
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		resolvedQuery = req.Query
		return music.Track{
			URL:         "https://www.youtube.com/watch?v=track",
			Title:       "resolved track",
			RequestedBy: req.RequestedByID,
		}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(guildID, userID string) string {
		if guildID != "guild-1" || userID != "user-1" {
			t.Fatalf("unexpected voice lookup args: %s/%s", guildID, userID)
		}
		return "voice-1"
	}

	var enqueuedGuildID string
	var enqueuedTrack music.Track
	b.enqueueMusicTrackFn = func(_ context.Context, guildID string, track music.Track) error {
		enqueuedGuildID = guildID
		enqueuedTrack = track
		return nil
	}

	var deferred bool
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, responseType commandInteractionResponseType) error {
		if responseType == commandInteractionResponseDeferredMessage {
			deferred = true
		}
		return nil
	}

	var title string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, _ string, _ int) {
		title = gotTitle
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

	if !deferred {
		t.Fatal("expected music play command to defer before resolving metadata")
	}
	if resolvedQuery != "lofi radio" {
		t.Fatalf("resolved query = %q, want lofi radio", resolvedQuery)
	}
	if enqueuedGuildID != "guild-1" {
		t.Fatalf("enqueued guild = %q, want guild-1", enqueuedGuildID)
	}
	if enqueuedTrack.Title != "resolved track" || enqueuedTrack.VoiceChannelID != "voice-1" || enqueuedTrack.RequestedByID != "user-1" {
		t.Fatalf("unexpected enqueued track: %+v", enqueuedTrack)
	}
	if title != "🎵 대기열 추가" {
		t.Fatalf("followup title = %q, want queue confirmation", title)
	}
}

func TestMusicCommandPlayDefersBeforeSlowResolver(t *testing.T) {
	b := &Bot{}
	deferred := make(chan struct{}, 1)
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		if len(spec.Embeds) == 1 {
			t.Fatalf("expected deferred response without final embed, got %+v", spec.Embeds[0])
		}
		if responseType == commandInteractionResponseDeferredMessage {
			deferred <- struct{}{}
		}
		return nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		select {
		case <-deferred:
		default:
			t.Fatal("resolver started before deferred interaction response")
		}
		return music.Track{
			URL:         "https://www.youtube.com/watch?v=track",
			Title:       req.Query,
			RequestedBy: req.RequestedByID,
		}, nil
	}
	b.enqueueMusicTrackFn = func(_ context.Context, _ string, _ music.Track) error {
		return nil
	}

	var title string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, _ string, _ int) {
		title = gotTitle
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

	if title != "🎵 대기열 추가" {
		t.Fatalf("followup title = %q, want queue confirmation", title)
	}
}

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
