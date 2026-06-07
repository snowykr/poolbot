package bot

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

func TestMusicCommandPlayBoundsConcurrentMetadataResolution(t *testing.T) {
	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return nil
	}

	var resolveCalls atomic.Int32
	firstResolverEntered := make(chan struct{})
	releaseFirstResolver := make(chan struct{})
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		call := resolveCalls.Add(1)
		if call == 1 {
			close(firstResolverEntered)
			<-releaseFirstResolver
		}
		return music.Track{
			URL:         "https://www.youtube.com/watch?v=track",
			Title:       req.Query,
			RequestedBy: req.RequestedByID,
		}, nil
	}

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		runMusicPlayCommand(t, b, "guild-1", "user-1", "first")
	}()
	select {
	case <-firstResolverEntered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first resolver")
	}

	runMusicPlayCommand(t, b, "guild-1", "user-2", "second")
	if got := resolveCalls.Load(); got != 1 {
		t.Fatalf("resolver calls = %d, want one in-flight metadata resolution per guild", got)
	}

	close(releaseFirstResolver)
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first command to finish")
	}
}

func TestMusicCommandPlayRejectsFullQueueBeforeMetadataLookup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan struct{}, 1)
	releasePlayback := make(chan struct{})
	manager := music.NewSessionManager(func(context.Context, music.Track) error {
		started <- struct{}{}
		<-releasePlayback
		return nil
	}, music.WithMaxQueueSize(1))
	defer manager.Shutdown()
	defer close(releasePlayback)

	b := &Bot{musicSessionManager: manager}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	var resolveCalls atomic.Int32
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		resolveCalls.Add(1)
		return music.Track{URL: "https://www.youtube.com/watch?v=unexpected", Title: "unexpected"}, nil
	}

	if err := manager.Enqueue(ctx, "guild-1", music.Track{
		URL:            "https://www.youtube.com/watch?v=current",
		Title:          "current",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for current playback")
	}
	if err := manager.Enqueue(ctx, "guild-1", music.Track{
		URL:            "https://www.youtube.com/watch?v=queued",
		Title:          "queued",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("enqueue queued returned error: %v", err)
	}

	runMusicPlayCommand(t, b, "guild-1", "user-1", "full queue")
	if got := resolveCalls.Load(); got != 0 {
		t.Fatalf("resolver calls = %d, want queue-full rejection before metadata lookup", got)
	}
}

func runMusicPlayCommand(t *testing.T, b *Bot, guildID, userID, query string) {
	t.Helper()
	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{
		GuildID:      guildID,
		MemberUserID: userID,
	}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "재생",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newStringOption("검색어", query),
		}),
	})
}
