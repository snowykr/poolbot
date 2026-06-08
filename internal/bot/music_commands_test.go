package bot

import (
	"context"
	"os"
	"path/filepath"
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
	for _, name := range []string{"채널", "재생", "정지", "건너뛰기", "대기열", "현재곡"} {
		if _, ok := subcommands[name]; !ok {
			t.Fatalf("expected 음악 %s subcommand", name)
		}
	}

	channel := subcommands["채널"]
	if len(channel.Options) != 1 {
		t.Fatalf("expected 채널 to have one option, got %+v", channel.Options)
	}
	channelOption := channel.Options[0]
	if channelOption.Type != commandOptionTypeChannel || channelOption.Name != "채널" || !channelOption.Required {
		t.Fatalf("unexpected 채널 option: %+v", channelOption)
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

func TestMusicChannelCommandSavesConfiguredTextChannel(t *testing.T) {
	b := &Bot{}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "music-text-1" {
			t.Fatalf("unexpected channel lookup %q", channelID)
		}
		return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText, Name: "music"}, nil
	}
	var savedGuildID string
	var savedChannelID string
	b.upsertMusicChannelIDFn = func(guildID, channelID string) error {
		savedGuildID = guildID
		savedChannelID = channelID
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
	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1", MemberPermissions: discordPermissionAdministrator}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "채널",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newChannelOption("채널", "music-text-1"),
		}),
	})

	if !deferred {
		t.Fatal("expected music channel command to defer before saving")
	}
	if savedGuildID != "guild-1" || savedChannelID != "music-text-1" {
		t.Fatalf("unexpected saved music channel: %s/%s", savedGuildID, savedChannelID)
	}
	if title != "🎵 음악 채널 설정 완료" {
		t.Fatalf("followup title = %q, want music channel confirmation", title)
	}
	if !strings.Contains(description, "<#music-text-1>") {
		t.Fatalf("expected selected channel mention in response, got %q", description)
	}
}

func TestMusicChannelCommandRejectsWithoutConfigPermission(t *testing.T) {
	b := &Bot{}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("permission denial should happen before music channel lookup")
		return nil, nil
	}
	b.upsertMusicChannelIDFn = func(string, string) error {
		t.Fatal("permission denial should happen before music channel save")
		return nil
	}
	var title string
	var description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		title = response.Data.Embeds[0].Title
		description = response.Data.Embeds[0].Description
		return nil
	}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1"}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "채널",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newChannelOption("채널", "music-text-1"),
		}),
	})

	if title != "❌ 권한 없음" {
		t.Fatalf("expected permission denial title, got %q", title)
	}
	if !strings.Contains(description, "서버 관리자(Administrator)") {
		t.Fatalf("expected admin permission message, got %q", description)
	}
}

func TestMusicChannelCommandRejectsCrossGuildChannel(t *testing.T) {
	b := &Bot{}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-2", Type: discordChannelTypeGuildText, Name: "music"}, nil
	}
	b.upsertMusicChannelIDFn = func(string, string) error {
		t.Fatal("cross-guild music channel should not be saved")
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
	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1", MemberPermissions: discordPermissionAdministrator}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "채널",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newChannelOption("채널", "music-text-2"),
		}),
	})

	if !deferred {
		t.Fatal("expected music channel command to defer before channel validation")
	}
	if title != "❌ 오류" || !strings.Contains(description, "채널을 찾을 수 없습니다") {
		t.Fatalf("expected channel lookup rejection, got %q/%q", title, description)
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

func TestMusicCommandPlayQueuesThroughYtDlpResolver(t *testing.T) {
	tempDir := t.TempDir()
	fakeYtDlp := filepath.Join(tempDir, "yt-dlp")
	fakeScript := `#!/bin/sh
cat <<'JSON'
{"webpage_url":"https://www.youtube.com/watch?v=dQw4w9WgXcQ","title":"resolved via yt-dlp","duration_string":"3:33","thumbnail":"https://img.example/thumb.jpg","uploader":"tester","is_live":false}
JSON
`
	if err := os.WriteFile(fakeYtDlp, []byte(fakeScript), 0o755); err != nil {
		t.Fatalf("write fake yt-dlp: %v", err)
	}
	t.Setenv("PATH", tempDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("YTDLP_PROXY", "")

	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(guildID, userID string) string {
		if guildID != "guild-1" || userID != "user-1" {
			t.Fatalf("unexpected voice lookup args: %s/%s", guildID, userID)
		}
		return "voice-1"
	}

	var enqueuedTrack music.Track
	b.enqueueMusicTrackFn = func(_ context.Context, guildID string, track music.Track) error {
		if guildID != "guild-1" {
			t.Fatalf("enqueued guild = %q, want guild-1", guildID)
		}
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
			newStringOption("검색어", "never gonna give you up"),
		}),
	})

	if !deferred {
		t.Fatal("expected music play command to defer before resolving metadata")
	}
	if title != "🎵 대기열 추가" || description != "resolved via yt-dlp" {
		t.Fatalf("followup = %q/%q, want queue confirmation", title, description)
	}
	if enqueuedTrack.URL != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" ||
		enqueuedTrack.Title != "resolved via yt-dlp" ||
		enqueuedTrack.Duration != "3:33" ||
		enqueuedTrack.VoiceChannelID != "voice-1" ||
		enqueuedTrack.RequestedByID != "user-1" {
		t.Fatalf("unexpected enqueued track: %+v", enqueuedTrack)
	}
}

func TestMusicCommandPlayRejectsWhenMusicBotTokenUnconfigured(t *testing.T) {
	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("music metadata should not resolve when music bot is unconfigured")
		return music.Track{}, nil
	}
	var deferred bool
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, responseType commandInteractionResponseType) error {
		if responseType == commandInteractionResponseDeferredMessage {
			deferred = true
		}
		return nil
	}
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

	if !deferred {
		t.Fatal("expected music play command to defer before config rejection")
	}
	if title != "❌ 오류" || !strings.Contains(description, "MUSIC_DISCORD_TOKEN") {
		t.Fatalf("expected music token config rejection, got %q/%q", title, description)
	}
}

func TestMusicCommandPlayRejectsBeforeMetadataWhenMusicVoiceManagerNotReady(t *testing.T) {
	b := &Bot{musicRuntime: &recordingDiscordRuntime{}}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("music metadata should not resolve before the music voice manager is ready")
		return music.Track{}, nil
	}
	var deferred bool
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, responseType commandInteractionResponseType) error {
		if responseType == commandInteractionResponseDeferredMessage {
			deferred = true
		}
		return nil
	}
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

	if !deferred {
		t.Fatal("expected music play command to defer before readiness rejection")
	}
	if title != "❌ 오류" || !strings.Contains(description, "아직 준비 중") {
		t.Fatalf("expected music readiness rejection, got %q/%q", title, description)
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
	type followUp struct {
		title       string
		description string
	}
	followUps := make(chan followUp, 2)
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		followUps <- followUp{title: gotTitle, description: gotDescription}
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
	var secondFollowUp followUp
	select {
	case secondFollowUp = <-followUps:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second concurrent play followup")
	}
	if secondFollowUp.title != "❌ 오류" || secondFollowUp.description != "노래 정보를 가져오는 중입니다. 잠시 후 다시 시도해 주세요." {
		t.Fatalf("second concurrent play followup = %q/%q, want metadata retry guidance", secondFollowUp.title, secondFollowUp.description)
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
