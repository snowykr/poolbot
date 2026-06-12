package bot

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func TestCommandSchemaIncludesOnlyMusicChannelCommand(t *testing.T) {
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
	if len(musicGroup.Options) != 1 {
		t.Fatalf("expected 음악 group to contain only 채널, got %+v", musicGroup.Options)
	}

	channel := musicGroup.Options[0]
	if channel.Name != "채널" {
		t.Fatalf("expected only 음악 채널 subcommand, got %q", channel.Name)
	}
	if len(channel.Options) != 1 {
		t.Fatalf("expected 채널 to have one option, got %+v", channel.Options)
	}
	channelOption := channel.Options[0]
	if channelOption.Type != commandOptionTypeChannel || channelOption.Name != "채널" || !channelOption.Required {
		t.Fatalf("unexpected 채널 option: %+v", channelOption)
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

func TestMusicCommandRemovedLeavesReturnUnknownCommand(t *testing.T) {
	for _, leaf := range []string{"재생", "정지", "건너뛰기", "대기열", "현재곡"} {
		t.Run(leaf, func(t *testing.T) {
			b := &Bot{}
			var title string
			var description string
			b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
				response := spec.discordInteractionResponse(responseType)
				title = response.Data.Embeds[0].Title
				description = response.Data.Embeds[0].Description
				return nil
			}

			b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1", MemberPermissions: discordPermissionAdministrator}, poolBotCommandInvocation{
				PrimaryName: "음악",
				LeafName:    leaf,
			})

			if title != "❌ 오류" {
				t.Fatalf("expected unknown command error title, got %q", title)
			}
			if description != "알 수 없는 음악 명령어입니다." {
				t.Fatalf("expected unknown command description, got %q", description)
			}
		})
	}
}
func TestMusicChannelCommandRejectsTTSChannel(t *testing.T) {
	b := &Bot{}
	channel := &discordChannel{ID: "shared-channel", GuildID: "guild-1", Type: discordChannelTypeGuildText, Name: "shared"}
	b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		channelID := channel.ID
		return &models.TTSChannel{GuildID: channel.GuildID, ChannelID: &channelID, Enabled: true}, nil
	}
	b.upsertMusicChannelIDFn = func(string, string) error {
		t.Fatal("conflicting music channel must not be saved")
		return nil
	}
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, _ commandInteractionResponseType) error {
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1", MemberPermissions: discordPermissionAdministrator}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "채널",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newChannelOption("채널", channel.ID),
		}),
	})

	if title != "❌ 오류" || !strings.Contains(description, "이미 TTS 채널") {
		t.Fatalf("expected TTS conflict rejection, got %q/%q", title, description)
	}
}

func TestMusicChannelCommandAllowsDifferentFromTTSChannel(t *testing.T) {
	b := &Bot{}
	channel := &discordChannel{ID: "music-channel", GuildID: "guild-1", Type: discordChannelTypeGuildText, Name: "music"}
	b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
	ttsChannelID := "tts-channel"
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: channel.GuildID, ChannelID: &ttsChannelID, Enabled: true}, nil
	}
	saved := false
	b.upsertMusicChannelIDFn = func(guildID, channelID string) error {
		saved = guildID == channel.GuildID && channelID == channel.ID
		return nil
	}
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, _ commandInteractionResponseType) error {
		return nil
	}
	b.followUpWithEmbedHandleFn = func(commandInteractionHandle, string, string, int) {}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1", MemberPermissions: discordPermissionAdministrator}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "채널",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newChannelOption("채널", channel.ID),
		}),
	})

	if !saved {
		t.Fatal("expected different music channel to be saved")
	}
}
func TestMusicChannelCommandFailsClosedWhenTTSLookupFails(t *testing.T) {
	b := &Bot{}
	channel := &discordChannel{ID: "music-channel", GuildID: "guild-1", Type: discordChannelTypeGuildText, Name: "music"}
	b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return nil, errors.New("lookup failed")
	}
	b.upsertMusicChannelIDFn = func(string, string) error {
		t.Fatal("music channel must not be saved when TTS config lookup fails")
		return nil
	}
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, _ commandInteractionResponseType) error {
		return nil
	}
	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, gotDescription string, _ int) {
		description = gotDescription
	}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1", MemberPermissions: discordPermissionAdministrator}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "채널",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newChannelOption("채널", channel.ID),
		}),
	})

	if !strings.Contains(description, "분리 여부를 확인하지 못했습니다") {
		t.Fatalf("expected fail-closed separation message, got %q", description)
	}
}

func TestMusicChannelCommandAllowsDisabledOrEmptyTTSChannel(t *testing.T) {
	for _, config := range []*models.TTSChannel{
		nil,
		{GuildID: "guild-1", Enabled: false, ChannelID: stringPtr("music-channel")},
		{GuildID: "guild-1", Enabled: true, ChannelID: stringPtr("   ")},
	} {
		b := &Bot{}
		channel := &discordChannel{ID: "music-channel", GuildID: "guild-1", Type: discordChannelTypeGuildText, Name: "music"}
		b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
		b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) { return config, nil }
		saved := false
		b.upsertMusicChannelIDFn = func(string, string) error {
			saved = true
			return nil
		}
		b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, _ commandInteractionResponseType) error {
			return nil
		}
		b.followUpWithEmbedHandleFn = func(commandInteractionHandle, string, string, int) {}

		b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1", MemberPermissions: discordPermissionAdministrator}, poolBotCommandInvocation{
			PrimaryName: "음악",
			LeafName:    "채널",
			Options: newCommandOptions([]*discordApplicationCommandDataOption{
				newChannelOption("채널", channel.ID),
			}),
		})

		if !saved {
			t.Fatalf("expected music channel save for non-conflicting config %+v", config)
		}
	}
}

func TestMusicSearchStatsClassifierDistinguishesEmptyErrorsAndFilteredResults(t *testing.T) {
	tests := []struct {
		name     string
		stats    musicSearchStats
		err      error
		outcome  string
		severity string
	}{
		{
			name:     "raw empty is info",
			stats:    musicSearchStats{},
			outcome:  "search_empty",
			severity: "info",
		},
		{
			name:     "command error is error",
			err:      errors.New("yt-dlp metadata: failed"),
			outcome:  "search_failure",
			severity: "error",
		},
		{
			name:     "context deadline is timeout",
			err:      context.DeadlineExceeded,
			outcome:  "search_timeout",
			severity: "error",
		},
		{
			name:     "invalid payload contract failure is error",
			stats:    musicSearchStats{RawEntryCount: 2, InvalidPayloadDropCount: 2},
			outcome:  "metadata_contract_failure",
			severity: "error",
		},
		{
			name:     "policy filtered empty is warn",
			stats:    musicSearchStats{RawEntryCount: 2, ValidMetadataCount: 2, PolicyFilteredCount: 2},
			outcome:  "search_filtered_empty",
			severity: "warn",
		},
		{
			name:     "playable result is success info",
			stats:    musicSearchStats{RawEntryCount: 2, ValidMetadataCount: 2, PlayableCount: 1, PolicyFilteredCount: 1},
			outcome:  "search_success",
			severity: "info",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyMusicSearchOutcome(tt.stats, tt.err); got != tt.outcome {
				t.Fatalf("outcome = %q, want %q", got, tt.outcome)
			}
			if got := musicSearchLogSeverity(tt.stats, tt.err); got != tt.severity {
				t.Fatalf("severity = %q, want %q", got, tt.severity)
			}
		})
	}
}

type streamRequestTestLifecycle struct{}

func (streamRequestTestLifecycle) Join(context.Context, string, string) (music.VoiceConnection, error) {
	return streamRequestTestConn{}, nil
}

type streamRequestTestConn struct{}

func (streamRequestTestConn) GuildID() string   { return "guild-1" }
func (streamRequestTestConn) ChannelID() string { return "voice-1" }
func (streamRequestTestConn) Disconnect() error { return nil }

func TestMusicStreamRequestUsesPlaybackAttemptSeekMS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	requests := make(chan youtube.StreamRequest, 2)
	failedFirst := false
	manager := music.NewSessionManager(nil, music.WithVoiceLifecycle(streamRequestTestLifecycle{}, music.TrackPlayerFunc(func(playCtx context.Context, _ music.VoiceConnection, track music.Track) error {
		requests <- musicStreamRequestForTrack(playCtx, track)
		attempt, _ := music.PlaybackAttemptFromContext(playCtx)
		if !failedFirst {
			failedFirst = true
			return &music.RecoverableTransportPlaybackError{SentPackets: 3118, ResumeMS: 59360, ResumeAttempt: attempt.ResumeAttempt, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", music.Track{URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	first := <-requests
	retry := <-requests
	if first.SeekMS != 0 {
		t.Fatalf("first attempt SeekMS = %d, want 0", first.SeekMS)
	}
	if retry.SeekMS != 59360 {
		t.Fatalf("retry attempt SeekMS = %d, want 59360", retry.SeekMS)
	}
}
