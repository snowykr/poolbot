package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func newInteraction(commandName string, options []*discordApplicationCommandDataOption) *discordInteractionCreate {
	return &discordInteractionCreate{Interaction: &discordInteraction{
		ID:        "interaction-1",
		AppID:     "app-1",
		Token:     "token-1",
		Type:      discordInteractionApplicationCommand,
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Member:    &discordMember{User: &discordUser{ID: "user-1"}},
		Data: discordApplicationCommandData{
			Name:    commandName,
			Options: options,
		},
	}}
}

func newChannelOption(name, channelID string) *discordApplicationCommandDataOption {
	return &discordApplicationCommandDataOption{
		Name:  name,
		Type:  discordApplicationCommandOptionChannel,
		Value: channelID,
	}
}

func newStringOption(name, value string) *discordApplicationCommandDataOption {
	return &discordApplicationCommandDataOption{
		Name:  name,
		Type:  discordApplicationCommandOptionString,
		Value: value,
	}
}

func newRoleOption(name, roleID string) *discordApplicationCommandDataOption {
	return &discordApplicationCommandDataOption{
		Name:  name,
		Type:  discordApplicationCommandOptionRole,
		Value: roleID,
	}
}

func newUserOption(name, userID string) *discordApplicationCommandDataOption {
	return &discordApplicationCommandDataOption{
		Name:  name,
		Type:  discordApplicationCommandOptionUser,
		Value: userID,
	}
}

func newSubcommandOption(name string, options ...*discordApplicationCommandDataOption) *discordApplicationCommandDataOption {
	return &discordApplicationCommandDataOption{
		Name:    name,
		Type:    discordApplicationCommandOptionSubCommand,
		Options: options,
	}
}

func newSubcommandGroupOption(name string, options ...*discordApplicationCommandDataOption) *discordApplicationCommandDataOption {
	return &discordApplicationCommandDataOption{
		Name:    name,
		Type:    discordApplicationCommandOptionSubCommandGroup,
		Options: options,
	}
}

func newSessionWithUser(userID string) *discordSession {
	user := &discordUser{ID: userID, Username: "poolbot"}
	return &discordSession{State: &discordState{User: user, Ready: discordReady{User: user}}}
}

func newInteractionWithResolved(commandName string, options []*discordApplicationCommandDataOption, users map[string]*discordUser, members map[string]*discordMember) *discordInteractionCreate {
	i := newInteraction(commandName, options)
	i.Data = discordApplicationCommandData{
		Name:    commandName,
		Options: options,
		Resolved: &discordApplicationCommandInteractionDataResolved{
			Users:   users,
			Members: members,
		},
	}
	return i
}

func newCommandOptions(options []*discordApplicationCommandDataOption) []*commandInteractionOption {
	return newCommandInteractionOptionsFromDiscord(options)
}

func invokePoolBotCommand(b *Bot, session *discordSession, i *discordInteractionCreate) {
	resolveInteractionChannelOptions(i)
	b.handleApplicationCommandInteractionHandle(newCommandInteractionHandleWithIdentity(i, func() string {
		if session == nil || session.State == nil || session.State.User == nil {
			return ""
		}
		return session.State.User.ID
	}()))
}

func invokeDeleteCommand(b *Bot, i *discordInteractionCreate, options []*discordApplicationCommandDataOption) {
	invokeDeleteLeafCommand(b, i, "설정", options)
}

func invokeDeleteLeafCommand(b *Bot, i *discordInteractionCreate, leafName string, options []*discordApplicationCommandDataOption) {
	handle := newCommandInteractionHandleWithIdentity(i, "")
	ctx := poolBotInteractionContext{
		GuildID:           i.GuildID,
		ChannelID:         i.ChannelID,
		MemberPermissions: discordPermissionAdministrator,
		ResolvedChannels:  resolvedChannelsForOptions(i.GuildID, discordPermissionAdministrator, options),
	}
	b.handlePoolBotCommandInvocationHandle(handle, ctx, poolBotCommandInvocation{
		PrimaryName: "삭제",
		LeafName:    leafName,
		Options:     newCommandOptions(options),
	})
}

func invokeTTSChannelCommand(b *Bot, session *discordSession, i *discordInteractionCreate, options []*discordApplicationCommandDataOption) {
	b.handleTTSChannelHandle(newCommandInteractionHandleWithIdentity(i, func() string {
		if session == nil || session.State == nil || session.State.User == nil {
			return ""
		}
		return session.State.User.ID
	}()), newCommandOptions(options))
}

func invokeTTSExternalBotUserCommand(b *Bot, session *discordSession, i *discordInteractionCreate, options []*discordApplicationCommandDataOption) {
	handle := newCommandInteractionHandleWithIdentity(i, func() string {
		if session == nil || session.State == nil || session.State.User == nil {
			return ""
		}
		return session.State.User.ID
	}())
	ctx, err := parsePoolBotInteractionContextHandle(handle)
	if err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	b.handleTTSExternalBotUserWithContextHandle(handle, ctx, newCommandOptions(options))
}

func invokeTTSChatRoleCommand(b *Bot, session *discordSession, i *discordInteractionCreate, options []*discordApplicationCommandDataOption) {
	if session != nil && b != nil && b.runtime == nil && b.stateCache == nil {
		bindTestDiscordSession(b, session)
	}
	handle := newCommandInteractionHandleWithIdentity(i, func() string {
		if session == nil || session.State == nil || session.State.User == nil {
			return ""
		}
		return session.State.User.ID
	}())
	ctx, err := parsePoolBotInteractionContextHandle(handle)
	if err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	b.handleTTSChatRoleWithContextHandle(handle, ctx, newCommandOptions(options))
}

func TestRespondWithEmbedRetriesOnceAndSetsEphemeralFlag(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)

	var responses []*discordInteractionResponse
	callCount := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		callCount++
		responses = append(responses, response)
		if callCount == 1 {
			return fmt.Errorf("temporary failure")
		}
		return nil
	}

	b.respondWithEmbedHandle(newCommandInteractionHandleWithIdentity(i, ""), "title", "desc", 0x123456, true)

	if callCount != 2 {
		t.Fatalf("expected 2 response attempts, got %d", callCount)
	}
	if len(responses) != 2 {
		t.Fatalf("expected 2 captured responses, got %d", len(responses))
	}
	if responses[0].Type != discordInteractionResponseCreateMessageWithSource {
		t.Fatalf("expected channel message response, got %v", responses[0].Type)
	}
	if responses[0].Data.Flags != discordMessageFlagEphemeral {
		t.Fatalf("expected ephemeral flag, got %v", responses[0].Data.Flags)
	}
	if responses[0].Data.Embeds[0].Title != "title" || responses[0].Data.Embeds[0].Description != "desc" {
		t.Fatalf("unexpected embed payload: %+v", responses[0].Data.Embeds[0])
	}
}

func TestRespondInteractionDeferredReturnsErrorAfterRetry(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)

	callCount := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		callCount++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response type, got %v", response.Type)
		}
		if response.Data.Flags != discordMessageFlagEphemeral {
			t.Fatalf("expected deferred response to be ephemeral, got %v", response.Data.Flags)
		}
		return fmt.Errorf("still failing")
	}

	err := b.respondInteractionDeferredHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err == nil {
		t.Fatal("expected deferred response error after retry")
	}
	if callCount != 2 {
		t.Fatalf("expected 2 deferred response attempts, got %d", callCount)
	}
}

func TestRespondWithEmbedRetriesOnceUsingNativeHandleSender(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(newInteraction("풀봇", nil), "")

	callCount := 0
	handle.respondSpecFn = func(spec commandMessageSpec, responseType commandInteractionResponseType) error {
		callCount++
		if responseType != commandInteractionResponseCreateMessage {
			t.Fatalf("expected create message response type, got %v", responseType)
		}
		if !spec.Ephemeral {
			t.Fatalf("expected ephemeral native response spec, got %+v", spec)
		}
		if len(spec.Embeds) != 1 || spec.Embeds[0].Title != "title" || spec.Embeds[0].Description != "desc" {
			t.Fatalf("unexpected native response spec: %+v", spec)
		}
		if callCount == 1 {
			return fmt.Errorf("temporary failure")
		}
		return nil
	}
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		t.Fatal("discord interaction respond fallback should not be used for native handle sender")
		return nil
	}

	b.respondWithEmbedHandle(handle, "title", "desc", 0x123456, true)

	if callCount != 2 {
		t.Fatalf("expected 2 native response attempts, got %d", callCount)
	}
}

func TestRespondInteractionDeferredReturnsErrorAfterRetryUsingNativeHandleSender(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(newInteraction("풀봇", nil), "")

	callCount := 0
	handle.respondSpecFn = func(spec commandMessageSpec, responseType commandInteractionResponseType) error {
		callCount++
		if responseType != commandInteractionResponseDeferredMessage {
			t.Fatalf("expected deferred response type, got %v", responseType)
		}
		if !spec.Ephemeral {
			t.Fatalf("expected deferred native response to be ephemeral, got %+v", spec)
		}
		return fmt.Errorf("still failing")
	}

	err := b.respondInteractionDeferredHandle(handle)
	if err == nil {
		t.Fatal("expected native deferred response error after retry")
	}
	if callCount != 2 {
		t.Fatalf("expected 2 native deferred response attempts, got %d", callCount)
	}
}

func TestFollowUpWithEmbedRetriesOnceAndUsesEphemeralWebhookParams(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)

	callCount := 0
	var paramsSeen []*discordWebhookParams
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		callCount++
		if !wait {
			t.Fatal("expected followup to request wait=true")
		}
		paramsSeen = append(paramsSeen, params)
		if callCount == 1 {
			return nil, fmt.Errorf("temporary followup failure")
		}
		return &discordMessage{ID: "message-1"}, nil
	}

	b.followUpWithEmbedHandle(newCommandInteractionHandleWithIdentity(i, ""), "done", "ok", 0x57F287)

	if callCount != 2 {
		t.Fatalf("expected 2 followup attempts, got %d", callCount)
	}
	if len(paramsSeen) != 2 {
		t.Fatalf("expected 2 captured followups, got %d", len(paramsSeen))
	}
	if paramsSeen[0].Flags != discordMessageFlagEphemeral {
		t.Fatalf("expected followup to be ephemeral, got %v", paramsSeen[0].Flags)
	}
	if paramsSeen[0].Embeds[0].Title != "done" || paramsSeen[0].Embeds[0].Description != "ok" {
		t.Fatalf("unexpected followup embed payload: %+v", paramsSeen[0].Embeds[0])
	}
}

func TestFollowUpWithEmbedRetriesOnceUsingNativeHandleSender(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(newInteraction("풀봇", nil), "")
	messageID := snowflakeID(time.Date(2026, time.March, 16, 11, 30, 0, 0, time.UTC))

	callCount := 0
	handle.followupSpecFn = func(spec commandMessageSpec) (*discordMessage, error) {
		callCount++
		if !spec.Ephemeral {
			t.Fatalf("expected native followup to be ephemeral, got %+v", spec)
		}
		if len(spec.Embeds) != 1 || spec.Embeds[0].Title != "done" || spec.Embeds[0].Description != "ok" {
			t.Fatalf("unexpected native followup spec: %+v", spec)
		}
		if callCount == 1 {
			return nil, fmt.Errorf("temporary followup failure")
		}
		return &discordMessage{ID: messageID}, nil
	}
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		t.Fatal("discord followup fallback should not be used for native handle sender")
		return nil, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("ephemeral native followups should skip config lookup")
		return nil, nil
	}

	b.followUpWithEmbedHandle(handle, "done", "ok", 0x57F287)

	if callCount != 2 {
		t.Fatalf("expected 2 native followup attempts, got %d", callCount)
	}
}

func TestFollowUpWithEmbedNoQueueOnSendFailure(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)

	callCount := 0
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		callCount++
		if !wait {
			t.Fatal("expected followup to request wait=true")
		}
		if params == nil || params.Flags != discordMessageFlagEphemeral {
			t.Fatalf("expected ephemeral followup params, got %+v", params)
		}
		return nil, fmt.Errorf("followup send failed")
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("failed followup sends must not enqueue timer expiry rows")
		return nil
	}

	b.followUpWithEmbedHandle(newCommandInteractionHandleWithIdentity(i, ""), "done", "ok", 0x57F287)

	if callCount != 2 {
		t.Fatalf("expected 2 failed followup attempts, got %d", callCount)
	}
}

func TestOnInteractionCreateIgnoresUnsupportedInteractionTypes(t *testing.T) {
	b := newTestBot()
	called := false
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		called = true
		return nil
	}

	i := &discordInteractionCreate{Interaction: &discordInteraction{Type: discordInteractionMessageComponent}}
	b.onInteractionCreate(i)

	if called {
		t.Fatal("expected non-command interaction to be ignored")
	}
}

func TestOnInteractionCreateIgnoresMusicPanelComponentWithoutGenericResponder(t *testing.T) {
	b := newTestBot()
	panelConfigTouched := false
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		panelConfigTouched = true
		t.Fatal("generic interaction route must not enter music panel component handler")
		return nil, nil
	}

	i := &discordInteractionCreate{
		Interaction: &discordInteraction{
			Type:      discordInteractionMessageComponent,
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Member:    &discordMember{User: &discordUser{ID: "user-1"}},
			Data:      musicPanelComponentData{CustomID: musicPanelAddCustomID, MessageID: "panel-1"},
		},
	}
	b.onInteractionCreate(i)

	if panelConfigTouched {
		t.Fatal("expected generic music panel component interaction to be ignored")
	}
}

func TestOnInteractionCreateIgnoresMusicPanelModalWithoutGenericResponder(t *testing.T) {
	b := newTestBot()
	panelConfigTouched := false
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		panelConfigTouched = true
		t.Fatal("generic interaction route must not enter music panel modal handler")
		return nil, nil
	}

	i := &discordInteractionCreate{
		Interaction: &discordInteraction{
			Type:      discordInteractionModalSubmit,
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Member:    &discordMember{User: &discordUser{ID: "user-1"}},
			Data:      musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "lofi"}, MessageID: "panel-1"},
		},
	}
	b.onInteractionCreate(i)

	if panelConfigTouched {
		t.Fatal("expected generic music panel modal interaction to be ignored")
	}
}

func TestOnInteractionCreateRoutesDeleteStatusFlow(t *testing.T) {
	b := newTestBot()
	now := time.Date(2026, time.March, 13, 10, 0, 0, 0, time.UTC)
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	config := &models.Channel{Enabled: true, Option: CleanupModeTimer, Interval: 600}

	deferredCalls := 0
	var followupTitle, followupDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("expected channel lookup for %s, got %s", channel.ID, channelID)
		}
		return channel, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected config lookup for %s/%s", guildID, channelID)
		}
		return config, nil
	}
	b.timerNowFn = func() time.Time { return now }
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}

	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("삭제",
			newSubcommandOption("상태",
				newChannelOption("채널", channel.ID),
			),
		),
	})
	i.Member.Permissions = discordPermissionAdministrator
	resolveInteractionChannelOptions(i)

	b.onInteractionCreate(i)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if followupTitle != "ℹ️ general 채널 상태" {
		t.Fatalf("expected status followup title, got %q", followupTitle)
	}
	if followupDescription != "**• 메시지 보관 시간**: 10분\n\n각 메시지는 저장된 만료 시각에 맞춰 가능한 한 가깝게 삭제됩니다." {
		t.Fatalf("unexpected status description: %q", followupDescription)
	}
}

func TestHandleDeleteStatusDefaultsToInteractionChannel(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	i.ChannelID = "interaction-channel"
	channel := &discordChannel{ID: i.ChannelID, GuildID: "guild-1", Name: "current"}
	config := &models.Channel{Enabled: false}

	var lookedUpChannelID string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookedUpChannelID = channelID
		return channel, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected config lookup for %s/%s", guildID, channelID)
		}
		return config, nil
	}

	invokeDeleteLeafCommand(b, i, "상태", nil)

	if lookedUpChannelID != i.ChannelID {
		t.Fatalf("expected status to default to interaction channel %q, got %q", i.ChannelID, lookedUpChannelID)
	}
}

func TestHandleDeleteStatusUsesExplicitChannel(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	i.ChannelID = "interaction-channel"
	explicitChannel := &discordChannel{ID: "explicit-channel", GuildID: "guild-1", Name: "other"}
	config := &models.Channel{Enabled: false}

	var lookedUpChannelID string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookedUpChannelID = channelID
		return explicitChannel, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != explicitChannel.GuildID || channelID != explicitChannel.ID {
			t.Fatalf("unexpected config lookup for %s/%s", guildID, channelID)
		}
		return config, nil
	}

	invokeDeleteLeafCommand(b, i, "상태", []*discordApplicationCommandDataOption{
		newChannelOption("채널", explicitChannel.ID),
	})

	if lookedUpChannelID != explicitChannel.ID {
		t.Fatalf("expected status to use explicit channel %q, got %q", explicitChannel.ID, lookedUpChannelID)
	}
}

func TestHandleDeleteStatusReportsLookupFailure(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var followupTitle, followupDescription string
	configLookups := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("expected channel lookup for %s, got %s", channel.ID, channelID)
		}
		return channel, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		configLookups++
		return nil, fmt.Errorf("config unavailable")
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}

	invokeDeleteLeafCommand(b, i, "상태", []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if configLookups != 1 {
		t.Fatalf("expected one config lookup after channel resolution, got %d", configLookups)
	}
	if followupTitle != "❌ 오류 발생" || followupDescription != "상태를 확인하는 중 오류가 발생했습니다." {
		t.Fatalf("unexpected status lookup failure followup: %q / %q", followupTitle, followupDescription)
	}
}

func TestHandleDeleteStatusReportsChannelLookupFailure(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)

	var followupTitle, followupDescription string
	configLookups := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "missing-channel" {
			t.Fatalf("expected channel lookup for missing-channel, got %s", channelID)
		}
		return nil, fmt.Errorf("missing channel")
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		configLookups++
		return nil, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}

	invokeDeleteLeafCommand(b, i, "상태", []*discordApplicationCommandDataOption{
		newChannelOption("채널", "missing-channel"),
	})

	if configLookups != 0 {
		t.Fatalf("expected no config lookup after channel resolution failure, got %d", configLookups)
	}
	if followupTitle != "❌ 오류" || followupDescription != "채널을 찾을 수 없습니다." {
		t.Fatalf("unexpected status channel lookup failure followup: %q / %q", followupTitle, followupDescription)
	}
}

func TestDeleteSetupStatusIsRejected(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var followupTitle, followupDescription string
	configLookups := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("expected channel lookup for %s, got %s", channel.ID, channelID)
		}
		return channel, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		configLookups++
		return nil, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}

	invokeDeleteCommand(b, i, []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
		newStringOption("옵션", "상태"),
	})

	if configLookups != 0 {
		t.Fatalf("expected legacy setup status not to load config, got %d lookups", configLookups)
	}
	if followupTitle != "❌ 오류" || followupDescription != autoCleanupUnknownOptionMessage {
		t.Fatalf("unexpected legacy setup status rejection: %q / %q", followupTitle, followupDescription)
	}
}
func TestDeleteDisableRejectsLegacyDirectShapeWithoutStoppingCleanup(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("삭제",
			newChannelOption("채널", "channel-1"),
			newStringOption("옵션", "타이머 삭제"),
			newStringOption("시간", "끄기"),
		),
	})
	i.Member.Permissions = discordPermissionAdministrator

	var removed bool
	var gotTitle, gotDescription string
	b.removeChannelConfigFn = func(string, string) error {
		removed = true
		return nil
	}
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		gotTitle = response.Data.Embeds[0].Title
		gotDescription = response.Data.Embeds[0].Description
		return nil
	}

	invokePoolBotCommand(b, nil, i)

	if removed {
		t.Fatal("expected stale direct delete shape not to remove cleanup config")
	}
	if gotTitle != "❌ 오류" || gotDescription != deleteCommandShapeChangedMessage {
		t.Fatalf("unexpected stale-shape response: %q / %q", gotTitle, gotDescription)
	}
}

func TestOnInteractionCreateUnknownCommandDoesNothing(t *testing.T) {
	b := newTestBot()
	called := false
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		called = true
		return nil
	}

	b.onInteractionCreate(newInteraction("다른명령", nil))

	if called {
		t.Fatal("expected unknown command to be ignored")
	}
}

func TestHandlePoolBotCommandRejectsDeleteWithoutPermission(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("삭제",
			newSubcommandOption("설정"),
		),
	})

	var gotTitle, gotDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		gotTitle = response.Data.Embeds[0].Title
		gotDescription = response.Data.Embeds[0].Description
		return nil
	}

	invokePoolBotCommand(b, nil, i)

	if gotTitle != "❌ 권한 없음" {
		t.Fatalf("expected permission denial title, got %q", gotTitle)
	}
	if gotDescription == "" {
		t.Fatal("expected permission denial description")
	}
}

func TestHandleTTSChannelTriggersReconcileAfterSave(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, newSessionWithUser("app-1"))
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	externalBotUserID := "role-bot"
	chatRoleID := "role-chat"
	storedConfig := &models.TTSChannel{
		GuildID:           channel.GuildID,
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: &externalBotUserID,
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}

	deferredCalls := 0
	upsertCalls := 0
	var title, description string
	callOrder := make([]string, 0, 2)
	reconcileGuildID := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != channel.GuildID {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		callOrder = append(callOrder, "save")
		upsertCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, channelID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("channel handler should avoid full-row TTS config replacement")
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		callOrder = append(callOrder, "reconcile")
		reconcileGuildID = guildID
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped channel upsert, got %d", upsertCalls)
	}
	if storedConfig.GuildID != channel.GuildID {
		t.Fatalf("unexpected saved guild: %s", storedConfig.GuildID)
	}
	if storedConfig.ChannelID == nil || *storedConfig.ChannelID != channel.ID {
		t.Fatalf("unexpected saved channel: %+v", storedConfig.ChannelID)
	}
	if storedConfig.ExternalBotUserID == nil || *storedConfig.ExternalBotUserID != externalBotUserID {
		t.Fatalf("expected external bot user ID to be preserved, got %+v", storedConfig.ExternalBotUserID)
	}
	if storedConfig.ChatRoleID == nil || *storedConfig.ChatRoleID != chatRoleID {
		t.Fatalf("expected chat role to be preserved, got %+v", storedConfig.ChatRoleID)
	}
	if reconcileGuildID != channel.GuildID {
		t.Fatalf("expected reconcile for guild %s, got %q", channel.GuildID, reconcileGuildID)
	}
	if len(callOrder) != 2 || callOrder[0] != "save" || callOrder[1] != "reconcile" {
		t.Fatalf("expected save before reconcile, got %v", callOrder)
	}
	if !storedConfig.Enabled {
		t.Fatal("expected TTS config to remain enabled")
	}
	if title != "🔊 TTS 채널 설정 완료" {
		t.Fatalf("unexpected success title: %q", title)
	}
	if !strings.Contains(description, "**재생 모드**: 현재 선택된 TTS 봇은 <@role-bot> 입니다. PoolBot의 직접 음성 참여는 비활성화되어 있습니다. PoolBot으로 재생하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 다시 선택하세요.") {
		t.Fatalf("expected external-bot playback warning, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 완료") {
		t.Fatalf("expected complete-config message, got %q", description)
	}
}

func TestHandleTTSChannelReportsIncompleteAccessSetup(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	chatRoleID := "role-chat"
	storedConfig := &models.TTSChannel{
		GuildID:           channel.GuildID,
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: nil,
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}

	deferredCalls := 0
	upsertCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != channel.GuildID {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		upsertCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, channelID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ChatRoleID: &chatRoleID, Enabled: true}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("channel handler should avoid full-row TTS config replacement")
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped channel upsert, got %d", upsertCalls)
	}
	if storedConfig.ExternalBotUserID != nil {
		t.Fatalf("expected external bot user ID to remain unset, got %+v", storedConfig.ExternalBotUserID)
	}
	if storedConfig.ChatRoleID == nil || *storedConfig.ChatRoleID != chatRoleID {
		t.Fatalf("expected chat role to be preserved, got %+v", storedConfig.ChatRoleID)
	}
	if title != "🔊 TTS 채널 설정 완료" {
		t.Fatalf("unexpected success title: %q", title)
	}
	if !strings.Contains(description, "**재생 모드**: 아직 활성화되지 않았습니다. `/풀봇 tts 봇`에서 PoolBot 자신을 선택해야 음성 참여가 활성화됩니다.") {
		t.Fatalf("expected playback-not-ready message, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 역할 설정 대기 중") {
		t.Fatalf("expected incomplete-config message, got %q", description)
	}
	if !strings.Contains(description, "선택된 TTS 봇") {
		t.Fatalf("expected missing selected-bot details, got %q", description)
	}
}

func TestHandleTTSChannelTreatsWhitespaceRoleIDsAsUnset(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	chatRoleID := "role-chat"
	whitespaceExternalBotUserID := "  \t  "
	storedConfig := &models.TTSChannel{
		GuildID:           channel.GuildID,
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: &whitespaceExternalBotUserID,
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}

	var description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != channel.GuildID {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, channelID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &whitespaceExternalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, gotDescription string, _ int) {
		description = gotDescription
	}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if !strings.Contains(description, "**재생 모드**: 아직 활성화되지 않았습니다. `/풀봇 tts 봇`에서 PoolBot 자신을 선택해야 음성 참여가 활성화됩니다.") {
		t.Fatalf("expected playback-not-ready message for blank selected bot, got %q", description)
	}
	if strings.Contains(description, "**접근 제어 상태**: 완료") {
		t.Fatalf("expected whitespace external bot to remain incomplete, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 역할 설정 대기 중") {
		t.Fatalf("expected waiting state for whitespace external bot, got %q", description)
	}
	if !strings.Contains(description, "선택된 TTS 봇") {
		t.Fatalf("expected missing selected-bot details, got %q", description)
	}
}

func TestHandleTTSChannelUsesFieldScopedUpsert(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	storedConfig := &models.TTSChannel{GuildID: channel.GuildID, ChannelID: &channel.ID, Enabled: true}
	deferredCalls := 0
	upsertCalls := 0
	reconcileGuildID := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != channel.GuildID {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		upsertCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, channelID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, Enabled: true}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("channel handler should avoid full-row TTS config replacement")
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		reconcileGuildID = guildID
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, _ string, _ int) {}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped channel upsert, got %d", upsertCalls)
	}
	if reconcileGuildID != channel.GuildID {
		t.Fatalf("expected reconcile for guild %s, got %q", channel.GuildID, reconcileGuildID)
	}
}

func TestHandleTTSChannelSchedulesReconcileEvenWhenReloadFails(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	deferredCalls := 0
	upsertCalls := 0
	reconcileGuildID := ""
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		upsertCalls++
		return nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return nil, fmt.Errorf("reload failed")
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		reconcileGuildID = guildID
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped channel upsert, got %d", upsertCalls)
	}
	if reconcileGuildID != channel.GuildID {
		t.Fatalf("expected reconcile for guild %s, got %q", channel.GuildID, reconcileGuildID)
	}
	if title != "🔊 TTS 채널 설정 완료" {
		t.Fatalf("expected success title after reload failure, got %q", title)
	}
	if !strings.Contains(description, "설정 저장은 완료되었습니다") {
		t.Fatalf("expected neutral fallback description after reload failure, got %q", description)
	}
	if strings.Contains(description, "**설정 상태**") {
		t.Fatalf("expected reload-failure fallback to avoid inferred setup state, got %q", description)
	}
}

func TestHandleTTSChannelRejectsInvalidChannelOption(t *testing.T) {
	b := newTestBot()
	deferredCalls := 0
	upsertCalls := 0
	reconcileCalls := 0
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		upsertCalls++
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		reconcileCalls++
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteraction("풀봇", nil)
	invalidOption := &discordApplicationCommandDataOption{Name: "채널", Type: discordApplicationCommandOptionChannel, Value: 123}

	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("handleTTSChannel should not panic on invalid channel option payload: %v", recovered)
		}
	}()

	invokeTTSChannelCommand(b, nil, i, []*discordApplicationCommandDataOption{invalidOption})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 0 {
		t.Fatalf("expected invalid channel option to skip persistence, got %d calls", upsertCalls)
	}
	if reconcileCalls != 0 {
		t.Fatalf("expected invalid channel option to skip reconcile, got %d calls", reconcileCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title for invalid channel option, got %q", title)
	}
	if description != "채널을 찾을 수 없습니다" {
		t.Fatalf("expected invalid channel option message, got %q", description)
	}
}

func TestHandleTTSExternalBotUserTriggersReconcileAfterSave(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	externalBotUserID := "external-bot-old"
	chatRoleID := "role-chat"
	storedConfig := &models.TTSChannel{
		GuildID:           channel.GuildID,
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: &externalBotUserID,
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}
	selectedUserID := "user-bot-new"

	deferredCalls := 0
	upsertCalls := 0
	var title, description string
	callOrder := make([]string, 0, 2)
	reconcileGuildID := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != channel.GuildID {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		callOrder = append(callOrder, "save")
		upsertCalls++
		if guildID != channel.GuildID || userID != selectedUserID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, userID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: stringPtr("old-channel"), ExternalBotUserID: &userID, ChatRoleID: &chatRoleID, Enabled: true}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("external-bot-user handler should avoid full-row TTS config replacement")
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		callOrder = append(callOrder, "reconcile")
		reconcileGuildID = guildID
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	invokeTTSExternalBotUserCommand(b, session, newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", selectedUserID)),
	}, map[string]*discordUser{
		selectedUserID: {ID: selectedUserID, Username: "external-bot", Bot: true},
	}, map[string]*discordMember{
		selectedUserID: {User: &discordUser{ID: selectedUserID}},
	}), []*discordApplicationCommandDataOption{
		newUserOption("봇", selectedUserID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped external-bot-user upsert, got %d", upsertCalls)
	}
	if storedConfig.GuildID != channel.GuildID {
		t.Fatalf("unexpected saved guild: %s", storedConfig.GuildID)
	}
	if storedConfig.ExternalBotUserID == nil || *storedConfig.ExternalBotUserID != selectedUserID {
		t.Fatalf("expected external bot user ID to be updated, got %+v", storedConfig.ExternalBotUserID)
	}
	if storedConfig.ChannelID == nil || *storedConfig.ChannelID != "old-channel" {
		t.Fatalf("expected channel to be preserved, got %+v", storedConfig.ChannelID)
	}
	if storedConfig.ChatRoleID == nil || *storedConfig.ChatRoleID != chatRoleID {
		t.Fatalf("expected chat role to be preserved, got %+v", storedConfig.ChatRoleID)
	}
	if reconcileGuildID != channel.GuildID {
		t.Fatalf("expected reconcile for guild %s, got %q", channel.GuildID, reconcileGuildID)
	}
	if len(callOrder) != 2 || callOrder[0] != "save" || callOrder[1] != "reconcile" {
		t.Fatalf("expected save before reconcile, got %v", callOrder)
	}
	if !storedConfig.Enabled {
		t.Fatal("expected TTS config to remain enabled")
	}
	if title != "🛡️ TTS 봇 설정 완료" {
		t.Fatalf("unexpected success title: %q", title)
	}
	if !strings.Contains(description, "**선택한 봇**: <@user-bot-new>") {
		t.Fatalf("expected selected role mention in description, got %q", description)
	}
	if !strings.Contains(description, "**재생 모드**: PoolBot의 직접 음성 참여가 비활성화되었습니다. 선택한 봇이 TTS 재생을 담당합니다.") {
		t.Fatalf("expected external-bot playback copy, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 완료") {
		t.Fatalf("expected complete-config message, got %q", description)
	}
}

func TestHandleTTSExternalBotUserTreatsPoolBotSelfAsDirectPlaybackMode(t *testing.T) {
	session := newSessionWithUser("app-1")
	b := newTestBot()
	selectedUserID := "app-1"
	chatRoleID := "role-chat"
	storedConfig := &models.TTSChannel{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: stringPtr("role-bot-old"),
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}

	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		if guildID != "guild-1" || userID != selectedUserID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, userID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: stringPtr("old-channel"), ExternalBotUserID: &userID, ChatRoleID: &chatRoleID, Enabled: true}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", selectedUserID)),
	}, map[string]*discordUser{
		selectedUserID: {ID: selectedUserID, Username: "poolbot", Bot: true},
	}, map[string]*discordMember{
		selectedUserID: {User: &discordUser{ID: selectedUserID}},
	})
	i.GuildID = "guild-1"
	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", selectedUserID),
	})

	if title != "🛡️ TTS 봇 설정 완료" {
		t.Fatalf("unexpected success title: %q", title)
	}
	if !strings.Contains(description, "**재생 모드**: PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다.") {
		t.Fatalf("expected self-mode playback copy, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 완료") {
		t.Fatalf("expected complete access-control copy, got %q", description)
	}
}

func TestHandleTTSExternalBotUserUsesResolvedBotIdentityForPlaybackMode(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, newSessionWithUser("runtime-bot"))
	session := newSessionWithUser("interaction-bot")
	selectedUserID := "interaction-bot"
	chatRoleID := "role-chat"
	storedConfig := &models.TTSChannel{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: stringPtr("external-bot-old"),
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}

	var description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		if guildID != "guild-1" || userID != selectedUserID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, userID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: stringPtr("old-channel"), ExternalBotUserID: &userID, ChatRoleID: &chatRoleID, Enabled: true}
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, gotDescription string, _ int) {
		description = gotDescription
	}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", selectedUserID)),
	}, map[string]*discordUser{
		selectedUserID: {ID: selectedUserID, Username: "poolbot", Bot: true},
	}, map[string]*discordMember{
		selectedUserID: {User: &discordUser{ID: selectedUserID}},
	})
	i.GuildID = "guild-1"
	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", selectedUserID),
	})

	if strings.Contains(description, "PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다.") {
		t.Fatalf("expected playback mode to use resolved runtime identity, got %q", description)
	}
	if !strings.Contains(description, "**재생 모드**: PoolBot의 직접 음성 참여가 비활성화되었습니다. 선택한 봇이 TTS 재생을 담당합니다.") {
		t.Fatalf("expected external-bot playback copy, got %q", description)
	}
}

func TestHandleTTSExternalBotUserTreatsWhitespaceChannelIDAsUnset(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	selectedUserID := "user-bot-new"
	chatRoleID := "role-chat"
	whitespaceChannelID := "  \t  "
	storedConfig := &models.TTSChannel{
		GuildID:           "guild-1",
		ChannelID:         &whitespaceChannelID,
		ExternalBotUserID: stringPtr("role-bot-old"),
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}

	var description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		if guildID != "guild-1" || userID != selectedUserID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, userID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: &whitespaceChannelID, ExternalBotUserID: &userID, ChatRoleID: &chatRoleID, Enabled: true}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, gotDescription string, _ int) {
		description = gotDescription
	}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", selectedUserID)),
	}, map[string]*discordUser{
		selectedUserID: {ID: selectedUserID, Username: "external-bot", Bot: true},
	}, map[string]*discordMember{
		selectedUserID: {User: &discordUser{ID: selectedUserID}},
	})
	i.GuildID = "guild-1"
	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", selectedUserID),
	})

	if strings.Contains(description, "**접근 제어 상태**: 완료") {
		t.Fatalf("expected whitespace channel id to remain incomplete, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 역할 설정 대기 중") {
		t.Fatalf("expected waiting state for whitespace channel id, got %q", description)
	}
	if !strings.Contains(description, "TTS 채널") {
		t.Fatalf("expected missing channel details, got %q", description)
	}
}

func TestHandleTTSExternalBotUserUsesInteractionGuildIDWithoutChannelLookup(t *testing.T) {
	b := newTestBot()
	selectedUserID := "user-bot-new"
	deferredCalls := 0
	session := newSessionWithUser("app-1")
	upsertCalls := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("external-bot-user save should not require current channel lookup when guild ID is present")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return nil, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		upsertCalls++
		if guildID != "guild-1" || userID != selectedUserID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, userID)
		}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("external-bot-user handler should avoid full-row TTS config replacement")
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, _ string, _ int) {}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", selectedUserID)),
	}, map[string]*discordUser{
		selectedUserID: {ID: selectedUserID, Username: "external-bot", Bot: true},
	}, map[string]*discordMember{
		selectedUserID: {User: &discordUser{ID: selectedUserID}},
	})
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", selectedUserID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected guild-scoped field upsert without channel lookup, got %d calls", upsertCalls)
	}
}

func TestHandleTTSExternalBotUserUsesFieldScopedUpsert(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	selectedUserID := "user-bot-new"
	storedConfig := &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &selectedUserID, Enabled: true}
	deferredCalls := 0
	upsertCalls := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		upsertCalls++
		if guildID != "guild-1" || userID != selectedUserID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, userID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &userID, Enabled: true}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("external-bot-user handler should avoid full-row TTS config replacement")
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, _ string, _ int) {}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", selectedUserID)),
	}, map[string]*discordUser{
		selectedUserID: {ID: selectedUserID, Username: "external-bot", Bot: true},
	}, map[string]*discordMember{
		selectedUserID: {User: &discordUser{ID: selectedUserID}},
	})
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", selectedUserID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped external-bot-user upsert, got %d", upsertCalls)
	}
}

func TestHandleTTSExternalBotUserRejectsInvalidUserOption(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	deferredCalls := 0
	upsertCalls := 0
	reconcileCalls := 0
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		upsertCalls++
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		reconcileCalls++
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	invalidOption := &discordApplicationCommandDataOption{Name: "봇", Type: discordApplicationCommandOptionUser, Value: 123}
	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		invalidOption,
	}, map[string]*discordUser{
		"user-1": {ID: "user-1", Username: "external-bot", Bot: true},
	}, map[string]*discordMember{
		"user-1": {User: &discordUser{ID: "user-1"}},
	})
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"

	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("handleTTSExternalBotUser should not panic on invalid user option payload: %v", recovered)
		}
	}()

	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{invalidOption})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 0 {
		t.Fatalf("expected invalid user option to skip persistence, got %d calls", upsertCalls)
	}
	if reconcileCalls != 0 {
		t.Fatalf("expected invalid user option to skip reconcile, got %d calls", reconcileCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title for invalid user option, got %q", title)
	}
	if description != "봇을 찾을 수 없습니다." {
		t.Fatalf("expected invalid user option message, got %q", description)
	}
}

func TestHandleTTSExternalBotUserRejectsNonMemberUser(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	deferredCalls := 0
	upsertCalls := 0
	reconcileCalls := 0
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		upsertCalls++
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		reconcileCalls++
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", "user-bot-new")),
	}, map[string]*discordUser{
		"user-bot-new": {ID: "user-bot-new", Username: "external-bot", Bot: true},
	}, map[string]*discordMember{})
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"

	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", "user-bot-new"),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 0 {
		t.Fatalf("expected non-member user to skip persistence, got %d calls", upsertCalls)
	}
	if reconcileCalls != 0 {
		t.Fatalf("expected non-member user to skip reconcile, got %d calls", reconcileCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title for non-member user, got %q", title)
	}
	if description != "선택한 계정은 서버 멤버가 아닙니다." {
		t.Fatalf("expected non-member rejection message, got %q", description)
	}
}

func TestHandleTTSExternalBotUserRejectsNonBotUser(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	deferredCalls := 0
	upsertCalls := 0
	reconcileCalls := 0
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		upsertCalls++
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		reconcileCalls++
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", "user-human-new")),
	}, map[string]*discordUser{
		"user-human-new": {ID: "user-human-new", Username: "human", Bot: false},
	}, map[string]*discordMember{
		"user-human-new": {User: &discordUser{ID: "user-human-new"}},
	})
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"

	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", "user-human-new"),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 0 {
		t.Fatalf("expected non-bot user to skip persistence, got %d calls", upsertCalls)
	}
	if reconcileCalls != 0 {
		t.Fatalf("expected non-bot user to skip reconcile, got %d calls", reconcileCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title for non-bot user, got %q", title)
	}
	if description != "선택한 계정은 봇 계정이 아닙니다." {
		t.Fatalf("expected non-bot rejection message, got %q", description)
	}
}

func TestHandleTTSChatRoleRejectsInvalidRoleOption(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	deferredCalls := 0
	upsertCalls := 0
	reconcileCalls := 0
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		upsertCalls++
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		reconcileCalls++
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	invalidOption := &discordApplicationCommandDataOption{Name: "역할", Type: discordApplicationCommandOptionRole, Value: 123}

	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("handleTTSChatRole should not panic on invalid role option payload: %v", recovered)
		}
	}()

	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{invalidOption})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 0 {
		t.Fatalf("expected invalid role option to skip persistence, got %d calls", upsertCalls)
	}
	if reconcileCalls != 0 {
		t.Fatalf("expected invalid role option to skip reconcile, got %d calls", reconcileCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title for invalid role option, got %q", title)
	}
	if description != "역할을 찾을 수 없습니다" {
		t.Fatalf("expected invalid role option message, got %q", description)
	}
}

func TestHandleTTSExternalBotUserSchedulesReconcileEvenWhenReloadFails(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	selectedUserID := "user-bot-new"
	deferredCalls := 0
	upsertCalls := 0
	reconcileGuildID := ""
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		upsertCalls++
		if guildID != "guild-1" || userID != selectedUserID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, userID)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return nil, fmt.Errorf("reload failed")
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		reconcileGuildID = guildID
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteractionWithResolved("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandOption("봇", newUserOption("봇", selectedUserID)),
	}, map[string]*discordUser{
		selectedUserID: {ID: selectedUserID, Username: "external-bot", Bot: true},
	}, map[string]*discordMember{
		selectedUserID: {User: &discordUser{ID: selectedUserID}},
	})
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	invokeTTSExternalBotUserCommand(b, session, i, []*discordApplicationCommandDataOption{
		newUserOption("봇", selectedUserID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped external-bot-user upsert, got %d", upsertCalls)
	}
	if reconcileGuildID != "guild-1" {
		t.Fatalf("expected reconcile for guild-1, got %q", reconcileGuildID)
	}
	if title != "🛡️ TTS 봇 설정 완료" {
		t.Fatalf("expected success title after reload failure, got %q", title)
	}
	if !strings.Contains(description, "설정 저장은 완료되었습니다") {
		t.Fatalf("expected neutral fallback description after reload failure, got %q", description)
	}
	if strings.Contains(description, "**접근 제어 상태**") {
		t.Fatalf("expected reload-failure fallback to avoid inferred setup state, got %q", description)
	}
}

func TestHandleTTSChatRoleTriggersReconcileAfterSave(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	externalBotUserID := "role-bot"
	chatRoleID := "role-chat-old"
	storedConfig := &models.TTSChannel{
		GuildID:           channel.GuildID,
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: &externalBotUserID,
		ChatRoleID:        &chatRoleID,
		Enabled:           true,
	}
	selectedRoleID := "role-chat-new"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: channel.GuildID, Roles: []*discordRole{{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: "role-requester-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: selectedRoleID, Position: 9}}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: channel.GuildID, User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	upsertCalls := 0
	var title, description string
	callOrder := make([]string, 0, 2)
	reconcileGuildID := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != channel.GuildID {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		callOrder = append(callOrder, "save")
		upsertCalls++
		if guildID != channel.GuildID || roleID != selectedRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: stringPtr("old-channel"), ExternalBotUserID: &externalBotUserID, ChatRoleID: &roleID, Enabled: true}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("chat-role handler should avoid full-row TTS config replacement")
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		callOrder = append(callOrder, "reconcile")
		reconcileGuildID = guildID
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = channel.GuildID
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}
	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped chat-role upsert, got %d", upsertCalls)
	}
	if storedConfig.GuildID != channel.GuildID {
		t.Fatalf("unexpected saved guild: %s", storedConfig.GuildID)
	}
	if storedConfig.ChatRoleID == nil || *storedConfig.ChatRoleID != selectedRoleID {
		t.Fatalf("expected chat role to be updated, got %+v", storedConfig.ChatRoleID)
	}
	if storedConfig.ChannelID == nil || *storedConfig.ChannelID != "old-channel" {
		t.Fatalf("expected channel to be preserved, got %+v", storedConfig.ChannelID)
	}
	if storedConfig.ExternalBotUserID == nil || *storedConfig.ExternalBotUserID != externalBotUserID {
		t.Fatalf("expected external bot user ID to be preserved, got %+v", storedConfig.ExternalBotUserID)
	}
	if reconcileGuildID != channel.GuildID {
		t.Fatalf("expected reconcile for guild %s, got %q", channel.GuildID, reconcileGuildID)
	}
	if len(callOrder) != 2 || callOrder[0] != "save" || callOrder[1] != "reconcile" {
		t.Fatalf("expected save before reconcile, got %v", callOrder)
	}
	if !storedConfig.Enabled {
		t.Fatal("expected TTS config to remain enabled")
	}
	if title != "💬 TTS 채팅 역할 설정 완료" {
		t.Fatalf("unexpected success title: %q", title)
	}
	if !strings.Contains(description, "**선택한 채팅 역할**: <@&role-chat-new>") {
		t.Fatalf("expected selected role mention in description, got %q", description)
	}
	if !strings.Contains(description, "**재생 모드**: 현재 선택된 TTS 봇은 <@role-bot> 입니다. PoolBot의 직접 음성 참여는 비활성화되어 있습니다. PoolBot으로 재생하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 다시 선택하세요.") {
		t.Fatalf("expected external-bot playback warning, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 완료") {
		t.Fatalf("expected complete-config message, got %q", description)
	}
}

func TestHandleTTSChatRoleHandleUsesConfiguredRuntimeWithoutSession(t *testing.T) {
	b := newTestBot()
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "poolbot", Username: "poolbot"}
	bindTestDiscordSession(b, session)

	selectedRoleID := "role-chat-new"
	externalBotUserID := "role-bot"
	storedConfig := &models.TTSChannel{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("old-channel"),
		ExternalBotUserID: &externalBotUserID,
		ChatRoleID:        stringPtr("role-old"),
		Enabled:           true,
	}

	if err := session.State.GuildAdd(&discordGuild{
		ID: "guild-1",
		Roles: []*discordRole{
			{ID: "guild-1", Name: "@everyone"},
			{ID: selectedRoleID, Name: "chat", Position: 3},
			{ID: "role-requester-high", Name: "requester", Position: 9},
			{ID: "role-bot-high", Name: "bot-high", Position: 12, Permissions: discordPermissionManageRoles},
		},
	}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{
		GuildID: "guild-1",
		User:    &discordUser{ID: "poolbot"},
		Roles:   []string{"role-bot-high"},
	}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		deferredCalls++
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		if guildID != "guild-1" || roleID != selectedRoleID {
			t.Fatalf("unexpected upsert args: %s/%s", guildID, roleID)
		}
		storedConfig = &models.TTSChannel{
			GuildID:           guildID,
			ChannelID:         stringPtr("old-channel"),
			ExternalBotUserID: &externalBotUserID,
			ChatRoleID:        &roleID,
			Enabled:           true,
		}
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}
	handle := newCommandInteractionHandleWithIdentity(i, "")
	ctx, err := parsePoolBotInteractionContextHandle(handle)
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}

	b.handleTTSChatRoleWithContextHandle(handle, ctx, newCommandOptions([]*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	}))

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if title != "💬 TTS 채팅 역할 설정 완료" {
		t.Fatalf("unexpected success title: %q", title)
	}
	if !strings.Contains(description, "<@&"+selectedRoleID+">") {
		t.Fatalf("expected selected role mention, got %q", description)
	}
}

func TestHandleTTSChatRoleTreatsWhitespaceChannelIDAsUnset(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-new"
	externalBotUserID := "role-bot"
	whitespaceChannelID := "  \t  "
	storedConfig := &models.TTSChannel{
		GuildID:           "guild-1",
		ChannelID:         &whitespaceChannelID,
		ExternalBotUserID: &externalBotUserID,
		ChatRoleID:        stringPtr("role-chat-old"),
		Enabled:           true,
	}
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: "role-requester-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: selectedRoleID, Position: 9}}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	var description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		if guildID != "guild-1" || roleID != selectedRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChannelID: &whitespaceChannelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &roleID, Enabled: true}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, gotDescription string, _ int) {
		description = gotDescription
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}
	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if !strings.Contains(description, "**재생 모드**: 현재 선택된 TTS 봇은 <@role-bot> 입니다. PoolBot의 직접 음성 참여는 비활성화되어 있습니다. PoolBot으로 재생하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 다시 선택하세요.") {
		t.Fatalf("expected external-bot playback warning, got %q", description)
	}
	if strings.Contains(description, "**접근 제어 상태**: 완료") {
		t.Fatalf("expected whitespace channel id to remain incomplete, got %q", description)
	}
	if !strings.Contains(description, "**접근 제어 상태**: 역할 설정 대기 중") {
		t.Fatalf("expected waiting state for whitespace channel id, got %q", description)
	}
	if !strings.Contains(description, "TTS 채널") {
		t.Fatalf("expected missing channel details, got %q", description)
	}
}

func TestHandleTTSChatRoleUsesInteractionGuildIDWithoutChannelLookup(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-new"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: "role-requester-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: selectedRoleID, Position: 9}}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}
	deferredCalls := 0
	upsertCalls := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("chat-role save should not require current channel lookup when guild ID is present")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return nil, nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		upsertCalls++
		if guildID != "guild-1" || roleID != selectedRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("chat-role handler should avoid full-row TTS config replacement")
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, _ string, _ int) {}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}
	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected guild-scoped field upsert without channel lookup, got %d calls", upsertCalls)
	}
}

func TestHandleTTSChatRoleUsesFieldScopedUpsert(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-new"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: "role-requester-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: selectedRoleID, Position: 9}}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}
	storedConfig := &models.TTSChannel{GuildID: "guild-1", ChatRoleID: &selectedRoleID, Enabled: true}
	deferredCalls := 0
	upsertCalls := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		upsertCalls++
		if guildID != "guild-1" || roleID != selectedRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		storedConfig = &models.TTSChannel{GuildID: guildID, ChatRoleID: &roleID, Enabled: true}
		return nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("chat-role handler should avoid full-row TTS config replacement")
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _ string, _ string, _ int) {}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}
	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped chat-role upsert, got %d", upsertCalls)
	}
}

func TestHandleTTSChatRoleSchedulesReconcileEvenWhenReloadFails(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-new"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: "role-requester-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: selectedRoleID, Position: 9}}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}
	deferredCalls := 0
	upsertCalls := 0
	reconcileGuildID := ""
	title := ""
	description := ""
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		upsertCalls++
		if guildID != "guild-1" || roleID != selectedRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return nil, fmt.Errorf("reload failed")
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		reconcileGuildID = guildID
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}
	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped chat-role upsert, got %d", upsertCalls)
	}
	if reconcileGuildID != "guild-1" {
		t.Fatalf("expected reconcile for guild-1, got %q", reconcileGuildID)
	}
	if title != "💬 TTS 채팅 역할 설정 완료" {
		t.Fatalf("expected success title after reload failure, got %q", title)
	}
	if !strings.Contains(description, "설정 저장은 완료되었습니다") {
		t.Fatalf("expected neutral fallback description after reload failure, got %q", description)
	}
	if strings.Contains(description, "**설정 상태**") {
		t.Fatalf("expected reload-failure fallback to avoid inferred setup state, got %q", description)
	}
}

func TestHandleTTSChatRoleRejectsEveryoneRole(t *testing.T) {
	b := newTestBot()
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{{ID: "guild-1", Position: 0, Permissions: discordPermissionManageRoles}, {ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: "role-requester-high", Position: 10, Permissions: discordPermissionManageRoles}}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.upsertTTSChatRoleIDFn = func(string, string) error {
		t.Fatal("@everyone role should not be persisted")
		return nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("@everyone role should fail before config lookup")
		return nil, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("@everyone role should not trigger reconcile")
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.ChannelID = "missing-channel"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}

	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", "guild-1"),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "@everyone") {
		t.Fatalf("expected @everyone rejection message, got %q", description)
	}
}

func TestHandleTTSChatRoleRejectsRoleAboveBot(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-high"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{
		{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles},
		{ID: selectedRoleID, Position: 11},
	}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("unmanageable chat role should fail before channel lookup")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("unmanageable chat role should fail before config lookup")
		return nil, nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("unmanageable chat role should not be persisted")
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("unmanageable chat role should not trigger reconcile")
	}

	invokeTTSChatRoleCommand(b, session, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "봇의 최고 역할보다 높거나 같아") {
		t.Fatalf("expected hierarchy rejection message, got %q", description)
	}
}

func TestHandleTTSChatRoleRejectsWhenRequesterRoleHierarchyIsInsufficientWithoutManageRoles(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-allowed"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{
		{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles},
		{ID: selectedRoleID, Position: 9},
	}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("requester without a higher role should fail before channel lookup")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("requester without a higher role should fail before config lookup")
		return nil, nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("requester without a higher role should not persist chat role")
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("requester without a higher role should not trigger reconcile")
	}

	invokeTTSChatRoleCommand(b, session, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "요청자의 최고 역할보다 높거나 같아") {
		t.Fatalf("expected requester hierarchy rejection message, got %q", description)
	}
}

func TestHandleTTSChatRoleRejectsWhenRequesterHierarchyIsInsufficient(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-allowed"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{
		{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles},
		{ID: "role-requester-high", Position: 5, Permissions: discordPermissionManageRoles},
		{ID: selectedRoleID, Position: 5},
	}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("insufficient requester hierarchy should fail before config lookup")
		return nil, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("insufficient requester hierarchy should not trigger reconcile")
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = []string{"role-requester-high"}

	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "요청자의 최고 역할보다 높거나 같아") {
		t.Fatalf("expected requester hierarchy rejection message, got %q", description)
	}
}

func TestHandleTTSChatRoleTreatsMissingRequesterRolesAsEveryoneBaseline(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-allowed"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{
		{ID: "guild-1", Position: 0, Permissions: discordPermissionManageRoles},
		{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles},
		{ID: selectedRoleID, Position: 1},
	}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("missing requester roles should fail before config lookup")
		return nil, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("missing requester roles should not trigger reconcile")
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.Member.Permissions = discordPermissionManageRoles
	i.Member.Roles = nil

	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "요청자의 최고 역할보다 높거나 같아") {
		t.Fatalf("expected requester hierarchy rejection message, got %q", description)
	}
	if strings.Contains(description, "요청자의 역할 권한을 검증하는 중 오류") {
		t.Fatalf("expected hierarchy rejection instead of internal validation error, got %q", description)
	}
}

func TestHandleTTSChatRoleTreatsMissingBotRolesAsEveryoneBaseline(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-allowed"
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{
		{ID: "guild-1", Position: 0, Permissions: discordPermissionManageRoles},
		{ID: selectedRoleID, Position: 1},
	}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: nil}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("missing external bot should fail before channel lookup")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("missing external bot should fail before config lookup")
		return nil, nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("missing external bot should not persist chat role")
		return nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("missing external bot should not trigger reconcile")
	}

	invokeTTSChatRoleCommand(b, session, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "봇의 최고 역할보다 높거나 같아") {
		t.Fatalf("expected bot hierarchy rejection message, got %q", description)
	}
	if strings.Contains(description, "봇 역할 권한을 검증하는 중 오류") {
		t.Fatalf("expected hierarchy rejection instead of internal validation error, got %q", description)
	}
}

func TestHandlePoolBotCommandRejectsTTSChannelWithoutPermission(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("채널", newChannelOption("채널", "channel-1"))),
	})

	var gotTitle, gotDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		gotTitle = response.Data.Embeds[0].Title
		gotDescription = response.Data.Embeds[0].Description
		return nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("permission denial should happen before TTS handler channel lookup")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("permission denial should happen before TTS handler config lookup")
		return nil, nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("permission denial should happen before TTS handler save")
		return nil
	}

	invokePoolBotCommand(b, nil, i)

	if gotTitle != "❌ 권한 없음" {
		t.Fatalf("expected permission denial title, got %q", gotTitle)
	}
	if gotDescription == "" {
		t.Fatal("expected permission denial description")
	}
	if !strings.Contains(gotDescription, "서버 관리자(Administrator)") {
		t.Fatalf("expected TTS channel denial message to mention administrator permission, got %q", gotDescription)
	}
}

func TestHandlePoolBotCommandRejectsTTSExternalBotUserWithoutPermission(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("봇", newUserOption("봇", "user-1"))),
	})

	var gotTitle, gotDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		gotTitle = response.Data.Embeds[0].Title
		gotDescription = response.Data.Embeds[0].Description
		return nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("permission denial should happen before TTS external-bot channel lookup")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("permission denial should happen before TTS external-bot config lookup")
		return nil, nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("permission denial should happen before TTS external-bot save")
		return nil
	}

	invokePoolBotCommand(b, nil, i)

	if gotTitle != "❌ 권한 없음" {
		t.Fatalf("expected permission denial title, got %q", gotTitle)
	}
	if gotDescription == "" {
		t.Fatal("expected permission denial description")
	}
	if !strings.Contains(gotDescription, "서버 관리자(Administrator)") {
		t.Fatalf("expected TTS external-bot denial message to mention administrator permission, got %q", gotDescription)
	}
}

func TestHandlePoolBotCommandRejectsTTSChatRoleWithoutPermission(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("채팅역할", newRoleOption("역할", "role-1"))),
	})

	var gotTitle, gotDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		gotTitle = response.Data.Embeds[0].Title
		gotDescription = response.Data.Embeds[0].Description
		return nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("permission denial should happen before TTS chat-role channel lookup")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("permission denial should happen before TTS chat-role config lookup")
		return nil, nil
	}
	b.replaceTTSChannelConfigFn = func(*models.TTSChannelConfig) error {
		t.Fatal("permission denial should happen before TTS chat-role save")
		return nil
	}

	invokePoolBotCommand(b, nil, i)

	if gotTitle != "❌ 권한 없음" {
		t.Fatalf("expected permission denial title, got %q", gotTitle)
	}
	if gotDescription == "" {
		t.Fatal("expected permission denial description")
	}
	if !strings.Contains(gotDescription, "서버 관리자(Administrator)") {
		t.Fatalf("expected TTS chat-role denial message to mention administrator permission, got %q", gotDescription)
	}
}

func TestHandlePoolBotCommandRejectsTTSChatRoleWithManageMessagesOnly(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("채팅역할", newRoleOption("역할", "role-1"))),
	})
	i.Member.Permissions = discordPermissionManageMessages

	var gotTitle, gotDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		gotTitle = response.Data.Embeds[0].Title
		gotDescription = response.Data.Embeds[0].Description
		return nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("manage-messages-only caller should be denied before TTS chat-role config lookup")
		return nil, nil
	}

	invokePoolBotCommand(b, nil, i)

	if gotTitle != "❌ 권한 없음" {
		t.Fatalf("expected permission denial title, got %q", gotTitle)
	}
	if !strings.Contains(gotDescription, "'풀봇'") {
		t.Fatalf("expected role-based requirement in denial message, got %q", gotDescription)
	}
	if !strings.Contains(gotDescription, "서버 관리자(Administrator)") {
		t.Fatalf("expected administrator path in denial message, got %q", gotDescription)
	}
	if strings.Contains(gotDescription, "역할 관리") {
		t.Fatalf("expected denial message to avoid Manage Roles wording, got %q", gotDescription)
	}
}

func TestHandlePoolBotCommandRoutesTTSVoicePersistsCanonicalChoices(t *testing.T) {
	tests := []struct {
		name            string
		choiceName      string
		choiceValue     string
		expectedDisplay string
	}{
		{name: "edge-female", choiceName: "Edge TTS 여성", choiceValue: tts.VoiceKeyEdgeFemale, expectedDisplay: "Edge TTS 여성"},
		{name: "edge-male", choiceName: "Edge TTS 남성", choiceValue: tts.VoiceKeyEdgeMale, expectedDisplay: "Edge TTS 남성"},
		{name: "gtts-ko", choiceName: "gTTS 한국어(보조)", choiceValue: tts.VoiceKeyGTTSKo, expectedDisplay: "gTTS 한국어(보조)"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
				newSubcommandGroupOption("tts", newSubcommandOption("목소리", newStringOption("선택", tt.choiceValue))),
			})

			deferredCalls := 0
			upsertCalls := 0
			var followupTitle, followupDescription string
			b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
				response := spec.discordInteractionResponse(responseType)
				_ = response
				deferredCalls++
				if response.Type != discordInteractionResponseDeferredMessageWithSource {
					t.Fatalf("expected deferred response, got %v", response.Type)
				}
				return nil
			}
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				followupTitle = title
				followupDescription = description
			}
			b.upsertTTSUserVoiceFn = func(guildID, userID, voiceKey string) error {
				upsertCalls++
				if guildID != "guild-1" || userID != "user-1" || voiceKey != tt.choiceValue {
					t.Fatalf("unexpected voice upsert args: %s/%s/%s", guildID, userID, voiceKey)
				}
				return nil
			}
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				if guildID != "guild-1" {
					t.Fatalf("unexpected guild ID for config reload: %s", guildID)
				}
				return &models.TTSChannel{GuildID: guildID, Enabled: true}, nil
			}

			invokePoolBotCommand(b, nil, i)

			if deferredCalls != 1 {
				t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
			}
			if upsertCalls != 1 {
				t.Fatalf("expected one voice upsert call, got %d", upsertCalls)
			}
			if followupTitle != "🎤 TTS 목소리 설정 완료" {
				t.Fatalf("expected voice followup title, got %q", followupTitle)
			}
			expectedDescription := fmt.Sprintf("**선택한 목소리**: %s (`%s`)\n\n설정이 저장되었습니다.", tt.expectedDisplay, tt.choiceValue)
			if followupDescription != expectedDescription {
				t.Fatalf("expected canonical save description %q, got %q", expectedDescription, followupDescription)
			}
		})
	}
}

func TestHandlePoolBotCommandRoutesTTSVoiceAppendsExternalBotSaveCopy(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("poolbot")
	bindTestDiscordSession(b, session)
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("목소리", newStringOption("선택", tts.VoiceKeyEdgeMale))),
	})

	deferredCalls := 0
	upsertCalls := 0
	reconcileCalls := 0
	var followupTitle, followupDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}
	b.upsertTTSUserVoiceFn = func(guildID, userID, voiceKey string) error {
		upsertCalls++
		if guildID != "guild-1" || userID != "user-1" || voiceKey != tts.VoiceKeyEdgeMale {
			t.Fatalf("unexpected voice upsert args: %s/%s/%s", guildID, userID, voiceKey)
		}
		return nil
	}
	externalBotUserID := "external-bot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild ID for config reload: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &externalBotUserID, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		reconcileCalls++
	}

	invokePoolBotCommand(b, session, i)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one voice upsert call, got %d", upsertCalls)
	}
	if followupTitle != "🎤 TTS 목소리 설정 완료" {
		t.Fatalf("expected voice followup title, got %q", followupTitle)
	}
	wantDescription := fmt.Sprintf("**선택한 목소리**: %s (`%s`)\n\n설정이 저장되었습니다.\n\n%s", ttsVoiceDisplayName(tts.VoiceKeyEdgeMale), tts.VoiceKeyEdgeMale, ttsVoiceSaveExternalMessage)
	if followupDescription != wantDescription {
		t.Fatalf("expected appended external-bot save copy %q, got %q", wantDescription, followupDescription)
	}
	if reconcileCalls != 0 {
		t.Fatalf("expected voice save not to trigger TTS access reconcile, got %d calls", reconcileCalls)
	}
}

func TestHandlePoolBotCommandRoutesTTSVoiceDoesNotAssumeExternalModeWhenSelfIDUnknown(t *testing.T) {
	b := newTestBot()
	session := &discordSession{State: newDiscordState()}
	bindTestDiscordSession(b, session)
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("목소리", newStringOption("선택", tts.VoiceKeyEdgeMale))),
	})

	deferredCalls := 0
	upsertCalls := 0
	var followupTitle, followupDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}
	b.upsertTTSUserVoiceFn = func(guildID, userID, voiceKey string) error {
		upsertCalls++
		if guildID != "guild-1" || userID != "user-1" || voiceKey != tts.VoiceKeyEdgeMale {
			t.Fatalf("unexpected voice upsert args: %s/%s/%s", guildID, userID, voiceKey)
		}
		return nil
	}
	externalBotUserID := "external-bot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild ID for config reload: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &externalBotUserID, Enabled: true}, nil
	}

	invokePoolBotCommand(b, session, i)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one voice upsert call, got %d", upsertCalls)
	}
	if followupTitle != "🎤 TTS 목소리 설정 완료" {
		t.Fatalf("expected voice followup title, got %q", followupTitle)
	}
	wantDescription := fmt.Sprintf("**선택한 목소리**: %s (`%s`)\n\n설정이 저장되었습니다.", ttsVoiceDisplayName(tts.VoiceKeyEdgeMale), tts.VoiceKeyEdgeMale)
	if followupDescription != wantDescription {
		t.Fatalf("expected normal save description when self identity is unknown %q, got %q", wantDescription, followupDescription)
	}
}

func TestHandlePoolBotCommandAllowsTTSVoiceWithoutConfigPermission(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("목소리", newStringOption("선택", tts.VoiceKeyEdgeMale))),
	})
	i.Member.Permissions = 0
	i.Member.Roles = nil

	deferredCalls := 0
	upsertCalls := 0
	var followupTitle string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
	}
	b.upsertTTSUserVoiceFn = func(guildID, userID, voiceKey string) error {
		upsertCalls++
		if guildID != "guild-1" || userID != "user-1" || voiceKey != tts.VoiceKeyEdgeMale {
			t.Fatalf("unexpected voice upsert args: %s/%s/%s", guildID, userID, voiceKey)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: true}, nil
	}

	invokePoolBotCommand(b, nil, i)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one voice upsert call, got %d", upsertCalls)
	}
	if followupTitle != "🎤 TTS 목소리 설정 완료" {
		t.Fatalf("expected voice followup title, got %q", followupTitle)
	}
}

func TestHandlePoolBotCommandRejectsTTSVoiceOutsideGuild(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("목소리", newStringOption("선택", tts.VoiceKeyEdgeMale))),
	})
	i.GuildID = ""

	deferredCalls := 0
	var followupTitle, followupDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}
	b.upsertTTSUserVoiceFn = func(guildID, userID, voiceKey string) error {
		t.Fatalf("expected no voice upsert without guild context, got %s/%s/%s", guildID, userID, voiceKey)
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		t.Fatalf("expected no TTS config reload without guild context, got guild %q", guildID)
		return nil, nil
	}

	invokePoolBotCommand(b, nil, i)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if followupTitle != "❌ 오류" {
		t.Fatalf("expected guild-only error title, got %q", followupTitle)
	}
	if followupDescription != "서버에서만 사용할 수 있는 명령어입니다." {
		t.Fatalf("expected guild-only error message, got %q", followupDescription)
	}
}

func TestHandlePoolBotCommandRejectsTTSVoiceOutsideGuildWithoutMember(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", []*discordApplicationCommandDataOption{
		newSubcommandGroupOption("tts", newSubcommandOption("목소리", newStringOption("선택", tts.VoiceKeyEdgeMale))),
	})
	i.GuildID = ""
	i.Member = nil

	deferredCalls := 0
	var followupTitle, followupDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}
	b.upsertTTSUserVoiceFn = func(guildID, userID, voiceKey string) error {
		t.Fatalf("expected no voice upsert without guild context, got %s/%s/%s", guildID, userID, voiceKey)
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		t.Fatalf("expected no TTS config reload without guild context, got guild %q", guildID)
		return nil, nil
	}

	invokePoolBotCommand(b, nil, i)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if followupTitle != "❌ 오류" {
		t.Fatalf("expected guild-only error title, got %q", followupTitle)
	}
	if followupDescription != "서버에서만 사용할 수 있는 명령어입니다." {
		t.Fatalf("expected guild-only error message, got %q", followupDescription)
	}
}

func stringPtr(v string) *string { return &v }

func TestRegisterCommandsIncludesTTSRoleSubcommands(t *testing.T) {
	if len(commands) == 0 {
		t.Fatal("expected at least one registered command")
	}

	var ttsGroup *discordApplicationCommandOption
	for _, option := range commands[0].Options {
		if option.Name == "tts" {
			ttsGroup = option
			break
		}
	}
	if ttsGroup == nil {
		t.Fatal("expected tts command group to exist")
	}
	if ttsGroup.Type != discordApplicationCommandOptionSubCommandGroup {
		t.Fatalf("expected tts to be a subcommand group, got %v", ttsGroup.Type)
	}

	subcommands := map[string]*discordApplicationCommandOption{}
	for _, option := range ttsGroup.Options {
		subcommands[option.Name] = option
	}

	for _, name := range []string{"채널", "목소리", "봇", "채팅역할"} {
		if _, ok := subcommands[name]; !ok {
			t.Fatalf("expected tts subcommand %q to exist", name)
		}
	}
	if _, ok := subcommands["봇역할"]; ok {
		t.Fatal("did not expect discord 봇역할 subcommand to remain registered")
	}

	channelCommand := subcommands["채널"]
	if channelCommand.Type != discordApplicationCommandOptionSubCommand || len(channelCommand.Options) != 1 {
		t.Fatalf("unexpected 채널 command shape: %+v", channelCommand)
	}
	if channelCommand.Options[0].Type != discordApplicationCommandOptionChannel {
		t.Fatalf("expected 채널 option to remain a channel option, got %v", channelCommand.Options[0].Type)
	}

	voiceCommand := subcommands["목소리"]
	if voiceCommand.Type != discordApplicationCommandOptionSubCommand || len(voiceCommand.Options) != 1 {
		t.Fatalf("unexpected 목소리 command shape: %+v", voiceCommand)
	}
	if voiceCommand.Options[0].Type != discordApplicationCommandOptionString {
		t.Fatalf("expected 목소리 option to remain a string option, got %v", voiceCommand.Options[0].Type)
	}

	for _, name := range []string{"봇", "채팅역할"} {
		command := subcommands[name]
		if command.Type != discordApplicationCommandOptionSubCommand {
			t.Fatalf("expected %s to be a subcommand, got %v", name, command.Type)
		}
		if len(command.Options) != 1 {
			t.Fatalf("expected %s to have one option, got %d", name, len(command.Options))
		}
		roleOption := command.Options[0]
		if name == "봇" && roleOption.Type != discordApplicationCommandOptionUser {
			t.Fatalf("expected %s option to use user type, got %v", name, roleOption.Type)
		}
		if name == "채팅역할" && roleOption.Type != discordApplicationCommandOptionRole {
			t.Fatalf("expected %s option to use role type, got %v", name, roleOption.Type)
		}
		if name == "봇" && (roleOption.Name != "봇" || !roleOption.Required) {
			t.Fatalf("unexpected %s user option shape: %+v", name, roleOption)
		}
		if name == "채팅역할" && (roleOption.Name != "역할" || !roleOption.Required) {
			t.Fatalf("unexpected %s role option shape: %+v", name, roleOption)
		}
	}

	botCommand := subcommands["봇"]
	if botCommand.Description != "TTS 재생을 담당할 봇 계정을 설정합니다." {
		t.Fatalf("unexpected 봇 subcommand description: %q", botCommand.Description)
	}
}

func TestNewRoleOptionHelperBuildsRoleInput(t *testing.T) {
	option := newRoleOption("역할", "role-123")

	if option.Type != discordApplicationCommandOptionRole {
		t.Fatalf("expected role option type, got %v", option.Type)
	}
	if option.Name != "역할" {
		t.Fatalf("expected role option name to be 역할, got %q", option.Name)
	}
	if option.Value != "role-123" {
		t.Fatalf("expected role option value to be role-123, got %v", option.Value)
	}
}

func TestCheckUserPermissionsAllowsManageMessages(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	i.Member.Permissions = discordPermissionManageMessages
	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}

	if !b.checkUserPermissionsContext(ctx) {
		t.Fatal("expected manage messages permission to allow command")
	}
}

func TestCheckUserPermissionsAllowsNamedRole(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	i.Member.Roles = []string{"role-1"}
	b.getRoleFn = func(guildID, roleID string) (*discordRole, error) {
		if guildID != "guild-1" || roleID != "role-1" {
			t.Fatalf("unexpected role lookup for %s/%s", guildID, roleID)
		}
		return &discordRole{Name: "풀봇"}, nil
	}
	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}

	if !b.checkUserPermissionsContext(ctx) {
		t.Fatal("expected matching role to allow command")
	}
}

func TestCheckUserPermissionsFallsBackToGuildRolesOnCacheMiss(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{})
	i := newInteraction("풀봇", nil)
	i.Member.Roles = []string{"role-1"}
	b.getGuildRolesFn = func(guildID string) ([]*discordRole, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild roles lookup for %s", guildID)
		}
		return []*discordRole{{ID: "role-1", Name: "풀봇"}}, nil
	}
	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}

	if !b.checkUserPermissionsContext(ctx) {
		t.Fatal("expected guild roles fallback to allow command when state cache misses")
	}
}

func TestCheckTTSConfigPermissionsAllowsManageRoles(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	i.Member.Permissions = discordPermissionManageRoles
	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}

	if b.checkTTSConfigPermissionsContext(ctx) {
		t.Fatal("expected manage roles permission alone to be insufficient for TTS config command")
	}
}

func TestCheckTTSConfigPermissionsRejectsManageMessagesOnly(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	i.Member.Permissions = discordPermissionManageMessages
	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}

	if b.checkTTSConfigPermissionsContext(ctx) {
		t.Fatal("expected manage messages alone to be insufficient for TTS config command")
	}
}

func TestCheckTTSConfigPermissionsAllowsNamedRole(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	i.Member.Roles = []string{"role-1"}
	b.getRoleFn = func(guildID, roleID string) (*discordRole, error) {
		if guildID != "guild-1" || roleID != "role-1" {
			t.Fatalf("unexpected role lookup for %s/%s", guildID, roleID)
		}
		return &discordRole{Name: "봇"}, nil
	}
	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}

	if !b.checkTTSConfigPermissionsContext(ctx) {
		t.Fatal("expected configured 운영 role to allow TTS config command")
	}
}

func TestBuildRolePermissionDeniedMessageIncludesAdministratorAndRoles(t *testing.T) {
	got := buildRolePermissionDeniedMessage("서버 관리자(Administrator)", ttsConfigRoleNames)
	want := "이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: 서버 관리자(Administrator) 또는 '관리자' or '풀봇' or '봇' or '봇 관리자' or '봇관리자' 역할"

	if got != want {
		t.Fatalf("unexpected permission message:\nwant: %q\ngot:  %q", want, got)
	}
}

func TestBuildRolePermissionDeniedMessageHandlesEmptyInputs(t *testing.T) {
	tests := []struct {
		name               string
		administratorLabel string
		roleNames          []string
		want               string
	}{
		{
			name:               "administrator only",
			administratorLabel: "서버 관리자(Administrator)",
			want:               "이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: 서버 관리자(Administrator)",
		},
		{
			name:      "roles only",
			roleNames: []string{"풀봇", "", "  봇 관리자  "},
			want:      "이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '풀봇' or '봇 관리자' 역할",
		},
		{
			name:               "empty inputs",
			administratorLabel: "  ",
			roleNames:          []string{"", "  "},
			want:               "이 명령어를 실행할 권한이 없습니다.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := buildRolePermissionDeniedMessage(tt.administratorLabel, tt.roleNames)
			if got != tt.want {
				t.Fatalf("unexpected permission message:\nwant: %q\ngot:  %q", tt.want, got)
			}
		})
	}
}

func TestHandleTTSChatRoleAllowsNamedRoleWithoutManageRolesPermission(t *testing.T) {
	b := newTestBot()
	selectedRoleID := "role-chat-new"
	externalBotUserID := "bot-user-1"
	storedConfig := &models.TTSChannel{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-1"),
		ExternalBotUserID: &externalBotUserID,
		ChatRoleID:        stringPtr("role-chat-old"),
		Enabled:           true,
	}
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles}, {ID: "role-requester-high", Position: 9}, {ID: selectedRoleID, Position: 8}}}); err != nil {
		t.Fatalf("failed to seed guild role state: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
		t.Fatalf("failed to seed bot member state: %v", err)
	}

	deferredCalls := 0
	upsertCalls := 0
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		if response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("expected deferred response, got %v", response.Type)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild: %s", guildID)
		}
		return storedConfig, nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		upsertCalls++
		if guildID != "guild-1" || roleID != selectedRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		if title != "💬 TTS 채팅 역할 설정 완료" {
			t.Fatalf("unexpected success title: %q", title)
		}
		if !strings.Contains(description, "<@&role-chat-new>") {
			t.Fatalf("expected selected role mention in description, got %q", description)
		}
	}

	i := newInteraction("풀봇", nil)
	i.GuildID = "guild-1"
	i.Member.Roles = []string{"role-requester-high"}
	invokeTTSChatRoleCommand(b, session, i, []*discordApplicationCommandDataOption{
		newRoleOption("역할", selectedRoleID),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if upsertCalls != 1 {
		t.Fatalf("expected one field-scoped chat-role upsert, got %d", upsertCalls)
	}
}

func TestHandleDeleteCommandReportsChannelLookupFailure(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)

	deferredCalls := 0
	var followupTitle, followupDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		return nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("missing channel")
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}

	invokeDeleteCommand(b, i, []*discordApplicationCommandDataOption{
		newChannelOption("채널", "channel-1"),
		newStringOption("옵션", "타이머 삭제"),
		newStringOption("시간", "10분"),
	})
	waitForBackgroundWork(t, b)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if followupTitle != "❌ 오류" || followupDescription != "채널을 찾을 수 없습니다." {
		t.Fatalf("unexpected channel lookup error followup: %q / %q", followupTitle, followupDescription)
	}
}

func TestHandleDeleteCommandReportsUnknownOptionAfterDefer(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	deferredCalls := 0
	var followupTitle, followupDescription string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followupTitle = title
		followupDescription = description
	}

	invokeDeleteCommand(b, i, []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
		newStringOption("옵션", "알수없음"),
	})

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if followupTitle != "❌ 오류" || followupDescription != autoCleanupUnknownOptionMessage {
		t.Fatalf("unexpected unknown option followup: %q / %q", followupTitle, followupDescription)
	}
}

func TestHandleDeleteCommandRoutesDiscordPeriodicOptionToInactiveCleanup(t *testing.T) {
	b := newTestBot()
	i := newInteraction("풀봇", nil)
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	deferredCalls := 0
	var savedConfig *models.ChannelConfig
	started := 0
	var title, description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		deferredCalls++
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error {
		savedConfig = config
		return nil
	}
	b.startInactiveCleanupRuntimeFn = func(startedChannel *discordChannel, interval int, lastActivity *time.Time) error {
		started++
		if startedChannel != channel {
			t.Fatalf("expected inactive worker to use target channel")
		}
		if interval != 600 || lastActivity == nil {
			t.Fatalf("unexpected inactive worker args: interval=%d lastActivity=%v", interval, lastActivity)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	invokeDeleteCommand(b, i, []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
		newStringOption("옵션", discordDeleteOptionPeriodic),
		newStringOption("시간", "10분"),
	})
	waitForBackgroundWork(t, b)

	if deferredCalls != 1 {
		t.Fatalf("expected 1 deferred response, got %d", deferredCalls)
	}
	if savedConfig == nil || savedConfig.Option != CleanupModeInactive || savedConfig.Interval != 600 {
		t.Fatalf("unexpected inactive cleanup config: %+v", savedConfig)
	}
	if started != 1 {
		t.Fatalf("expected 1 inactive runtime start, got %d", started)
	}
	if title != "✅ general 채널 설정 완료" || description == "" {
		t.Fatalf("unexpected discord inactive success followup: %q / %q", title, description)
	}
}

func TestHandleInactiveCleanupSuccess(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var savedConfig *models.ChannelConfig
	started := 0
	var title, description string
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error {
		savedConfig = config
		return nil
	}
	b.startInactiveCleanupRuntimeFn = func(startedChannel *discordChannel, interval int, lastActivity *time.Time) error {
		started++
		if startedChannel != channel {
			t.Fatalf("expected inactive worker to use target channel")
		}
		if interval != 600 || lastActivity == nil {
			t.Fatalf("unexpected inactive worker args: interval=%d lastActivity=%v", interval, lastActivity)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleInactiveCleanupTargetHandle(t.Context(), commandInteractionHandle{}, newCleanupChannelTarget(channel), "10분")

	if savedConfig == nil || savedConfig.Option != CleanupModeInactive || savedConfig.Interval != 600 {
		t.Fatalf("unexpected inactive cleanup config: %+v", savedConfig)
	}
	if started != 1 {
		t.Fatalf("expected 1 inactive runtime start, got %d", started)
	}
	if title != "✅ general 채널 설정 완료" || description == "" {
		t.Fatalf("unexpected inactive success followup: %q / %q", title, description)
	}
}

func TestHandleInactiveCleanupRequiresTime(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleInactiveCleanupTargetHandle(t.Context(), commandInteractionHandle{}, newCleanupChannelTarget(channel), "")

	if title != "❌ 오류" || description != autoCleanupTimeRequiredMessage {
		t.Fatalf("unexpected inactive required-time followup: %q / %q", title, description)
	}
}

func TestHandlePoolBotCommandRoutesDeleteDisable(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	i := newInteraction("풀봇", nil)

	removed := 0
	var title, description string
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		removed++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected remove args: %s/%s", guildID, channelID)
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, _ commandMessageSpec, _ commandInteractionResponseType) error {
		return nil
	}

	invokeDeleteLeafCommand(b, i, "끄기", []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if removed != 1 {
		t.Fatalf("expected 1 cleanup removal, got %d", removed)
	}
	if title != "general 채널 설정" {
		t.Fatalf("unexpected delete disable title: %q", title)
	}
	if description != autoCleanupDisabledMessage {
		t.Fatalf("unexpected delete disable description: %q", description)
	}
}

func TestHandleTimerModeDoesNotStartDiscordSweep(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var savedConfig *models.ChannelConfig
	discordStarts := 0
	var title, description string
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error {
		savedConfig = config
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		discordStarts++
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleTimerCleanupTargetHandle(t.Context(), commandInteractionHandle{}, newCleanupChannelTarget(channel), "10분")

	if savedConfig == nil || savedConfig.Option != CleanupModeTimer || savedConfig.Interval != 600 {
		t.Fatalf("unexpected timer cleanup config: %+v", savedConfig)
	}
	if discordStarts != 0 {
		t.Fatalf("expected timer command apply to skip discord sweep start, got %d starts", discordStarts)
	}
	if title != "✅ general 채널 설정 완료" || description == "" {
		t.Fatalf("unexpected timer success followup: %q / %q", title, description)
	}
}

func TestHandleTimerCleanupRequiresTime(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleTimerCleanupTargetHandle(t.Context(), commandInteractionHandle{}, newCleanupChannelTarget(channel), "")

	if title != "❌ 오류" || description != autoCleanupTimeRequiredMessage {
		t.Fatalf("unexpected timer required-time followup: %q / %q", title, description)
	}
}

func TestHandleDisableCleanupTargetReportsFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.removeChannelConfigFn = func(guildID, channelID string) error {
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected remove args: %s/%s", guildID, channelID)
		}
		return fmt.Errorf("db unavailable")
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleDisableCleanupTargetHandle(commandInteractionHandle{}, newCleanupChannelTarget(channel))

	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if description != "자동 삭제 비활성화에 실패했습니다." {
		t.Fatalf("expected disable failure message, got %q", description)
	}
}

func TestTimerConfigChangeRequeuesActiveRows(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	previousConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: 4,
	}
	newGeneration := int64(5)
	lookupCalls := 0
	requeueCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return previousConfig, nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeTimer || config.Interval != 300 {
			return fmt.Errorf("unexpected replacement config: %+v", config)
		}
		config.ConfigGeneration = &newGeneration
		return nil
	}
	b.requeueMessageExpiriesForChannelFn = func(guildID, channelID string, interval time.Duration, generation int64) (int64, error) {
		requeueCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return 0, fmt.Errorf("unexpected requeue target: %s/%s", guildID, channelID)
		}
		if interval != 5*time.Minute {
			t.Fatalf("expected requeue interval 5m from original created_at, got %v", interval)
		}
		if generation != newGeneration {
			t.Fatalf("expected requeue generation %d, got %d", newGeneration, generation)
		}
		return 2, nil
	}
	b.startTimerCleanupWorkerFn = func(startedChannel *discordChannel, interval int, firstSweepDelay time.Duration) error {
		if startedChannel != channel || interval != 300 || firstSweepDelay != 0 {
			return fmt.Errorf("unexpected timer runtime args: channel=%p interval=%d delay=%v", startedChannel, interval, firstSweepDelay)
		}
		return nil
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected 1 pre-replace config lookup, got %d", lookupCalls)
	}
	if requeueCalls != 1 {
		t.Fatalf("expected 1 active-row requeue, got %d", requeueCalls)
	}
}

func TestTimerEnableSchedulesQueueRecoveryForExistingMessages(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	newGeneration := int64(5)
	currentConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeInactive,
		Interval:         300,
		ConfigGeneration: 4,
	}
	recoveryCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}

		return currentConfig, nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error {
		if config.Option != CleanupModeTimer || config.Interval != 600 {
			return fmt.Errorf("unexpected replacement config: %+v", config)
		}

		currentConfig = &models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: newGeneration,
		}
		config.ConfigGeneration = &newGeneration
		return nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer queue recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Fatal("timer enable should schedule queue recovery instead of synchronously scanning channel history")
		return nil, nil
	}
	b.deleteSingleMessageFn = func(string, string) error {
		t.Fatal("timer enable should not synchronously delete overdue messages during command handling")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("timer enable should not synchronously enqueue existing messages during command handling")
		return false, nil
	}
	b.recomputePendingMessageExpiriesForChannelFn = func(string, string, time.Duration, int64) (int64, error) {
		t.Fatal("fresh timer enable should not recompute pending rows")
		return 0, nil
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected 1 timer queue recovery launch, got %d", recoveryCalls)
	}
}

func TestTimerEnableReconciliationStopsWhenConfigChangesBeforeDelete(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	now := normalizeTimestamp(time.Date(2026, time.March, 29, 10, 0, 0, 0, time.UTC))
	overdueMessageTime := now.Add(-11 * time.Minute)
	overdueMessageID := snowflakeID(overdueMessageTime)
	newGeneration := int64(5)
	currentConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeInactive,
		Interval:         300,
		ConfigGeneration: 4,
	}
	postReplaceLookups := 0

	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if currentConfig.Option == CleanupModeTimer {
			postReplaceLookups++
			if postReplaceLookups >= 1 {
				currentConfig = &models.Channel{
					GuildID:          channel.GuildID,
					ChannelID:        channel.ID,
					Enabled:          true,
					Option:           CleanupModeInactive,
					Interval:         300,
					ConfigGeneration: newGeneration + 1,
				}
			}
		}

		return currentConfig, nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error {
		currentConfig = &models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: newGeneration,
		}
		config.ConfigGeneration = &newGeneration
		return nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != channel.ID || beforeID != "" {
			return nil, fmt.Errorf("unexpected reconciliation fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}

		return []*discordMessage{{ID: overdueMessageID, ChannelID: channelID, Author: &discordUser{ID: "user-1"}}}, nil
	}
	b.deleteSingleMessageFn = func(string, string) error {
		t.Fatal("reconciliation should stop before deleting when timer config changes mid-scan")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("reconciliation should not enqueue overdue messages once config changes mid-scan")
		return false, nil
	}
	b.recomputePendingMessageExpiriesForChannelFn = func(string, string, time.Duration, int64) (int64, error) {
		t.Fatal("fresh timer enable path should not recompute pending rows")
		return 0, nil
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
}

func TestTimerConfigChangeRequeuesActiveRowsWhenPreviousSnapshotLookupFails(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	newGeneration := int64(6)
	lookupCalls := 0
	requeueCalls := 0
	recoveryCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return nil, fmt.Errorf("temporary db error")
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeTimer || config.Interval != 300 {
			return fmt.Errorf("unexpected replacement config: %+v", config)
		}
		config.ConfigGeneration = &newGeneration
		return nil
	}
	b.requeueMessageExpiriesForChannelFn = func(guildID, channelID string, interval time.Duration, generation int64) (int64, error) {
		requeueCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return 0, fmt.Errorf("unexpected requeue target: %s/%s", guildID, channelID)
		}
		if interval != 5*time.Minute {
			t.Fatalf("expected requeue interval 5m for unknown snapshot recovery, got %v", interval)
		}
		if generation != newGeneration {
			t.Fatalf("expected requeue generation %d, got %d", newGeneration, generation)
		}
		return 0, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer queue recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected 1 previous snapshot lookup attempt, got %d", lookupCalls)
	}
	if requeueCalls != 1 {
		t.Fatalf("expected 1 active-row requeue after unknown snapshot lookup failure, got %d", requeueCalls)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected 1 queue recovery launch after unknown snapshot lookup failure, got %d", recoveryCalls)
	}
}

func TestTimerConfigChangeRequeuesActiveRowsWhenObservedOwnerIsStaleInactive(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	b.cleanupTasks[taskKey] = &CleanupTask{ChannelID: channel.ID, Interval: 300, Mode: CleanupModeInactive}

	newGeneration := int64(5)
	lookupCalls := 0
	atomicReplaceCalls := 0
	regularReplaceCalls := 0
	recoveryCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 4,
		}, nil
	}
	b.replaceTimerConfigAndRequeueMessageExpiriesFn = func(config *models.ChannelConfig) error {
		atomicReplaceCalls++
		if config.Option != CleanupModeTimer || config.Interval != 300 {
			return fmt.Errorf("unexpected atomic replacement config: %+v", config)
		}
		config.ConfigGeneration = &newGeneration
		return nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error {
		regularReplaceCalls++
		return fmt.Errorf("stale observed owner should not bypass atomic timer requeue: %+v", config)
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer queue recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected 1 persisted config lookup, got %d", lookupCalls)
	}
	if atomicReplaceCalls != 1 {
		t.Fatalf("expected 1 atomic timer replacement, got %d", atomicReplaceCalls)
	}
	if regularReplaceCalls != 0 {
		t.Fatalf("expected stale observed owner not to use plain config replace, got %d", regularReplaceCalls)
	}
	if recoveryCalls != 0 {
		t.Fatalf("expected existing timer config change to requeue in place without startup recovery, got %d launches", recoveryCalls)
	}
}

func TestTimerDisableInvalidatesPendingRows(t *testing.T) {
	t.Run("disable removes pending timer rows", func(t *testing.T) {
		b := newTestBot()
		channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}
		atomicTeardownCalls := 0

		b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
			if guildID != channel.GuildID || channelID != channel.ID {
				return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
			}
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: 8,
			}, nil
		}
		b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
			if guildID != channel.GuildID || channelID != channel.ID {
				return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
			}
			if expectedMode != CleanupModeTimer || expectedInterval != 600 || expectedLastActivity != nil {
				return false, fmt.Errorf("unexpected timer disable snapshot: mode=%s interval=%d lastActivity=%v", expectedMode, expectedInterval, expectedLastActivity)
			}
			return true, nil
		}
		b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
			atomicTeardownCalls++
			if guildID != channel.GuildID || channelID != channel.ID {
				return false, fmt.Errorf("unexpected atomic teardown target: %s/%s", guildID, channelID)
			}
			if expectedInterval != 600 || expectedConfigGeneration != 8 {
				return false, fmt.Errorf("unexpected atomic teardown snapshot: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
			}
			return true, nil
		}

		if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
			t.Fatalf("stopCleanupTask returned error: %v", err)
		}
		if atomicTeardownCalls != 1 {
			t.Fatalf("expected 1 atomic timer teardown on disable, got %d", atomicTeardownCalls)
		}
	})

	t.Run("mode switch away from timer invalidates pending rows", func(t *testing.T) {
		b := newTestBot()
		channel := &discordChannel{ID: "channel-2", GuildID: "guild-1", Name: "general-2"}
		newGeneration := int64(9)
		invalidateCalls := 0
		recomputeCalls := 0

		b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
			if guildID != channel.GuildID || channelID != channel.ID {
				return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
			}
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: 8,
			}, nil
		}
		b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
			if config.Option != CleanupModeInactive || config.Interval != 300 {
				return fmt.Errorf("unexpected replacement config: %+v", config)
			}
			config.ConfigGeneration = &newGeneration
			return nil
		}
		b.invalidateMessageExpiriesForChannelFn = func(guildID, channelID string) (int64, error) {
			invalidateCalls++
			if guildID != channel.GuildID || channelID != channel.ID {
				return 0, fmt.Errorf("unexpected invalidate target: %s/%s", guildID, channelID)
			}
			return 2, nil
		}
		b.recomputePendingMessageExpiriesForChannelFn = func(string, string, time.Duration, int64) (int64, error) {
			recomputeCalls++
			return 0, nil
		}
		b.startInactiveCleanupRuntimeFn = func(startedChannel *discordChannel, interval int, lastActivity *time.Time) error {
			if startedChannel != channel || interval != 300 || lastActivity == nil {
				return fmt.Errorf("unexpected inactive runtime args: channel=%p interval=%d lastActivity=%v", startedChannel, interval, lastActivity)
			}
			return nil
		}

		if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300); err != nil {
			t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
		}
		if invalidateCalls != 1 {
			t.Fatalf("expected 1 queue invalidation on timer mode switch, got %d", invalidateCalls)
		}
		if recomputeCalls != 0 {
			t.Fatalf("expected no timer recompute on mode switch, got %d", recomputeCalls)
		}
	})
}

func TestApplyAutoCleanupConfigInactiveReloadsPersistedTimerSnapshotBeforeQueueTeardown(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-stale", GuildID: "guild-1", Name: "general"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedLastActivity := time.Date(2026, time.March, 12, 8, 0, 0, 0, time.UTC)
	b.cleanupTasks[taskKey] = &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&observedLastActivity),
	}

	const oldGeneration int64 = 8
	const newGeneration int64 = 9
	var configMu sync.Mutex
	currentConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: oldGeneration,
	}
	cloneConfig := func(config *models.Channel) *models.Channel {
		if config == nil {
			return nil
		}
		clone := *config
		if config.LastActivity != nil {
			lastActivity := *config.LastActivity
			clone.LastActivity = &lastActivity
		}
		return &clone
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		configMu.Lock()
		defer configMu.Unlock()
		return cloneConfig(currentConfig), nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeInactive || config.Interval != 300 {
			return fmt.Errorf("unexpected replacement config: %+v", config)
		}
		config.ConfigGeneration = func() *int64 {
			generation := newGeneration
			return &generation
		}()
		persistedLastActivity := normalizeTimestamp(now)
		configMu.Lock()
		currentConfig = &models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &persistedLastActivity,
			ConfigGeneration: newGeneration,
		}
		configMu.Unlock()
		return nil
	}
	invalidateCalls := 0
	b.invalidateMessageExpiriesForChannelFn = func(guildID, channelID string) (int64, error) {
		invalidateCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return 0, fmt.Errorf("unexpected invalidate target: %s/%s", guildID, channelID)
		}
		return 2, nil
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if invalidateCalls != 1 {
		t.Fatalf("expected inactive apply to invalidate timer queue using persisted timer snapshot, got %d invalidations", invalidateCalls)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigInactiveInvalidatesTimerQueueWhenSnapshotLookupFails(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-lookup-fail", GuildID: "guild-1", Name: "general"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedLastActivity := time.Date(2026, time.March, 12, 8, 0, 0, 0, time.UTC)
	b.cleanupTasks[taskKey] = &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&observedLastActivity),
	}

	const newGeneration int64 = 9
	var configMu sync.Mutex
	var lookupCalls atomic.Int32
	var currentConfig *models.Channel
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if lookupCalls.Add(1) == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		configMu.Lock()
		defer configMu.Unlock()
		if currentConfig == nil {
			return nil, fmt.Errorf("expected replacement config to be persisted before validation")
		}
		clone := *currentConfig
		if currentConfig.LastActivity != nil {
			lastActivity := *currentConfig.LastActivity
			clone.LastActivity = &lastActivity
		}
		return &clone, nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeInactive || config.Interval != 300 {
			return fmt.Errorf("unexpected replacement config: %+v", config)
		}
		config.ConfigGeneration = func() *int64 {
			generation := newGeneration
			return &generation
		}()
		persistedLastActivity := normalizeTimestamp(now)
		configMu.Lock()
		currentConfig = &models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &persistedLastActivity,
			ConfigGeneration: newGeneration,
		}
		configMu.Unlock()
		return nil
	}
	invalidateCalls := 0
	b.invalidateMessageExpiriesForChannelFn = func(guildID, channelID string) (int64, error) {
		invalidateCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			return 0, fmt.Errorf("unexpected invalidate target: %s/%s", guildID, channelID)
		}
		return 2, nil
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if invalidateCalls != 1 {
		t.Fatalf("expected inactive apply to conservatively invalidate timer queue after snapshot lookup failure, got %d invalidations", invalidateCalls)
	}
	if got := lookupCalls.Load(); got < 2 {
		t.Fatalf("expected runtime validation lookup after initial snapshot failure, got %d lookups", got)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigReplacesObservedInactiveOwnerOnTransientTimerValidationFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedArmedAt := time.Date(2026, time.March, 12, 8, 0, 0, 0, time.UTC)
	observedCancelled := 0
	recoveryCalls := 0
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&observedArmedAt),
		cancel: func() {
			observedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask

	var lookupCalls atomic.Int32
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.GuildID != channel.GuildID || config.ChannelID != channel.ID {
			t.Fatalf("unexpected config write target: %+v", config)
		}
		if !config.Enabled || config.Option != CleanupModeTimer || config.Interval != 600 {
			t.Fatalf("unexpected timer config write: %+v", config)
		}
		if config.LastActivity != nil {
			t.Fatalf("expected timer config write not to persist last activity, got %v", config.LastActivity)
		}
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls.Add(1)
		return nil, fmt.Errorf("temporary db error")
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer queue recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if got := lookupCalls.Load(); got != 1 {
		t.Fatalf("expected timer mode to re-read persisted config once before choosing queue recovery, got %d", got)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected 1 timer queue recovery launch, got %d", recoveryCalls)
	}
	if observedCancelled != 1 {
		t.Fatalf("expected observed inactive owner to be cancelled once, got %d cancellations", observedCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != nil {
		t.Fatalf("expected timer mode to clear the observed discord runtime, got %+v", task)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigReplacesObservedTimerOwnerOnTransientInactiveValidationFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			observedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask

	var lookupCalls atomic.Int32
	var requestedAt time.Time
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		requestedAt = now
		if config.GuildID != channel.GuildID || config.ChannelID != channel.ID {
			t.Fatalf("unexpected config write target: %+v", config)
		}
		if !config.Enabled || config.Option != CleanupModeInactive || config.Interval != 300 {
			t.Fatalf("unexpected inactive config write: %+v", config)
		}
		if config.LastActivity != nil {
			t.Fatalf("expected inactive config write not to persist last activity directly, got %v", config.LastActivity)
		}
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls.Add(1)
		return nil, fmt.Errorf("temporary db error")
	}
	waitObserved := make(chan struct{}, 1)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != PageSleep {
			t.Fatalf("expected inactive runtime retry delay %v, got %v", PageSleep, delay)
		}
		select {
		case waitObserved <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}

	select {
	case <-waitObserved:
	case <-time.After(time.Second):
		t.Fatal("expected replacement inactive runtime to reach startup retry wait")
	}
	if got := lookupCalls.Load(); got != 2 {
		t.Fatalf("expected direct validation and startup validation lookups, got %d", got)
	}
	if observedCancelled != 1 {
		t.Fatalf("expected observed timer owner to be cancelled once, got %d cancellations", observedCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive runtime to be registered")
	}
	if task == observedTask {
		t.Fatal("expected observed timer owner to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &requestedAt) {
		t.Fatalf("expected replacement inactive runtime to preserve requested snapshot %v, got %v", requestedAt, task.armedAt)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigReplacesObservedInactiveOwnerOnTransientInactiveValidationFailureWithPersistedGeneration(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedGeneration := int64(1)
	persistedGeneration := int64(2)
	observedArmedAt := time.Date(2026, time.March, 12, 8, 0, 0, 0, time.UTC)
	observedCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&observedArmedAt),
		cancel: func() {
			observedCancelled++
		},
	}
	observedTask.generation = observedGeneration
	b.cleanupTasks[taskKey] = observedTask

	var lookupCalls atomic.Int32
	var requestedAt time.Time
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		requestedAt = now
		if config.GuildID != channel.GuildID || config.ChannelID != channel.ID {
			t.Fatalf("unexpected config write target: %+v", config)
		}
		if !config.Enabled || config.Option != CleanupModeInactive || config.Interval != 300 {
			t.Fatalf("unexpected inactive config write: %+v", config)
		}
		if config.LastActivity != nil {
			t.Fatalf("expected inactive config write not to persist last activity directly, got %v", config.LastActivity)
		}
		config.ConfigGeneration = &persistedGeneration
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls.Add(1)
		return nil, fmt.Errorf("temporary db error")
	}
	waitObserved := make(chan struct{}, 1)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != PageSleep {
			t.Fatalf("expected inactive runtime retry delay %v, got %v", PageSleep, delay)
		}
		select {
		case waitObserved <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}

	select {
	case <-waitObserved:
	case <-time.After(time.Second):
		t.Fatal("expected replacement inactive runtime to reach startup retry wait")
	}
	if got := lookupCalls.Load(); got != 3 {
		t.Fatalf("expected pre-change snapshot, direct validation, and startup validation lookups, got %d", got)
	}
	if observedCancelled != 1 {
		t.Fatalf("expected observed inactive owner to be cancelled once, got %d cancellations", observedCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive runtime to be registered")
	}
	if task == observedTask {
		t.Fatal("expected observed inactive owner to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &requestedAt) {
		t.Fatalf("expected replacement inactive runtime to preserve requested snapshot %v, got %v", requestedAt, task.armedAt)
	}
	if got := inactiveCleanupTaskGeneration(task); got != persistedGeneration {
		t.Fatalf("expected replacement inactive runtime generation %d, got %d", persistedGeneration, got)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigReplacesObservedTimerOwnerOnTransientTimerValidationFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeTimer,
		cancel: func() {
			observedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask

	var lookupCalls atomic.Int32
	recoveryCalls := 0
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.GuildID != channel.GuildID || config.ChannelID != channel.ID {
			t.Fatalf("unexpected config write target: %+v", config)
		}
		if !config.Enabled || config.Option != CleanupModeTimer || config.Interval != 600 {
			t.Fatalf("unexpected timer config write: %+v", config)
		}
		if config.LastActivity != nil {
			t.Fatalf("expected timer config write not to persist last activity, got %v", config.LastActivity)
		}
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls.Add(1)
		return nil, fmt.Errorf("temporary db error")
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer queue recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if got := lookupCalls.Load(); got != 1 {
		t.Fatalf("expected timer mode to re-read persisted config once before choosing queue recovery, got %d", got)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected timer mode to launch one queue recovery after snapshot lookup failure, got %d", recoveryCalls)
	}
	if observedCancelled != 1 {
		t.Fatalf("expected observed timer owner to be cancelled once, got %d cancellations", observedCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != nil {
		t.Fatalf("expected timer mode to clear the observed discord runtime, got %+v", task)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigDoesNotReplaceNewerInactiveOwnerOnTransientValidationFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
	}
	b.cleanupTasks[taskKey] = observedTask

	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	var requestedAt time.Time
	newerCancelled := 0
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		requestedAt = now
		if config.Option != CleanupModeInactive || config.Interval != 300 {
			t.Fatalf("unexpected inactive config write: %+v", config)
		}
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return nil, fmt.Errorf("temporary db error")
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive validation lookup to start")
	}
	if requestedAt.IsZero() {
		t.Fatal("expected inactive config write to capture the requested snapshot before validation")
	}

	newerArmedAt := requestedAt.Add(time.Minute)
	newerTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&newerArmedAt),
		cancel: func() {
			newerCancelled++
		},
	}
	b.cleanupTasksMux.Lock()
	b.cleanupTasks[taskKey] = newerTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected applyAutoCleanupConfig to return")
	}

	if newerCancelled != 0 {
		t.Fatalf("expected newer inactive owner not to be cancelled, got %d cancellations", newerCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != newerTask {
		t.Fatalf("expected newer inactive owner to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigDoesNotReplaceNewerTimerOwnerOnTransientValidationFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedCancelled := 0
	recoveryCalls := 0
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			observedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask

	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeTimer || config.Interval != 600 {
			t.Fatalf("unexpected timer config write: %+v", config)
		}
		return nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer queue recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}

	if recoveryCalls != 1 {
		t.Fatalf("expected 1 timer queue recovery launch, got %d", recoveryCalls)
	}
	if observedCancelled != 1 {
		t.Fatalf("expected observed discord owner to be cancelled once, got %d cancellations", observedCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != nil {
		t.Fatalf("expected timer mode to leave no discord runtime registered, got %+v", task)
	}
	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigReplacesObservedSameIntervalTimerOwnerOnTransientValidationFailureWhenGenerationAdvances(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	observedGeneration := int64(1)
	persistedGeneration := int64(2)
	observedCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			observedCancelled++
		},
	}
	setTimerCleanupTaskGeneration(observedTask, observedGeneration)
	b.cleanupTasks[taskKey] = observedTask

	var lookupCalls atomic.Int32
	recoveryCalls := 0
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.GuildID != channel.GuildID || config.ChannelID != channel.ID {
			t.Fatalf("unexpected config write target: %+v", config)
		}
		if !config.Enabled || config.Option != CleanupModeTimer || config.Interval != 600 {
			t.Fatalf("unexpected timer config write: %+v", config)
		}
		config.ConfigGeneration = &persistedGeneration
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls.Add(1)
		return nil, fmt.Errorf("temporary db error")
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer queue recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}
	if got := lookupCalls.Load(); got != 1 {
		t.Fatalf("expected timer mode to re-read persisted config once before choosing queue recovery, got %d", got)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected timer mode to launch one queue recovery after snapshot lookup failure, got %d", recoveryCalls)
	}
	if observedCancelled != 1 {
		t.Fatalf("expected observed timer owner to be cancelled once, got %d cancellations", observedCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != nil {
		t.Fatalf("expected timer mode to clear the observed discord runtime, got %+v", task)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigInstallsInactiveRuntimeWhenTransientValidationFailsAndSlotIsEmptyWithPersistedGeneration(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	persistedGeneration := int64(2)
	var lookupCalls atomic.Int32
	waitObserved := make(chan struct{}, 1)
	var requestedAt time.Time
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		requestedAt = now
		if config.GuildID != channel.GuildID || config.ChannelID != channel.ID {
			t.Fatalf("unexpected config write target: %+v", config)
		}
		if !config.Enabled || config.Option != CleanupModeInactive || config.Interval != 300 {
			t.Fatalf("unexpected inactive config write: %+v", config)
		}
		config.ConfigGeneration = &persistedGeneration
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookupCalls.Add(1)
		return nil, fmt.Errorf("temporary db error")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != PageSleep {
			t.Fatalf("expected inactive runtime retry delay %v, got %v", PageSleep, delay)
		}
		select {
		case waitObserved <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	if err := b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300); err != nil {
		t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
	}

	select {
	case <-waitObserved:
	case <-time.After(time.Second):
		t.Fatal("expected fallback inactive runtime to reach startup retry wait")
	}
	if requestedAt.IsZero() {
		t.Fatal("expected inactive config write to capture the requested snapshot before fallback install")
	}
	if got := lookupCalls.Load(); got != 3 {
		t.Fatalf("expected pre-change snapshot, direct validation, and startup validation lookups, got %d", got)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected transient inactive validation failure to install a runtime into the empty slot")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected fallback task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected fallback task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &requestedAt) {
		t.Fatalf("expected fallback inactive runtime to preserve requested snapshot %v, got %v", requestedAt, task.armedAt)
	}
	if got := inactiveCleanupTaskGeneration(task); got != persistedGeneration {
		t.Fatalf("expected fallback inactive runtime generation %d, got %d", persistedGeneration, got)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigWaitsForOverlappingStopBeforeInstallingInactiveRuntime(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const oldGeneration int64 = 1
	const newGeneration int64 = 2
	var configMu sync.Mutex
	currentConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: oldGeneration,
	}
	cloneConfig := func(config *models.Channel) *models.Channel {
		if config == nil {
			return nil
		}
		clone := *config
		if config.LastActivity != nil {
			lastActivity := *config.LastActivity
			clone.LastActivity = &lastActivity
		}

		return &clone
	}
	getCurrentConfig := func() *models.Channel {
		configMu.Lock()
		defer configMu.Unlock()

		return cloneConfig(currentConfig)
	}
	setCurrentConfig := func(config *models.Channel) {
		configMu.Lock()
		defer configMu.Unlock()

		currentConfig = cloneConfig(config)
	}

	oldCancelled := 0
	oldTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			oldCancelled++
		},
	}
	setTimerCleanupTaskGeneration(oldTask, oldGeneration)
	b.cleanupTasks[taskKey] = oldTask

	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{})
	configWritten := make(chan struct{}, 1)
	launched := make(chan *CleanupTask, 1)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}

		return getCurrentConfig(), nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			return false, fmt.Errorf("expected nil last activity for timer delete, got %v", expectedLastActivity)
		}

		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn

		config := getCurrentConfig()
		if config != nil && config.Enabled && config.Option == CleanupModeTimer && config.Interval == 600 && config.ConfigGeneration == oldGeneration {
			return true, nil
		}

		return false, nil
	}
	var requestedAt time.Time
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		requestedAt = now
		if config.Option != CleanupModeInactive || config.Interval != 300 {
			return fmt.Errorf("unexpected inactive config write: %+v", config)
		}
		config.ConfigGeneration = func() *int64 {
			generation := newGeneration
			return &generation
		}()
		setCurrentConfig(&models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &requestedAt,
			ConfigGeneration: newGeneration,
		})
		select {
		case configWritten <- struct{}{}:
		default:
		}
		return nil
	}
	b.afterInactiveStartupDelayComputedFn = func(gotTaskKey string, task *CleanupTask, delay time.Duration) {
		if gotTaskKey != taskKey {
			t.Fatalf("unexpected task key %s", gotTaskKey)
		}
		select {
		case launched <- task:
		default:
		}
	}

	stopErrCh := make(chan error, 1)
	go func() {
		stopErrCh <- b.stopCleanupTask(channel.GuildID, channel.ID)
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin guarded conditional delete")
	}

	applyErrCh := make(chan error, 1)
	go func() {
		applyErrCh <- b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeInactive, 300)
	}()

	select {
	case <-configWritten:
	case <-time.After(time.Second):
		t.Fatal("expected applyAutoCleanupConfig to persist the new inactive config")
	}

	select {
	case err := <-applyErrCh:
		t.Fatalf("expected applyAutoCleanupConfig to wait for the overlapping stop, got %v", err)
	default:
	}

	close(allowDeleteReturn)

	select {
	case err := <-stopErrCh:
		if err == nil {
			t.Fatal("expected stopCleanupTask to report the surviving replacement config")
		}
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to finish after the guarded delete resumed")
	}

	select {
	case err := <-applyErrCh:
		if err != nil {
			t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected applyAutoCleanupConfig to finish after the overlapping stop resolved")
	}

	select {
	case <-launched:
	case <-time.After(time.Second):
		t.Fatal("expected replacement inactive runtime to launch after the overlapping stop resolved")
	}

	if oldCancelled != 1 {
		t.Fatalf("expected previous timer runtime to be cancelled once, got %d cancellations", oldCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive runtime to be registered")
	}
	if task == oldTask {
		t.Fatal("expected replacement inactive runtime to replace the old timer runtime")
	}
	if task.Mode != CleanupModeInactive || task.Interval != 300 {
		t.Fatalf("unexpected replacement inactive runtime: %+v", task)
	}
	if !timestampsEqual(task.armedAt, &requestedAt) {
		t.Fatalf("expected replacement inactive runtime to preserve requested snapshot %v, got %v", requestedAt, task.armedAt)
	}
	if got := inactiveCleanupTaskGeneration(task); got != newGeneration {
		t.Fatalf("expected replacement inactive runtime generation %d, got %d", newGeneration, got)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigWaitsForOverlappingStopBeforeInstallingTimerRuntime(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const oldGeneration int64 = 1
	const newGeneration int64 = 2
	oldArmedAt := normalizeTimestamp(time.Date(2026, time.March, 12, 8, 0, 0, 0, time.UTC))
	var configMu sync.Mutex
	currentConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeInactive,
		Interval:         300,
		LastActivity:     &oldArmedAt,
		ConfigGeneration: oldGeneration,
	}
	cloneConfig := func(config *models.Channel) *models.Channel {
		if config == nil {
			return nil
		}
		clone := *config
		if config.LastActivity != nil {
			lastActivity := *config.LastActivity
			clone.LastActivity = &lastActivity
		}

		return &clone
	}
	getCurrentConfig := func() *models.Channel {
		configMu.Lock()
		defer configMu.Unlock()

		return cloneConfig(currentConfig)
	}
	setCurrentConfig := func(config *models.Channel) {
		configMu.Lock()
		defer configMu.Unlock()

		currentConfig = cloneConfig(config)
	}

	oldCancelled := 0
	oldTask := newInactiveCleanupTask(channel.ID, 300, &oldArmedAt, oldGeneration, func() {
		oldCancelled++
	})
	b.cleanupTasks[taskKey] = oldTask

	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{})
	configWritten := make(chan struct{}, 1)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}

		return getCurrentConfig(), nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &oldArmedAt) {
			return false, fmt.Errorf("expected guarded delete armedAt %v, got %v", oldArmedAt, expectedLastActivity)
		}

		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn

		config := getCurrentConfig()
		if config != nil && config.Enabled && config.Option == CleanupModeInactive && config.Interval == 300 && timestampsEqual(config.LastActivity, &oldArmedAt) && config.ConfigGeneration == oldGeneration {
			return true, nil
		}

		return false, nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeTimer || config.Interval != 600 {
			return fmt.Errorf("unexpected timer config write: %+v", config)
		}
		config.ConfigGeneration = func() *int64 {
			generation := newGeneration
			return &generation
		}()
		setCurrentConfig(&models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: newGeneration,
		})
		select {
		case configWritten <- struct{}{}:
		default:
		}
		return nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay == cleanupStopPollInterval {
			return true
		}
		t.Fatalf("expected timer mode not to wait on a discord runtime, got delay %v", delay)
		return false
	}

	stopErrCh := make(chan error, 1)
	go func() {
		stopErrCh <- b.stopCleanupTask(channel.GuildID, channel.ID)
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to begin guarded conditional delete")
	}

	applyErrCh := make(chan error, 1)
	go func() {
		applyErrCh <- b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600)
	}()

	select {
	case <-configWritten:
	case <-time.After(time.Second):
		t.Fatal("expected applyAutoCleanupConfig to persist the new timer config")
	}

	select {
	case err := <-applyErrCh:
		if err != nil {
			t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected timer apply to complete without launching a discord runtime")
	}

	close(allowDeleteReturn)

	select {
	case err := <-stopErrCh:
		if err == nil {
			t.Fatal("expected stopCleanupTask to report the surviving replacement config")
		}
	case <-time.After(time.Second):
		t.Fatal("expected stopCleanupTask to finish after the guarded delete resumed")
	}

	select {
	case err := <-applyErrCh:
		if err != nil {
			t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
		}
	default:
	}

	if oldCancelled != 1 {
		t.Fatalf("expected previous inactive runtime to be cancelled once, got %d cancellations", oldCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != nil {
		t.Fatalf("expected timer mode to leave no discord runtime registered, got %+v", task)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestApplyAutoCleanupConfigRecoversWhenOverlappingStopResolvesBeforeEnsureSamplesStopState(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "timer-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const oldGeneration int64 = 1
	const newGeneration int64 = 2

	var configMu sync.Mutex
	currentConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         300,
		ConfigGeneration: oldGeneration,
	}
	cloneConfig := func(config *models.Channel) *models.Channel {
		if config == nil {
			return nil
		}
		clone := *config
		if config.LastActivity != nil {
			lastActivity := *config.LastActivity
			clone.LastActivity = &lastActivity
		}

		return &clone
	}
	getCurrentConfig := func() *models.Channel {
		configMu.Lock()
		defer configMu.Unlock()

		return cloneConfig(currentConfig)
	}
	setCurrentConfig := func(config *models.Channel) {
		configMu.Lock()
		defer configMu.Unlock()

		currentConfig = cloneConfig(config)
	}

	deleteStarted := make(chan struct{})
	allowDeleteReturn := make(chan struct{})
	startCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}

		return getCurrentConfig(), nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return false, fmt.Errorf("unexpected guarded remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected guarded delete snapshot: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			return false, fmt.Errorf("expected nil last activity for timer delete, got %v", expectedLastActivity)
		}

		select {
		case <-deleteStarted:
		default:
			close(deleteStarted)
		}
		<-allowDeleteReturn

		config := getCurrentConfig()
		if config != nil && config.Enabled && config.Option == CleanupModeTimer && config.Interval == 300 && config.ConfigGeneration == oldGeneration {
			return true, nil
		}

		return false, nil
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, now time.Time) error {
		if config.Option != CleanupModeTimer || config.Interval != 600 {
			return fmt.Errorf("unexpected timer config write: %+v", config)
		}
		config.ConfigGeneration = func() *int64 {
			generation := newGeneration
			return &generation
		}()
		setCurrentConfig(&models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: newGeneration,
		})
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		startCalls++
		return nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay == cleanupStopPollInterval {
			return true
		}
		t.Fatalf("expected timer mode not to wait on a discord runtime, got delay %v", delay)
		return false
	}

	stopErrCh := make(chan error, 1)
	go func() {
		stopErrCh <- b.stopCleanupTask(channel.GuildID, channel.ID)
	}()

	select {
	case <-deleteStarted:
	case <-time.After(time.Second):
		t.Fatal("expected overlapping stop to begin guarded conditional delete")
	}

	applyErrCh := make(chan error, 1)
	go func() {
		applyErrCh <- b.applyAutoCleanupConfigTarget(t.Context(), newCleanupChannelTarget(channel), CleanupModeTimer, 600)
	}()

	close(allowDeleteReturn)
	select {
	case err := <-stopErrCh:
		replacementWonTheGuardedDelete := errors.Is(err, errCleanupConfigSurvivedStop)
		if err != nil && !replacementWonTheGuardedDelete {
			t.Fatalf("stopCleanupTask returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected overlapping stop to finish after guarded delete resumed")
	}
	select {
	case err := <-applyErrCh:
		if err != nil {
			t.Fatalf("applyAutoCleanupConfig returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected applyAutoCleanupConfig to recover after overlapping stop resolved")
	}

	if startCalls != 0 {
		t.Fatalf("expected no discord timer dispatch attempts, got %d", startCalls)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != nil {
		t.Fatalf("expected timer mode to leave no discord runtime registered, got %+v", task)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestHandleShowStatusReportsLookupFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return nil, fmt.Errorf("db unavailable")
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleCleanupStatusTargetHandle(commandInteractionHandle{}, newCleanupChannelTarget(channel))

	if title != "❌ 오류 발생" || description != "상태를 확인하는 중 오류가 발생했습니다." {
		t.Fatalf("unexpected status failure followup: %q / %q", title, description)
	}
}

func TestHandleImmediateCleanupRejectsInvalidTime(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, newCleanupChannelTarget(channel), "잘못된값")

	if title != "❌ 잘못된 시간 형식" || description == "" {
		t.Fatalf("unexpected invalid time followup: %q / %q", title, description)
	}
}

func TestHandleImmediateCleanupRejectsWhitespaceOnlyInput(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.executeImmediateCleanupFn = func(context.Context, *discordChannel, *time.Duration) (int, error) {
		t.Fatal("whitespace-only immediate cleanup input should not execute deletion")
		return 0, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, newCleanupChannelTarget(channel), "   ")

	if title != "❌ 잘못된 시간 형식" || description == "" {
		t.Fatalf("unexpected whitespace-only immediate cleanup followup: %q / %q", title, description)
	}
}

func TestHandleImmediateCleanupReportsDeletedAllMessages(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.executeImmediateCleanupFn = func(_ context.Context, gotChannel *discordChannel, duration *time.Duration) (int, error) {
		if gotChannel != channel {
			t.Fatal("expected immediate cleanup to use target channel")
		}
		if duration != nil {
			t.Fatalf("expected nil duration for full cleanup, got %v", *duration)
		}
		return 3, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, newCleanupChannelTarget(channel), "전체")
	waitForBackgroundWork(t, b)

	if title != "✅ general 채널 청소 완료" {
		t.Fatalf("unexpected immediate cleanup title: %q", title)
	}
	if description != "모든 메시지 3개가 삭제되었습니다." {
		t.Fatalf("unexpected immediate cleanup description: %q", description)
	}
}

func TestHandleImmediateCleanupAcceptsAllAliasForFullDelete(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.executeImmediateCleanupFn = func(_ context.Context, gotChannel *discordChannel, duration *time.Duration) (int, error) {
		if gotChannel != channel {
			t.Fatal("expected immediate cleanup to use target channel")
		}
		if duration != nil {
			t.Fatalf("expected nil duration for all alias, got %v", *duration)
		}
		return 2, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, newCleanupChannelTarget(channel), "all")
	waitForBackgroundWork(t, b)

	if title != "✅ general 채널 청소 완료" {
		t.Fatalf("unexpected immediate cleanup title for all alias: %q", title)
	}
	if description != "모든 메시지 2개가 삭제되었습니다." {
		t.Fatalf("unexpected immediate cleanup description for all alias: %q", description)
	}
}

func TestHandleImmediateCleanupFormatsUnitlessMinutesInFollowup(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.executeImmediateCleanupFn = func(_ context.Context, gotChannel *discordChannel, duration *time.Duration) (int, error) {
		if gotChannel != channel {
			t.Fatal("expected immediate cleanup to use target channel")
		}
		if duration == nil || *duration != 10*time.Minute {
			t.Fatalf("expected 10 minute duration, got %v", duration)
		}
		return 4, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, newCleanupChannelTarget(channel), "10")
	waitForBackgroundWork(t, b)

	if title != "✅ general 채널 청소 완료" {
		t.Fatalf("unexpected immediate cleanup title for unitless time: %q", title)
	}
	if description != "10분 동안의 메시지 4개가 삭제되었습니다." {
		t.Fatalf("unexpected immediate cleanup description for unitless time: %q", description)
	}
}

func TestExecuteImmediateCleanupUsesHooksAndDurationFilter(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1"}
	now := time.Now().UTC()
	older := snowflakeID(now.Add(-2 * time.Hour))
	newer := snowflakeID(now.Add(-30 * time.Minute))

	fetchCalls := 0
	var deletedIDs []string
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != channel.ID {
			t.Fatalf("expected fetch for channel %s, got %s", channel.ID, channelID)
		}
		if beforeID != "" {
			t.Fatalf("expected single-page cleanup, got beforeID %q", beforeID)
		}
		return []*discordMessage{{ID: newer}, {ID: older}}, nil
	}
	b.deleteChannelMessagesFn = func(channelID string, messageIDs []string) int {
		if channelID != channel.ID {
			t.Fatalf("expected delete for channel %s, got %s", channel.ID, channelID)
		}
		deletedIDs = append(deletedIDs, messageIDs...)
		return len(messageIDs)
	}

	duration := time.Hour
	deleted, err := b.executeImmediateCleanupTarget(context.Background(), newCleanupChannelTarget(channel), &duration)
	if err != nil {
		t.Fatalf("executeImmediateCleanup returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 fetch call, got %d", fetchCalls)
	}
	if deleted != 1 {
		t.Fatalf("expected 1 deletion, got %d", deleted)
	}
	if len(deletedIDs) != 1 || deletedIDs[0] != newer {
		t.Fatalf("expected only newer message to be deleted, got %v", deletedIDs)
	}
}

func TestExecuteImmediateCleanupReturnsFetchError(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1"}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != channel.ID {
			t.Fatalf("expected fetch for channel %s, got %s", channel.ID, channelID)
		}
		if beforeID != "" {
			t.Fatalf("expected first page fetch, got beforeID %q", beforeID)
		}
		return nil, fmt.Errorf("discord unavailable")
	}

	deleted, err := b.executeImmediateCleanupTarget(context.Background(), newCleanupChannelTarget(channel), nil)
	if err == nil {
		t.Fatal("expected fetch error")
	}
	if deleted != 0 {
		t.Fatalf("expected 0 deletions on fetch error, got %d", deleted)
	}
	if got := err.Error(); got != "failed to fetch messages: discord unavailable" {
		t.Fatalf("unexpected fetch error: %v", err)
	}
}

func TestDeleteMessagesFallsBackToIndividualDeletes(t *testing.T) {
	b := newTestBot()
	messageIDs := []string{snowflakeID(time.Now().Add(-2 * time.Minute)), snowflakeID(time.Now().Add(-time.Minute))}
	bulkCalls := 0
	var singleDeletes []string
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		bulkCalls++
		if channelID != "channel-1" {
			t.Fatalf("unexpected bulk delete channel %q", channelID)
		}
		if len(messageIDs) != 2 {
			t.Fatalf("expected 2 bulk delete IDs, got %d", len(messageIDs))
		}
		return disgoRESTError(400, 50034, "You can only bulk delete messages that are under 14 days old.")
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			t.Fatalf("unexpected single delete channel %q", channelID)
		}
		singleDeletes = append(singleDeletes, messageID)
		if messageID == messageIDs[1] {
			return fmt.Errorf("single delete failed")
		}
		return nil
	}

	deleted := b.deleteMessagesTarget(cleanupChannelTarget{ID: "channel-1"}, messageIDs, nil)

	if bulkCalls != 1 {
		t.Fatalf("expected 1 bulk delete attempt, got %d", bulkCalls)
	}
	if deleted != 1 {
		t.Fatalf("expected 1 successful fallback deletion, got %d", deleted)
	}
	if len(singleDeletes) != 2 {
		t.Fatalf("expected 2 single delete attempts, got %d", len(singleDeletes))
	}
}

func TestRegisterCommandsUsesBulkOverwriteHelper(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, newSessionWithUser("app-1"))

	called := 0
	b.registerGlobalCommandsFn = func(applicationID string, gotCommands []commandSpec) ([]registeredCommand, error) {
		called++
		if applicationID != "app-1" {
			t.Fatalf("expected app ID app-1, got %q", applicationID)
		}
		if len(gotCommands) != 1 || gotCommands[0].Name != "풀봇" {
			t.Fatalf("unexpected command payload: %+v", gotCommands)
		}
		return []registeredCommand{{ID: "command-1", Name: "풀봇"}}, nil
	}

	if err := b.registerCommands(); err != nil {
		t.Fatalf("registerCommands returned error: %v", err)
	}
	if called != 1 {
		t.Fatalf("expected 1 bulk overwrite call, got %d", called)
	}
}

func TestRegisterCommandsUsesDisgoApplicationIDWhenSelfUserCacheIsCold(t *testing.T) {
	b := newTestBot()
	b.runtime = newDisgoRuntime(&disgobot.Client{ApplicationID: snowflake.ID(999)})

	called := 0
	b.registerGlobalCommandsFn = func(applicationID string, gotCommands []commandSpec) ([]registeredCommand, error) {
		called++
		if applicationID != "999" {
			t.Fatalf("expected disgo application id 999, got %q", applicationID)
		}
		if len(gotCommands) != 1 || gotCommands[0].Name != "풀봇" {
			t.Fatalf("unexpected command payload: %+v", gotCommands)
		}
		return []registeredCommand{{ID: "command-1", Name: "풀봇"}}, nil
	}

	if err := b.registerCommands(); err != nil {
		t.Fatalf("registerCommands returned error: %v", err)
	}
	if called != 1 {
		t.Fatalf("expected 1 bulk overwrite call, got %d", called)
	}
}

func TestHandleReadyEventLoadsPersistentDataEvenWhenRegisterCommandsFails(t *testing.T) {
	b := newTestBot()
	session := newSessionWithUser("app-1")
	bindTestDiscordSession(b, session)

	registerCalls := 0
	loadCalls := 0
	b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		registerCalls++
		return nil, fmt.Errorf("discord unavailable")
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		loadCalls++
		return nil, nil
	}

	b.handleReadyEvent("poolbot", "app-1", 0)
	waitForBackgroundWork(t, b)

	if registerCalls != 1 {
		t.Fatalf("expected 1 register call, got %d", registerCalls)
	}
	if loadCalls != 1 {
		t.Fatalf("expected 1 loadPersistentData call, got %d", loadCalls)
	}
}

func TestStartUsesSessionOpenHook(t *testing.T) {
	b := newTestBot()
	openCalls := 0
	b.sessionOpenFn = func(context.Context) error {
		openCalls++
		return nil
	}

	if err := b.Start(t.Context()); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if openCalls != 1 {
		t.Fatalf("expected 1 open call, got %d", openCalls)
	}
}

func TestStartReturnsSessionOpenError(t *testing.T) {
	b := newTestBot()
	openCalls := 0
	b.sessionOpenFn = func(context.Context) error {
		openCalls++
		return fmt.Errorf("gateway offline")
	}

	err := b.Start(t.Context())
	if err == nil {
		t.Fatal("expected start error")
	}
	if err.Error() != "failed to open Discord session: gateway offline" {
		t.Fatalf("unexpected start error: %v", err)
	}
	if openCalls != 1 {
		t.Fatalf("expected 1 open call, got %d", openCalls)
	}
}

func TestStartAnnotatesDisallowedIntentError(t *testing.T) {
	b := newTestBot()
	b.sessionOpenFn = func(context.Context) error {
		return fmt.Errorf("websocket: close 4014: Disallowed intent(s)")
	}

	err := b.Start(t.Context())
	if err == nil {
		t.Fatal("expected start error")
	}
	if !strings.Contains(err.Error(), "Enable Message Content Intent") {
		t.Fatalf("expected disallowed intent guidance, got %v", err)
	}
	if !strings.Contains(err.Error(), "4014") {
		t.Fatalf("expected original gateway error details to be preserved, got %v", err)
	}
}

func TestStopCancelsCleanupTasksAndClosesSession(t *testing.T) {
	b := newTestBot()
	cancelCalls := 0
	closeCalls := 0
	b.cleanupTasks["guild-1:channel-1"] = &CleanupTask{cancel: func() { cancelCalls++ }}
	b.cleanupTasks["guild-1:channel-2"] = &CleanupTask{cancel: func() { cancelCalls++ }}
	b.sessionCloseFn = func() error {
		closeCalls++
		return nil
	}

	b.Stop()

	if cancelCalls != 2 {
		t.Fatalf("expected 2 cleanup task cancels, got %d", cancelCalls)
	}
	if closeCalls != 1 {
		t.Fatalf("expected 1 session close call, got %d", closeCalls)
	}
	if len(b.cleanupTasks) != 0 {
		t.Fatalf("expected cleanup task registry to be cleared, got %d entries", len(b.cleanupTasks))
	}
}

func TestStopClearsTimerCleanupTaskGenerations(t *testing.T) {
	b := newTestBot()
	task := newTimerCleanupTask("channel-1", 600, 2, func() {})
	b.cleanupTasks["guild-1:channel-1"] = task
	t.Cleanup(func() { timerCleanupTaskGenerations.Delete(task) })

	if _, ok := timerCleanupTaskGenerations.Load(task); !ok {
		t.Fatal("expected timer generation entry to be present before Stop")
	}

	b.Stop()

	if _, ok := timerCleanupTaskGenerations.Load(task); ok {
		t.Fatal("expected timer generation entry to be cleared during Stop")
	}

	b.Stop()

	if _, ok := timerCleanupTaskGenerations.Load(task); ok {
		t.Fatal("expected timer generation entry to remain cleared after second Stop")
	}
}

func TestFollowUpWithEmbedHandleUsesHandleHook(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(newInteraction("풀봇", nil), "")

	b.followUpWithEmbedHandleFn = func(got commandInteractionHandle, title, description string, color int) {
		if got.inner == nil || got.guildID != "guild-1" || got.channelID != "channel-1" {
			t.Fatalf("expected followup handle metadata, got %+v", got)
		}
		if title != "done" || description != "ok" || color != 0x57F287 {
			t.Fatalf("unexpected followup payload title=%q description=%q color=%x", title, description, color)
		}
	}

	b.followUpWithEmbedHandle(handle, "done", "ok", 0x57F287)
}
func TestTTSChannelCommandRejectsMusicChannel(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "shared-channel", GuildID: "guild-1", Name: "shared"}
	musicChannelID := channel.ID
	b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: channel.GuildID, ChannelID: &musicChannelID, Enabled: true}, nil
	}
	b.upsertTTSChannelIDFn = func(string, string) error {
		t.Fatal("conflicting TTS channel must not be saved")
		return nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error { return nil }
	var title, description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if title != "❌ 오류" || !strings.Contains(description, "이미 음악 채널") {
		t.Fatalf("expected music conflict rejection, got %q/%q", title, description)
	}
}

func TestTTSChannelCommandAllowsDifferentFromMusicChannel(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "tts-channel", GuildID: "guild-1", Name: "tts"}
	musicChannelID := "music-channel"
	b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: channel.GuildID, ChannelID: &musicChannelID, Enabled: true}, nil
	}
	saved := false
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		saved = guildID == channel.GuildID && channelID == channel.ID
		return nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: channel.GuildID, ChannelID: &channel.ID, Enabled: true}, nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error { return nil }
	b.followUpWithEmbedHandleFn = func(commandInteractionHandle, string, string, int) {}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if !saved {
		t.Fatal("expected different TTS channel to be saved")
	}
}
func TestTTSChannelCommandFailsClosedWhenMusicLookupFails(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "tts-channel", GuildID: "guild-1", Name: "tts"}
	b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return nil, fmt.Errorf("lookup failed")
	}
	b.upsertTTSChannelIDFn = func(string, string) error {
		t.Fatal("TTS channel must not be saved when music config lookup fails")
		return nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error { return nil }
	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, gotDescription string, _ int) {
		description = gotDescription
	}

	invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
		newChannelOption("채널", channel.ID),
	})

	if !strings.Contains(description, "분리 여부를 확인하지 못했습니다") {
		t.Fatalf("expected fail-closed separation message, got %q", description)
	}
}

func TestTTSChannelCommandAllowsDisabledOrEmptyMusicChannel(t *testing.T) {
	for _, config := range []*models.MusicChannel{
		nil,
		{GuildID: "guild-1", Enabled: false, ChannelID: stringPtr("tts-channel")},
		{GuildID: "guild-1", Enabled: true, ChannelID: stringPtr("   ")},
	} {
		b := newTestBot()
		channel := &discordChannel{ID: "tts-channel", GuildID: "guild-1", Name: "tts"}
		b.getChannelFn = func(string) (*discordChannel, error) { return channel, nil }
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) { return config, nil }
		saved := false
		b.upsertTTSChannelIDFn = func(string, string) error {
			saved = true
			return nil
		}
		b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
			return &models.TTSChannel{GuildID: channel.GuildID, ChannelID: &channel.ID, Enabled: true}, nil
		}
		b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error { return nil }
		b.followUpWithEmbedHandleFn = func(commandInteractionHandle, string, string, int) {}

		invokeTTSChannelCommand(b, nil, newInteraction("풀봇", nil), []*discordApplicationCommandDataOption{
			newChannelOption("채널", channel.ID),
		})

		if !saved {
			t.Fatalf("expected TTS channel save for non-conflicting config %+v", config)
		}
	}
}
