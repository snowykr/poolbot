package bot

import (
	"fmt"
	"strings"

	"github.com/disgoorg/disgo"
	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgorest "github.com/disgoorg/disgo/rest"
)

type discordBackend struct {
	runtime          discordRuntime
	stateCache       discordStateCache
	commandRegistrar commandRegistrar
}

type botBackendBundle struct {
	backend      *discordBackend
	bindHandlers func(*Bot)
}

var newDisgoClientFn = newProductionDisgoClient

func newProductionDisgoClient(token string) (*disgobot.Client, error) {
	return disgo.New(token,
		disgobot.WithGatewayConfigOpts(disgogateway.WithIntents(poolbotDisgoGatewayIntents())),
		disgobot.WithCacheConfigOpts(disgocache.WithCaches(
			disgocache.FlagGuilds,
			disgocache.FlagMembers,
			disgocache.FlagChannels,
			disgocache.FlagRoles,
			disgocache.FlagVoiceStates,
		)),
	)
}

func poolbotDisgoGatewayIntents() disgogateway.Intents {
	return disgogateway.IntentGuilds |
		disgogateway.IntentGuildMessages |
		disgogateway.IntentGuildVoiceStates |
		disgogateway.IntentMessageContent
}

func newDisgoBackend(client *disgobot.Client, applications disgorest.Applications) *discordBackend {
	return &discordBackend{
		runtime:          newDisgoRuntime(client),
		stateCache:       newDisgoStateCache(client),
		commandRegistrar: newDisgoCommandRegistrar(applications),
	}
}

func newDisgoBackendBundle(client *disgobot.Client) *botBackendBundle {
	return &botBackendBundle{
		backend: newDisgoBackend(client, disgoApplicationsFromClient(client)),
		bindHandlers: func(bot *Bot) {
			bindDisgoBotHandlers(client, bot)
		},
	}
}

func disgoApplicationsFromClient(client *disgobot.Client) disgorest.Applications {
	if client == nil {
		return nil
	}
	return client.Rest
}

func newDisgoMessageCreateHandle(event *disgoevents.GuildMessageCreate) messageCreateHandle {
	if event == nil || event.GenericGuildMessage == nil {
		return messageCreateHandle{}
	}
	handle := messageCreateHandle{
		guildID:   event.GuildID.String(),
		channelID: event.ChannelID.String(),
		messageID: event.MessageID.String(),
	}
	if event.GenericEvent != nil && event.Client() != nil {
		handle.selfUserID = event.Client().ID().String()
	}
	handle.authorID = event.Message.Author.ID.String()
	handle.authorIsBot = event.Message.Author.Bot
	return handle
}

func newDisgoTTSIngressPayload(message disgodiscord.Message) ttsIngressPayload {
	payload := ttsIngressPayload{
		Content:         message.Content,
		HasStickerItems: len(message.StickerItems) > 0,
		HasAttachments:  len(message.Attachments) > 0,
		HasEmbeds:       len(message.Embeds) > 0,
	}
	for _, channel := range message.MentionChannels {
		payload.MentionChannels = append(payload.MentionChannels, ttsIngressMentionChannel{
			ID:   channel.ID.String(),
			Name: channel.Name,
		})
	}
	for _, user := range message.Mentions {
		payload.Mentions = append(payload.Mentions, ttsIngressMentionUser{
			ID:       user.ID.String(),
			Username: user.Username,
		})
	}
	return payload
}

func newDisgoTTSIngressMessageHandle(event *disgoevents.GuildMessageCreate) ttsIngressMessageHandle {
	if event == nil || event.GenericGuildMessage == nil {
		return ttsIngressMessageHandle{}
	}
	handle := ttsIngressMessageHandle{
		guildID:     event.GuildID.String(),
		channelID:   event.ChannelID.String(),
		messageID:   event.MessageID.String(),
		authorID:    event.Message.Author.ID.String(),
		hasAuthor:   event.Message.Author.ID.String() != "",
		authorIsBot: event.Message.Author.Bot,
		messageType: ttsIngressMessageTypeFromRaw(int(event.Message.Type)),
		payload:     newDisgoTTSIngressPayload(event.Message),
	}
	if event.Message.WebhookID != nil {
		handle.webhookID = event.Message.WebhookID.String()
	}
	return handle
}

func bindDisgoBotHandlers(client *disgobot.Client, bot *Bot) {
	if client == nil || bot == nil || client.EventManager == nil {
		return
	}
	client.AddEventListeners(&disgoevents.ListenerAdapter{
		OnReady: func(event *disgoevents.Ready) {
			if event == nil {
				bot.handleReadyEvent("", "", 0)
				return
			}
			bot.handleReadyEvent(event.User.Username, event.User.ID.String(), len(event.Guilds))
		},
		OnResumed: func(event *disgoevents.Resumed) {
			_ = event
			bot.handleResumedEvent(&legacyResumed{})
		},
		OnGuildJoin: func(event *disgoevents.GuildJoin) {
			if event == nil {
				return
			}
			bot.handleGuildSnapshotEvent(event.Guild.ID.String(), newLegacyGuildFromDisgoGatewayGuild(event.Guild))
		},
		OnGuildAvailable: func(event *disgoevents.GuildAvailable) {
			if event == nil {
				return
			}
			bot.handleGuildSnapshotEvent(event.Guild.ID.String(), newLegacyGuildFromDisgoGatewayGuild(event.Guild))
		},
		OnGuildReady: func(event *disgoevents.GuildReady) {
			if event == nil {
				return
			}
			bot.handleGuildSnapshotEvent(event.Guild.ID.String(), newLegacyGuildFromDisgoGatewayGuild(event.Guild))
		},
		OnVoiceServerUpdate: func(event *disgoevents.VoiceServerUpdate) {
			if event == nil {
				return
			}
			bot.handleVoiceServerUpdateHandle(voiceServerUpdateHandle{
				guildID:  event.GuildID.String(),
				token:    event.Token,
				endpoint: event.Endpoint,
			})
		},
		OnGuildVoiceStateUpdate: func(event *disgoevents.GuildVoiceStateUpdate) {
			if event == nil {
				return
			}
			bot.onVoiceStateUpdate(nil, newDisgoVoiceStateUpdate(event))
		},
		OnGuildMessageCreate: func(event *disgoevents.GuildMessageCreate) {
			if event == nil {
				return
			}
			handle := newDisgoMessageCreateHandle(event)
			if !bot.handleMessageCreateActivityHandle(&handle) {
				return
			}
			bot.handleTTSIngressHandle(newDisgoTTSIngressMessageHandle(event))
		},
		OnApplicationCommandInteraction: func(event *disgoevents.ApplicationCommandInteractionCreate) {
			if event == nil {
				return
			}
			bot.handleApplicationCommandInteractionHandle(newDisgoCommandInteractionHandle(event))
		},
	})
}

func newLegacyGuildFromDisgoGatewayGuild(guild disgodiscord.GatewayGuild) *legacyGuild {
	converted, err := convertDisgoValue[legacyGuild](guild)
	if err != nil {
		return nil
	}

	guildID := strings.TrimSpace(converted.ID)
	if guildID == "" && guild.ID != 0 {
		guildID = guild.ID.String()
		converted.ID = guildID
	}
	for _, voiceState := range converted.VoiceStates {
		if voiceState != nil && strings.TrimSpace(voiceState.GuildID) == "" {
			voiceState.GuildID = guildID
		}
	}
	for _, member := range converted.Members {
		if member != nil && strings.TrimSpace(member.GuildID) == "" {
			member.GuildID = guildID
		}
	}

	return converted
}

func newDisgoVoiceStateUpdate(event *disgoevents.GuildVoiceStateUpdate) *legacyVoiceStateUpdate {
	if event == nil || event.GenericGuildVoiceState == nil {
		return nil
	}
	current := newLegacyVoiceStateFromDisgo(event.VoiceState, &event.Member)
	if current == nil {
		return nil
	}
	return &legacyVoiceStateUpdate{
		VoiceState:   current,
		BeforeUpdate: newLegacyVoiceStateFromDisgo(event.OldVoiceState, nil),
	}
}

func newLegacyVoiceStateFromDisgo(voiceState disgodiscord.VoiceState, member *disgodiscord.Member) *legacyVoiceState {
	if voiceState.GuildID == 0 || voiceState.UserID == 0 {
		return nil
	}
	converted := &legacyVoiceState{
		GuildID:   voiceState.GuildID.String(),
		UserID:    voiceState.UserID.String(),
		SessionID: strings.TrimSpace(voiceState.SessionID),
		Deaf:      voiceState.GuildDeaf,
		Mute:      voiceState.GuildMute,
	}
	if voiceState.ChannelID != nil {
		converted.ChannelID = voiceState.ChannelID.String()
	}
	if member != nil && member.User.ID != 0 {
		if convertedMember, err := convertDisgoValue[legacyMember](*member); err == nil {
			converted.Member = convertedMember
		}
	}
	return converted
}

func newLegacyBackend(session *legacySession) *discordBackend {
	return &discordBackend{
		runtime:          newLegacyRuntime(session),
		stateCache:       newLegacyStateCache(session),
		commandRegistrar: newLegacyCommandRegistrar(session),
	}
}

func newLegacyBackendBundle(session *legacySession) *botBackendBundle {
	return &botBackendBundle{
		backend: newLegacyBackend(session),
		bindHandlers: func(*Bot) {
		},
	}
}

func newCommandRegistrarFromRuntime(runtime discordRuntime) commandRegistrar {
	switch r := runtime.(type) {
	case nil:
		return nil
	case *disgoRuntime:
		return newDisgoCommandRegistrarFromClient(r.client)
	default:
		return newLegacyCommandRegistrar(runtime.Session())
	}
}

func newDisgoCommandRegistrarFromClient(client *disgobot.Client) commandRegistrar {
	if client == nil {
		return nil
	}
	return newDisgoCommandRegistrar(client.Rest)
}

type legacyCommandRegistrar struct {
	session *legacySession
}

func newLegacyCommandRegistrar(session *legacySession) commandRegistrar {
	if session == nil {
		return nil
	}
	return &legacyCommandRegistrar{session: session}
}

func (r *legacyCommandRegistrar) RegisterGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error) {
	if r == nil || r.session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}
	return registeredCommandSpecs(commands), nil
}

func registeredCommandSpecs(commands []commandSpec) []registeredCommand {
	registered := make([]registeredCommand, 0, len(commands))
	for _, command := range commands {
		registered = append(registered, registeredCommand{Name: strings.TrimSpace(command.Name)})
	}
	return registered
}
