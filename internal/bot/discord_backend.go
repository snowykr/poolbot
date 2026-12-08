package bot

import (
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

var (
	newDisgoClientFn      = newProductionDisgoClient
	newMusicDisgoClientFn = newProductionMusicDisgoClient
)

func newProductionDisgoClient(token string, discordLogLevel string, observer voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
	return disgo.New(token, productionDisgoClientOptionsWithObserver(discordLogLevel, observer)...)
}

func newProductionMusicDisgoClient(token string, discordLogLevel string, observer voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
	return disgo.New(token, musicDisgoClientOptionsWithObserver(discordLogLevel, observer)...)
}

func productionDisgoClientOptions(discordLogLevel string) []disgobot.ConfigOpt {
	return productionDisgoClientOptionsWithObserver(discordLogLevel, nil)
}

func productionDisgoClientOptionsWithObserver(discordLogLevel string, observer voiceGatewayCloseLogObserver) []disgobot.ConfigOpt {
	return []disgobot.ConfigOpt{
		disgobot.WithLogger(newDisgoLoggerWithVoiceGatewayCloseObserver(discordLogLevel, observer)),
		disgobot.WithGatewayConfigOpts(
			disgogateway.WithIntents(poolbotDisgoGatewayIntents()),
			disgogateway.WithIdentifyRateLimiter(disgogateway.NewIdentifyRateLimiter()),
		),
		disgobot.WithCacheConfigOpts(disgocache.WithCaches(
			disgocache.FlagGuilds,
			disgocache.FlagMembers,
			disgocache.FlagChannels,
			disgocache.FlagRoles,
			disgocache.FlagVoiceStates,
		)),
	}
}

func musicDisgoClientOptionsWithObserver(discordLogLevel string, observer voiceGatewayCloseLogObserver) []disgobot.ConfigOpt {
	return []disgobot.ConfigOpt{
		disgobot.WithLogger(newDisgoLoggerWithVoiceGatewayCloseObserver(discordLogLevel, observer)),
		disgobot.WithGatewayConfigOpts(
			disgogateway.WithIntents(musicDisgoGatewayIntents()),
			disgogateway.WithIdentifyRateLimiter(disgogateway.NewIdentifyRateLimiter()),
		),
		disgobot.WithCacheConfigOpts(disgocache.WithCaches(
			disgocache.FlagGuilds,
			disgocache.FlagChannels,
			disgocache.FlagVoiceStates,
		)),
	}
}

func poolbotDisgoGatewayIntents() disgogateway.Intents {
	return disgogateway.IntentGuilds |
		disgogateway.IntentGuildMessages |
		disgogateway.IntentGuildVoiceStates |
		disgogateway.IntentMessageContent
}

func musicDisgoGatewayIntents() disgogateway.Intents {
	return disgogateway.IntentGuilds |
		disgogateway.IntentGuildVoiceStates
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

func newDisgoMusicBackendBundle(client *disgobot.Client) *botBackendBundle {
	return &botBackendBundle{
		backend: &discordBackend{
			runtime:    newDisgoRuntime(client),
			stateCache: newDisgoStateCache(client),
		},
		bindHandlers: func(bot *Bot) {
			bindDisgoMusicBotHandlers(client, bot)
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
	if event.GenericEvent != nil && event.Client() != nil && event.Client().Caches != nil {
		if selfUser, ok := event.Client().Caches.SelfUser(); ok {
			handle.selfUserID = selfUser.ID.String()
		}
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
func newDisgoMusicURLMessageHandle(event *disgoevents.GuildMessageCreate) musicURLMessageHandle {
	if event == nil || event.GenericGuildMessage == nil {
		return musicURLMessageHandle{}
	}
	handle := musicURLMessageHandle{
		guildID:     event.GuildID.String(),
		channelID:   event.ChannelID.String(),
		messageID:   event.MessageID.String(),
		authorID:    event.Message.Author.ID.String(),
		authorIsBot: event.Message.Author.Bot,
		content:     event.Message.Content,
		messageType: int(event.Message.Type),
	}
	if event.Message.WebhookID != nil {
		handle.webhookID = event.Message.WebhookID.String()
	}
	return handle
}

// Keep SDK delivery separate from application handoff. Shutdown can prevent
// new topology handlers from starting and join the ones it already admitted.
func primaryTopologyCallback[T any](state *cleanupTopologyWorker, next func(*T)) func(*T) {
	return func(event *T) {
		if !state.beginTopologyDispatch() {
			return
		}
		defer state.endTopologyDispatch()
		next(event)
	}
}

func bindDisgoBotHandlers(client *disgobot.Client, bot *Bot) {
	if client == nil || bot == nil || client.EventManager == nil {
		return
	}
	state := &bot.cleanupTopology
	client.AddEventListeners(&disgoevents.ListenerAdapter{
		OnReady: primaryTopologyCallback(state, func(event *disgoevents.Ready) {
			if event == nil {
				bot.handleReadyEvent("", "", 0)
				return
			}
			if event.Guilds != nil && event.User.ID != 0 {
				guildIDs := make(map[string]struct{}, len(event.Guilds))
				for _, guild := range event.Guilds {
					if guild.ID != 0 {
						guildIDs[guild.ID.String()] = struct{}{}
					}
				}
				fullRoster := event.Shard == [2]int{} || event.Shard == [2]int{0, 1}
				if fullRoster && len(guildIDs) == len(event.Guilds) {
					bot.observeCleanupTopologyReady(guildIDs)
				} else {
					// A malformed or partial roster cannot prove absence.
					for id := range guildIDs {
						bot.observeCleanupTopology(id, "", false)
					}
				}
			}
			bot.handleReadyEvent(event.User.Username, event.User.ID.String(), len(event.Guilds))
		}),
		OnResumed: func(event *disgoevents.Resumed) {
			_ = event
			bot.handleResumedEvent(&discordResumed{})
		},
		OnGuildJoin: func(event *disgoevents.GuildJoin) {
			if event == nil {
				return
			}
			bot.observeCleanupTopology(event.Guild.ID.String(), "", false)
			bot.handleGuildSnapshotEvent(event.Guild.ID.String(), disgoGuildSnapshot(client, event.Guild))
		},
		OnGuildAvailable: func(event *disgoevents.GuildAvailable) {
			if event == nil {
				return
			}
			bot.observeCleanupTopology(event.Guild.ID.String(), "", false)
			bot.handleGuildSnapshotEvent(event.Guild.ID.String(), disgoGuildSnapshot(client, event.Guild))
		},
		OnGuildReady: func(event *disgoevents.GuildReady) {
			if event == nil {
				return
			}
			bot.observeCleanupTopology(event.Guild.ID.String(), "", false)
			bot.handleGuildSnapshotEvent(event.Guild.ID.String(), disgoGuildSnapshot(client, event.Guild))
		},
		OnGuildLeave: primaryTopologyCallback(state, func(event *disgoevents.GuildLeave) {
			if event != nil && event.GenericGuild != nil {
				bot.observeCleanupTopology(event.GuildID.String(), "", true)
			}
		}),
		OnGuildChannelDelete: primaryTopologyCallback(state, func(event *disgoevents.GuildChannelDelete) {
			if event != nil && event.GenericGuildChannel != nil && event.ChannelID != 0 {
				bot.observeCleanupTopology(event.GuildID.String(), event.ChannelID.String(), true)
			}
		}),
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
			bot.onVoiceStateUpdate(newDisgoVoiceStateUpdate(event))
		},
		OnGuildMessageCreate: func(event *disgoevents.GuildMessageCreate) {
			if event == nil {
				return
			}
			bot.handleMessageCreateRoutingHandles(
				newDisgoMessageCreateHandle(event),
				newDisgoMusicURLMessageHandle(event),
				newDisgoTTSIngressMessageHandle(event),
			)
		},
		OnApplicationCommandInteraction: func(event *disgoevents.ApplicationCommandInteractionCreate) {
			if event == nil {
				return
			}
			bot.handleApplicationCommandInteractionHandle(newDisgoCommandInteractionHandle(event))
		},
		OnComponentInteraction: func(event *disgoevents.ComponentInteractionCreate) {
			if event == nil {
				return
			}
			data := musicPanelComponentDataFromDisgo(event)
			if !strings.HasPrefix(data.CustomID, "music:") {
				return
			}
			bot.handleMusicPanelComponent(newDisgoComponentInteractionHandle(event), data)
		},
		OnModalSubmit: func(event *disgoevents.ModalSubmitInteractionCreate) {
			if event == nil {
				return
			}
			data := musicPanelModalDataFromDisgo(event)
			if !isMusicPanelModalCustomID(data.CustomID) {
				return
			}
			bot.handleMusicPanelModalSubmit(newDisgoModalSubmitInteractionHandle(event), data)
		},
	})
}

func bindDisgoMusicBotHandlers(client *disgobot.Client, bot *Bot) {
	if client == nil || bot == nil || client.EventManager == nil {
		return
	}
	client.AddEventListeners(&disgoevents.ListenerAdapter{
		OnReady: func(event *disgoevents.Ready) {
			if event == nil {
				bot.handleMusicReadyEvent("", "", 0)
				return
			}
			bot.handleMusicReadyEvent(event.User.Username, event.User.ID.String(), len(event.Guilds))
		},
		OnResumed: func(event *disgoevents.Resumed) {
			_ = event
			bot.recordGatewayResumed("music")
		},
		OnVoiceServerUpdate: func(event *disgoevents.VoiceServerUpdate) {
			if event == nil {
				return
			}
			bot.handleMusicVoiceServerUpdateHandle(voiceServerUpdateHandle{
				guildID:  event.GuildID.String(),
				token:    event.Token,
				endpoint: event.Endpoint,
			})
		},
		OnGuildVoiceStateUpdate: func(event *disgoevents.GuildVoiceStateUpdate) {
			if event == nil {
				return
			}
			bot.handleMusicVoiceStateUpdate(newDisgoVoiceStateUpdate(event))
		},
	})
}

func newDisgoVoiceStateUpdate(event *disgoevents.GuildVoiceStateUpdate) *discordVoiceStateUpdate {
	if event == nil || event.GenericGuildVoiceState == nil {
		return nil
	}
	current := newDiscordVoiceStateFromDisgo(event.VoiceState, &event.Member)
	if current == nil {
		return nil
	}
	return &discordVoiceStateUpdate{
		VoiceState:   current,
		BeforeUpdate: newDiscordVoiceStateFromDisgo(event.OldVoiceState, nil),
	}
}

func newDiscordVoiceStateFromDisgo(voiceState disgodiscord.VoiceState, member *disgodiscord.Member) *discordVoiceState {
	return mapDiscordVoiceStateFromDisgo(voiceState, member)
}

func newCommandRegistrarFromRuntime(runtime discordRuntime) commandRegistrar {
	switch r := runtime.(type) {
	case nil:
		return nil
	case *disgoRuntime:
		return newDisgoCommandRegistrarFromClient(r.client)
	default:
		return nil
	}
}

func newDisgoCommandRegistrarFromClient(client *disgobot.Client) commandRegistrar {
	if client == nil {
		return nil
	}
	return newDisgoCommandRegistrar(client.Rest)
}
