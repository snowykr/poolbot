package bot

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgohttpserver "github.com/disgoorg/disgo/httpserver"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestDiscordRuntimeNilSafety(t *testing.T) {
	var runtime *discordSessionRuntime
	if runtime.Session() != nil {
		t.Fatal("expected nil session for nil runtime")
	}
	if err := runtime.Close(t.Context()); err != nil {
		t.Fatalf("expected nil runtime close to succeed, got %v", err)
	}
	if err := runtime.Open(t.Context()); err == nil {
		t.Fatal("expected nil runtime open to fail")
	}
}

func TestDiscordStateCacheNilSafety(t *testing.T) {
	var cache *discordSessionStateCache
	if cache.State() != nil {
		t.Fatal("expected nil state for nil cache")
	}
	if cache.User() != nil {
		t.Fatal("expected nil user for nil cache")
	}
	if _, err := cache.Guild("guild-1"); err == nil {
		t.Fatal("expected nil cache guild lookup to fail")
	}
}

func TestNewCommandRegistrarFromRuntimeReturnsNilForDiscordRuntime(t *testing.T) {
	session := &discordSession{State: newDiscordState()}
	if registrar := newCommandRegistrarFromRuntime(newDiscordRuntime(session)); registrar != nil {
		t.Fatalf("expected nil registrar for discord runtime fallback, got %T", registrar)
	}
	if newCommandRegistrarFromRuntime(nil) != nil {
		t.Fatal("expected nil registrar when runtime is nil")
	}
}

func TestNewDisgoBackendBuildsRegistrar(t *testing.T) {
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(42), Username: "poolbot"}})
	client := &disgobot.Client{Rest: disgorest.New(disgorest.NewClient("Bot test-token")), Caches: caches}
	applications := disgorest.New(disgorest.NewClient("Bot test-token"))
	backend := newDisgoBackend(client, applications)
	if backend == nil {
		t.Fatal("expected backend")
	}
	if backend.runtime == nil || backend.stateCache == nil {
		t.Fatalf("expected disgo backend runtime/state cache, got runtime=%#v state=%#v", backend.runtime, backend.stateCache)
	}
	if backend.commandRegistrar == nil {
		t.Fatal("expected disgo command registrar")
	}
	if _, ok := backend.commandRegistrar.(*disgoCommandRegistrar); !ok {
		t.Fatalf("expected disgo registrar, got %T", backend.commandRegistrar)
	}
	if user := backend.stateCache.User(); user == nil || user.ID != "42" || user.Username != "poolbot" {
		t.Fatalf("expected disgo state cache to expose self user, got %+v", user)
	}
}

func TestNewDisgoCommandRegistrarFromClientUsesRest(t *testing.T) {
	client := &disgobot.Client{Rest: disgorest.New(disgorest.NewClient("Bot test-token"))}
	registrar := newDisgoCommandRegistrarFromClient(client)
	if registrar == nil {
		t.Fatal("expected registrar")
	}
	if _, ok := registrar.(*disgoCommandRegistrar); !ok {
		t.Fatalf("expected disgo registrar, got %T", registrar)
	}
	if newDisgoCommandRegistrarFromClient(nil) != nil {
		t.Fatal("expected nil registrar for nil client")
	}
}

func TestNewDisgoBackendBundleBuildsBinder(t *testing.T) {
	eventManager := &stubDisgoEventManager{}
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(777), Username: "poolbot"}})
	client := &disgobot.Client{
		Rest:         disgorest.New(disgorest.NewClient("Bot test-token")),
		Caches:       caches,
		EventManager: eventManager,
	}
	bundle := &botBackendBundle{
		backend: newDisgoBackend(client, client.Rest),
		bindHandlers: func(bot *Bot) {
			bindDisgoBotHandlers(client, bot)
		},
	}
	if bundle.backend == nil {
		t.Fatal("expected backend")
	}
	if bundle.backend.commandRegistrar == nil {
		t.Fatal("expected disgo registrar in bundle")
	}
	if bundle.backend.runtime == nil || bundle.backend.stateCache == nil {
		t.Fatalf("expected disgo bundle runtime/state cache, got runtime=%#v state=%#v", bundle.backend.runtime, bundle.backend.stateCache)
	}
	if bundle.bindHandlers == nil {
		t.Fatal("expected disgo handler binder")
	}
	bot := newTestBot()
	var startupScheduled []string
	bot.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		startupScheduled = append(startupScheduled, guildID)
	}
	bot.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("snapshot reconcile should not be used without a discord guild snapshot")
	}
	bundle.bindHandlers(bot)
	if len(eventManager.listeners) != 1 {
		t.Fatalf("expected one disgo listener registration, got %d", len(eventManager.listeners))
	}
	adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok {
		t.Fatalf("expected listener adapter, got %T", eventManager.listeners[0])
	}
	if adapter.OnGuildJoin == nil || adapter.OnGuildAvailable == nil || adapter.OnGuildReady == nil {
		t.Fatal("expected guild lifecycle listeners to be registered")
	}
	adapter.OnGuildJoin(&disgoevents.GuildJoin{Guild: disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: snowflake.ID(123)}}})
	adapter.OnGuildAvailable(&disgoevents.GuildAvailable{Guild: disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: snowflake.ID(456)}}})
	adapter.OnGuildReady(&disgoevents.GuildReady{Guild: disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: snowflake.ID(789)}}})
	if len(startupScheduled) != 3 || startupScheduled[0] != "123" || startupScheduled[1] != "456" || startupScheduled[2] != "789" {
		t.Fatalf("expected startup reconcile scheduling for unhydrated guild lifecycle snapshots, got %#v", startupScheduled)
	}
	if adapter.OnGuildMessageCreate == nil {
		t.Fatal("expected guild message create listener to be registered")
	}
	inactiveUpdated := 0
	ttsConfigLookups := 0
	bot.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 60}, nil
	}
	bot.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		ttsConfigLookups++
		if guildID != "321" {
			t.Errorf("unexpected TTS config guild lookup: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, Enabled: true}, nil
	}
	bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return nil, nil
	}
	bot.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
		inactiveUpdated++
		if guildID != "321" || channelID != "654" || lastActivity == nil {
			t.Fatalf("unexpected inactive refresh args: guild=%s channel=%s lastActivity=%v", guildID, channelID, lastActivity)
		}
		return nil
	}
	adapter.OnGuildMessageCreate(&disgoevents.GuildMessageCreate{GenericGuildMessage: &disgoevents.GenericGuildMessage{
		GuildID:   snowflake.ID(321),
		ChannelID: snowflake.ID(654),
		MessageID: snowflake.ID(987),
		Message: disgodiscord.Message{
			Content: "안녕하세요",
			Type:    disgodiscord.MessageTypeDefault,
			Author:  disgodiscord.User{ID: snowflake.ID(111), Bot: false},
		},
	}})
	waitForBackgroundWork(t, bot)
	if inactiveUpdated != 1 {
		t.Fatalf("expected disgo guild message create to reuse activity preflight, got %d refreshes", inactiveUpdated)
	}
	if ttsConfigLookups != 1 {
		t.Fatalf("expected disgo guild message create to continue into TTS ingress evaluation, got %d TTS config lookups", ttsConfigLookups)
	}
	musicChannelID := "654"
	panelID := "900"
	bot.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	bot.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "321" {
			t.Errorf("unexpected TTS config guild lookup: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	bot.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
		if guildID != "321" {
			t.Errorf("unexpected music panel config guild lookup: %s", guildID)
		}
		return &models.MusicChannel{GuildID: guildID, ChannelID: &musicChannelID, PanelMessageID: &panelID, Enabled: true}, nil
	}
	bot.musicPanelRefreshesMux.Lock()
	bot.musicPanelRefreshes = make(map[string]*musicPanelRefreshState)
	bot.musicPanelRefreshesMux.Unlock()
	adapter.OnGuildMessageCreate(&disgoevents.GuildMessageCreate{GenericGuildMessage: &disgoevents.GenericGuildMessage{
		GuildID:   snowflake.ID(321),
		ChannelID: snowflake.ID(654),
		MessageID: snowflake.ID(987),
		Message: disgodiscord.Message{
			Content: "안녕하세요",
			Type:    disgodiscord.MessageTypeDefault,
			Author:  disgodiscord.User{ID: snowflake.ID(111), Bot: false},
		},
	}})
	waitForBackgroundWork(t, bot)
	bot.musicPanelRefreshesMux.Lock()
	refresh := bot.musicPanelRefreshes["321"]
	bot.musicPanelRefreshesMux.Unlock()
	if refresh == nil || refresh.recreateToken != 1 || refresh.ordinaryToken != 0 {
		t.Fatalf("expected disgo music-channel message to schedule one panel recreate, got %+v", refresh)
	}
	if adapter.OnApplicationCommandInteraction == nil {
		t.Fatal("expected application command interaction listener to be registered")
	}
	var slashData disgodiscord.SlashCommandInteractionData
	if err := json.Unmarshal([]byte(`{
		"id":"1",
		"name":"풀봇",
		"type":1,
		"resolved":{},
		"options":[{"name":"삭제","type":2,"options":[{"name":"설정","type":1,"options":[{"name":"채널","type":7,"value":"123456789012345678"}]}]}]
	}`), &slashData); err != nil {
		t.Fatalf("failed to decode disgo slash command data: %v", err)
	}
	commandResponses := 0
	adapter.OnApplicationCommandInteraction(&disgoevents.ApplicationCommandInteractionCreate{
		ApplicationCommandInteraction: disgodiscord.ApplicationCommandInteraction{
			Data: slashData,
		},
		Respond: func(responseType disgodiscord.InteractionResponseType, data disgodiscord.InteractionResponseData, _ ...disgorest.RequestOpt) error {
			commandResponses++
			if responseType != disgodiscord.InteractionResponseTypeCreateMessage {
				t.Fatalf("unexpected response type: %v", responseType)
			}
			msg, ok := data.(disgodiscord.MessageCreate)
			if !ok {
				t.Fatalf("expected disgo message create response data, got %T", data)
			}
			if len(msg.Embeds) != 1 || msg.Embeds[0].Title != "❌ 권한 없음" {
				t.Fatalf("unexpected command response embeds: %+v", msg.Embeds)
			}
			if !msg.Flags.Has(disgodiscord.MessageFlagEphemeral) {
				t.Fatalf("expected ephemeral response flags, got %v", msg.Flags)
			}
			return nil
		},
	})
	if commandResponses != 1 {
		t.Fatalf("expected one disgo command response, got %d", commandResponses)
	}
	nilBundle := newDisgoBackendBundle(nil)
	if nilBundle == nil || nilBundle.bindHandlers == nil {
		t.Fatal("expected nil-client bundle to still expose binder slot")
	}
}

func TestDisgoURLMessageRoutingWaitsForMusicAuthorization(t *testing.T) {
	channelID, otherChannelID, panelID := "654", "655", "900"
	matched := &models.MusicChannel{GuildID: "321", ChannelID: &channelID, PanelMessageID: &panelID, Enabled: true, ConfigGeneration: 1}
	for _, test := range []struct {
		name      string
		config    *models.MusicChannel
		lookupErr error
		wantMusic int32
		wantTTS   int32
	}{
		{name: "matching music channel", config: matched, wantMusic: 1},
		{name: "wrong channel", config: &models.MusicChannel{GuildID: "321", ChannelID: &otherChannelID, PanelMessageID: &panelID, Enabled: true}, wantTTS: 1},
		{name: "disabled", config: &models.MusicChannel{GuildID: "321", ChannelID: &channelID, PanelMessageID: &panelID}, wantTTS: 1},
		{name: "nil config", wantTTS: 1},
		{name: "config error", config: matched, lookupErr: errors.New("music config unavailable"), wantTTS: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			bot := newTestBot()
			t.Cleanup(bot.Stop)
			session := &discordSession{}
			bot.runtime = newDiscordRuntime(session)
			var inactiveUpdated, configLookups, ttsLookups, voiceLookups, metadataLookups, enqueued, deleted, notices atomic.Int32
			bot.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 60}, nil
			}
			bot.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
				if guildID != "321" || channelID != "654" || lastActivity == nil {
					t.Errorf("unexpected inactive refresh: guild=%s channel=%s activity=%v", guildID, channelID, lastActivity)
				}
				inactiveUpdated.Add(1)
				return nil
			}
			configStarted := make(chan struct{})
			releaseConfig := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseConfig) }) }
			t.Cleanup(release)
			bot.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
				if guildID != "321" {
					t.Errorf("music config guild = %q, want 321", guildID)
				}
				if configLookups.Add(1) == 1 {
					close(configStarted)
					<-releaseConfig
					return test.config, test.lookupErr
				}
				return matched, nil
			}
			bot.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				if guildID != "321" {
					t.Errorf("TTS config guild = %q, want 321", guildID)
				}
				ttsLookups.Add(1)
				return nil, nil
			}
			bot.currentMusicUserVoiceChannelIDFn = func(string, string) string {
				voiceLookups.Add(1)
				if got := configLookups.Load(); got != 1 {
					t.Errorf("config lookups before voice check = %d, want one routing decision", got)
				}
				return "voice-1"
			}
			bot.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
				metadataLookups.Add(1)
				return music.Track{}, errors.New("metadata unavailable")
			}
			bot.enqueueMusicTrackFn = func(_ context.Context, guildID string, track music.Track) error {
				if guildID != "321" || track.URL != "https://youtu.be/track" || track.GuildID != "321" || track.RequestedByID != "111" || track.VoiceChannelID != "voice-1" {
					t.Errorf("unexpected music enqueue: guild=%s track=%+v", guildID, track)
				}
				enqueued.Add(1)
				return nil
			}
			session.ChannelMessageDeleteFn = func(channelID, messageID string) error {
				if channelID != "654" || messageID != "987" {
					t.Errorf("unexpected music delete: channel=%s message=%s", channelID, messageID)
				}
				deleted.Add(1)
				return nil
			}
			noticeFixture := installMusicURLNoticeTestRuntime(t, bot, channelID, func(string, discordMessageSpec) (*discordMessage, error) {
				notices.Add(1)
				return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
			})
			noticeFixture.guildID = "321"
			eventManager := &stubDisgoEventManager{}
			bindDisgoBotHandlers(&disgobot.Client{EventManager: eventManager}, bot)
			if len(eventManager.listeners) != 1 {
				t.Fatalf("listener registrations = %d, want 1", len(eventManager.listeners))
			}
			adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
			if !ok || adapter.OnGuildMessageCreate == nil {
				t.Fatalf("missing disgo message callback: %T", eventManager.listeners[0])
			}
			requireReturnsWhileWorkIsBlocked(t, "disgo URL callback during config lookup", func() {
				adapter.OnGuildMessageCreate(&disgoevents.GuildMessageCreate{GenericGuildMessage: &disgoevents.GenericGuildMessage{
					GuildID: snowflake.ID(321), ChannelID: snowflake.ID(654), MessageID: snowflake.ID(987),
					Message: disgodiscord.Message{Content: "https://youtu.be/track", Type: disgodiscord.MessageTypeDefault, Author: disgodiscord.User{ID: snowflake.ID(111)}},
				}})
			})
			requireSignal(t, configStarted, "disgo URL config lookup to start in the worker")
			if inactiveUpdated.Load() != 1 || ttsLookups.Load() != 0 || voiceLookups.Load() != 0 || metadataLookups.Load() != 0 || enqueued.Load() != 0 || deleted.Load() != 0 || notices.Load() != 0 {
				t.Fatalf("effects before authorization: activity=%d TTS=%d voice=%d metadata=%d enqueued=%d deleted=%d notices=%d, want activity only", inactiveUpdated.Load(), ttsLookups.Load(), voiceLookups.Load(), metadataLookups.Load(), enqueued.Load(), deleted.Load(), notices.Load())
			}
			release()
			// Music authorization and deferred ordinary routing have separate tracked owners.
			waitForBackgroundWork(t, bot)
			requireMusicCapacity(t, bot, 0, 0, 0)
			bot.messageRouting.mu.Lock()
			routingOwners := len(bot.messageRouting.owners)
			bot.messageRouting.mu.Unlock()
			if routingOwners != 0 {
				t.Fatalf("message routing owners after background drain = %d, want none", routingOwners)
			}
			wantConfigLookups := 1 + test.wantMusic // matched failure notice revalidates its destination
			if inactiveUpdated.Load() != 1 || configLookups.Load() != wantConfigLookups || ttsLookups.Load() != test.wantTTS {
				t.Fatalf("routing after authorization: activity=%d config=%d TTS=%d, want 1/%d/%d", inactiveUpdated.Load(), configLookups.Load(), ttsLookups.Load(), wantConfigLookups, test.wantTTS)
			}
			if voiceLookups.Load() != test.wantMusic || metadataLookups.Load() != test.wantMusic || enqueued.Load() != 0 || deleted.Load() != test.wantMusic || notices.Load() != test.wantMusic {
				t.Fatalf("music effects: voice=%d metadata=%d enqueued=%d deleted=%d notices=%d, want %d/%d/0/%d/%d", voiceLookups.Load(), metadataLookups.Load(), enqueued.Load(), deleted.Load(), notices.Load(), test.wantMusic, test.wantMusic, test.wantMusic, test.wantMusic)
			}
			bot.musicPanelRefreshesMux.Lock()
			refresh := bot.musicPanelRefreshes["321"]
			bot.musicPanelRefreshesMux.Unlock()
			if test.wantMusic == 0 && refresh != nil {
				t.Fatalf("nonmusic URL reused a newer config for panel reposition: %+v", refresh)
			}
		})
	}
}

func TestDisgoGuildLifecycleHydratedSnapshotsUseTTSAccessSnapshotReconcile(t *testing.T) {
	eventManager := &stubDisgoEventManager{}
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagVoiceStates))
	voiceChannelID := snowflake.ID(654)
	for _, guildID := range []snowflake.ID{123, 456, 789} {
		caches.AddVoiceState(disgodiscord.VoiceState{
			GuildID:   guildID,
			UserID:    snowflake.ID(321),
			ChannelID: &voiceChannelID,
		})
	}
	client := &disgobot.Client{
		Rest:         disgorest.New(disgorest.NewClient("Bot test-token")),
		Caches:       caches,
		EventManager: eventManager,
	}
	bot := newTestBot()
	var snapshotScheduled []string
	bot.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		snapshotScheduled = append(snapshotScheduled, guildID)
	}
	bot.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		t.Fatalf("hydrated disgo guild lifecycle snapshot should not use startup-safe reconcile for guild %s", guildID)
	}

	bindDisgoBotHandlers(client, bot)

	if len(eventManager.listeners) != 1 {
		t.Fatalf("expected one disgo listener registration, got %d", len(eventManager.listeners))
	}
	adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok {
		t.Fatalf("expected listener adapter, got %T", eventManager.listeners[0])
	}
	if adapter.OnGuildJoin == nil || adapter.OnGuildAvailable == nil || adapter.OnGuildReady == nil {
		t.Fatal("expected guild lifecycle listeners to be registered")
	}

	adapter.OnGuildJoin(&disgoevents.GuildJoin{Guild: disgoCacheGuildSnapshot(123)})
	adapter.OnGuildAvailable(&disgoevents.GuildAvailable{Guild: disgoCacheGuildSnapshot(456)})
	adapter.OnGuildReady(&disgoevents.GuildReady{Guild: disgoCacheGuildSnapshot(789)})

	expected := []string{"123", "456", "789"}
	if len(snapshotScheduled) != len(expected) {
		t.Fatalf("expected hydrated guild lifecycle snapshots to schedule %v, got %#v", expected, snapshotScheduled)
	}
	for i, guildID := range expected {
		if snapshotScheduled[i] != guildID {
			t.Fatalf("expected hydrated guild lifecycle snapshots to schedule %v, got %#v", expected, snapshotScheduled)
		}
	}
}

func TestDisgoReadyBinderForwardsIdentityAndGuildCount(t *testing.T) {
	eventManager := &stubDisgoEventManager{}
	client := &disgobot.Client{
		Rest:         disgorest.New(disgorest.NewClient("Bot test-token")),
		Caches:       disgocache.New(),
		EventManager: eventManager,
	}
	bot := newTestBot()
	bot.runtime = newDisgoRuntime(client)
	bot.stateCache = newDisgoStateCache(client)
	bot.getAllEnabledChannelsFn = func() ([]*models.Channel, error) { return nil, nil }
	bot.registerGlobalCommandsFn = func(applicationID string, gotCommands []commandSpec) ([]registeredCommand, error) {
		if applicationID != "7001" {
			t.Fatalf("expected ready adapter to forward user id into cold-cache registration path, got %q", applicationID)
		}
		if len(gotCommands) == 0 {
			t.Fatal("expected ready adapter to trigger command registration")
		}
		return []registeredCommand{{ID: "command-1", Name: gotCommands[0].Name}}, nil
	}

	bindDisgoBotHandlers(client, bot)

	if len(eventManager.listeners) != 1 {
		t.Fatalf("expected one disgo listener registration, got %d", len(eventManager.listeners))
	}
	adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok {
		t.Fatalf("expected listener adapter, got %T", eventManager.listeners[0])
	}
	if adapter.OnReady == nil {
		t.Fatal("expected disgo ready listener to be registered")
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		adapter.OnReady(&disgoevents.Ready{EventReady: disgogateway.EventReady{
			User:   disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(7001), Username: "poolbot", Bot: true}},
			Guilds: []disgodiscord.UnavailableGuild{{ID: snowflake.ID(1)}, {ID: snowflake.ID(2)}},
		}})
	})

	if got := bot.readyBotUserIDSnapshot(); got != "7001" {
		t.Fatalf("expected ready adapter to remember bot user id, got %q", got)
	}
	if !strings.Contains(logs, "Bot logged in: poolbot (ID: 7001)") {
		t.Fatalf("expected ready adapter logs to include forwarded username/user id, got logs:\n%s", logs)
	}
	if !strings.Contains(logs, "Number of connected servers: 2") {
		t.Fatalf("expected ready adapter logs to include forwarded guild count, got logs:\n%s", logs)
	}
}

func TestDisgoGuildSnapshotPreservesGuildSubCaches(t *testing.T) {
	caches := disgocache.New(disgocache.WithCaches(
		disgocache.FlagMembers,
		disgocache.FlagRoles,
		disgocache.FlagChannels,
		disgocache.FlagVoiceStates,
	))
	guildID := snowflake.ID(123)
	userID := snowflake.ID(321)
	channelID := snowflake.ID(654)
	roleID := snowflake.ID(777)
	caches.AddMember(disgodiscord.Member{
		GuildID: guildID,
		User:    disgodiscord.User{ID: userID, Username: "user-321"},
		RoleIDs: []snowflake.ID{roleID},
	})
	caches.AddRole(disgodiscord.Role{ID: roleID, GuildID: guildID, Name: "role-777"})
	var unmarshalChannel disgodiscord.UnmarshalChannel
	if err := json.Unmarshal([]byte(`{"id":"654","guild_id":"123","type":0,"name":"general"}`), &unmarshalChannel); err != nil {
		t.Fatalf("failed to unmarshal channel fixture: %v", err)
	}
	guildChannel, ok := unmarshalChannel.Channel.(disgodiscord.GuildChannel)
	if !ok {
		t.Fatalf("expected guild channel, got %T", unmarshalChannel.Channel)
	}
	caches.AddChannel(guildChannel)
	caches.AddVoiceState(disgodiscord.VoiceState{
		GuildID:   guildID,
		ChannelID: &channelID,
		UserID:    userID,
	})
	client := &disgobot.Client{Caches: caches}

	guild := disgoGuildSnapshot(client, disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: guildID}})
	if guild == nil {
		t.Fatal("expected converted guild snapshot")
	}
	if guild.ID != "123" {
		t.Fatalf("expected converted guild ID 123, got %q", guild.ID)
	}
	if len(guild.Members) != 1 || guild.Members[0].User == nil || guild.Members[0].User.ID != "321" {
		t.Fatalf("expected converted member snapshot, got %+v", guild.Members)
	}
	if len(guild.Roles) != 1 || guild.Roles[0].ID != "777" {
		t.Fatalf("expected converted role snapshot, got %+v", guild.Roles)
	}
	if len(guild.Channels) != 1 || guild.Channels[0].ID != "654" {
		t.Fatalf("expected converted channel snapshot, got %+v", guild.Channels)
	}
	if len(guild.VoiceStates) != 1 {
		t.Fatalf("expected one converted voice state, got %+v", guild.VoiceStates)
	}
	if guild.VoiceStates[0].GuildID != "123" {
		t.Fatalf("expected converted voice-state guild ID 123, got %+v", guild.VoiceStates[0])
	}
	if guild.VoiceStates[0].UserID != "321" || guild.VoiceStates[0].ChannelID != "654" {
		t.Fatalf("expected converted voice-state user/channel IDs, got %+v", guild.VoiceStates[0])
	}
}

func TestNormalizeGuildSnapshotGuildIDsBackfillsMissingIDs(t *testing.T) {
	guild := &discordGuild{
		ID:          "123",
		Members:     []*discordMember{{User: &discordUser{ID: "321"}}},
		VoiceStates: []*discordVoiceState{{UserID: "321"}},
	}

	normalizeGuildSnapshotGuildIDs(guild)

	if guild.Members[0].GuildID != "123" {
		t.Fatalf("expected member guild ID 123, got %q", guild.Members[0].GuildID)
	}
	if guild.VoiceStates[0].GuildID != "123" {
		t.Fatalf("expected voice-state guild ID 123, got %q", guild.VoiceStates[0].GuildID)
	}
}

func disgoCacheGuildSnapshot(guildID snowflake.ID) disgodiscord.CacheGuild {
	return disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: guildID}}
}

func TestNewDisgoStateCacheUsesSelfUserCache(t *testing.T) {
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(1234), Username: "PoolBot", Bot: true}})
	cache := newDisgoStateCache(&disgobot.Client{Caches: caches})
	if cache == nil {
		t.Fatal("expected cache")
	}
	user := cache.User()
	if user == nil || user.ID != "1234" || user.Username != "PoolBot" || !user.Bot {
		t.Fatalf("unexpected self user from disgo cache: %+v", user)
	}
}

func TestDisgoStateCacheMemberAddSeedsMemberLookup(t *testing.T) {
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagMembers))
	cache := newDisgoStateCache(&disgobot.Client{Caches: caches})
	if cache == nil {
		t.Fatal("expected cache")
	}
	nick := "listener"
	member := &discordMember{
		GuildID: "321",
		Nick:    nick,
		Roles:   []string{"999"},
		User:    &discordUser{ID: "654", Username: "user-654"},
	}
	if err := cache.MemberAdd(member); err != nil {
		t.Fatalf("MemberAdd returned error: %v", err)
	}
	cached, err := cache.Member("321", "654")
	if err != nil {
		t.Fatalf("Member lookup returned error: %v", err)
	}
	if cached == nil || cached.GuildID != "321" || cached.User == nil || cached.User.ID != "654" {
		t.Fatalf("unexpected cached member: %+v", cached)
	}
	if cached.Nick != nick {
		t.Fatalf("expected cached nick %q, got %q", nick, cached.Nick)
	}
	if len(cached.Roles) != 1 || cached.Roles[0] != "999" {
		t.Fatalf("unexpected cached roles: %+v", cached.Roles)
	}
}

func TestDisgoStateCacheGuildFallbackUsesREST(t *testing.T) {
	fakeClient := &stubDisgoRESTClient{guildResponse: &disgodiscord.RestGuild{Guild: disgodiscord.Guild{ID: snowflake.ID(321), Name: "guild-321"}}}
	cache := newDisgoStateCache(&disgobot.Client{Rest: disgorest.New(fakeClient)})
	guild, err := cache.Guild("321")
	if err != nil {
		t.Fatalf("Guild returned error: %v", err)
	}
	if guild == nil || guild.ID != "321" || guild.Name != "guild-321" {
		t.Fatalf("unexpected guild: %+v", guild)
	}
}

func TestDisgoStateCacheGuildAssemblesSubCaches(t *testing.T) {
	var unmarshalChannel disgodiscord.UnmarshalChannel
	if err := json.Unmarshal([]byte(`{"id":"123","type":2,"guild_id":"321","name":"voice"}`), &unmarshalChannel); err != nil {
		t.Fatalf("failed to decode disgo guild voice channel: %v", err)
	}
	channel, ok := unmarshalChannel.Channel.(disgodiscord.GuildChannel)
	if !ok {
		t.Fatalf("expected guild channel, got %T", unmarshalChannel.Channel)
	}
	voiceChannelID := snowflake.ID(123)
	caches := disgocache.New(disgocache.WithCaches(
		disgocache.FlagGuilds,
		disgocache.FlagMembers,
		disgocache.FlagChannels,
		disgocache.FlagRoles,
		disgocache.FlagVoiceStates,
	))
	caches.AddGuild(disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: snowflake.ID(321), Name: "guild-321", OwnerID: snowflake.ID(999)}})
	caches.AddMember(disgodiscord.Member{GuildID: snowflake.ID(321), User: disgodiscord.User{ID: snowflake.ID(654), Username: "listener"}, RoleIDs: []snowflake.ID{snowflake.ID(777)}})
	caches.AddRole(disgodiscord.Role{ID: snowflake.ID(777), GuildID: snowflake.ID(321), Name: "tts-listener"})
	caches.AddChannel(channel)
	caches.AddVoiceState(disgodiscord.VoiceState{GuildID: snowflake.ID(321), UserID: snowflake.ID(654), ChannelID: &voiceChannelID, SessionID: "voice-session"})

	cache := newDisgoStateCache(&disgobot.Client{Caches: caches})
	guild, err := cache.Guild("321")
	if err != nil {
		t.Fatalf("Guild returned error: %v", err)
	}
	if guild == nil || guild.ID != "321" || guild.Name != "guild-321" || guild.OwnerID != "999" {
		t.Fatalf("unexpected guild: %+v", guild)
	}
	if len(guild.Members) != 1 || guild.Members[0].User == nil || guild.Members[0].User.ID != "654" {
		t.Fatalf("expected member sub-cache in guild snapshot, got %+v", guild.Members)
	}
	if len(guild.Roles) != 1 || guild.Roles[0].ID != "777" {
		t.Fatalf("expected role sub-cache in guild snapshot, got %+v", guild.Roles)
	}
	if len(guild.Channels) != 1 || guild.Channels[0].ID != "123" {
		t.Fatalf("expected channel sub-cache in guild snapshot, got %+v", guild.Channels)
	}
	if len(guild.VoiceStates) != 1 || guild.VoiceStates[0].UserID != "654" || guild.VoiceStates[0].ChannelID != "123" || guild.VoiceStates[0].SessionID != "voice-session" {
		t.Fatalf("expected voice-state sub-cache in guild snapshot, got %+v", guild.VoiceStates)
	}
}

func TestDisgoStateCacheMemberFallbackUsesREST(t *testing.T) {
	fakeClient := &stubDisgoRESTClient{memberResponse: &disgodiscord.Member{GuildID: snowflake.ID(321), User: disgodiscord.User{ID: snowflake.ID(654), Username: "user-654"}}}
	cache := newDisgoStateCache(&disgobot.Client{Rest: disgorest.New(fakeClient)})
	member, err := cache.Member("321", "654")
	if err != nil {
		t.Fatalf("Member returned error: %v", err)
	}
	if member == nil || member.GuildID != "321" || member.User == nil || member.User.ID != "654" {
		t.Fatalf("unexpected member: %+v", member)
	}
}

func TestDisgoStateCacheMemberCachedNeverFallsBackToREST(t *testing.T) {
	fakeClient := &stubDisgoRESTClient{memberResponse: &disgodiscord.Member{GuildID: snowflake.ID(321), User: disgodiscord.User{ID: snowflake.ID(654), Username: "user-654"}}}
	cache := &disgoStateCache{client: &disgobot.Client{Caches: disgocache.New(disgocache.WithCaches(disgocache.FlagMembers)), Rest: disgorest.New(fakeClient)}}
	if member, err := cache.MemberCached("321", "654"); err == nil || member != nil {
		t.Fatalf("cache miss must not fetch a member from REST, member=%+v err=%v", member, err)
	}
	if err := cache.MemberAdd(&discordMember{GuildID: "321", User: &discordUser{ID: "654"}, Roles: []string{"777"}}); err != nil {
		t.Fatalf("seed cached member: %v", err)
	}
	member, err := cache.MemberCached("321", "654")
	if err != nil || member == nil || !memberHasRole(member, "777") {
		t.Fatalf("expected cached roles without REST, member=%+v err=%v", member, err)
	}
}

func TestDisgoStateCacheRoleFallbackUsesREST(t *testing.T) {
	fakeClient := &stubDisgoRESTClient{roleResponses: []disgodiscord.Role{{ID: snowflake.ID(999), GuildID: snowflake.ID(321), Name: "풀봇"}}}
	cache := newDisgoStateCache(&disgobot.Client{Rest: disgorest.New(fakeClient)})
	role, err := cache.Role("321", "999")
	if err != nil {
		t.Fatalf("Role returned error: %v", err)
	}
	if role == nil || role.ID != "999" || role.Name != "풀봇" {
		t.Fatalf("unexpected role: %+v", role)
	}
}

func TestDisgoStateCacheChannelFallbackUsesREST(t *testing.T) {
	var unmarshalChannel disgodiscord.UnmarshalChannel
	if err := json.Unmarshal([]byte(`{"id":"123","type":0,"guild_id":"321","name":"general"}`), &unmarshalChannel); err != nil {
		t.Fatalf("failed to decode disgo guild text channel: %v", err)
	}
	fakeClient := &stubDisgoRESTClient{channelResponse: unmarshalChannel.Channel}
	cache := newDisgoStateCache(&disgobot.Client{Rest: disgorest.New(fakeClient)})
	channel, err := cache.Channel("123")
	if err != nil {
		t.Fatalf("Channel returned error: %v", err)
	}
	if channel == nil || channel.ID != "123" || channel.GuildID != "321" || channel.Name != "general" {
		t.Fatalf("unexpected channel: %+v", channel)
	}
}

func TestDisgoStateCacheUserChannelPermissionsUsesRESTSeededColdCache(t *testing.T) {
	var unmarshalChannel disgodiscord.UnmarshalChannel
	if err := json.Unmarshal([]byte(`{"id":"123","type":0,"guild_id":"321","name":"general"}`), &unmarshalChannel); err != nil {
		t.Fatalf("failed to decode disgo guild text channel: %v", err)
	}
	fakeClient := &stubDisgoRESTClient{
		guildResponse:   &disgodiscord.RestGuild{Guild: disgodiscord.Guild{ID: snowflake.ID(321), Name: "guild-321", OwnerID: snowflake.ID(999)}},
		memberResponse:  &disgodiscord.Member{GuildID: snowflake.ID(321), User: disgodiscord.User{ID: snowflake.ID(654), Username: "user-654"}, RoleIDs: []snowflake.ID{snowflake.ID(321)}},
		roleResponses:   []disgodiscord.Role{{ID: snowflake.ID(321), GuildID: snowflake.ID(321), Name: "@everyone", Permissions: disgodiscord.PermissionViewChannel}},
		channelResponse: unmarshalChannel.Channel,
	}
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagGuilds, disgocache.FlagMembers, disgocache.FlagRoles, disgocache.FlagChannels))
	cache := newDisgoStateCache(&disgobot.Client{Caches: caches, Rest: disgorest.New(fakeClient)})
	permissions, err := cache.UserChannelPermissions("654", "123")
	if err != nil {
		t.Fatalf("UserChannelPermissions returned error: %v", err)
	}
	if permissions&int64(disgodiscord.PermissionViewChannel) == 0 {
		t.Fatalf("expected view-channel permission, got %d", permissions)
	}
}

func TestDisgoRuntimeGuildRolesUsesRESTWhenRoleCacheIsPartial(t *testing.T) {
	fakeClient := &stubDisgoRESTClient{roleResponses: []disgodiscord.Role{
		{ID: snowflake.ID(321), GuildID: snowflake.ID(321), Name: "@everyone", Permissions: disgodiscord.PermissionViewChannel},
		{ID: snowflake.ID(555), GuildID: snowflake.ID(321), Name: "member-role", Permissions: disgodiscord.PermissionSendMessages},
		{ID: snowflake.ID(999), GuildID: snowflake.ID(321), Name: "target-role", Permissions: disgodiscord.PermissionManageRoles},
	}}
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagRoles))
	caches.AddRole(disgodiscord.Role{ID: snowflake.ID(321), GuildID: snowflake.ID(321), Name: "@everyone", Permissions: disgodiscord.PermissionViewChannel})
	caches.AddRole(disgodiscord.Role{ID: snowflake.ID(555), GuildID: snowflake.ID(321), Name: "member-role", Permissions: disgodiscord.PermissionSendMessages})

	runtime := newDisgoRuntime(&disgobot.Client{Caches: caches, Rest: disgorest.New(fakeClient)})
	roles, err := runtime.GuildRoles("321")
	if err != nil {
		t.Fatalf("GuildRoles returned error: %v", err)
	}
	if len(roles) != 3 {
		t.Fatalf("expected full REST-backed role set, got %+v", roles)
	}
	roleIDs := make(map[string]struct{}, len(roles))
	for _, role := range roles {
		if role != nil {
			roleIDs[role.ID] = struct{}{}
		}
	}
	for _, roleID := range []string{"321", "555", "999"} {
		if _, ok := roleIDs[roleID]; !ok {
			t.Fatalf("expected role %s in GuildRoles result, got %+v", roleID, roles)
		}
	}
	if fakeClient.roleRequests != 1 {
		t.Fatalf("expected one REST role fetch, got %d", fakeClient.roleRequests)
	}
}

func TestDisgoRuntimeGuildMemberFreshBypassesMemberCache(t *testing.T) {
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagMembers))
	caches.AddMember(disgodiscord.Member{GuildID: snowflake.ID(321), User: disgodiscord.User{ID: snowflake.ID(654), Username: "listener"}, RoleIDs: []snowflake.ID{snowflake.ID(777)}})
	fakeClient := &stubDisgoRESTClient{memberResponse: &disgodiscord.Member{GuildID: snowflake.ID(321), User: disgodiscord.User{ID: snowflake.ID(654), Username: "listener"}}}
	runtime := newDisgoRuntime(&disgobot.Client{Caches: caches, Rest: disgorest.New(fakeClient)})
	freshRuntime, ok := runtime.(discordFreshGuildMemberRuntime)
	if !ok {
		t.Fatal("expected disgo runtime to support fresh member hydration")
	}

	member, err := freshRuntime.GuildMemberFresh("321", "654")
	if err != nil {
		t.Fatalf("GuildMemberFresh returned error: %v", err)
	}
	if member == nil || member.User == nil || member.User.ID != "654" {
		t.Fatalf("unexpected fresh member: %+v", member)
	}
	if len(member.Roles) != 0 {
		t.Fatalf("expected fresh REST member to bypass cached roles, got %+v", member.Roles)
	}
}

func TestDisgoRuntimeGuildRolesUsesCacheWhenRESTUnavailable(t *testing.T) {
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagRoles))
	caches.AddRole(disgodiscord.Role{ID: snowflake.ID(321), GuildID: snowflake.ID(321), Name: "@everyone", Permissions: disgodiscord.PermissionViewChannel})
	caches.AddRole(disgodiscord.Role{ID: snowflake.ID(555), GuildID: snowflake.ID(321), Name: "member-role", Permissions: disgodiscord.PermissionSendMessages})

	runtime := newDisgoRuntime(&disgobot.Client{Caches: caches})
	roles, err := runtime.GuildRoles("321")
	if err != nil {
		t.Fatalf("GuildRoles returned error: %v", err)
	}
	if len(roles) != 2 {
		t.Fatalf("expected cached role set without REST, got %+v", roles)
	}
}

func TestResolveGuildRoleFallsBackToRESTAfterUserChannelPermissionsSeedsPartialRoleCache(t *testing.T) {
	var unmarshalChannel disgodiscord.UnmarshalChannel
	if err := json.Unmarshal([]byte(`{"id":"123","type":0,"guild_id":"321","name":"general"}`), &unmarshalChannel); err != nil {
		t.Fatalf("failed to decode disgo guild text channel: %v", err)
	}
	fakeClient := &stubDisgoRESTClient{
		guildResponse:  &disgodiscord.RestGuild{Guild: disgodiscord.Guild{ID: snowflake.ID(321), Name: "guild-321", OwnerID: snowflake.ID(999)}},
		memberResponse: &disgodiscord.Member{GuildID: snowflake.ID(321), User: disgodiscord.User{ID: snowflake.ID(654), Username: "user-654"}, RoleIDs: []snowflake.ID{snowflake.ID(555)}},
		roleResponses: []disgodiscord.Role{
			{ID: snowflake.ID(321), GuildID: snowflake.ID(321), Name: "@everyone", Permissions: disgodiscord.PermissionViewChannel},
			{ID: snowflake.ID(555), GuildID: snowflake.ID(321), Name: "member-role", Permissions: disgodiscord.PermissionSendMessages},
			{ID: snowflake.ID(999), GuildID: snowflake.ID(321), Name: "target-role", Permissions: disgodiscord.PermissionManageRoles},
		},
		channelResponse: unmarshalChannel.Channel,
	}
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagGuilds, disgocache.FlagMembers, disgocache.FlagRoles, disgocache.FlagChannels))
	stateClient := &disgobot.Client{Caches: caches, Rest: disgorest.New(fakeClient)}
	stateCache := newDisgoStateCache(stateClient)

	permissions, err := stateCache.UserChannelPermissions("654", "123")
	if err != nil {
		t.Fatalf("UserChannelPermissions returned error: %v", err)
	}
	if permissions&int64(disgodiscord.PermissionViewChannel) == 0 {
		t.Fatalf("expected view-channel permission, got %d", permissions)
	}
	if _, ok := caches.Role(snowflake.ID(321), snowflake.ID(999)); ok {
		t.Fatal("expected target role to remain uncached after permission seeding")
	}

	b := newTestBot()
	b.stateCache = newDisgoStateCache(&disgobot.Client{Caches: caches})
	b.runtime = newDisgoRuntime(&disgobot.Client{Caches: caches, Rest: disgorest.New(fakeClient)})

	role, err := b.resolveGuildRole("321", "999")
	if err != nil {
		t.Fatalf("resolveGuildRole returned error: %v", err)
	}
	if role == nil || role.ID != "999" {
		t.Fatalf("expected target role from REST-backed fallback, got %+v", role)
	}
	if fakeClient.roleRequests < 2 {
		t.Fatalf("expected REST role fetches during permission seed and resolve fallback, got %d", fakeClient.roleRequests)
	}
}

func TestHasOwnedDiscordStateAcceptsDisgoCacheWithoutDiscordState(t *testing.T) {
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(4321), Username: "PoolBot", Bot: true}})
	b := newTestBot()
	b.stateCache = newDisgoStateCache(&disgobot.Client{Caches: caches})

	if !b.hasOwnedDiscordState() {
		t.Fatal("expected disgo-backed state cache to satisfy owned discord state gate")
	}
}

func TestOwnedBotUserIDUsesDisgoStateCache(t *testing.T) {
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(5678), Username: "PoolBot", Bot: true}})
	b := newTestBot()
	b.stateCache = newDisgoStateCache(&disgobot.Client{Caches: caches})

	if got := b.ownedBotUserID(); got != "5678" {
		t.Fatalf("expected disgo-backed bot user id, got %q", got)
	}
}

func TestOwnedBotUserIDReturnsEmptyWhenDisgoSelfUserMissing(t *testing.T) {
	b := newTestBot()
	b.stateCache = newDisgoStateCache(&disgobot.Client{ApplicationID: snowflake.ID(999)})

	if got := b.ownedBotUserID(); got != "" {
		t.Fatalf("expected missing disgo self user to leave bot user id empty, got %q", got)
	}
}

func TestOwnedBotUserIDFallsBackToReadyIdentityWhenDisgoSelfUserMissing(t *testing.T) {
	b := newTestBot()
	b.stateCache = newDisgoStateCache(&disgobot.Client{})
	b.rememberReadyBotUserID("2468")

	if got := b.ownedBotUserID(); got != "2468" {
		t.Fatalf("expected ready fallback bot user id, got %q", got)
	}
}

func TestDisgoGuildMessageCreateSkipsOwnBotMessageTimerExpiryWhenSelfUserCacheCold(t *testing.T) {
	caches := disgocache.New()
	client := &disgobot.Client{
		Rest:         disgorest.New(disgorest.NewClient("Bot test-token")),
		Caches:       caches,
		EventManager: &stubDisgoEventManager{},
	}
	bot := newTestBot()
	bot.rememberReadyBotUserID("2468")
	bot.stateCache = newDisgoStateCache(client)
	configLookups := 0
	bot.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
	}
	bot.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("self-authored disgo bot messages must not enqueue timer expiry when ready identity is available")
		return false, nil
	}
	bot.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity for self-authored bot messages")
		return nil
	}
	bindDisgoBotHandlers(client, bot)
	eventManager := client.EventManager.(*stubDisgoEventManager)
	if len(eventManager.listeners) != 1 {
		t.Fatalf("expected one disgo listener registration, got %d", len(eventManager.listeners))
	}
	adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok {
		t.Fatalf("expected listener adapter, got %T", eventManager.listeners[0])
	}
	adapter.OnGuildMessageCreate(&disgoevents.GuildMessageCreate{
		GenericGuildMessage: &disgoevents.GenericGuildMessage{
			GenericEvent: disgoevents.NewGenericEvent(client, 0, 0),
			GuildID:      snowflake.ID(321),
			ChannelID:    snowflake.ID(654),
			MessageID:    snowflake.ID(987),
			Message: disgodiscord.Message{
				Type:   disgodiscord.MessageTypeDefault,
				Author: disgodiscord.User{ID: snowflake.ID(2468), Bot: true},
			},
		},
	})
	if configLookups != 0 {
		t.Fatalf("expected self-authored disgo bot timer message to skip config lookup, got %d", configLookups)
	}
}

func TestResolvedApplicationIDUsesDisgoRuntimeWhenSelfUserMissing(t *testing.T) {
	b := newTestBot()
	b.runtime = newDisgoRuntime(&disgobot.Client{ApplicationID: snowflake.ID(999)})

	if got := b.resolvedApplicationID(); got != "999" {
		t.Fatalf("expected disgo application id fallback, got %q", got)
	}
}

func TestNewDisgoVoiceGatewaySessionFromRuntimeUsesDisgoClient(t *testing.T) {
	runtime := newDisgoRuntime(&disgobot.Client{})
	voiceSession := newDisgoVoiceGatewaySessionFromRuntime(runtime)
	if voiceSession == nil {
		t.Fatal("expected disgo runtime to expose a voice gateway session")
	}
	if _, ok := voiceSession.(*disgoVoiceGatewaySession); !ok {
		t.Fatalf("expected disgo voice gateway session wrapper, got %T", voiceSession)
	}

	if voiceSession := newDisgoVoiceGatewaySessionFromRuntime(newDiscordRuntime(&discordSession{State: newDiscordState()})); voiceSession != nil {
		t.Fatalf("expected non-disgo runtime to skip voice gateway wrapper, got %T", voiceSession)
	}
}

func TestNewBotWithBackendUsesInjectedBackend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runtime := newDiscordRuntime(&discordSession{State: newDiscordState()})
	cache := newDiscordStateCache(&discordSession{State: newDiscordState()})
	registrar := commandRegistrarFunc(func(string, []commandSpec) ([]registeredCommand, error) { return nil, nil })
	bot := newBotWithBackend(ctx, cancel, &config.Config{Timezone: "UTC"}, nil, nil, &discordBackend{
		runtime:          runtime,
		stateCache:       cache,
		commandRegistrar: registrar,
	})
	if bot == nil {
		t.Fatal("expected bot")
	}
	if bot.runtime != runtime || bot.stateCache != cache || bot.commandRegistrar == nil {
		t.Fatalf("expected injected backend wiring, got runtime=%#v state=%#v registrar=%#v", bot.runtime, bot.stateCache, bot.commandRegistrar)
	}
	if bot.timezone != time.UTC {
		t.Fatalf("expected UTC fallback timezone, got %v", bot.timezone)
	}
}

func TestDisgoApplicationCommandBinderSupportsDeferredFollowup(t *testing.T) {
	eventManager := &stubDisgoEventManager{}
	fakeClient := &stubDisgoRESTClient{}
	client := &disgobot.Client{
		ApplicationID: snowflake.ID(999),
		Rest:          disgorest.New(fakeClient),
		EventManager:  eventManager,
	}
	bundle := &botBackendBundle{
		backend: newDisgoBackend(client, client.Rest),
		bindHandlers: func(bot *Bot) {
			bindDisgoBotHandlers(client, bot)
		},
	}
	bot := newTestBot()
	bot.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "123456789012345678" {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return &discordChannel{ID: channelID, GuildID: "321", Name: "general", Type: discordChannelTypeGuildText}, nil
	}
	bundle.bindHandlers(bot)

	adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok || adapter.OnApplicationCommandInteraction == nil {
		t.Fatalf("expected disgo application command listener, got %T", eventManager.listeners[0])
	}

	var interaction disgodiscord.ApplicationCommandInteraction
	if err := json.Unmarshal([]byte(`{
		"id":"1",
		"type":2,
		"application_id":"999",
		"token":"token-1",
		"version":1,
		"guild_id":"321",
		"channel":{"id":"654","type":0,"name":"general","permissions":"8"},
		"member":{"user":{"id":"111","username":"admin"},"roles":[],"permissions":"8"},
		"data":{
			"id":"2",
			"name":"풀봇",
			"type":1,
			"resolved":{"channels":{"123456789012345678":{"id":"123456789012345678","name":"general","type":0,"guild_id":"321","permissions":"8","app_permissions":"8"}}},
			"options":[
				{"name":"삭제","type":2,"options":[
					{"name":"설정","type":1,"options":[
						{"name":"채널","type":7,"value":"123456789012345678"},
						{"name":"옵션","type":3,"value":"지원안함"}
					]}
				]}
			]
		}
	}`), &interaction); err != nil {
		t.Fatalf("failed to decode disgo application command interaction: %v", err)
	}

	var deferredCalls int
	adapter.OnApplicationCommandInteraction(&disgoevents.ApplicationCommandInteractionCreate{
		GenericEvent:                  disgoevents.NewGenericEvent(client, 0, 0),
		ApplicationCommandInteraction: interaction,
		Respond: func(responseType disgodiscord.InteractionResponseType, data disgodiscord.InteractionResponseData, _ ...disgorest.RequestOpt) error {
			deferredCalls++
			if responseType != disgodiscord.InteractionResponseTypeDeferredCreateMessage {
				t.Fatalf("expected deferred response type, got %v", responseType)
			}
			msg, ok := data.(disgodiscord.MessageCreate)
			if !ok {
				t.Fatalf("expected deferred response data to be message create, got %T", data)
			}
			if !msg.Flags.Has(disgodiscord.MessageFlagEphemeral) {
				t.Fatalf("expected deferred response to be ephemeral, got %v", msg.Flags)
			}
			return nil
		},
	})

	if deferredCalls != 1 {
		t.Fatalf("expected one deferred response call, got %d", deferredCalls)
	}
	if len(fakeClient.followupRequests) != 1 {
		t.Fatalf("expected one followup request, got %d", len(fakeClient.followupRequests))
	}
	req := fakeClient.followupRequests[0]
	if req.applicationID != snowflake.ID(999) || req.token != "token-1" {
		t.Fatalf("unexpected followup routing: %+v", req)
	}
	if len(req.message.Embeds) != 1 || req.message.Embeds[0].Title != "❌ 오류" || req.message.Embeds[0].Description != autoCleanupUnknownOptionMessage {
		t.Fatalf("unexpected followup message: %+v", req.message)
	}
	if !req.message.Flags.Has(disgodiscord.MessageFlagEphemeral) {
		t.Fatalf("expected followup message to be ephemeral, got %v", req.message.Flags)
	}
}

func TestDisgoModalSubmitDeferredFollowupUsesOriginalResponseDelete(t *testing.T) {
	fakeClient := &stubDisgoRESTClient{}
	client := &disgobot.Client{Rest: disgorest.New(fakeClient)}

	var interaction disgodiscord.ModalSubmitInteraction
	if err := json.Unmarshal([]byte(`{
		"id":"1",
		"type":5,
		"application_id":"999",
		"token":"token-1",
		"version":1,
		"guild_id":"321",
		"channel":{"id":"654","type":0,"name":"music"},
		"member":{"user":{"id":"111","username":"listener"},"roles":[],"permissions":"0"},
		"data":{"custom_id":"music-add","components":[]}
	}`), &interaction); err != nil {
		t.Fatalf("failed to decode disgo modal submit interaction: %v", err)
	}

	var deferredCalls int
	handle := newDisgoModalSubmitInteractionHandle(&disgoevents.ModalSubmitInteractionCreate{
		GenericEvent:           disgoevents.NewGenericEvent(client, 0, 0),
		ModalSubmitInteraction: interaction,
		Respond: func(responseType disgodiscord.InteractionResponseType, data disgodiscord.InteractionResponseData, _ ...disgorest.RequestOpt) error {
			deferredCalls++
			if responseType != disgodiscord.InteractionResponseTypeDeferredCreateMessage {
				t.Fatalf("expected deferred create response, got %v", responseType)
			}
			msg, ok := data.(disgodiscord.MessageCreate)
			if !ok {
				t.Fatalf("expected deferred response data to be message create, got %T", data)
			}
			if !msg.Flags.Has(disgodiscord.MessageFlagEphemeral) {
				t.Fatalf("expected deferred response to be ephemeral, got %v", msg.Flags)
			}
			return nil
		},
	})

	if err := handle.respondDiscordMessageSpec(discordMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage); err != nil {
		t.Fatalf("deferred response returned error: %v", err)
	}
	message, err := handle.followupSpecFn(commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("followup returned error: %v", err)
	}
	if !message.InteractionOriginal {
		t.Fatalf("expected first followup after defer to be marked original, got %+v", message)
	}
	nextMessage, err := handle.followupSpecFn(commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("second followup returned error: %v", err)
	}
	if nextMessage.InteractionOriginal {
		t.Fatalf("expected second followup to remain a real followup, got %+v", nextMessage)
	}
	if err := handle.deleteOriginalResponse(); err != nil {
		t.Fatalf("delete original response returned error: %v", err)
	}
	if err := handle.deleteFollowup(message.ID); err != nil {
		t.Fatalf("delete followup returned error: %v", err)
	}

	if deferredCalls != 1 {
		t.Fatalf("deferred calls = %d, want 1", deferredCalls)
	}
	if len(fakeClient.originalResponseDeleteRequests) != 1 {
		t.Fatalf("original response delete requests = %d, want 1", len(fakeClient.originalResponseDeleteRequests))
	}
	if len(fakeClient.followupDeleteRequests) != 1 {
		t.Fatalf("followup delete requests = %d, want 1", len(fakeClient.followupDeleteRequests))
	}
}

func TestDisgoMusicPanelKeywordModalLogsDeferredFailureNearE2E(t *testing.T) {
	channelID := "654"
	panelID := "777"
	var interaction disgodiscord.ModalSubmitInteraction
	if err := json.Unmarshal([]byte(`{
		"id":"1",
		"type":5,
		"application_id":"999",
		"token":"token-1",
		"version":1,
		"guild_id":"321",
		"channel":{"id":"654","type":0,"name":"music"},
		"member":{"user":{"id":"111","username":"listener"},"roles":[],"permissions":"0"},
		"message":{"id":"777","channel_id":"654","content":"","author":{"id":"999","username":"poolbot","bot":true},"timestamp":"2026-06-11T00:00:00.000000+00:00","edited_timestamp":null,"tts":false,"mention_everyone":false,"mentions":[],"mention_roles":[],"attachments":[],"embeds":[],"pinned":false,"type":0},
		"data":{"custom_id":"music:add_modal","components":[{"type":1,"components":[{"type":4,"custom_id":"query","style":1,"label":"검색어 또는 URL","value":"lofi","required":true}]}]}
	}`), &interaction); err != nil {
		t.Fatalf("failed to decode disgo modal submit interaction: %v", err)
	}

	var respondCalls int
	event := &disgoevents.ModalSubmitInteractionCreate{
		ModalSubmitInteraction: interaction,
		Respond: func(disgodiscord.InteractionResponseType, disgodiscord.InteractionResponseData, ...disgorest.RequestOpt) error {
			respondCalls++
			return errors.New("discord defer failed")
		},
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		b := newTestBot()
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			return &models.MusicChannel{GuildID: "321", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
		}
		b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
		b.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) {
			t.Fatal("search should not run after disgo deferred response failure")
			return nil, nil
		}

		handle := newDisgoModalSubmitInteractionHandle(event)
		data := musicPanelModalDataFromDisgo(event)
		if data.MessageID != panelID || data.Values["query"] != "lofi" {
			t.Fatalf("unexpected modal data from disgo: %+v", data)
		}
		b.handleMusicPanelModalSubmit(handle, data)
	})

	if respondCalls != 1 {
		t.Fatalf("respond calls = %d, want 1", respondCalls)
	}
	for _, want := range []string{
		`event="music_panel"`,
		`action="initial_search_defer"`,
		`guild_id="321"`,
		`channel_id="654"`,
		`user_id="111"`,
		`error_class="music_error"`,
		`error_source="discord_panel"`,
		`error_operation="initial_search_defer"`,
		`error_detail="discord defer failed"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
}

func TestResolveDiscordRuntimePrefersConfiguredRuntime(t *testing.T) {
	fallback := &discordSession{State: newDiscordState()}
	b := newTestBot()
	b.runtime = newDiscordRuntime(fallback)

	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		t.Fatal("expected runtime")
	}
	if runtime != b.runtime {
		t.Fatalf("expected configured runtime to win, got %#v", runtime)
	}
}

func TestResolveDiscordStateCachePrefersConfiguredCache(t *testing.T) {
	fallback := &discordSession{State: newDiscordState()}
	fallback.State.User = &discordUser{ID: "fallback"}
	b := newTestBot()
	b.stateCache = newDiscordStateCache(fallback)

	cache := b.resolveDiscordStateCache()
	if cache == nil {
		t.Fatal("expected state cache")
	}
	if cache.User() == nil || cache.User().ID != "fallback" {
		t.Fatalf("expected configured state cache user, got %#v", cache.User())
	}
}

func TestRegisterGlobalCommandsFallsBackToDisgoRuntimeRegistrar(t *testing.T) {
	fakeClient := &stubDisgoRESTClient{}
	client := &disgobot.Client{Rest: disgorest.New(fakeClient)}
	b := newTestBot()
	b.runtime = newDisgoRuntime(client)

	registered, err := b.registerGlobalCommands("999", commandDefinitions)
	if err != nil {
		t.Fatalf("registerGlobalCommands returned error: %v", err)
	}
	if len(registered) != 0 {
		t.Fatalf("expected empty registered command list from stub response, got %+v", registered)
	}
	if len(fakeClient.globalCommandApplicationIDs) != 1 || fakeClient.globalCommandApplicationIDs[0] != snowflake.ID(999) {
		t.Fatalf("expected one disgo global command registration for application 999, got %+v", fakeClient.globalCommandApplicationIDs)
	}
}

func TestDiscordRuntimeSupportsGuildMemberHydration(t *testing.T) {
	runtime := newDiscordRuntime(&discordSession{})
	if runtime == nil {
		t.Fatal("expected runtime")
	}
	if runtime.SupportsGuildMemberHydration() {
		t.Fatal("expected hydration support to be false without client and ratelimiter")
	}

	runtime = newDiscordRuntime(&discordSession{Client: &http.Client{}, Ratelimiter: struct{}{}})
	if runtime == nil {
		t.Fatal("expected runtime")
	}
	if !runtime.SupportsGuildMemberHydration() {
		t.Fatal("expected hydration support when client and ratelimiter are present")
	}
}

func TestDisgoRuntimeSupportsGuildMemberHydrationWhenRESTIsAvailable(t *testing.T) {
	runtime := newDisgoRuntime(&disgobot.Client{})
	if runtime == nil {
		t.Fatal("expected runtime")
	}
	if runtime.SupportsGuildMemberHydration() {
		t.Fatal("expected hydration support to be false without rest client")
	}

	runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("Bot test-token"))})
	if runtime == nil {
		t.Fatal("expected runtime")
	}
	if !runtime.SupportsGuildMemberHydration() {
		t.Fatal("expected hydration support when disgo rest client is present")
	}
}

func TestCanHydrateSparseGuildMemberUsesRuntime(t *testing.T) {
	b := newTestBot()
	b.runtime = newDiscordRuntime(&discordSession{Client: &http.Client{}, Ratelimiter: struct{}{}})
	if !b.canHydrateSparseGuildMember() {
		t.Fatal("expected runtime-backed hydration support")
	}

	b = newTestBot()
	b.runtime = newDiscordRuntime(&discordSession{})
	if b.canHydrateSparseGuildMember() {
		t.Fatal("expected hydration support to be false for runtime without REST capability")
	}
}

func TestCanHydrateSparseGuildMemberUsesDisgoRuntime(t *testing.T) {
	b := newTestBot()
	b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("Bot test-token"))})
	if !b.canHydrateSparseGuildMember() {
		t.Fatal("expected disgo runtime-backed hydration support")
	}

	b = newTestBot()
	b.runtime = newDisgoRuntime(&disgobot.Client{})
	if b.canHydrateSparseGuildMember() {
		t.Fatal("expected disgo hydration support to be false without rest client")
	}
}

type stubDiscordRuntime struct {
	session                            *discordSession
	supportsGuildMemberHydrationResult bool
	guildFn                            func(guildID string) (*discordGuild, error)
	guildRolesFn                       func(guildID string) ([]*discordRole, error)
	guildMemberFn                      func(guildID, userID string) (*discordMember, error)
}

func (r *stubDiscordRuntime) Session() *discordSession { return r.session }
func (r *stubDiscordRuntime) SupportsGuildMemberHydration() bool {
	return r.supportsGuildMemberHydrationResult
}
func (r *stubDiscordRuntime) Open(context.Context) error                        { return nil }
func (r *stubDiscordRuntime) Close(context.Context) error                       { return nil }
func (r *stubDiscordRuntime) Channel(channelID string) (*discordChannel, error) { return nil, nil }
func (r *stubDiscordRuntime) Guild(guildID string) (*discordGuild, error) {
	if r.guildFn != nil {
		return r.guildFn(guildID)
	}
	return nil, nil
}
func (r *stubDiscordRuntime) GuildRoles(guildID string) ([]*discordRole, error) {
	if r.guildRolesFn != nil {
		return r.guildRolesFn(guildID)
	}
	return nil, nil
}
func (r *stubDiscordRuntime) GuildMember(guildID, userID string) (*discordMember, error) {
	if r.guildMemberFn != nil {
		return r.guildMemberFn(guildID, userID)
	}
	return nil, nil
}
func (r *stubDiscordRuntime) GuildMemberRoleAdd(guildID, userID, roleID string) error    { return nil }
func (r *stubDiscordRuntime) GuildMemberRoleRemove(guildID, userID, roleID string) error { return nil }
func (r *stubDiscordRuntime) ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error) {
	return nil, nil
}
func (r *stubDiscordRuntime) ChannelMessage(channelID, messageID string) (*discordMessage, error) {
	return nil, nil
}
func (r *stubDiscordRuntime) CreateChannelMessage(channelID string, spec discordMessageSpec) (*discordMessage, error) {
	return nil, nil
}
func (r *stubDiscordRuntime) EditChannelMessage(channelID, messageID string, spec discordMessageSpec) (*discordMessage, error) {
	return nil, nil
}
func (r *stubDiscordRuntime) ClassifyMessageRESTError(err error) discordMessageRESTErrorKind {
	return classifyDiscordMessageRESTError(err)
}
func (r *stubDiscordRuntime) ChannelMessageDelete(channelID, messageID string) error { return nil }
func (r *stubDiscordRuntime) ChannelMessagesBulkDelete(channelID string, messageIDs []string) error {
	return nil
}
func (r *stubDiscordRuntime) InteractionRespond(interaction *discordInteraction, response *discordInteractionResponse) error {
	return nil
}
func (r *stubDiscordRuntime) FollowupMessageCreate(interaction *discordInteraction, wait bool, params *discordWebhookParams) (*discordMessage, error) {
	return nil, nil
}

func TestGetRoleFromSessionUsesRuntimeWithoutOwnedSession(t *testing.T) {
	b := newTestBot()
	b.runtime = &stubDiscordRuntime{
		guildRolesFn: func(guildID string) ([]*discordRole, error) {
			if guildID != "guild-1" {
				t.Fatalf("unexpected guild roles lookup %s", guildID)
			}
			return []*discordRole{{ID: "role-1", Name: "풀봇"}}, nil
		},
	}

	role, err := b.resolveGuildRole("guild-1", "role-1")
	if err != nil {
		t.Fatalf("resolveGuildRole returned error: %v", err)
	}
	if role == nil || role.ID != "role-1" {
		t.Fatalf("unexpected role: %+v", role)
	}
}

func TestCanAssignRoleUsesRuntimeWithoutOwnedSession(t *testing.T) {
	stateSession := &discordSession{State: newDiscordState()}
	stateSession.State.User = &discordUser{ID: "bot-1", Username: "poolbot"}
	b := newTestBot()
	b.stateCache = newDiscordStateCache(stateSession)
	b.runtime = &stubDiscordRuntime{
		guildFn: func(guildID string) (*discordGuild, error) {
			return &discordGuild{ID: guildID, OwnerID: "owner-1"}, nil
		},
		guildRolesFn: func(guildID string) ([]*discordRole, error) {
			return []*discordRole{
				{ID: guildID, Permissions: 0},
				{ID: "role-high", Permissions: discordPermissionManageRoles, Position: 10},
			}, nil
		},
		guildMemberFn: func(guildID, userID string) (*discordMember, error) {
			if userID != "bot-1" {
				t.Fatalf("unexpected guild member lookup for %s", userID)
			}
			return &discordMember{User: &discordUser{ID: userID}, Roles: []string{"role-high"}}, nil
		},
	}

	hasManageRoles, assignable, err := b.canAssignRole("guild-1", &discordRole{ID: "target", Position: 5})
	if err != nil {
		t.Fatalf("canAssignRole returned error: %v", err)
	}
	if !hasManageRoles {
		t.Fatal("expected manage roles permission")
	}
	if !assignable {
		t.Fatal("expected target role to be assignable")
	}
}

func TestCanAssignRoleUsesReadyBotIdentityWhenDisgoSelfUserMissing(t *testing.T) {
	b := newTestBot()
	b.stateCache = newDisgoStateCache(&disgobot.Client{})
	b.rememberReadyBotUserID("bot-1")
	b.runtime = &stubDiscordRuntime{
		guildFn: func(guildID string) (*discordGuild, error) {
			return &discordGuild{ID: guildID, OwnerID: "owner-1"}, nil
		},
		guildRolesFn: func(guildID string) ([]*discordRole, error) {
			return []*discordRole{
				{ID: guildID, Permissions: 0},
				{ID: "role-high", Permissions: discordPermissionManageRoles, Position: 10},
			}, nil
		},
		guildMemberFn: func(guildID, userID string) (*discordMember, error) {
			if userID != "bot-1" {
				t.Fatalf("unexpected guild member lookup for %s", userID)
			}
			return &discordMember{User: &discordUser{ID: userID}, Roles: []string{"role-high"}}, nil
		},
	}

	hasManageRoles, assignable, err := b.canAssignRole("guild-1", &discordRole{ID: "target", Position: 5})
	if err != nil {
		t.Fatalf("canAssignRole returned error: %v", err)
	}
	if !hasManageRoles {
		t.Fatal("expected ready identity fallback to preserve manage roles permission")
	}
	if !assignable {
		t.Fatal("expected target role to remain assignable with ready identity fallback")
	}
}

type stubDisgoEventManager struct {
	listeners []disgobot.EventListener
}

type stubDisgoFollowupRequest struct {
	applicationID snowflake.ID
	token         string
	message       disgodiscord.MessageCreate
}

type stubDisgoRESTClient struct {
	followupRequests               []stubDisgoFollowupRequest
	originalResponseDeleteRequests []string
	followupDeleteRequests         []string
	globalCommandApplicationIDs    []snowflake.ID
	guildResponse                  *disgodiscord.RestGuild
	memberResponse                 *disgodiscord.Member
	roleResponses                  []disgodiscord.Role
	roleRequests                   int
	channelResponse                disgodiscord.Channel
}

func (c *stubDisgoRESTClient) HTTPClient() *http.Client           { return nil }
func (c *stubDisgoRESTClient) RateLimiter() disgorest.RateLimiter { return nil }
func (c *stubDisgoRESTClient) Close(ctx context.Context)          {}
func (c *stubDisgoRESTClient) Do(endpoint *disgorest.CompiledEndpoint, rqBody any, rsBody any, _ ...disgorest.RequestOpt) error {
	if endpoint != nil && endpoint.URL == "/webhooks/999/token-1" {
		message, ok := rqBody.(disgodiscord.MessageCreate)
		if !ok {
			return nil
		}
		c.followupRequests = append(c.followupRequests, stubDisgoFollowupRequest{
			applicationID: snowflake.ID(999),
			token:         "token-1",
			message:       message,
		})
		if out, ok := rsBody.(**disgodiscord.Message); ok {
			*out = &disgodiscord.Message{ID: snowflake.ID(1)}
		}
		return nil
	}
	if endpoint != nil && endpoint.URL == "/webhooks/999/token-1/messages/@original" {
		c.originalResponseDeleteRequests = append(c.originalResponseDeleteRequests, endpoint.URL)
		return nil
	}
	if endpoint != nil && strings.HasPrefix(endpoint.URL, "/webhooks/999/token-1/messages/") {
		c.followupDeleteRequests = append(c.followupDeleteRequests, endpoint.URL)
		return nil
	}
	if endpoint != nil && endpoint.URL == "/applications/999/commands" {
		c.globalCommandApplicationIDs = append(c.globalCommandApplicationIDs, snowflake.ID(999))
		if out, ok := rsBody.(*[]disgodiscord.UnmarshalApplicationCommand); ok {
			*out = []disgodiscord.UnmarshalApplicationCommand{}
		}
		return nil
	}
	if endpoint != nil && strings.Contains(endpoint.URL, "/guilds/321") && strings.Contains(endpoint.URL, "with_counts=") {
		if out, ok := rsBody.(**disgodiscord.RestGuild); ok {
			*out = c.guildResponse
		}
		return nil
	}
	if endpoint != nil && strings.Contains(endpoint.URL, "/guilds/321/members/654") {
		if out, ok := rsBody.(**disgodiscord.Member); ok {
			*out = c.memberResponse
		}
		return nil
	}
	if endpoint != nil && strings.Contains(endpoint.URL, "/guilds/321/roles") {
		c.roleRequests++
		if out, ok := rsBody.(*[]disgodiscord.Role); ok {
			*out = append([]disgodiscord.Role(nil), c.roleResponses...)
		}
		return nil
	}
	if endpoint != nil && strings.Contains(endpoint.URL, "/channels/123") {
		if out, ok := rsBody.(*disgodiscord.UnmarshalChannel); ok {
			out.Channel = c.channelResponse
		}
		return nil
	}
	return nil
}

func (m *stubDisgoEventManager) AddEventListeners(eventListeners ...disgobot.EventListener) {
	m.listeners = append(m.listeners, eventListeners...)
}

func (m *stubDisgoEventManager) RemoveEventListeners(eventListeners ...disgobot.EventListener) {}

func (m *stubDisgoEventManager) HandleGatewayEvent(gateway disgogateway.Gateway, eventType disgogateway.EventType, sequenceNumber int, event disgogateway.EventData) {
}

func (m *stubDisgoEventManager) HandleHTTPEvent(respondFunc disgohttpserver.RespondFunc, event disgohttpserver.EventInteractionCreate) {
}

func (m *stubDisgoEventManager) DispatchEvent(event disgobot.Event) {}
