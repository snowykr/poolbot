package bot

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgohandlers "github.com/disgoorg/disgo/bot/handlers"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgogateway "github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/database"
	"poolbot/internal/models"
)

func TestNewDisgoMessageCreateHandleUsesCachedSelfUserID(t *testing.T) {
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(7001), Username: "PoolBot", Bot: true}})
	client := &disgobot.Client{Caches: caches, ApplicationID: snowflake.ID(9999)}

	handle := newDisgoMessageCreateHandle(&disgoevents.GuildMessageCreate{
		GenericGuildMessage: &disgoevents.GenericGuildMessage{
			GenericEvent: disgoevents.NewGenericEvent(client, 0, 0),
			GuildID:      snowflake.ID(321),
			ChannelID:    snowflake.ID(654),
			MessageID:    snowflake.ID(987),
			Message: disgodiscord.Message{
				Author: disgodiscord.User{ID: snowflake.ID(111), Bot: false},
			},
		},
	})

	if handle.selfUserID != "7001" {
		t.Fatalf("expected cached self user id to be captured, got %q", handle.selfUserID)
	}
}

func TestNewDisgoMessageCreateHandleLeavesSelfUserIDEmptyWhenCachedSelfUserMissing(t *testing.T) {
	caches := disgocache.New()
	client := &disgobot.Client{Caches: caches, ApplicationID: snowflake.ID(9999)}

	handle := newDisgoMessageCreateHandle(&disgoevents.GuildMessageCreate{
		GenericGuildMessage: &disgoevents.GenericGuildMessage{
			GenericEvent: disgoevents.NewGenericEvent(client, 0, 0),
			GuildID:      snowflake.ID(321),
			ChannelID:    snowflake.ID(654),
			MessageID:    snowflake.ID(987),
			Message: disgodiscord.Message{
				Author: disgodiscord.User{ID: snowflake.ID(111), Bot: true},
			},
		},
	})

	if handle.selfUserID != "" {
		t.Fatalf("expected missing cached self user to leave self user id empty, got %q", handle.selfUserID)
	}
}

func TestStartInstallsCleanupInventoryBeforeDisgoDispatch(t *testing.T) {
	for _, openPath := range []string{"session hook", "owned runtimes"} {
		t.Run(openPath, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(2, 1)
				b.inactiveActivity = fence
				post := inactiveGatewayTestDispatch(t, b)
				at := time.Now()
				eligible := []*models.Channel{
					{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeTimer, Interval: 600},
					{GuildID: "321", ChannelID: "655", Enabled: true, Option: CleanupModeInactive, Interval: 600, PermissionSuspendedAt: &at},
					{GuildID: "322", ChannelID: "656", Enabled: true, Option: CleanupModeInactive, Interval: 600},
					{GuildID: "322", ChannelID: "657", Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &at},
				}
				excluded := []*models.Channel{
					{GuildID: "321", ChannelID: "658", Option: CleanupModeTimer, Interval: 600},
					{GuildID: "321", ChannelID: "659", Enabled: true, Option: CleanupModeTimer, Interval: 1},
					{GuildID: "321", ChannelID: "660", Enabled: true, Option: "invalid", Interval: 600},
				}
				rows := append(append(eligible, excluded...), nil)
				reading, releaseRead := make(chan struct{}), make(chan struct{})
				b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
					close(reading)
					<-releaseRead
					return rows, nil
				}
				firstPolicyRead := make(chan cleanupChannelTarget, 1)
				b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, guild, channel string) (*models.Channel, error) {
					firstPolicyRead <- cleanupChannelTarget{GuildID: guild, ID: channel}
					<-ctx.Done()
					return nil, ctx.Err()
				}
				checkInventory := func() {
					for _, row := range eligible {
						if s := fence.snapshot(row.ChannelID); !s.registered || s.guildID != row.GuildID || s.ready {
							t.Errorf("policy %s not registered ahead of READY: %+v", row.ChannelID, s)
						}
					}
					for _, row := range excluded {
						if fence.snapshot(row.ChannelID).cell != nil {
							t.Errorf("ineligible policy %s received a startup cell", row.ChannelID)
						}
					}
				}
				primaryOpens := 0
				primary := func(context.Context) error {
					primaryOpens++
					checkInventory()
					// The first event can arrive inside Open, without a guild ID or a READY.
					<-post(0, 654, 987, 111, false, "first message")
					return nil
				}
				music := &recordingDiscordRuntime{openFn: func(context.Context) error { checkInventory(); return nil }}
				b.runtime, b.musicRuntime = &recordingDiscordRuntime{openFn: primary}, music
				if openPath == "session hook" {
					b.sessionOpenFn = primary
				}
				started := make(chan error, 1)
				go func() { started <- b.Start(t.Context()) }()
				synctest.Wait()
				select {
				case <-reading:
				default:
					t.Error("startup never began the cleanup inventory read")
				}
				if primaryOpens != 0 || music.openCalls.Load() != 0 || len(firstPolicyRead) != 0 {
					t.Error("Discord opened or dispatched before the inventory read completed")
				}
				close(releaseRead)
				if err := <-started; err != nil {
					t.Fatal(err)
				}
				wantMusic := int32(1)
				if openPath == "session hook" {
					wantMusic = 0
				}
				if primaryOpens != 1 || music.openCalls.Load() != wantMusic {
					t.Fatalf("gateway open counts = %d/%d, want 1/%d", primaryOpens, music.openCalls.Load(), wantMusic)
				}
				synctest.Wait()
				select {
				case got := <-firstPolicyRead:
					if got.GuildID != "321" || got.ID != "654" {
						t.Fatalf("first receipt mapped to the wrong seeded policy: %+v", got)
					}
				default:
					t.Fatal("first receipt did not map to its seeded policy before READY")
				}
			})
		})
	}
}

func TestCreateDisgoFollowupMessageEnqueueTimerExpiry(t *testing.T) {
	messageTime := time.Date(2026, time.March, 16, 9, 45, 12, 456000000, time.UTC)
	messageID := snowflakeID(messageTime)
	configGeneration := int64(11)
	inserts := 0

	b := newTestBot()
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		followupSpecFn: func(spec commandMessageSpec) (*discordMessage, error) {
			params := spec.discordWebhookParams()
			if params == nil || params.Flags != 0 {
				t.Fatalf("expected non-ephemeral followup params, got %+v", params)
			}
			return &discordMessage{ID: messageID}, nil
		},
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         180,
			ConfigGeneration: configGeneration,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected followup expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expiry.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected bot followup source, got %+v", expiry)
		}
		if expectedInterval != 180 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert args: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}

	message, err := b.createFollowupMessageHandle(handle, true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if inserts != 1 {
		t.Fatalf("expected exactly one guarded followup expiry insert, got %d", inserts)
	}
	if handle.inner != nil {
		t.Fatal("expected disgo followup handle to remain legacy-interaction-free")
	}
}

type cleanupTopologyTestGateway struct{ disgogateway.Gateway }

func (cleanupTopologyTestGateway) ShardID() int { return 0 }

type cleanupTopologyTestStore struct {
	read     func(cleanupTopologyScope) (database.CleanupTopologyVersion, bool, error)
	retire   func(context.Context, cleanupTopologyScope, func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error)
	activate func(string)
}

func (s cleanupTopologyTestStore) ReadCleanupTopology(_ context.Context, guildID, channelID string) (database.CleanupTopologyVersion, bool, error) {
	if s.read != nil {
		return s.read(cleanupTopologyScope{guildID: guildID, channelID: channelID})
	}
	return database.CleanupTopologyVersion{}, true, nil
}

func (s cleanupTopologyTestStore) RetireCleanupTopology(ctx context.Context, guildID, channelID string, _ database.CleanupTopologyVersion, current func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
	return s.retire(ctx, cleanupTopologyScope{guildID: guildID, channelID: channelID}, current)
}

func (s cleanupTopologyTestStore) ActivateCleanupTopologyGuild(_ context.Context, guildID string, current func() bool) (bool, error) {
	if !current() {
		return false, nil
	}
	s.activate(guildID)
	return true, nil
}

func TestDisgoCleanupTopologyOnlyRetiresFromCompleteReadyRoster(t *testing.T) {
	for _, tc := range []struct {
		name, payload            string
		wantRetired, wantPresent bool
	}{
		{"empty", `{"user":{"id":"999"},"guilds":[]}`, true, false},
		{"missing", `{"user":{"id":"999"}}`, false, false},
		{"duplicate", `{"user":{"id":"999"},"guilds":[{"id":"654"},{"id":"654"}]}`, false, true},
		{"zero ID", `{"user":{"id":"999"},"guilds":[{"id":"654"},{"id":"0"}]}`, false, true},
		{"shard subset", `{"user":{"id":"999"},"shard":[0,2],"guilds":[{"id":"654"}]}`, false, true},
		{"missing user", `{"guilds":[{"id":"654"}]}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				b.cleanupTopology.inbox.seedGuilds([]string{"321"})
				b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) { return nil, nil }
				retired := false
				b.cleanupTopology.storeOverride = cleanupTopologyTestStore{
					retire: func(_ context.Context, scope cleanupTopologyScope, _ func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
						if retired || scope != (cleanupTopologyScope{guildID: "321"}) {
							t.Errorf("unexpected retry or retirement scope: %+v", scope)
						}
						retired = true
						return true, nil, nil
					},
					activate: func(string) {},
				}
				client := &disgobot.Client{Caches: disgocache.New()}
				client.EventManager = disgobot.NewEventManager(client, disgobot.WithGatewayHandlers(disgohandlers.GetGatewayHandlers()))
				bindDisgoBotHandlers(client, b)
				var ready disgogateway.EventReady
				if err := json.Unmarshal([]byte(tc.payload), &ready); err != nil {
					t.Fatal(err)
				}
				client.EventManager.HandleGatewayEvent(cleanupTopologyTestGateway{}, disgogateway.EventTypeReady, 1, ready)
				synctest.Wait()
				_, present := b.captureCleanupTopology("654:222")
				if retired != tc.wantRetired || present != tc.wantPresent {
					t.Fatalf("retired=%v present=%v; want %v/%v", retired, present, tc.wantRetired, tc.wantPresent)
				}
			})
		})
	}
}

func TestDisgoCleanupTopologyRetiresPersistedAbsentGuildBeforeRejoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		const absent, present = "321", "654"
		b.cleanupTopology.inbox.seedGuilds([]string{absent, present})
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			return []*models.Channel{enabledTimerConfig(absent, "111"), enabledTimerConfig(present, "222")}, nil
		}
		var restored []string
		b.launchTimerStartupRestoreFn = func(guildID, _ string, _ time.Duration) {
			restored = append(restored, guildID)
		}
		retirementStarted, release := make(chan struct{}), make(chan struct{})
		retired, rejoined := false, false
		b.cleanupTopology.storeOverride = cleanupTopologyTestStore{
			retire: func(ctx context.Context, scope cleanupTopologyScope, current func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
				if scope != (cleanupTopologyScope{guildID: absent}) {
					t.Errorf("unexpected retirement of %+v", scope)
					return false, nil, ctx.Err()
				}
				close(retirementStarted)
				select {
				case <-release:
					retired = current()
					return retired, nil, nil
				case <-ctx.Done():
					return false, nil, ctx.Err()
				}
			},
			activate: func(id string) {
				if id == absent {
					if _, open := b.captureCleanupTopology(absent + ":111"); !retired || open {
						t.Error("rejoin overtook retirement or opened before activation settled")
					}
					rejoined = true
				}
			},
		}
		client := &disgobot.Client{Caches: disgocache.New()}
		client.EventManager = disgobot.NewEventManager(client, disgobot.WithGatewayHandlers(disgohandlers.GetGatewayHandlers()))
		bindDisgoBotHandlers(client, b)
		gateway := cleanupTopologyTestGateway{}
		var ready disgogateway.EventReady
		if err := json.Unmarshal([]byte(`{"user":{"id":"999","username":"poolbot"},"guilds":[{"id":"654","unavailable":true}]}`), &ready); err != nil {
			t.Fatal(err)
		}
		client.EventManager.HandleGatewayEvent(gateway, disgogateway.EventTypeReady, 1, ready)
		synctest.Wait()
		select {
		case <-retirementStarted:
		default:
			t.Fatal("READY did not schedule startup retirement for the omitted persisted guild")
		}
		if len(restored) != 1 || restored[0] != present {
			t.Fatalf("startup restores = %v, want only the listed unavailable guild", restored)
		}
		client.EventManager.HandleGatewayEvent(gateway, disgogateway.EventTypeGuildCreate, 2, disgogateway.EventGuildCreate{GatewayGuild: disgodiscord.GatewayGuild{CacheGuild: disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: 321}}}})
		synctest.Wait()
		if _, open := b.captureCleanupTopology(absent + ":111"); open || rejoined {
			t.Fatal("rejoining guild opened while the old retirement was blocked")
		}
		close(release)
		synctest.Wait()
		if _, open := b.captureCleanupTopology(absent + ":111"); !open || !rejoined {
			t.Fatal("successor did not open after retirement and activation settled")
		}
	})
}

func TestDisgoCleanupTopologyPreservesColdCacheDeleteDuringBlockedLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		leave := cleanupTopologyScope{guildID: "321"}
		channel := cleanupTopologyScope{guildID: "654", channelID: "987"}
		outage := cleanupTopologyScope{guildID: "222"}
		permanent := cleanupTopologyScope{guildID: "777"}
		const leaveKey = "321:111"
		deletedPolicy := database.CleanupTopologyDeletedPolicy{GuildID: leave.guildID, ChannelID: "111", PolicyRevision: 7}
		b.inactiveActivity = newInactiveActivityFence(1, 1)
		if !b.inactiveActivity.register("654", "988") || !b.inactiveActivity.register(deletedPolicy.GuildID, deletedPolicy.ChannelID) {
			t.Fatal("could not register the activity credit holder or guild policy")
		}
		b.inactiveActivity.finishRegistration()
		activityBlocked := make(chan struct{})
		var signalActivityBlocked sync.Once
		b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
			signalActivityBlocked.Do(func() { close(activityBlocked) })
			<-ctx.Done()
			return nil, ctx.Err()
		}
		recordInactiveGatewayRouting(b)
		ownerContexts := make(map[string]context.Context)
		for _, key := range []string{leaveKey, "654:987", "654:988", "222:111", "777:111", "777:112", "7770:111"} {
			ctx, cancel := context.WithCancel(t.Context())
			ownerContexts[key] = ctx
			b.cleanupTasks[key] = &CleanupTask{cancel: cancel}
		}
		var retired []cleanupTopologyScope
		var activated []string
		started, release := make(chan struct{}), make(chan struct{})
		b.cleanupTopology.storeOverride = cleanupTopologyTestStore{
			retire: func(ctx context.Context, scope cleanupTopologyScope, current func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
				if scope == leave {
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
						return false, nil, ctx.Err()
					}
				}
				if !current() {
					return false, nil, nil
				}
				retired = append(retired, scope)
				if scope == leave {
					return true, []database.CleanupTopologyDeletedPolicy{deletedPolicy}, nil
				}
				return true, nil, nil
			},
			activate: func(guildID string) {
				activated = append(activated, guildID)
				if guildID != leave.guildID {
					return
				}
				if _, open := b.captureCleanupTopology(leaveKey); open {
					t.Error("guild gate reopened before durable activation settled")
				}
				if b.currentCleanupTask(leaveKey) != nil || ownerContexts[leaveKey].Err() == nil {
					t.Error("guild activation ran before retirement removed and canceled the old owner")
				}
				b.inactiveActivity.mu.Lock()
				cell := b.inactiveActivity.channels[deletedPolicy.ChannelID]
				acknowledged := cell != nil && cell.retired != nil && cell.retired.acknowledged && cell.retired.revision == deletedPolicy.PolicyRevision
				b.inactiveActivity.mu.Unlock()
				if !acknowledged {
					t.Error("guild activation ran before the exact policy revision was acknowledged")
				}
			},
		}
		client := &disgobot.Client{Caches: disgocache.New()}
		client.EventManager = disgobot.NewEventManager(client, disgobot.WithGatewayHandlers(disgohandlers.GetGatewayHandlers()))
		bindDisgoBotHandlers(client, b)
		gateway := cleanupTopologyTestGateway{}
		dispatch := func(typ disgogateway.EventType, sequence int, event disgogateway.EventData) {
			client.EventManager.HandleGatewayEvent(gateway, typ, sequence, event)
		}
		var activity disgogateway.EventMessageCreate
		if err := json.Unmarshal([]byte(`{"id":"123","guild_id":"654","channel_id":"988","author":{"id":"999"},"content":"message"}`), &activity); err != nil {
			t.Fatal(err)
		}
		dispatch(disgogateway.EventTypeMessageCreate, 1, activity)
		synctest.Wait()
		select {
		case <-activityBlocked:
		default:
			t.Fatal("native activity did not occupy the cleanup worker")
		}
		b.inactiveActivity.mu.Lock()
		capacityAvailable := b.inactiveActivity.hasCreditLocked(nil)
		b.inactiveActivity.mu.Unlock()
		if capacityAvailable {
			t.Fatal("native activity did not exhaust cleanup credits")
		}
		dispatch(disgogateway.EventTypeGuildDelete, 2, disgogateway.EventGuildDelete{UnavailableGuild: disgodiscord.UnavailableGuild{ID: 321}})
		synctest.Wait()
		select {
		case <-started:
		default:
			t.Fatal("permanent cold-cache leave did not reach storage")
		}
		callbacks := make(chan struct{})
		var deleted disgogateway.EventChannelDelete
		if err := json.Unmarshal([]byte(`{"id":"987","guild_id":"654","type":0}`), &deleted); err != nil {
			t.Fatal(err)
		}
		go func() {
			dispatch(disgogateway.EventTypeGuildDelete, 3, disgogateway.EventGuildDelete{UnavailableGuild: disgodiscord.UnavailableGuild{ID: 222, Unavailable: true}})
			dispatch(disgogateway.EventTypeChannelDelete, 4, deleted)
			dispatch(disgogateway.EventTypeGuildCreate, 5, disgogateway.EventGuildCreate{GatewayGuild: disgodiscord.GatewayGuild{CacheGuild: disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: 321}}}})
			dispatch(disgogateway.EventTypeGuildDelete, 6, disgogateway.EventGuildDelete{UnavailableGuild: disgodiscord.UnavailableGuild{ID: 777}})
			close(callbacks)
		}()
		synctest.Wait()
		select {
		case <-callbacks:
		default:
			t.Error("native callbacks waited for the blocked retirement worker")
		}
		if _, open := b.captureCleanupTopology(leaveKey); open || len(activated) != 0 {
			t.Error("native rejoin reopened the guild before the blocked retirement finished")
		}
		close(release)
		synctest.Wait()
		if len(retired) != 3 || retired[0] != leave || retired[1] != channel || retired[2] != permanent {
			t.Errorf("retired = %v, want %v then %v then %v; outage %v is not retirement", retired, leave, channel, permanent, outage)
		}
		if len(activated) != 1 || activated[0] != leave.guildID {
			t.Errorf("activated = %v, want rejoined guild %s", activated, leave.guildID)
		}
		if _, open := b.captureCleanupTopology(leaveKey); !open {
			t.Error("native guild rejoin did not reopen the local gate after retirement")
		}
		for key, ctx := range ownerContexts {
			removed := key == leaveKey || key == "654:987" || key == "777:111" || key == "777:112"
			b.cleanupTasksMux.RLock()
			_, registered := b.cleanupTasks[key]
			b.cleanupTasksMux.RUnlock()
			if (ctx.Err() != nil) != removed || registered == removed {
				t.Errorf("owner %s: context error = %v, registered = %v, want removed = %v", key, ctx.Err(), registered, removed)
			}
		}
	})
}
