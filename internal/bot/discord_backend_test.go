package bot

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	"github.com/disgoorg/snowflake/v2"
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
