package bot

import (
	"testing"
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
