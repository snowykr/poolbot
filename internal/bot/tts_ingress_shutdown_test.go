package bot

import (
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestOnMessageCreateDropsTTSAfterVoiceFeatureShutdownWithoutManager(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tts.VoiceKeyGTTSKo}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}
	b.markVoiceFeatureShutdownStarted()

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.April, 10, 10, 0, 0, 0, time.UTC)),
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕하세요",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})

	if b.ttsSessionManager != nil {
		t.Fatal("TTS ingress created a session manager after voice feature shutdown started")
	}
}
