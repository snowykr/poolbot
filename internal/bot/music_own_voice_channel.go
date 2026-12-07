package bot

import (
	disgobot "github.com/disgoorg/disgo/bot"
	disgogateway "github.com/disgoorg/disgo/gateway"
)

func (b *Bot) musicBotVoiceChannel(guildID string) (string, bool) {
	if b == nil || b.musicBotVoiceChannelFn == nil {
		return "", false
	}
	return b.musicBotVoiceChannelFn(guildID)
}

func disgoOwnVoiceChannelLookup(client *disgobot.Client) func(guildID string) (string, bool) {
	return func(guildID string) (string, bool) {
		if client == nil || client.Caches == nil || client.Gateway == nil || client.Gateway.Status() != disgogateway.StatusReady {
			return "", false
		}
		id, err := parseDisgoSnowflake(guildID)
		if err != nil {
			return "", false
		}
		selfUser, ok := client.Caches.SelfUser()
		if !ok {
			return "", false
		}
		if _, ok := client.Caches.Guild(id); !ok {
			return "", false
		}
		voiceState, ok := client.Caches.VoiceState(id, selfUser.ID)
		if !ok || voiceState.ChannelID == nil {
			return "", true
		}
		return voiceState.ChannelID.String(), true
	}
}
