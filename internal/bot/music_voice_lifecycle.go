package bot

import (
	"strings"

	"poolbot/internal/logger"
)

func (b *Bot) stopMusicSessionIfVoiceChannelHasNoHumansHandle(handle liveVoiceStateHandle) {
	guildID := strings.TrimSpace(handle.guildID)
	if guildID == "" || b == nil {
		return
	}

	b.musicSessionManagerMux.Lock()
	manager := b.musicSessionManager
	b.musicSessionManagerMux.Unlock()
	if manager == nil {
		return
	}
	musicBotUserID := b.readyMusicBotUserIDSnapshot()
	if musicBotUserID == "" {
		musicBotUserID = b.ownedBotUserID()
	}
	musicBotUpdated := musicBotUserID != "" && strings.TrimSpace(handle.userID) == musicBotUserID
	if musicBotUpdated && handle.currentChannelID == "" && manager.ConsumeSelfInitiatedVoiceLeave(guildID, handle.previousChannelID) {
		return
	}
	targetVoiceChannelID := strings.TrimSpace(manager.CurrentTargetVoiceChannelID(guildID))
	if targetVoiceChannelID == "" {
		return
	}
	if musicBotUpdated && handle.previousChannelID == targetVoiceChannelID && handle.currentChannelID != targetVoiceChannelID {
		logger.Info("event=%q action=%q outcome=%q reason=%q guild_id=%q target_voice_channel_id=%q", "music_session", "stop", "success", "bot_alone_disconnect", guildID, targetVoiceChannelID)
		b.discardMusicPlaybackFailureNotifiersForGuild(guildID)
		manager.RequestStopAfterObservedVoiceLeave(guildID)
		return
	}
	if handle.previousChannelID != targetVoiceChannelID && handle.currentChannelID != targetVoiceChannelID {
		return
	}
	if !b.musicVoiceChannelHasOnlyBots(guildID, targetVoiceChannelID) {
		return
	}

	logger.Info("event=%q action=%q outcome=%q reason=%q guild_id=%q target_voice_channel_id=%q", "music_session", "stop", "success", "bot_alone_disconnect", guildID, targetVoiceChannelID)
	b.discardMusicPlaybackFailureNotifiersForGuild(guildID)
	manager.RequestStop(guildID)
}
