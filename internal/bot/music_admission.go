package bot

import (
	"fmt"
	"strings"

	"poolbot/internal/music"
)

const maxMusicMetadataResolutionsPerGuild = 1

func (b *Bot) canAcceptMusicTrack(guildID, voiceChannelID string) error {
	if b == nil {
		return fmt.Errorf("music session manager is unavailable")
	}
	unlock := b.lockVoiceFeatureAdmission()
	defer unlock()

	lockedTTSVoiceChannelID := b.currentTTSTargetVoiceChannelID(guildID)
	trackVoiceChannelID := strings.TrimSpace(voiceChannelID)
	if lockedTTSVoiceChannelID != "" && trackVoiceChannelID != "" && lockedTTSVoiceChannelID != trackVoiceChannelID {
		return music.ErrVoiceChannelConflict
	}
	manager := b.getMusicSessionManager()
	if manager == nil {
		return fmt.Errorf("music session manager is unavailable")
	}
	return manager.CanEnqueue(guildID, voiceChannelID)
}

func (b *Bot) reserveMusicMetadataResolution(guildID string) (func(), bool) {
	if b == nil {
		return func() {}, false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return func() {}, false
	}

	b.musicMetadataResolutionMux.Lock()
	if b.musicMetadataResolutions == nil {
		b.musicMetadataResolutions = make(map[string]int)
	}
	if b.musicMetadataResolutions[normalizedGuildID] >= maxMusicMetadataResolutionsPerGuild {
		b.musicMetadataResolutionMux.Unlock()
		return func() {}, false
	}
	b.musicMetadataResolutions[normalizedGuildID]++
	b.musicMetadataResolutionMux.Unlock()

	return func() {
		b.musicMetadataResolutionMux.Lock()
		defer b.musicMetadataResolutionMux.Unlock()
		remaining := b.musicMetadataResolutions[normalizedGuildID] - 1
		if remaining <= 0 {
			delete(b.musicMetadataResolutions, normalizedGuildID)
			return
		}
		b.musicMetadataResolutions[normalizedGuildID] = remaining
	}, true
}
