package bot

import (
	"errors"
	"fmt"
	"strings"
)

const maxMusicMetadataResolutionsPerGuild = 1

var errMusicDiscordTokenUnconfigured = errors.New("MUSIC_DISCORD_TOKEN is required for music playback")

func (b *Bot) musicPlaybackConfigured() bool {
	return b != nil && (b.musicRuntime != nil || b.musicDisgoVoiceManager != nil || b.newMusicVoiceAdapterFn != nil || b.enqueueMusicTrackFn != nil || b.playMusicTrackFn != nil)
}
func (b *Bot) musicPlaybackOverrideConfigured() bool {
	return b != nil && (b.newMusicVoiceAdapterFn != nil || b.enqueueMusicTrackFn != nil || b.playMusicTrackFn != nil)
}

func (b *Bot) ensureMusicVoiceReady() error {
	if b == nil {
		return errMusicDisgoVoiceManagerUnavailable
	}
	if b.musicPlaybackOverrideConfigured() {
		return nil
	}
	if b.getMusicDisgoVoiceManager() != nil {
		return nil
	}
	if err := b.initMusicDisgoVoiceManager(); err != nil {
		return err
	}
	if b.getMusicDisgoVoiceManager() == nil {
		return errMusicDisgoVoiceManagerUnavailable
	}
	return nil
}

func (b *Bot) canAcceptMusicTrack(guildID, voiceChannelID string) error {
	if b == nil {
		return fmt.Errorf("music session manager is unavailable")
	}
	if !b.musicPlaybackConfigured() {
		return errMusicDiscordTokenUnconfigured
	}
	if err := b.ensureMusicVoiceReady(); err != nil {
		return err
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
