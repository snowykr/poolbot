package bot

import (
	"context"
	"fmt"
	"strings"

	"poolbot/internal/music"
)

func (b *Bot) musicPlaybackContext() context.Context {
	if b != nil {
		return b.backgroundContext()
	}
	return context.Background()
}

func (b *Bot) enqueueMusicTrack(ctx context.Context, guildID string, track music.Track) error {
	if b == nil {
		return fmt.Errorf("music session manager is unavailable")
	}
	if b.enqueueMusicTrackFn != nil {
		return b.enqueueMusicTrackFn(ctx, guildID, track)
	}
	unlock := b.lockVoiceFeatureAdmission()
	defer unlock()

	lockedTTSVoiceChannelID := b.currentTTSTargetVoiceChannelID(guildID)
	trackVoiceChannelID := strings.TrimSpace(track.VoiceChannelID)
	if lockedTTSVoiceChannelID != "" && trackVoiceChannelID != "" && lockedTTSVoiceChannelID != trackVoiceChannelID {
		return music.ErrVoiceChannelConflict
	}
	manager := b.getMusicSessionManager()
	if manager == nil {
		return fmt.Errorf("music session manager is unavailable")
	}
	return manager.Enqueue(ctx, guildID, track)
}

func (b *Bot) currentMusicTargetVoiceChannelID(guildID string) string {
	if b == nil {
		return ""
	}
	b.musicSessionManagerMux.Lock()
	manager := b.musicSessionManager
	b.musicSessionManagerMux.Unlock()
	if manager == nil {
		return ""
	}
	return manager.CurrentTargetVoiceChannelID(guildID)
}

func (b *Bot) lockVoiceFeatureAdmission() func() {
	if b == nil {
		return func() {}
	}
	b.voiceFeatureMux.Lock()
	return b.voiceFeatureMux.Unlock
}

func (b *Bot) getMusicSessionManager() *music.SessionManager {
	if b == nil {
		return nil
	}
	b.musicSessionManagerMux.Lock()
	defer b.musicSessionManagerMux.Unlock()
	if b.musicSessionManager == nil {
		if b.isVoiceFeatureShutdownStarted() {
			return nil
		}
		b.musicSessionManager = music.NewSessionManager(func(ctx context.Context, track music.Track) error {
			return b.playMusicTrack(ctx, track)
		})
	}
	return b.musicSessionManager
}
