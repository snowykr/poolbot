package bot

import (
	"context"
	"fmt"
	"strings"

	"poolbot/internal/music"
)

type musicSessionVoiceConnection struct {
	voiceConnection
}

func (c musicSessionVoiceConnection) botVoiceConnection() voiceConnection {
	return c.voiceConnection
}

type musicSessionVoiceLifecycle struct {
	bot *Bot
}

func (l musicSessionVoiceLifecycle) Join(ctx context.Context, guildID, channelID string) (music.VoiceConnection, error) {
	if l.bot == nil {
		return nil, fmt.Errorf("music voice adapter is unavailable")
	}
	adapter := l.bot.musicVoiceAdapter()
	if adapter == nil {
		return nil, fmt.Errorf("music voice adapter is unavailable")
	}
	conn, err := adapter.Join(ctx, guildID, channelID, false, false)
	if err != nil {
		return nil, fmt.Errorf("music voice join: %w", err)
	}
	return musicSessionVoiceConnection{voiceConnection: conn}, nil
}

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
		options := []music.SessionOption{music.WithMaxQueueSize(25), music.WithEventCallback(func(event music.SessionEvent) {
			if strings.TrimSpace(event.GuildID) != "" {
				b.refreshMusicPanel(event.GuildID)
			}
		})}
		if b.playMusicTrackFn == nil {
			options = append(options, music.WithVoiceLifecycle(musicSessionVoiceLifecycle{bot: b}, music.TrackPlayerFunc(func(ctx context.Context, conn music.VoiceConnection, track music.Track) error {
				return b.playMusicTrackWithConnection(ctx, conn, track)
			})))
		}
		b.musicSessionManager = music.NewSessionManager(func(ctx context.Context, track music.Track) error {
			return b.playMusicTrack(ctx, track)
		}, options...)
	}
	return b.musicSessionManager
}
