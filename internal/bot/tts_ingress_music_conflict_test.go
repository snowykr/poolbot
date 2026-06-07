package bot

import (
	"context"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestOnMessageCreateRejectsActiveMusicVoiceChannelConflict(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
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

	started := make(chan struct{}, 1)
	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	defer manager.Shutdown()
	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{
		URL:            "https://www.youtube.com/watch?v=track",
		VoiceChannelID: "voice-2",
	}); err != nil {
		t.Fatalf("music enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music playback")
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonVoiceChannelConflict {
		t.Fatalf("expected active music conflict drop, got job=%+v reason=%s", job, reason)
	}
}

func TestOnMessageCreateRejectsActiveMusicVoiceChannelEvenWhenSameChannel(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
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

	started := make(chan struct{}, 1)
	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	defer manager.Shutdown()
	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{
		URL:            "https://www.youtube.com/watch?v=track",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("music enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music playback")
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonVoiceChannelConflict {
		t.Fatalf("expected active music conflict drop, got job=%+v reason=%s", job, reason)
	}
}
