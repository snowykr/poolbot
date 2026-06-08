package bot

import (
	"context"
	"errors"
	"testing"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestMusicPanelAdmissionReportsQueueFullAfterFinalEnqueueRace(t *testing.T) {
	b := &Bot{}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{
			URL:   "https://www.youtube.com/watch?v=track",
			Title: "resolved track",
		}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}

	err := runMusicPanelAdmission(t, b, "guild-1", "user-1", "race")
	if err == nil {
		t.Fatal("expected queue-full error")
	}
	if description := musicAddTrackErrorMessage(err); description != "대기열이 가득 찼습니다." {
		t.Fatalf("admission error description = %q, want queue-full message", description)
	}
}
func TestMusicURLPredicateAcceptsOnlyPlainYouTubeURL(t *testing.T) {
	accepted := []string{
		"https://www.youtube.com/watch?v=track",
		"https://youtu.be/track",
		"https://music.youtube.com/watch?v=track",
	}
	for _, value := range accepted {
		if got, ok := plainYouTubeMusicURL(value); !ok || got != value {
			t.Fatalf("plainYouTubeMusicURL(%q) = %q/%v, want accepted", value, got, ok)
		}
	}
	rejected := []string{
		"lofi",
		"https://example.com/watch?v=track",
		"https://www.youtube.com/watch?v=track extra",
		"https://www.youtube.com/watch?v=track\nmore",
		"www.youtube.com/watch?v=track",
	}
	for _, value := range rejected {
		if got, ok := plainYouTubeMusicURL(value); ok {
			t.Fatalf("plainYouTubeMusicURL(%q) = %q/true, want rejected", value, got)
		}
	}
}

func TestHandleMusicURLMessageIngressConsumesAddsAndDeletes(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	var resolved musicResolveRequest
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		resolved = req
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	var enqueued music.Track
	b.enqueueMusicTrackFn = func(_ context.Context, guildID string, track music.Track) error {
		enqueued = track
		return nil
	}
	deleted := ""
	testRuntimeSession(b.runtime).ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://www.youtube.com/watch?v=track",
		messageType: discordMessageTypeDefaultRaw,
	})

	if !result.consumed {
		t.Fatalf("expected URL message to be consumed, got %+v", result)
	}
	if resolved.Query != "https://www.youtube.com/watch?v=track" || resolved.RequestedByID != "user-1" {
		t.Fatalf("unexpected resolve request: %+v", resolved)
	}
	if enqueued.GuildID != "guild-1" || enqueued.VoiceChannelID != "voice-1" || enqueued.RequestedByID != "user-1" {
		t.Fatalf("unexpected enqueued track: %+v", enqueued)
	}
	if deleted != "message-1" {
		t.Fatalf("expected URL message delete, got %q", deleted)
	}
	if len(b.musicPanelRefreshes) == 0 {
		t.Fatal("expected successful URL add to schedule music panel refresh")
	}
}

func TestHandleMusicURLMessageIngressConsumesMissingVoiceAndDeletes(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("missing voice must not resolve metadata")
		return music.Track{}, nil
	}
	deleted := ""
	testRuntimeSession(b.runtime).ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	})

	if !result.consumed {
		t.Fatalf("expected missing-voice URL to be consumed, got %+v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected URL message delete after missing voice, got %q", deleted)
	}
}
func TestHandleMusicURLMessageIngressAdmissionFailureDeletes(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}
	deleted := ""
	testRuntimeSession(b.runtime).ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	})

	if !result.consumed {
		t.Fatalf("expected failed admission URL to be consumed, got %+v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected URL message delete after admission failure, got %q", deleted)
	}
}

func TestHandleMusicURLMessageIngressIgnoresUnknownMessageDelete(t *testing.T) {
	channelID := "music-text"
	deleteErr := errors.New("unknown message")
	session := &discordSession{}
	session.ChannelMessageDeleteFn = func(string, string) error { return deleteErr }
	session.ClassifyMessageRESTErrorFn = func(err error) discordMessageRESTErrorKind {
		if errors.Is(err, deleteErr) {
			return discordMessageRESTErrorUnknownMessage
		}
		return discordMessageRESTErrorOther
	}
	b := &Bot{runtime: newDiscordRuntime(session)}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	})

	if !result.consumed {
		t.Fatalf("expected URL to remain consumed despite unknown-message delete, got %+v", result)
	}
}

func TestMusicPanelRepositionSkipsLegacySameTTSMusicChannel(t *testing.T) {
	channelID := "shared-text"
	panelID := "100"
	b := &Bot{}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, Enabled: true}, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
	}

	b.maybeScheduleMusicPanelReposition(&messageCreateHandle{
		guildID:   "guild-1",
		channelID: channelID,
		messageID: "200",
		authorID:  "user-1",
	})

	if len(b.musicPanelRefreshes) != 0 {
		t.Fatalf("expected no music panel refresh scheduled for legacy same-channel config, got %+v", b.musicPanelRefreshes)
	}
}
