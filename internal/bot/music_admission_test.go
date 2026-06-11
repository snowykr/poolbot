package bot

import (
	"context"
	"errors"
	"testing"
	"time"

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

func TestFilterPlayableMusicTracksDropsLiveOnly(t *testing.T) {
	tracks := []music.Track{
		{Title: "ok", Duration: "3:00"},
		{Title: "live", IsLive: true},
		{Title: "long finite", Duration: "2:00:01"},
		{Title: "ten hour finite", Duration: "10:00:00"},
	}
	filtered := filterPlayableMusicTracks(tracks)
	if len(filtered) != 3 || filtered[0].Title != "ok" || filtered[1].Title != "long finite" || filtered[2].Title != "ten hour finite" {
		t.Fatalf("filtered tracks = %+v, want playable non-live tracks", filtered)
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

func TestMusicPanelNonURLTextMessageOutsideMusicChannelNoop(t *testing.T) {
	channelID := "general-text"
	musicChannelID := "music-text"
	panelID := snowflakeID(time.Date(2026, time.June, 10, 11, 59, 0, 0, time.UTC))
	b := newTestBot()
	t.Cleanup(func() {
		b.lifecycleCancel()
	})
	b.runtime = newDiscordRuntime(&discordSession{})
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &musicChannelID, PanelMessageID: &panelID, Enabled: true}, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: "guild-1", Enabled: false}, nil
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("non-URL text must not resolve music metadata")
		return music.Track{}, nil
	}
	testRuntimeSession(b.runtime).ChannelMessageDeleteFn = func(string, string) error {
		t.Fatal("non-URL text outside the music channel must not be deleted")
		return nil
	}
	testRuntimeSession(b.runtime).CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
		t.Fatal("non-URL text outside the music channel must not recreate the music panel")
		return nil, nil
	}
	testRuntimeSession(b.runtime).EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		t.Fatal("non-URL text outside the music channel must not edit the music panel")
		return nil, nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.June, 10, 12, 0, 0, 0, time.UTC)),
		GuildID:   "guild-1",
		ChannelID: channelID,
		Content:   "그냥 일반 채팅",
		Author:    &discordUser{ID: "user-1", Bot: false},
		Type:      discordMessageTypeDefaultRaw,
	}})

	if len(b.musicPanelRefreshes) != 0 {
		t.Fatalf("non-URL text outside the music channel scheduled music panel refresh: %+v", b.musicPanelRefreshes)
	}
}

func TestMusicPanelNonURLTextMessageSchedulesRecreateInMusicChannel(t *testing.T) {
	channelID := "music-text"
	panelID := snowflakeID(time.Date(2026, time.June, 10, 11, 59, 0, 0, time.UTC))
	b := newTestBot()
	t.Cleanup(func() {
		b.lifecycleCancel()
	})
	b.runtime = newDiscordRuntime(&discordSession{})
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, Enabled: true}, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: "guild-1", Enabled: false}, nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.June, 10, 12, 0, 0, 0, time.UTC)),
		GuildID:   "guild-1",
		ChannelID: channelID,
		Content:   "그냥 일반 채팅",
		Author:    &discordUser{ID: "user-1", Bot: false},
		Type:      discordMessageTypeDefaultRaw,
	}})

	b.musicPanelRefreshesMux.Lock()
	refresh := b.musicPanelRefreshes["guild-1"]
	b.musicPanelRefreshesMux.Unlock()
	if refresh == nil || refresh.recreateToken != 1 || refresh.ordinaryToken != 0 {
		t.Fatalf("music-channel non-URL text refresh = %+v, want one recreate", refresh)
	}
}
