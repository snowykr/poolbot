package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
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

func TestHandleMusicURLMessageIngressNonCandidatesRemainOrdinary(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*musicURLMessageHandle)
	}{
		{name: "ordinary text", change: func(handle *musicURLMessageHandle) { handle.content = "일반 채팅" }},
		{name: "other URL", change: func(handle *musicURLMessageHandle) { handle.content = "https://example.com/track" }},
		{name: "URL with text", change: func(handle *musicURLMessageHandle) { handle.content += " extra" }},
		{name: "missing guild", change: func(handle *musicURLMessageHandle) { handle.guildID = "" }},
		{name: "missing channel", change: func(handle *musicURLMessageHandle) { handle.channelID = "" }},
		{name: "missing message", change: func(handle *musicURLMessageHandle) { handle.messageID = "" }},
		{name: "missing author", change: func(handle *musicURLMessageHandle) { handle.authorID = "" }},
		{name: "bot author", change: func(handle *musicURLMessageHandle) { handle.authorIsBot = true }},
		{name: "webhook", change: func(handle *musicURLMessageHandle) { handle.webhookID = "webhook-1" }},
		{name: "system message", change: func(handle *musicURLMessageHandle) { handle.messageType = discordMessageTypeDefaultRaw + 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := &Bot{}
			configLookups, continuations := 0, 0
			b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
				configLookups++
				return nil, nil
			}
			handle := musicURLMessageHandle{
				guildID: "guild-1", channelID: "channel-1", messageID: "message-1", authorID: "user-1",
				content: "https://youtu.be/track", messageType: discordMessageTypeDefaultRaw,
			}
			test.change(&handle)
			admission := b.handleMusicURLMessageIngressHandle(handle, func(*models.MusicChannel, bool) { continuations++ })
			waitForBackgroundWork(t, b)
			if admission != musicURLIngressNotCandidate || configLookups != 0 || continuations != 0 {
				t.Fatalf("noncandidate admission=%v config lookups=%d continuations=%d, want NotCandidate/0/0 for caller-owned ordinary routing", admission, configLookups, continuations)
			}
		})
	}
}

func TestHandleMusicURLMessageIngressSchedulesAddsAndDeletes(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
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

	completions := make(chan bool, 2)
	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://www.youtube.com/watch?v=track",
		messageType: discordMessageTypeDefaultRaw,
	}, func(_ *models.MusicChannel, nonMusic bool) { completions <- nonMusic })
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected URL message to be scheduled, got %+v", result)
	}
	if got := len(completions); got != 1 {
		t.Fatalf("matching music URL completions = %d, want exactly one", got)
	}
	if nonMusic := <-completions; nonMusic {
		t.Fatal("matching music URL completed as nonmusic, want consumed routing")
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

func TestHandleMusicURLMessageIngressSchedulesMissingVoiceAndDeletes(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("missing voice must not resolve metadata")
		return music.Track{}, nil
	}
	deleted := ""
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}
	var notice discordMessageSpec
	installMusicURLNoticeTestRuntime(t, b, channelID, func(_ string, spec discordMessageSpec) (*discordMessage, error) {
		notice = spec
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected missing-voice URL to be scheduled, got %+v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected URL message delete after missing voice, got %q", deleted)
	}
	if notice.Content != "<@user-1>" {
		t.Fatalf("missing-voice notice content = %q, want requester mention", notice.Content)
	}
}

func TestHandleMusicURLMessageIngressAdmissionFailureDeletes(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}
	deleted := ""
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}
	installMusicURLNoticeTestRuntime(t, b, channelID, func(string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected failed admission URL to be scheduled, got %+v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected URL message delete after admission failure, got %q", deleted)
	}
}

func TestMusicURLIngressCountryRestrictionNotifiesRequesterAndDeletes(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{}, fmt.Errorf("resolve %s: %w", req.Query, youtube.ErrCountryRestricted)
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("country-restricted raw URL should not enqueue a music track")
		return nil
	}
	deleted := ""
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}
	var notice discordMessageSpec
	installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		if gotChannelID != channelID {
			t.Fatalf("country-restriction notice channel = %q, want %q", gotChannelID, channelID)
		}
		notice = spec
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		t.Fatal("raw URL metadata failure notice must be a short new channel message")
		return nil, nil
	}

	var result musicURLIngressAdmission
	logs := captureBotLogsAtLevel(t, "info", func() {
		result = b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
			guildID:     "guild-1",
			channelID:   channelID,
			messageID:   "message-1",
			authorID:    "user-1",
			content:     "https://www.youtube.com/watch?v=country-blocked",
			messageType: discordMessageTypeDefaultRaw,
		}, nil)
		waitForBackgroundWork(t, b)
	})

	if result != musicURLIngressScheduled {
		t.Fatalf("expected failed raw URL ingress to be scheduled, got %+v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected failed raw URL message delete, got %q", deleted)
	}
	if len(b.musicPanelRefreshes) != 0 {
		t.Fatalf("failed raw URL ingress refreshes = %+v, want none", b.musicPanelRefreshes)
	}
	if notice.Content != "<@user-1>" {
		t.Fatalf("country-restriction notice content = %q, want requester mention", notice.Content)
	}
	if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != musicCountryRestrictedMessage || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("country-restriction notice = %+v, want canonical error embed", notice)
	}
	t.Logf("country_restriction_notice=%s", notice.Embeds[0].Description)
	for _, forbidden := range []string{"country-blocked", "youtube country restricted", "resolve ", "yt-dlp", "https://www.youtube.com"} {
		if strings.Contains(notice.Content, forbidden) || strings.Contains(notice.Embeds[0].Description, forbidden) {
			t.Fatalf("country-restriction notice leaked raw/internal detail %q in %+v", forbidden, notice)
		}
	}
	for _, want := range []string{
		`event="music_url_ingress"`,
		`action="add_track"`,
		`outcome="failed"`,
		`guild_id="guild-1"`,
		`channel_id="music-text"`,
		`message_id="message-1"`,
		`user_id="user-1"`,
		`error_class="youtube_country_restricted"`,
		`error_source="youtube_metadata"`,
		`error_operation="resolve_metadata"`,
		`error_detail="resolve <redacted>: youtube country restricted"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in raw URL failure logs %q", want, logs)
		}
	}
}

func TestMusicURLIngressUnplayableURLNotifiesRequesterAndDeletes(t *testing.T) {
	tests := []struct {
		name        string
		content     string
		resolveErr  error
		wantMessage string
		forbidden   []string
	}{
		{
			name:        "playlist",
			content:     "https://www.youtube.com/playlist?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
			resolveErr:  fmt.Errorf("resolve playlist SECRET-LIST-ID: %w", youtube.ErrPlaylistURLUnsupported),
			wantMessage: "플레이리스트 링크는 아직 지원하지 않습니다. 단일 영상 URL이나 검색어를 입력해 주세요.",
			forbidden:   []string{"SECRET-LIST-ID", "resolve ", "yt-dlp", "https://www.youtube.com"},
		},
		{
			name:        "live",
			content:     "https://www.youtube.com/watch?v=live-video",
			resolveErr:  fmt.Errorf("policy rejected live-video: %w", errMusicLiveTrackUnsupported),
			wantMessage: "라이브 음악은 재생할 수 없습니다.",
			forbidden:   []string{"live-video", "policy rejected", "yt-dlp", "https://www.youtube.com"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			channelID := "music-text"
			b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
			b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
				return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
			}
			b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
			b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
				return music.Track{}, tt.resolveErr
			}
			b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
				t.Fatalf("%s raw URL should not enqueue a music track", tt.name)
				return nil
			}
			deleted := ""
			session := testRuntimeSession(b.runtime)
			session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
				deleted = messageID
				return nil
			}
			var notice discordMessageSpec
			installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
				if gotChannelID != channelID {
					t.Fatalf("%s notice channel = %q, want %q", tt.name, gotChannelID, channelID)
				}
				notice = spec
				return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
			})

			result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
				guildID:     "guild-1",
				channelID:   channelID,
				messageID:   "message-1",
				authorID:    "user-1",
				content:     tt.content,
				messageType: discordMessageTypeDefaultRaw,
			}, nil)
			waitForBackgroundWork(t, b)

			if result != musicURLIngressScheduled {
				t.Fatalf("expected %s raw URL ingress to be scheduled, got %+v", tt.name, result)
			}
			if deleted != "message-1" {
				t.Fatalf("expected %s raw URL message delete, got %q", tt.name, deleted)
			}
			if notice.Content != "<@user-1>" {
				t.Fatalf("%s notice content = %q, want requester mention", tt.name, notice.Content)
			}
			if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != tt.wantMessage || notice.Embeds[0].Color != musicCommandErrorColor {
				t.Fatalf("%s notice = %+v, want canonical error embed", tt.name, notice)
			}
			for _, forbidden := range tt.forbidden {
				if strings.Contains(notice.Content, forbidden) || strings.Contains(notice.Embeds[0].Description, forbidden) {
					t.Fatalf("%s notice leaked raw/internal detail %q in %+v", tt.name, forbidden, notice)
				}
			}
		})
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
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected URL admission to remain scheduled despite unknown-message delete, got %+v", result)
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

	waitForBackgroundWork(t, b)
	b.musicPanelRefreshesMux.Lock()
	defer b.musicPanelRefreshesMux.Unlock()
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

	waitForBackgroundWork(t, b)
	b.musicPanelRefreshesMux.Lock()
	defer b.musicPanelRefreshesMux.Unlock()
	refresh := b.musicPanelRefreshes["guild-1"]
	if refresh == nil || refresh.recreateToken != 1 || refresh.ordinaryToken != 0 {
		t.Fatalf("music-channel non-URL text refresh = %+v, want one recreate", refresh)
	}
}
