package bot

import (
	"context"
	"errors"
	"strings"
	"testing"

	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func TestMusicURLIngressNotifiesRequester_whenAuthorMissingVoice(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("missing voice raw URL must not resolve metadata")
		return music.Track{}, nil
	}
	deleted := ""
	var notice discordMessageSpec
	var calls []string
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		calls = append(calls, "delete")
		deleted = messageID
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		if gotChannelID != channelID {
			t.Fatalf("missing-voice notice channel = %q, want %q", gotChannelID, channelID)
		}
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
		t.Fatalf("expected missing-voice URL to be scheduled, got %v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected missing-voice URL message delete, got %q", deleted)
	}
	if len(calls) != 2 || calls[0] != "notice" || calls[1] != "delete" {
		t.Fatalf("missing-voice calls = %+v, want notice before delete", calls)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if notice.Content != "<@user-1>" {
		t.Fatalf("missing-voice notice content = %q, want requester mention", notice.Content)
	}
	if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != musicPanelMissingVoiceMessage || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("missing-voice notice = %+v, want canonical error embed", notice)
	}
}

func TestMusicURLIngressNotifiesRequester_whenAdmissionFails(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}
	deleted := ""
	var notice discordMessageSpec
	var calls []string
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		calls = append(calls, "delete")
		deleted = messageID
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		if gotChannelID != channelID {
			t.Fatalf("admission-failure notice channel = %q, want %q", gotChannelID, channelID)
		}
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
		t.Fatalf("expected admission-failure URL to be scheduled, got %v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected admission-failure URL message delete, got %q", deleted)
	}
	if len(calls) != 2 || calls[0] != "notice" || calls[1] != "delete" {
		t.Fatalf("admission-failure calls = %+v, want notice before delete", calls)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if notice.Content != "<@user-1>" {
		t.Fatalf("admission-failure notice content = %q, want requester mention", notice.Content)
	}
	if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != musicAdmissionErrorMessage(music.ErrQueueFull) || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("admission-failure notice = %+v, want canonical error embed", notice)
	}
}

func requireMusicURLNoticeExpiry(t *testing.T, fixture *panelFailureNoticeFixture, channelID string) models.MessageExpiry {
	t.Helper()
	if len(fixture.expiries) != 1 {
		t.Fatalf("notice expiries = %+v, want exactly one", fixture.expiries)
	}
	row := fixture.expiries[0]
	createdAt := normalizeTimestamp(panelNoticeTestCreatedAt)
	expiresAt := createdAt.Add(musicURLIngressNoticeTTL)
	if row.GuildID != "guild-1" || row.ChannelID != channelID || row.MessageID != snowflakeID(createdAt) ||
		row.Source != models.MessageExpirySourceMusicURLNotice || row.ConfigGeneration != 1 ||
		!row.CreatedAt.Equal(createdAt) || !row.ExpiresAt.Equal(expiresAt) || !row.AvailableAt.Equal(expiresAt) {
		t.Fatalf("notice expiry = %+v, want matching guild/channel/message, music generation 1 and cleanup-config-independent TTL %v", row, musicURLIngressNoticeTTL)
	}
	return row
}

func TestMusicURLIngressNotifiesRequester_whenQueuedRawURLPlaybackFails(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("music URL playback failure notice TTL must not depend on cleanup channel config")
		return nil, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "raw url track"}, nil
	}
	var queued music.Track
	b.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
		queued = track
		return nil
	}
	b.suppressNextMusicPanelRefresh("guild-1")
	var originalDeletes int
	var notices []discordMessageSpec
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(gotChannelID, messageID string) error {
		if gotChannelID != channelID || messageID != "message-1" {
			t.Errorf("inline delete = %s/%s, want only the original URL message", gotChannelID, messageID)
		}
		originalDeletes++
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		if gotChannelID != channelID {
			t.Errorf("playback-failure notice channel = %q, want %q", gotChannelID, channelID)
		}
		notices = append(notices, spec)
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
		t.Fatalf("expected queued raw URL to be scheduled, got %v", result)
	}
	if queued.QueueItemID == "" {
		t.Fatalf("queued raw URL track queue item id = %q, want generated id", queued.QueueItemID)
	}
	if originalDeletes != 1 || len(notices) != 0 || len(noticeFixture.expiries) != 0 {
		t.Fatalf("successful enqueue: original deletes=%d notices=%d expiries=%d, want only one source delete", originalDeletes, len(notices), len(noticeFixture.expiries))
	}

	failure := music.SessionLogEvent{
		GuildID:       queued.GuildID,
		RequestedByID: queued.RequestedByID,
		TrackURL:      queued.URL,
		QueueItemID:   queued.QueueItemID,
		Error:         youtube.ErrBotVerificationRequired,
	}
	b.notifyMusicPlaybackFailure(failure)
	b.notifyMusicPlaybackFailure(failure)
	waitForBackgroundWork(t, b)

	if len(notices) != 1 {
		t.Fatalf("playback notices = %d, want exactly one across repeated failure events", len(notices))
	}
	playbackNotice := notices[0]
	if playbackNotice.Content != "<@user-1>" {
		t.Fatalf("playback-failure notice content = %q, want requester mention", playbackNotice.Content)
	}
	if playbackNotice.Ephemeral {
		t.Fatal("raw URL playback-failure channel notice must not be ephemeral")
	}
	wantDescription := "재생 실패: 선택한 곡\n실패 이유: " + musicPlaybackFailureReasonMessage(youtube.ErrBotVerificationRequired, queued.URL)
	if len(playbackNotice.Embeds) != 1 || playbackNotice.Embeds[0].Title != "❌ 오류" || playbackNotice.Embeds[0].Description != wantDescription || playbackNotice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("playback-failure notice = %+v, want canonical channel error embed", playbackNotice)
	}
	row := requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	lease := "playback-notice-lease"
	row.ID, row.LeaseToken = 1, &lease
	wireNoopExpiryWorkerProcessingHooks(b)
	var noticeDeletes, finalized int
	b.deleteSingleMessageFn = func(gotChannelID, messageID string) error {
		if gotChannelID != channelID || messageID != row.MessageID {
			t.Fatalf("expiry delete = %s/%s, want %s/%s", gotChannelID, messageID, channelID, row.MessageID)
		}
		noticeDeletes++
		return nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		if len(rows) != 1 || rows[0] != &row {
			t.Fatalf("finalized expiries = %+v, want only the claimed playback notice", rows)
		}
		finalized++
		return 1, nil
	}
	if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{&row}); err != nil {
		t.Fatal(err)
	}
	if noticeDeletes != 1 || finalized != 1 {
		t.Fatalf("playback notice deletes=%d finalized=%d, want one each", noticeDeletes, finalized)
	}
}

func TestMusicURLIngressDeletesOriginalMessage_whenFailureNoticeCannotBeSent(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	var calls []string
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		calls = append(calls, "delete:"+messageID)
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(string, discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		return nil, errors.New("send failed")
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
		t.Fatalf("expected missing-voice URL to remain scheduled, got %v", result)
	}
	if len(calls) != 2 || calls[0] != "notice" || calls[1] != "delete:message-1" || len(noticeFixture.expiries) != 0 {
		t.Fatalf("failed notice calls=%v expiries=%d, want one attempted POST then source delete, with no expiry", calls, len(noticeFixture.expiries))
	}
}

func TestMusicURLIngressNoticeHidesOperationalConfigIdentifier_whenMusicTokenUnconfigured(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("unconfigured music runtime must fail before resolving metadata")
		return music.Track{}, nil
	}
	var notice discordMessageSpec
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(string, string) error { return nil }
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(_ string, spec discordMessageSpec) (*discordMessage, error) {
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
		t.Fatalf("expected unconfigured-runtime URL to be scheduled, got %v", result)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if len(notice.Embeds) != 1 {
		t.Fatalf("expected one operational fallback notice embed, got %+v", notice)
	}
	if notice.Embeds[0].Description != "음악 재생 봇이 아직 준비 중입니다. 잠시 후 다시 시도해 주세요." {
		t.Fatalf("operational fallback notice = %q, want public-safe retry guidance", notice.Embeds[0].Description)
	}
	if strings.Contains(notice.Embeds[0].Description, "MUSIC_DISCORD_TOKEN") {
		t.Fatalf("operational fallback notice leaked config identifier: %+v", notice)
	}
}

func TestMusicURLIngressNoticeHidesInternalFailureDetails_whenUnexpectedAdmissionError(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return errors.New("queue write failed: token SECRET raw https://youtu.be/track")
	}
	var notice discordMessageSpec
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(string, string) error { return nil }
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(_ string, spec discordMessageSpec) (*discordMessage, error) {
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
		t.Fatalf("expected unexpected-admission-error URL to be scheduled, got %v", result)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if len(notice.Embeds) != 1 || notice.Embeds[0].Description != "노래를 대기열에 추가하지 못했습니다. 잠시 후 다시 시도해 주세요." {
		t.Fatalf("unexpected-admission-error notice = %+v, want public-safe generic guidance", notice)
	}
	for _, forbidden := range []string{"queue write failed", "SECRET", "https://youtu.be/track"} {
		if strings.Contains(notice.Content, forbidden) || strings.Contains(notice.Embeds[0].Description, forbidden) {
			t.Fatalf("unexpected-admission-error notice leaked %q in %+v", forbidden, notice)
		}
	}
}
