package bot

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func TestMusicURLIngressNotifiesRequester_whenAuthorMissingVoice(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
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
	session.CreateChannelMessageFn = func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		if gotChannelID != channelID {
			t.Fatalf("missing-voice notice channel = %q, want %q", gotChannelID, channelID)
		}
		notice = spec
		return &discordMessage{ID: "notice-1"}, nil
	}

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
	var notice discordMessageSpec
	var calls []string
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		calls = append(calls, "delete")
		deleted = messageID
		return nil
	}
	session.CreateChannelMessageFn = func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		if gotChannelID != channelID {
			t.Fatalf("admission-failure notice channel = %q, want %q", gotChannelID, channelID)
		}
		notice = spec
		return &discordMessage{ID: "notice-1"}, nil
	}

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
	if notice.Content != "<@user-1>" {
		t.Fatalf("admission-failure notice content = %q, want requester mention", notice.Content)
	}
	if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != musicAdmissionErrorMessage(music.ErrQueueFull) || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("admission-failure notice = %+v, want canonical error embed", notice)
	}
}

func TestMusicURLIngressNoticeExpiryPersistsDedicatedRowWithoutTimerConfig(t *testing.T) {
	noticeCreatedAt := time.Date(2026, time.July, 7, 9, 30, 0, 123000000, time.UTC)
	noticeID := snowflakeID(noticeCreatedAt)
	b := newTestBot()
	defer b.lifecycleCancel()

	var captured *models.MessageExpiry
	b.upsertMessageExpiryFn = func(expiry *models.MessageExpiry) error {
		if expiry == nil {
			t.Fatal("expected notice expiry payload")
		}
		copied := *expiry
		captured = &copied
		return nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("music URL notice expiry must not depend on cleanup channel config")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		<-ctx.Done()
		return false
	}

	b.scheduleMusicNoticeDelete(t.Context(), "guild-1", "music-text", noticeID, musicURLIngressNoticeTTL, database.CleanupTopologyVersion{})

	if captured == nil {
		t.Fatal("expected music URL notice expiry to be persisted")
	}
	if captured.GuildID != "guild-1" || captured.ChannelID != "music-text" || captured.MessageID != noticeID {
		t.Fatalf("unexpected notice expiry identity: %+v", captured)
	}
	if captured.Source != models.MessageExpirySourceMusicURLNotice {
		t.Fatalf("expected music URL notice source, got %+v", captured)
	}
	expectedCreatedAt := normalizeTimestamp(noticeCreatedAt)
	if !captured.CreatedAt.Equal(expectedCreatedAt) {
		t.Fatalf("expected notice created_at %v, got %+v", expectedCreatedAt, captured)
	}
	expectedExpiresAt := expectedCreatedAt.Add(musicURLIngressNoticeTTL)
	if !captured.ExpiresAt.Equal(expectedExpiresAt) {
		t.Fatalf("expected notice expires_at %v, got %+v", expectedExpiresAt, captured)
	}
	if !captured.AvailableAt.Equal(expectedExpiresAt) {
		t.Fatalf("expected notice available_at %v, got %+v", expectedExpiresAt, captured)
	}
	if captured.ConfigGeneration != 0 {
		t.Fatalf("expected config generation 0 for config-independent notice, got %+v", captured)
	}
}

func TestMusicURLIngressNotifiesRequester_whenQueuedRawURLPlaybackFails(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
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
	var callsMux sync.Mutex
	var calls []string
	playbackNoticeCh := make(chan discordMessageSpec, 1)
	noticeTTLCh := make(chan time.Duration, 1)
	noticeDeleteCh := make(chan struct{}, 1)
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		select {
		case noticeTTLCh <- delay:
		default:
		}
		return true
	}
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		callsMux.Lock()
		defer callsMux.Unlock()
		calls = append(calls, "delete:"+messageID)
		if messageID == "notice-1" {
			select {
			case noticeDeleteCh <- struct{}{}:
			default:
			}
		}
		return nil
	}
	session.CreateChannelMessageFn = func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		callsMux.Lock()
		calls = append(calls, "notice")
		callsMux.Unlock()
		if gotChannelID != channelID {
			t.Fatalf("playback-failure notice channel = %q, want %q", gotChannelID, channelID)
		}
		if spec.Content == "<@user-1>" {
			select {
			case playbackNoticeCh <- spec:
			default:
			}
		}
		return &discordMessage{ID: "notice-1"}, nil
	}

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
	callsMux.Lock()
	deletedOriginal := false
	for _, call := range calls {
		if call == "delete:message-1" {
			deletedOriginal = true
		}
	}
	callsMux.Unlock()
	if !deletedOriginal {
		t.Fatal("expected original raw URL message to be deleted after successful enqueue")
	}

	b.notifyMusicPlaybackFailure(music.SessionLogEvent{
		GuildID:       queued.GuildID,
		RequestedByID: queued.RequestedByID,
		TrackURL:      queued.URL,
		QueueItemID:   queued.QueueItemID,
		Error:         youtube.ErrBotVerificationRequired,
	})

	var playbackNotice discordMessageSpec
	select {
	case playbackNotice = <-playbackNoticeCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for raw URL playback-failure notice")
	}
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
	select {
	case ttl := <-noticeTTLCh:
		if ttl != musicURLIngressNoticeTTL {
			t.Fatalf("playback-failure notice TTL = %v, want %v", ttl, musicURLIngressNoticeTTL)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for raw URL playback-failure notice TTL scheduling")
	}
	select {
	case <-noticeDeleteCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for raw URL playback-failure notice delete")
	}
}

func TestMusicURLIngressNoticeDeleteIgnoresUnknownMessage(t *testing.T) {
	deleteErr := errors.New("unknown message")
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	session := testRuntimeSession(b.runtime)
	deleted := make(chan string, 1)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted <- messageID
		return deleteErr
	}
	session.ClassifyMessageRESTErrorFn = func(err error) discordMessageRESTErrorKind {
		if errors.Is(err, deleteErr) {
			return discordMessageRESTErrorUnknownMessage
		}
		return discordMessageRESTErrorOther
	}

	b.deleteMusicNoticeMessage("guild-1", "music-text", "notice-1")

	select {
	case got := <-deleted:
		if got != "notice-1" {
			t.Fatalf("deleted notice id = %q, want notice-1", got)
		}
	default:
		t.Fatal("expected notice delete to be attempted")
	}
}

func TestMusicURLIngressNoticeDeleteStopsAfterLifecycleCancel(t *testing.T) {
	b := newTestBot()
	b.runtime = newDiscordRuntime(&discordSession{})
	waitStarted := make(chan struct{}, 1)
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(string, string) error {
		t.Fatal("cancelled lifecycle must not delete scheduled music notice")
		return nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != musicURLIngressNoticeTTL {
			t.Fatalf("notice TTL delay = %v, want %v", delay, musicURLIngressNoticeTTL)
		}
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	b.scheduleMusicNoticeDelete(b.musicCommandContext(), "guild-1", "music-text", "notice-1", musicURLIngressNoticeTTL, database.CleanupTopologyVersion{})
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for notice delete scheduler to wait on lifecycle context")
	}
	b.lifecycleCancel()
}

func TestMusicNoticeStaleExpiryDoesNotScheduleFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		writes := 0
		b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
			writes++
			return database.ErrCleanupTopologyChanged
		}
		b.cleanupWaitFn = func(context.Context, time.Duration) bool {
			t.Error("stale expiry reached the in-memory delete scheduler")
			return false
		}
		noticeID := snowflakeID(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))
		b.scheduleMusicNoticeDelete(b.musicCommandContext(), "guild-1", "music-text", noticeID, musicURLIngressNoticeTTL, database.CleanupTopologyVersion{Guild: 1})
		synctest.Wait()
		if writes != 1 {
			t.Fatalf("expiry writes = %d, want one guarded attempt", writes)
		}
	})
}

func TestMusicURLIngressDeletesOriginalMessage_whenFailureNoticeCannotBeSent(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	deleted := ""
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
		return nil, errors.New("send failed")
	}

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
	if deleted != "message-1" {
		t.Fatalf("expected original raw URL message delete after notice send failure, got %q", deleted)
	}
}

func TestMusicURLIngressNoticeHidesOperationalConfigIdentifier_whenMusicTokenUnconfigured(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("unconfigured music runtime must fail before resolving metadata")
		return music.Track{}, nil
	}
	var notice discordMessageSpec
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(string, string) error { return nil }
	session.CreateChannelMessageFn = func(_ string, spec discordMessageSpec) (*discordMessage, error) {
		notice = spec
		return &discordMessage{ID: "notice-1"}, nil
	}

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
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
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
	session.CreateChannelMessageFn = func(_ string, spec discordMessageSpec) (*discordMessage, error) {
		notice = spec
		return &discordMessage{ID: "notice-1"}, nil
	}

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
	if len(notice.Embeds) != 1 || notice.Embeds[0].Description != "노래를 대기열에 추가하지 못했습니다. 잠시 후 다시 시도해 주세요." {
		t.Fatalf("unexpected-admission-error notice = %+v, want public-safe generic guidance", notice)
	}
	for _, forbidden := range []string{"queue write failed", "SECRET", "https://youtu.be/track"} {
		if strings.Contains(notice.Content, forbidden) || strings.Contains(notice.Embeds[0].Description, forbidden) {
			t.Fatalf("unexpected-admission-error notice leaked %q in %+v", forbidden, notice)
		}
	}
}
