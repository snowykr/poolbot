package bot

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func TestMusicURLIngressBotVerificationNotifiesRequesterAndDeletes(t *testing.T) {
	// Given
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{}, fmt.Errorf("resolve SECRET-BOT-CHECK with yt-dlp for https://www.youtube.com/watch?v=bot-check: %w", youtube.ErrBotVerificationRequired)
	}
	enqueueCalled := false
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		enqueueCalled = true
		return nil
	}
	deleted := ""
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}
	var notice discordMessageSpec
	noticesSent := 0
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		if gotChannelID != channelID {
			t.Fatalf("bot-verification notice channel = %q, want %q", gotChannelID, channelID)
		}
		notice = spec
		noticesSent++
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		t.Fatal("raw URL metadata failure notice must be a short new channel message")
		return nil, nil
	}

	// When
	var result musicURLIngressAdmission
	logs := captureBotLogsAtLevel(t, "info", func() {
		result = b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
			guildID:     "guild-1",
			channelID:   channelID,
			messageID:   "message-1",
			authorID:    "user-1",
			content:     "https://www.youtube.com/watch?v=bot-check",
			messageType: discordMessageTypeDefaultRaw,
		}, nil)
		waitForBackgroundWork(t, b)
	})

	// Then
	if result != musicURLIngressScheduled {
		t.Fatalf("expected bot-verification raw URL ingress to be scheduled, got %v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected bot-verification raw URL message delete, got %q", deleted)
	}
	if enqueueCalled {
		t.Fatal("bot-verification raw URL should not enqueue a music track")
	}
	if len(b.musicPanelRefreshes) != 0 {
		t.Fatalf("bot-verification raw URL ingress refreshes = %+v, want none", b.musicPanelRefreshes)
	}
	if noticesSent != 1 {
		t.Fatalf("bot-verification failure notices sent = %d, want one", noticesSent)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if notice.Content != "<@user-1>" {
		t.Fatalf("bot-verification notice content = %q, want requester mention", notice.Content)
	}
	if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != musicMetadataErrorMessage(youtube.ErrBotVerificationRequired) || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("bot-verification notice = %+v, want canonical error embed", notice)
	}
	for _, forbidden := range []string{"SECRET-BOT-CHECK", "resolve", "yt-dlp", "https://www.youtube.com"} {
		if strings.Contains(notice.Content, forbidden) || strings.Contains(notice.Embeds[0].Description, forbidden) {
			t.Fatalf("bot-verification notice leaked raw/internal detail %q in %+v", forbidden, notice)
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
		`error_class="youtube_bot_verification_required"`,
		`error_source="youtube_metadata"`,
		`error_operation="resolve_metadata"`,
		`error_detail="`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in bot-verification raw URL failure logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{
		"SECRET-BOT-CHECK",
		"resolve SECRET-BOT-CHECK with yt-dlp",
		"yt-dlp",
		"https://www.youtube.com/watch?v=bot-check",
		"bot-check",
	} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("bot-verification raw URL failure logs leaked %q in %q", forbidden, logs)
		}
	}
}
