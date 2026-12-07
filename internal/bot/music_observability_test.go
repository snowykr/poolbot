package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

const testCountryRestrictionMusicErrorMessage = "풀봇 서버가 위치한 국가에서 재생 불가능한 영상입니다."

func TestMusicMetadataErrorMessageReturnsCountryRestrictionCopyWhenWrapped(t *testing.T) {
	err := fmt.Errorf("wrap: %w", youtube.ErrCountryRestricted)

	description := musicMetadataErrorMessage(err)
	if description != testCountryRestrictionMusicErrorMessage {
		t.Fatalf("country-restriction metadata error description = %q, want %q", description, testCountryRestrictionMusicErrorMessage)
	}
}

func TestMusicPanelAdmissionLogsMetadataFailureWithoutRawQuery(t *testing.T) {
	rawQuery := "https://music.youtube.com/playlist?list=SECRET-LIST-ID&si=SECRET"

	logs := captureBotLogsAtLevel(t, "info", func() {
		b := &Bot{}
		b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
			return "voice-1"
		}
		b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
			return nil
		}
		b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
			t.Fatal("metadata failure should not enqueue a music track")
			return nil
		}
		b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			return music.Track{}, fmt.Errorf("yt-dlp metadata: proxy route failed")
		}

		_ = runMusicPanelAdmission(t, b, "guild-1", "user-1", rawQuery)
	})

	for _, want := range []string{
		`event="music_admission"`,
		`action="add_track"`,
		`source="panel_modal"`,
		`outcome="metadata_failure"`,
		`guild_id="guild-1"`,
		`user_id="user-1"`,
		`voice_channel_id="voice-1"`,
		`query_kind="youtube_playlist"`,
		`query_fingerprint="`,
		`duration_ms="`,
		`error_class="youtube_metadata_failure"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{"SECRET-LIST-ID", "si=SECRET", rawQuery} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music failure log leaked raw query detail %q in %q", forbidden, logs)
		}
	}
}

func TestMusicPanelAdmissionLogsMetadataFailureWithoutPathVideoID(t *testing.T) {
	rawQuery := "https://youtu.be/SECRET_ID?list=PUBLIC_CONTEXT"

	logs := captureBotLogsAtLevel(t, "info", func() {
		b := &Bot{}
		b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
			return "voice-1"
		}
		b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
			return nil
		}
		b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
			t.Fatal("metadata failure should not enqueue a music track")
			return nil
		}
		b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			return music.Track{}, fmt.Errorf("yt-dlp metadata: SECRET_ID unavailable")
		}

		_ = runMusicPanelAdmission(t, b, "guild-1", "user-1", rawQuery)
	})

	for _, want := range []string{
		`outcome="metadata_failure"`,
		`query_kind="youtube_url"`,
		`error_class="youtube_metadata_failure"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{"SECRET_ID", rawQuery} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music failure log leaked raw path detail %q in %q", forbidden, logs)
		}
	}
}

func TestMusicPanelAdmissionLogsMetadataFailureWithoutEscapedQueryValue(t *testing.T) {
	rawQuery := "https://music.youtube.com/playlist?list=SECRET%2FID&si=SIDE%20TOKEN"

	logs := captureBotLogsAtLevel(t, "info", func() {
		b := &Bot{}
		b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
			return "voice-1"
		}
		b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
			return nil
		}
		b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
			t.Fatal("metadata failure should not enqueue a music track")
			return nil
		}
		b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			return music.Track{}, fmt.Errorf("yt-dlp metadata: SECRET%%2FID SECRET/ID unavailable")
		}

		_ = runMusicPanelAdmission(t, b, "guild-1", "user-1", rawQuery)
	})

	for _, want := range []string{
		`outcome="metadata_failure"`,
		`query_kind="youtube_playlist"`,
		`error_class="youtube_metadata_failure"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{"SECRET%2FID", "SECRET/ID", "SIDE%20TOKEN", "SIDE TOKEN", rawQuery} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music failure log leaked escaped query detail %q in %q", forbidden, logs)
		}
	}
}

func TestMusicPanelAdmissionReturnsPlaylistSpecificMetadataError(t *testing.T) {
	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("playlist metadata failure should not enqueue a music track")
		return nil
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{}, fmt.Errorf("resolve metadata: %w", youtube.ErrPlaylistURLUnsupported)
	}

	err := runMusicPanelAdmission(t, b, "guild-1", "user-1", "https://music.youtube.com/playlist?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI")
	if err == nil {
		t.Fatal("expected playlist metadata error")
	}
	description := musicAddTrackErrorMessage(err)
	if !strings.Contains(description, "플레이리스트") {
		t.Fatalf("expected playlist-specific error message, got %q", description)
	}
}

func TestMusicPanelAdmissionReturnsBotVerificationMetadataError(t *testing.T) {
	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("bot verification metadata failure should not enqueue a music track")
		return nil
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{}, fmt.Errorf("resolve metadata: %w", youtube.ErrBotVerificationRequired)
	}

	err := runMusicPanelAdmission(t, b, "guild-1", "user-1", "https://www.youtube.com/watch?v=lHPqA88uJaw")
	if err == nil {
		t.Fatal("expected bot verification metadata error")
	}
	description := musicAddTrackErrorMessage(err)
	if !strings.Contains(description, "자동화된 요청") {
		t.Fatalf("expected bot-verification-specific error message, got %q", description)
	}
}

func TestMusicPanelAdmissionReturnsCountryRestrictionMetadataError(t *testing.T) {
	b := &Bot{}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("country-restricted metadata failure should not enqueue a music track")
		return nil
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{}, fmt.Errorf("resolve metadata: %w", youtube.ErrCountryRestricted)
	}

	err := runMusicPanelAdmission(t, b, "guild-1", "user-1", "https://www.youtube.com/watch?v=country-blocked")
	if !errors.Is(err, youtube.ErrCountryRestricted) {
		t.Fatalf("expected country-restricted metadata error, got %v", err)
	}
	description := musicAddTrackErrorMessage(err)
	if description != testCountryRestrictionMusicErrorMessage {
		t.Fatalf("admission error description = %q, want %q", description, testCountryRestrictionMusicErrorMessage)
	}
}

func TestMusicPanelAdmissionLogsNonMetadataFailures(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "info", func() {
		unconfigured := &Bot{}
		_ = runMusicPanelAdmission(t, unconfigured, "guild-1", "user-1", "lofi")

		policyRejected := &Bot{}
		policyRejected.enqueueMusicTrackFn = func(context.Context, string, music.Track) error { return nil }
		policyRejected.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			return music.Track{URL: "https://www.youtube.com/watch?v=live", Title: "live", IsLive: true}, nil
		}
		_ = runMusicPanelAdmission(t, policyRejected, "guild-1", "user-1", "lofi live")

		enqueueFailed := &Bot{}
		enqueueFailed.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
			return errors.New("queue write failed")
		}
		enqueueFailed.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			return music.Track{URL: "https://www.youtube.com/watch?v=ok", Title: "ok"}, nil
		}
		_ = runMusicPanelAdmission(t, enqueueFailed, "guild-1", "user-1", "lofi ok")
	})

	for _, want := range []string{
		`outcome="admission_rejected"`,
		`error_class="music_discord_token_unconfigured"`,
		`outcome="policy_rejected"`,
		`error_class="music_live_track_unsupported"`,
		`outcome="enqueue_failure"`,
		`error_class="music_error"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
}

func TestMusicPanelAdmissionLogsSafeDiagnosticForMetadataFailure(t *testing.T) {
	rawQuery := "https://music.youtube.com/playlist?list=SECRET-LIST-ID&si=SIDE%20TOKEN"
	rawDetail := strings.Join([]string{
		"yt-dlp metadata failed: proxy route failed status 400",
		"https://music.youtube.com/watch?v=SECRET_ID&token=SIDE TOKEN",
		"/tmp/poolbot/cookies.txt",
		"title=private song title",
		"proxy=http://token@proxy.local:8080",
	}, " ")

	logs := captureBotLogsAtLevel(t, "info", func() {
		b := &Bot{}
		b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
			return "voice-1"
		}
		b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			return music.Track{}, testMusicSafeDiagnosticError{
				message:     "yt-dlp metadata command failed",
				safeDetail:  rawDetail,
				fingerprint: "sha256:0123456789abcdef",
			}
		}
		b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
			t.Fatal("metadata failure should not enqueue a music track")
			return nil
		}

		_ = runMusicPanelAdmission(t, b, "guild-1", "user-1", rawQuery)
	})

	for _, want := range []string{
		`event="music_admission"`,
		`outcome="metadata_failure"`,
		`error_class="youtube_metadata_failure"`,
		`error_detail="`,
		`proxy route failed`,
		`status 400`,
		`error_status="400"`,
		`error_fingerprint="sha256:0123456789abcdef"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{
		"SECRET-LIST-ID",
		"SECRET_ID",
		"SIDE TOKEN",
		"private song title",
		"token@proxy",
		"/tmp/poolbot",
		"https://music.youtube.com",
		"https://youtu.be",
		rawQuery,
	} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music safe diagnostic log leaked %q in %q", forbidden, logs)
		}
	}
}

func TestMusicSearchLogsSafeDiagnosticForProviderFailure(t *testing.T) {
	rawQuery := "private song title"

	logs := captureBotLogsAtLevel(t, "info", func() {
		b := &Bot{}
		b.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) {
			return nil, testMusicSafeDiagnosticError{
				message:     "yt-dlp metadata search command failed",
				safeDetail:  "metadata search failed: proxy route failed status 429 for title=private song title token=SECRET",
				fingerprint: "sha256:searchfailure",
			}
		}
		_, _ = b.searchMusicTracksWithStats(context.Background(), musicSearchRequest{
			GuildID: "guild-1",
			UserID:  "user-1",
			Query:   rawQuery,
			Source:  "panel_modal",
		})
	})

	for _, want := range []string{
		`event="music_search"`,
		`outcome="search_failure"`,
		`error_class="youtube_metadata_failure"`,
		`error_detail="`,
		`proxy route failed`,
		`error_status="429"`,
		`error_fingerprint="sha256:searchfailure"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{"private song title", "token=SECRET"} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music search log leaked %q in %q", forbidden, logs)
		}
	}
}

func TestMusicSessionLogsSafeDiagnosticForPlaybackFailure(t *testing.T) {
	event := music.SessionLogEvent{
		Event:          "music_session",
		Action:         "play_track",
		Outcome:        "failure",
		Reason:         "playback_error",
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		QueueItemID:    "queue-1",
		TrackTitle:     "private song title",
		TrackURL:       "https://youtu.be/SECRET_ID?token=SIDE%20TOKEN",
		Error: testMusicSafeDiagnosticError{
			message:     "stream read failed",
			safeDetail:  "stream read failed: proxy route failed status 502 at /tmp/poolbot/stream title=private song title",
			fingerprint: "sha256:sessionfailure",
		},
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		logMusicSessionEvent(event)
	})

	for _, want := range []string{
		`event="music_session"`,
		`action="play_track"`,
		`error_class="music_stream_failure"`,
		`error_detail="`,
		`proxy route failed`,
		`error_status="502"`,
		`error_fingerprint="sha256:sessionfailure"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{"SECRET_ID", "SIDE TOKEN", "private song title", "/tmp/poolbot", "track_title="} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music session log leaked %q in %q", forbidden, logs)
		}
	}
}

func TestMusicURLIngressLogsSafeDiagnosticForAddFailure(t *testing.T) {
	channelID := "music-text"
	rawQuery := "https://youtu.be/SECRET_ID?token=SIDE%20TOKEN"
	logs := captureBotLogsAtLevel(t, "info", func() {
		b := newTestBot()
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}, nil
		}
		b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
		b.runtime = newDiscordRuntime(&discordSession{})
		b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			return music.Track{}, testMusicSafeDiagnosticError{
				message:     "yt-dlp metadata command failed",
				safeDetail:  "metadata failed: proxy route failed status 403 title=private song title token=SECRET",
				fingerprint: "sha256:urlingress",
			}
		}
		b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
			t.Fatal("URL ingress metadata failure should not enqueue a music track")
			return nil
		}
		testRuntimeSession(b.runtime).ChannelMessageDeleteFn = func(string, string) error { return nil }

		admission := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
			guildID:   "guild-1",
			channelID: channelID,
			messageID: "message-1",
			authorID:  "user-1",
			content:   rawQuery,
		}, nil)
		waitForBackgroundWork(t, b)
		if admission != musicURLIngressScheduled {
			t.Fatalf("URL ingress admission = %v, want scheduled", admission)
		}
	})

	for _, want := range []string{
		`event="music_url_ingress"`,
		`outcome="failed"`,
		`error_class="youtube_metadata_failure"`,
		`error_detail="`,
		`proxy route failed`,
		`error_status="403"`,
		`error_fingerprint="sha256:urlingress"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{"SECRET_ID", "SIDE TOKEN", "private song title", rawQuery} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music URL ingress log leaked %q in %q", forbidden, logs)
		}
	}
}

func TestMusicPanelLogsSafeDiagnosticForInteractionFailure(t *testing.T) {
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "music-text",
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	session := &musicPanelSearchSession{
		id:             "session-1",
		panelMessageID: "panel-1",
		messageID:      "message-1",
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		(&Bot{}).logMusicPanelInteractionFailure("keyword_change_followup", handle, session, testMusicSafeDiagnosticError{
			message:     "discord followup send failed",
			safeDetail:  "discord followup failed: proxy route failed status 500 token=SECRET path=/tmp/poolbot/private",
			fingerprint: "sha256:panelfailure",
		})
	})

	for _, want := range []string{
		`event="music_panel"`,
		`action="keyword_change_followup"`,
		`error_class="music_error"`,
		`error_detail="`,
		`proxy route failed`,
		`error_status="500"`,
		`error_fingerprint="sha256:panelfailure"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	for _, forbidden := range []string{"token=SECRET", "/tmp/poolbot"} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music panel log leaked %q in %q", forbidden, logs)
		}
	}
}

type testMusicSafeDiagnosticError struct {
	message     string
	safeDetail  string
	fingerprint string
}

func (e testMusicSafeDiagnosticError) Error() string {
	return e.message
}

func (e testMusicSafeDiagnosticError) SafeDetail() string {
	return e.safeDetail
}

func (e testMusicSafeDiagnosticError) Fingerprint() string {
	return e.fingerprint
}

func TestMusicQueryLogKindKeepsYoutuBeVideoWithPlaylistContextAsURL(t *testing.T) {
	got := musicQueryLogKind("https://youtu.be/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI")
	if got != "youtube_url" {
		t.Fatalf("musicQueryLogKind = %q, want youtube_url", got)
	}
}

func TestMusicQueryLogKindKeepsSingleVideoPathsWithPlaylistContextAsURL(t *testing.T) {
	tests := []string{
		"https://www.youtube.com/shorts/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://www.youtube.com/live/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://www.youtube.com/embed/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://www.youtube.com/v/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
	}

	for _, query := range tests {
		t.Run(query, func(t *testing.T) {
			got := musicQueryLogKind(query)
			if got != "youtube_url" {
				t.Fatalf("musicQueryLogKind = %q, want youtube_url", got)
			}
		})
	}
}

func TestMusicQueryLogKindKeepsPlaylistEmbedWithPlaylistContextAsPlaylist(t *testing.T) {
	got := musicQueryLogKind("https://www.youtube.com/embed/videoseries?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI")
	if got != "youtube_playlist" {
		t.Fatalf("musicQueryLogKind = %q, want youtube_playlist", got)
	}
}
