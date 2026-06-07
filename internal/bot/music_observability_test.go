package bot

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func TestMusicCommandPlayLogsMetadataFailureWithoutRawQuery(t *testing.T) {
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

		runMusicPlayCommand(t, b, "guild-1", "user-1", rawQuery)
	})

	for _, want := range []string{
		`event="music_command"`,
		`action="play"`,
		`outcome="metadata_failure"`,
		`guild_id="guild-1"`,
		`user_id="user-1"`,
		`voice_channel_id="voice-1"`,
		`query_kind="youtube_playlist"`,
		`query_fingerprint="`,
		`duration_ms="`,
		`error="yt-dlp metadata: proxy route failed"`,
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

func TestMusicCommandPlayLogsMetadataFailureWithoutPathVideoID(t *testing.T) {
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

		runMusicPlayCommand(t, b, "guild-1", "user-1", rawQuery)
	})

	for _, want := range []string{
		`outcome="metadata_failure"`,
		`query_kind="youtube_url"`,
		`error="yt-dlp metadata: <path_value> unavailable"`,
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

func TestMusicCommandPlayLogsMetadataFailureWithoutEscapedQueryValue(t *testing.T) {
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

		runMusicPlayCommand(t, b, "guild-1", "user-1", rawQuery)
	})

	for _, want := range []string{
		`outcome="metadata_failure"`,
		`query_kind="youtube_playlist"`,
		`error="yt-dlp metadata: <query_value> <query_value> unavailable"`,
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

func TestMusicCommandPlayReturnsPlaylistSpecificMetadataError(t *testing.T) {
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

	var title string
	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	runMusicPlayCommand(t, b, "guild-1", "user-1", "https://music.youtube.com/playlist?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI")

	if title != "❌ 오류" {
		t.Fatalf("followup title = %q, want error", title)
	}
	if !strings.Contains(description, "플레이리스트") {
		t.Fatalf("expected playlist-specific error message, got %q", description)
	}
}

func TestMusicCommandPlayReturnsBotVerificationMetadataError(t *testing.T) {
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

	var title string
	var description string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	runMusicPlayCommand(t, b, "guild-1", "user-1", "https://www.youtube.com/watch?v=lHPqA88uJaw")

	if title != "❌ 오류" {
		t.Fatalf("followup title = %q, want error", title)
	}
	if !strings.Contains(description, "자동화된 요청") {
		t.Fatalf("expected bot-verification-specific error message, got %q", description)
	}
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
