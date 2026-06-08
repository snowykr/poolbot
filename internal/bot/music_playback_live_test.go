package bot

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestPlayMusicTrackLiveYtDlpProxyCanary(t *testing.T) {
	if os.Getenv("POOLBOT_MUSIC_LIVE_YTDLP_CANARY") != "true" {
		t.Skip("set POOLBOT_MUSIC_LIVE_YTDLP_CANARY=true to run the live yt-dlp proxy canary")
	}
	if os.Getenv("YTDLP_PROXY") == "" {
		t.Fatal("YTDLP_PROXY is required for the live yt-dlp proxy canary")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatalf("docker is required for the live yt-dlp proxy canary: %v", err)
	}
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Fatalf("ffmpeg is required for the live yt-dlp proxy canary: %v", err)
	}
	if output, err := exec.Command("docker", "image", "inspect", "poolbot:music-runtime-qa").CombinedOutput(); err != nil {
		t.Fatalf("inspect poolbot:music-runtime-qa image: %v output=%s", err, output)
	}

	tempDir := t.TempDir()
	ytDlpWrapper := filepath.Join(tempDir, "yt-dlp")
	wrapper := "#!/bin/sh\nexec docker run --rm --network host -e YTDLP_PROXY=\"$YTDLP_PROXY\" poolbot:music-runtime-qa yt-dlp \"$@\"\n"
	if err := os.WriteFile(ytDlpWrapper, []byte(wrapper), 0o755); err != nil {
		t.Fatalf("write yt-dlp wrapper: %v", err)
	}
	t.Setenv("PATH", tempDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	conn := &recordingMusicVoiceConnection{
		guildID:           "guild-live",
		channelID:         "voice-live",
		cancelAfterFrames: 3,
		cancel:            cancel,
	}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter {
		return &recordingMusicVoiceAdapter{conn: conn}
	}}

	err := b.playMusicTrack(ctx, music.Track{
		GuildID:        "guild-live",
		VoiceChannelID: "voice-live",
		URL:            "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
	})
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("playMusicTrack returned unexpected error: %v", err)
	}
	if len(conn.frames) == 0 {
		t.Fatal("expected live canary to send non-header opus frames")
	}
	if conn.disconnectCalls != 1 {
		t.Fatalf("expected live canary to disconnect once, got %d", conn.disconnectCalls)
	}
	t.Logf("LIVE_YTDLP_PROXY_CANARY_FRAMES=%d", len(conn.frames))
}
