package bot

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func startShellMusicDownloadSpool(ctx context.Context, t *testing.T, script string) *musicDownloadSpool {
	t.Helper()
	stream, err := youtube.StartStream(ctx, youtube.StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", script},
		CloseTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}
	spool, err := startMusicDownloadSpool(ctx, stream)
	if err != nil {
		_ = stream.Close()
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	t.Cleanup(func() { _ = spool.Close() })
	return spool
}

func assertMusicDownloadSourceFailure(t *testing.T, err error) {
	t.Helper()
	var diagnostic interface{ SafeDetail() string }
	if !errors.As(err, &diagnostic) {
		t.Fatalf("error = %v, want yt-dlp stream command failure", err)
	}
	if !strings.Contains(diagnostic.SafeDetail(), "http error 403") {
		t.Fatalf("SafeDetail = %q, want yt-dlp stderr cause", diagnostic.SafeDetail())
	}
}

func TestMusicDownloadSpoolCloseReportsSourceFailureAfterPartialDownload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	spool := startShellMusicDownloadSpool(ctx, t, `printf partial-audio; echo "ERROR: HTTP Error 403" >&2; exit 1`)

	data, readErr := io.ReadAll(spool)
	if string(data) != "partial-audio" {
		t.Fatalf("spooled data = %q, want partial download preserved", data)
	}
	assertMusicDownloadSourceFailure(t, readErr)

	assertMusicDownloadSourceFailure(t, spool.Close())
	assertMusicDownloadSourceFailure(t, spool.Close())
}

func TestMusicDownloadSpoolCloseIgnoresInterruptedDownload(t *testing.T) {
	tests := []struct {
		name      string
		interrupt func(cancel context.CancelFunc)
	}{
		{name: "spool closed mid-download", interrupt: func(context.CancelFunc) {}},
		{name: "playback context cancelled mid-download", interrupt: func(cancel context.CancelFunc) { cancel() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			spool := startShellMusicDownloadSpool(ctx, t, `printf partial-audio; exec /bin/sleep 30`)
			if err := spool.WaitForBuffered(ctx, int64(len("partial-audio"))); err != nil {
				t.Fatalf("WaitForBuffered returned error: %v", err)
			}

			tt.interrupt(cancel)

			if err := spool.Close(); err != nil {
				t.Fatalf("Close after interrupted download = %v, want nil", err)
			}
		})
	}
}

func TestPlayMusicTrackFailsWhenYtDlpFailsAfterPlaybackStarted(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg is required for music playback integration")
	}
	tempDir := t.TempDir()
	wavPath := filepath.Join(tempDir, "input.wav")
	generate := exec.Command("ffmpeg",
		"-hide_banner",
		"-loglevel", "error",
		"-f", "lavfi",
		"-i", "sine=frequency=440:duration=30",
		"-ar", "48000",
		"-ac", "2",
		wavPath,
	)
	if output, err := generate.CombinedOutput(); err != nil {
		t.Fatalf("generate wav: %v output=%s", err, output)
	}
	failGate := filepath.Join(tempDir, "fail-gate")
	if err := syscall.Mkfifo(failGate, 0o600); err != nil {
		t.Skipf("named pipes are unavailable: %v", err)
	}
	fakeYtDlp := filepath.Join(tempDir, "yt-dlp")
	script := "#!/bin/sh\ncat \"$POOLBOT_TEST_WAV\"\nread _ < \"$POOLBOT_TEST_FAIL_GATE\"\necho 'ERROR: HTTP Error 403' >&2\nexit 1\n"
	if err := os.WriteFile(fakeYtDlp, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake yt-dlp: %v", err)
	}
	t.Setenv("PATH", tempDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("POOLBOT_TEST_WAV", wavPath)
	t.Setenv("POOLBOT_TEST_FAIL_GATE", failGate)
	t.Setenv("YTDLP_PROXY", "")

	var openFailGate sync.Once
	conn := &recordingMusicVoiceConnection{
		guildID:           "guild-1",
		channelID:         "voice-1",
		cancelAfterFrames: 1,
		cancel: func() {
			openFailGate.Do(func() {
				gate, err := os.OpenFile(failGate, os.O_WRONLY, 0)
				if err != nil {
					t.Errorf("open yt-dlp fail gate: %v", err)
					return
				}
				_ = gate.Close()
			})
		},
	}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter {
		return &recordingMusicVoiceAdapter{conn: conn}
	}}
	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := b.playMusicTrack(ctx, music.Track{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		URL:            "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
	})

	assertMusicDownloadSourceFailure(t, err)
	if len(conn.frames) == 0 {
		t.Fatal("expected the downloaded part of the track to be played before the failure was reported")
	}
}
