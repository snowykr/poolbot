package bot

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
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
	tempDir := t.TempDir()
	wavPath := filepath.Join(tempDir, "input.wav")
	writeMusicPlaybackTestWAV(t, wavPath, "sine=frequency=440:duration=30")
	failGate := filepath.Join(tempDir, "fail-gate")
	if err := syscall.Mkfifo(failGate, 0o600); err != nil {
		t.Skipf("named pipes are unavailable: %v", err)
	}
	// Keep both ends open so the test can signal the source without blocking
	// on the child reaching its FIFO read after writing the WAV.
	gate, err := os.OpenFile(failGate, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open yt-dlp fail gate: %v", err)
	}
	defer gate.Close()

	fakeYtDlp := filepath.Join(tempDir, "yt-dlp")
	script := "#!/bin/sh\n/bin/cat \"$POOLBOT_TEST_WAV\" || exit 1\nread -r _ < \"$POOLBOT_TEST_FAIL_GATE\"\necho 'ERROR: HTTP Error 403' >&2\nexit 1\n"
	if err := os.WriteFile(fakeYtDlp, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake yt-dlp: %v", err)
	}
	t.Setenv("PATH", tempDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("POOLBOT_TEST_WAV", wavPath)
	t.Setenv("POOLBOT_TEST_FAIL_GATE", failGate)
	t.Setenv("YTDLP_PROXY", "")

	releaseFirstFrame := make(chan struct{})
	conn := &gatedMusicPlaybackConnection{
		recordingMusicVoiceConnection: &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"},
		firstFrame:                    make(chan struct{}),
		releaseFirstFrame:             releaseFirstFrame,
	}
	adapter := &recordingMusicVoiceAdapter{conn: conn}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}
	t.Cleanup(setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil }))
	manager, results := newObservedManagedMusicPlayback(t, b)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	track := music.Track{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		URL:            "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
	}
	enqueueManagedMusicTestTrack(ctx, t, manager, track)
	waitForManagedMusicFirstFrame(ctx, t, conn.firstFrame)
	if _, err := io.WriteString(gate, "fail\n"); err != nil {
		t.Fatalf("release yt-dlp fail gate: %v", err)
	}
	close(releaseFirstFrame)

	err = waitForManagedMusicPlaybackResult(ctx, t, results)
	assertMusicDownloadSourceFailure(t, err)
	if !strings.Contains(err.Error(), "close music download spool") {
		t.Fatalf("expected the player's close to report the source failure, got %v", err)
	}
	waitForManagedMusicPlaybackIdle(ctx, t, manager, track.GuildID)
	assertManagedMusicAudioFrames(t, conn.frames)
	if adapter.joinCalls != 1 || conn.disconnectCalls != 1 {
		t.Fatalf("joins/disconnects after source failure = %d/%d, want 1/1", adapter.joinCalls, conn.disconnectCalls)
	}
}
