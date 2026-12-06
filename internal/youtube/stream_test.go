package youtube

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestStreamCommandPrependsProxyArgs(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	args, err := BuildStreamArgs(StreamRequest{
		URL:     "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Bitrate: 128,
		SeekMS:  1500,
	})
	if err != nil {
		t.Fatalf("BuildStreamArgs returned error: %v", err)
	}

	wantPrefix := []string{"--proxy", "socks5h://127.0.0.1:18081"}
	if len(args) < len(wantPrefix) {
		t.Fatalf("args = %v, want proxy prefix", args)
	}
	for i, want := range wantPrefix {
		if args[i] != want {
			t.Fatalf("args[%d] = %q, want %q; all args=%v", i, args[i], want, args)
		}
	}
}

func TestBuildStreamArgsDisablesYtDlpCache(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")

	args, err := BuildStreamArgs(StreamRequest{
		URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
	})
	if err != nil {
		t.Fatalf("BuildStreamArgs returned error: %v", err)
	}

	for _, arg := range args {
		if arg == "--no-cache-dir" {
			return
		}
	}
	t.Fatalf("BuildStreamArgs = %v, want --no-cache-dir", args)
}

func TestBuildStreamArgsEnablesRemoteEJSComponents(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")

	args, err := BuildStreamArgs(StreamRequest{
		URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
	})
	if err != nil {
		t.Fatalf("BuildStreamArgs returned error: %v", err)
	}

	if !containsAdjacentArgs(args, "--remote-components", "ejs:github") {
		t.Fatalf("BuildStreamArgs = %v, want --remote-components ejs:github", args)
	}
}

func TestBuildStreamArgsRejectsUnsupportedURL(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{name: "empty", url: ""},
		{name: "non youtube", url: "https://example.com/watch?v=dQw4w9WgXcQ"},
		{name: "localhost", url: "http://localhost:8080/audio"},
		{name: "private ip", url: "http://127.0.0.1/audio"},
		{name: "file scheme", url: "file:///tmp/audio"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := BuildStreamArgs(StreamRequest{URL: test.url})
			if !errors.Is(err, ErrUnsupportedURL) {
				t.Fatalf("BuildStreamArgs error = %v, want ErrUnsupportedURL", err)
			}
		})
	}
}

func TestStreamPipeCloseKillsHungProcess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", "sleep 30"},
		CloseTimeout: 20 * time.Millisecond,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}

	err = pipe.Close()
	if err == nil {
		t.Fatal("expected Close to report forced process shutdown")
	}
}

func TestStreamPipeForcedCloseKeepsSentinelAndWaitError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "sleep",
		Args:         []string{"30"},
		CloseTimeout: 20 * time.Millisecond,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			cmd := exec.CommandContext(ctx, name, args...)
			cmd.Cancel = func() error { return nil }
			return cmd
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}

	err = pipe.Close()
	if !errors.Is(err, ErrStreamProcessForced) {
		t.Fatalf("Close error = %v, want ErrStreamProcessForced", err)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("Close error = %v, want the killed process wait error in the chain", err)
	}
}

func TestStreamCommandErrorPreservesForcedProcessSentinel(t *testing.T) {
	err := newStreamCommandError("close", "", ErrStreamProcessForced)

	if !errors.Is(err, ErrStreamProcessForced) {
		t.Fatalf("StreamCommandError = %v, want ErrStreamProcessForced", err)
	}
}

func TestYouTubeStreamStartSafeDiagnosticPreservesCauseWithoutSecrets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := StartStream(ctx, StreamCommand{
		Binary:       "/tmp/poolbot/SECRET_ID/missing-yt-dlp",
		Args:         []string{"https://youtu.be/SECRET_ID?token=SIDE TOKEN"},
		CloseTimeout: 20 * time.Millisecond,
	})

	assertYouTubeStreamSafeDiagnostic(t, err, "yt-dlp command failed", "")
}

func TestYouTubeStreamReadSafeDiagnosticPreservesCauseWithoutSecrets(t *testing.T) {
	raw := "read failed: proxy route failed status 502 for https://music.youtube.com/watch?v=SECRET_ID&token=SIDE TOKEN at /tmp/poolbot/private title=private song title"
	pipe := &StreamPipe{stdout: failingStreamReadCloser{err: errors.New(raw)}}

	_, err := pipe.Read(make([]byte, 16))

	assertYouTubeStreamSafeDiagnostic(t, err, "proxy route failed", "502")
}

func TestYouTubeStreamCloseSafeDiagnosticPreservesCauseWithoutSecrets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", "exit 7"},
		CloseTimeout: 200 * time.Millisecond,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}

	err = pipe.Close()

	assertYouTubeStreamSafeDiagnostic(t, err, "yt-dlp command failed", "")
}

func TestYouTubeStreamCloseSafeDiagnosticPreservesStderrCauseWithoutSecrets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw := "proxy route failed status 400 for https://music.youtube.com/watch?v=SECRET_ID&token=SIDE TOKEN at /tmp/poolbot/private title=private song title"

	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", "printf '%s\\n' \"$1\" >&2; printf x; sleep 30", "sh", raw},
		CloseTimeout: 200 * time.Millisecond,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}
	_, err = pipe.Read(make([]byte, 1))
	if err != nil {
		t.Fatalf("Read synchronization byte: %v", err)
	}

	err = pipe.Close()

	assertYouTubeStreamSafeDiagnostic(t, err, "proxy route failed", "400")
}

type failingStreamReadCloser struct {
	err error
}

func (r failingStreamReadCloser) Read([]byte) (int, error) {
	return 0, r.err
}

func (r failingStreamReadCloser) Close() error {
	return nil
}

func assertYouTubeStreamSafeDiagnostic(t *testing.T, err error, wantDetail, wantStatus string) {
	t.Helper()
	if err == nil {
		t.Fatal("stream diagnostic error is nil")
	}
	var diagnostic interface {
		SafeDetail() string
		Fingerprint() string
		StatusCode() string
	}
	if !errors.As(err, &diagnostic) {
		t.Fatalf("stream error type = %T, want StreamCommandError", err)
	}
	if !strings.Contains(diagnostic.SafeDetail(), wantDetail) {
		t.Fatalf("SafeDetail = %q, want %q", diagnostic.SafeDetail(), wantDetail)
	}
	if diagnostic.Fingerprint() == "" {
		t.Fatal("Fingerprint is empty")
	}
	if !regexp.MustCompile(`^sha256:[0-9a-f]{16}$`).MatchString(diagnostic.Fingerprint()) {
		t.Fatalf("Fingerprint = %q, want sha256:<16 lowercase hex>", diagnostic.Fingerprint())
	}
	if wantStatus != "" && diagnostic.StatusCode() != wantStatus {
		t.Fatalf("StatusCode = %q, want %q", diagnostic.StatusCode(), wantStatus)
	}
	for _, forbidden := range []string{
		"SECRET_ID",
		"SIDE TOKEN",
		"private song title",
		"token@proxy",
		"/tmp/poolbot",
		"https://music.youtube.com",
		"https://youtu.be",
	} {
		if strings.Contains(diagnostic.SafeDetail(), forbidden) || strings.Contains(err.Error(), forbidden) {
			t.Fatal("stream diagnostic leaked forbidden value")
		}
	}
	if errors.Is(err, io.EOF) {
		t.Fatalf("stream diagnostic unexpectedly wraps io.EOF: %v", err)
	}
}
