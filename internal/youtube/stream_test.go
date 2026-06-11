package youtube

import (
	"context"
	"errors"
	"os/exec"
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
