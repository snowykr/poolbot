package youtube

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"testing"
	"time"
)

func startShellStream(ctx context.Context, t *testing.T, script string) *StreamPipe {
	t.Helper()
	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", script},
		CloseTimeout: 2 * time.Second,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}
	t.Cleanup(func() { _ = pipe.Close() })
	return pipe
}

func TestYouTubeStreamReadReportsCommandFailureAfterPartialOutput(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pipe := startShellStream(ctx, t, `printf partial-audio; echo "ERROR: HTTP Error 403" >&2; exit 1`)

	data, err := io.ReadAll(pipe)

	if string(data) != "partial-audio" {
		t.Fatalf("stream data = %q, want partial output preserved", data)
	}
	assertYouTubeStreamSafeDiagnostic(t, err, "http error 403", "403")
}

func TestYouTubeStreamReadEndsCleanlyAfterSuccessfulOutput(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pipe := startShellStream(ctx, t, `printf full-audio`)

	data, err := io.ReadAll(pipe)
	if err != nil || string(data) != "full-audio" {
		t.Fatalf("ReadAll = (%q, %v), want (full-audio, nil)", data, err)
	}
	if n, err := pipe.Read(make([]byte, 16)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("Read after end of stream = (%d, %v), want (0, io.EOF)", n, err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatalf("Close after successful stream = %v, want nil", err)
	}
}
