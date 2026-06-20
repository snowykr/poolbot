package youtube

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"testing"
	"time"
)

func TestYouTubeStreamReadEOFPreservesEarlyStderrDiagnostic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw := "ERROR: [youtube] lHPqA88uJaw: Sign in to confirm you're not a bot. Use --cookies."

	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", "printf '%s\\n' \"$1\" >&2; exit 7", "sh", raw},
		CloseTimeout: 200 * time.Millisecond,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}

	_, err = pipe.Read(make([]byte, 16))

	assertYouTubeStreamSafeDiagnostic(t, err, "bot verification required", "")
}

func TestYouTubeStreamReadEOFAllowsEmptySuccessfulStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", "exit 0"},
		CloseTimeout: 200 * time.Millisecond,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}

	n, err := pipe.Read(make([]byte, 16))

	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("Read = (%d, %v), want (0, io.EOF)", n, err)
	}
	if closeErr := pipe.Close(); closeErr != nil {
		t.Fatalf("Close after successful EOF = %v, want nil", closeErr)
	}
}

func TestYouTubeStreamReadEOFDoesNotHangWhenProcessKeepsRunning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", "exec 1>&-; sleep 30"},
		CloseTimeout: 20 * time.Millisecond,
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}
	defer func() {
		if closeErr := pipe.Close(); closeErr == nil {
			t.Fatal("Close after timed-out EOF should report forced process shutdown")
		}
	}()

	startedAt := time.Now()
	n, err := pipe.Read(make([]byte, 16))
	elapsed := time.Since(startedAt)

	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("Read = (%d, %v), want (0, io.EOF)", n, err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("Read took %s, want bounded by CloseTimeout", elapsed)
	}
}
