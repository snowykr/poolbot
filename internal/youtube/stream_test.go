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

func startShellStream(t *testing.T, closeTimeout time.Duration, script string, args ...string) *StreamPipe {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pipe, err := StartStream(ctx, StreamCommand{
		Binary:       "/bin/sh",
		Args:         append([]string{"-c", script, "sh"}, args...),
		CloseTimeout: closeTimeout,
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}
	return pipe
}

func TestStreamPipeEndsCleanlyAfterSuccessfulOutput(t *testing.T) {
	for _, output := range []string{"", "full-audio"} {
		t.Run(output, func(t *testing.T) {
			pipe := startShellStream(t, 5*time.Second, `printf '%s' "$1"`, output)

			data, err := io.ReadAll(pipe)

			if err != nil || string(data) != output {
				t.Fatalf("ReadAll = (%q, %v), want (%q, nil)", data, err, output)
			}
			if n, err := pipe.Read(make([]byte, 16)); n != 0 || err != io.EOF {
				t.Fatalf("Read after end of stream = (%d, %v), want (0, io.EOF)", n, err)
			}
			if err := pipe.Close(); err != nil {
				t.Fatalf("Close after successful stream = %v, want nil", err)
			}
		})
	}
}

func TestStreamPipeFailuresCarrySafeDiagnostics(t *testing.T) {
	const secretURL = "https://music.youtube.com/watch?v=SECRET_ID&token=SIDE TOKEN"
	tests := []struct {
		name       string
		run        func(t *testing.T) ([]byte, error)
		wantData   string
		wantDetail string
		wantStatus string
		wantErr    error
	}{
		{
			name: "start failure",
			run: func(t *testing.T) ([]byte, error) {
				_, err := StartStream(context.Background(), StreamCommand{Binary: "/tmp/poolbot/SECRET_ID/missing-yt-dlp", Args: []string{secretURL}})
				return nil, err
			},
			wantDetail: "yt-dlp command failed",
		},
		{
			name: "read failure",
			run: func(t *testing.T) ([]byte, error) {
				pipe := &StreamPipe{stdout: failingStreamReadCloser{err: errors.New("proxy route failed status 502 for " + secretURL + " at /tmp/poolbot/private")}}
				_, err := pipe.Read(make([]byte, 16))
				return nil, err
			},
			wantDetail: "proxy route failed; status 502",
			wantStatus: "502",
		},
		{
			name: "stderr before a failed exit surfaces at end of stream",
			run: func(t *testing.T) ([]byte, error) {
				pipe := startShellStream(t, 5*time.Second, `printf '%s\n' "$1" >&2; exit 7`, "ERROR: [youtube] SECRET_ID: Sign in to confirm you're not a bot. Use --cookies.")
				return io.ReadAll(pipe)
			},
			wantDetail: "bot verification required",
			wantErr:    ErrBotVerificationRequired,
		},
		{
			name: "partial output is delivered before the failure",
			run: func(t *testing.T) ([]byte, error) {
				pipe := startShellStream(t, 5*time.Second, `printf partial-audio; echo "ERROR: HTTP Error 403 for $1" >&2; exit 1`, secretURL)
				return io.ReadAll(pipe)
			},
			wantData:   "partial-audio",
			wantDetail: "http error 403",
			wantStatus: "403",
		},
		{
			name: "close after a failed exit without stderr",
			run: func(t *testing.T) ([]byte, error) {
				return nil, startShellStream(t, 5*time.Second, `exit 7`).Close()
			},
			wantDetail: "yt-dlp command failed",
		},
		{
			name: "close of a running stream keeps the stderr cause",
			run: func(t *testing.T) ([]byte, error) {
				pipe := startShellStream(t, 5*time.Second, `printf '%s\n' "$1" >&2; printf x; sleep 30`, "proxy route failed status 400 for "+secretURL)
				data := make([]byte, 1)
				if _, err := io.ReadFull(pipe, data); err != nil {
					t.Fatalf("Read synchronization byte: %v", err)
				}
				return data, pipe.Close()
			},
			wantData:   "x",
			wantDetail: "proxy route failed; status 400",
			wantStatus: "400",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := tt.run(t)

			if string(data) != tt.wantData {
				t.Fatalf("stream data = %q, want %q", data, tt.wantData)
			}
			var diagnostic interface {
				SafeDetail() string
				Fingerprint() string
				StatusCode() string
			}
			if !errors.As(err, &diagnostic) {
				t.Fatalf("error = %T %[1]v, want a stream diagnostic", err)
			}
			if diagnostic.SafeDetail() != tt.wantDetail || diagnostic.StatusCode() != tt.wantStatus {
				t.Fatalf("SafeDetail = %q, StatusCode = %q; want %q, %q", diagnostic.SafeDetail(), diagnostic.StatusCode(), tt.wantDetail, tt.wantStatus)
			}
			if !regexp.MustCompile(`^sha256:[0-9a-f]{16}$`).MatchString(diagnostic.Fingerprint()) {
				t.Fatalf("Fingerprint = %q, want sha256:<16 lowercase hex>", diagnostic.Fingerprint())
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, io.EOF) {
				t.Fatalf("failure %v is indistinguishable from a clean io.EOF", err)
			}
			for _, secret := range []string{"SECRET_ID", "SIDE TOKEN", "/tmp/poolbot", "music.youtube.com"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error leaked %q: %q", secret, err)
				}
			}
		})
	}
}

func TestStreamPipeCloseCancelsARunningProcessWithoutForcing(t *testing.T) {
	pipe := startShellStream(t, 5*time.Second, `sleep 30`)

	err := pipe.Close()

	if errors.Is(err, ErrStreamProcessForced) {
		t.Fatalf("Close error = %v, want the process stopped by cancellation", err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
}

func TestStreamPipeForcedCloseKeepsSentinelAndWaitError(t *testing.T) {
	pipe, err := StartStream(context.Background(), StreamCommand{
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

func TestStreamPipeReadEOFDoesNotWaitForAProcessThatKeepsRunning(t *testing.T) {
	for _, script := range []string{`exec 1>&-; sleep 30`, `exec 1>&- 2>&-; sleep 30`} {
		t.Run(script, func(t *testing.T) {
			pipe := startShellStream(t, 20*time.Millisecond, script)
			t.Cleanup(func() { _ = pipe.Close() })
			startedAt := time.Now()

			n, err := pipe.Read(make([]byte, 16))

			if n != 0 || err != io.EOF {
				t.Fatalf("Read = (%d, %v), want (0, io.EOF)", n, err)
			}
			if elapsed := time.Since(startedAt); elapsed > 10*time.Second {
				t.Fatalf("Read took %s, want it bounded by CloseTimeout rather than the process lifetime", elapsed)
			}
		})
	}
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
