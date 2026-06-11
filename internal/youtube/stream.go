package youtube

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"poolbot/internal/ytdlp"
)

const defaultStreamCloseTimeout = 5 * time.Second

// ErrStreamProcessForced reports a stream process killed after graceful close timed out.
var ErrStreamProcessForced = errors.New("youtube stream process forced to stop")

// StreamRequest describes the validated YouTube media stream to open.
type StreamRequest struct {
	URL     string
	Bitrate int
	SeekMS  int
}

// StreamCommand configures the yt-dlp stream command invocation.
type StreamCommand struct {
	Binary         string
	Args           []string
	CloseTimeout   time.Duration
	CommandContext func(context.Context, string, ...string) *exec.Cmd
}

// StreamPipe exposes yt-dlp stdout as a closable audio stream.
type StreamPipe struct {
	cmd          *exec.Cmd
	stdout       io.ReadCloser
	stderr       io.ReadCloser
	cancel       context.CancelFunc
	closeTimeout time.Duration
	closed       atomic.Bool
	closeMu      sync.Mutex
	stderrDone   chan struct{}
}

// BuildStreamArgs builds yt-dlp arguments for streaming validated YouTube audio.
func BuildStreamArgs(req StreamRequest) ([]string, error) {
	targetURL := strings.TrimSpace(req.URL)
	if err := validateYouTubeURL(targetURL); err != nil {
		return nil, err
	}
	audioFormat := "bestaudio[acodec=opus]/bestaudio"
	if req.Bitrate > 0 {
		audioFormat = fmt.Sprintf("bestaudio[acodec=opus][abr<=%d]/bestaudio[abr<=%d]/bestaudio[acodec=opus]/bestaudio", req.Bitrate, req.Bitrate)
	}
	args := []string{
		"--ignore-config",
		"--no-cache-dir",
		"--remote-components", "ejs:github",
		"--no-warnings",
		"--no-playlist",
		"--format", audioFormat,
		"--output", "-",
	}
	if req.SeekMS > 0 {
		seekSeconds := float64(req.SeekMS) / 1000.0
		args = append(args, "--download-sections", "*"+strconv.FormatFloat(seekSeconds, 'f', 1, 64)+"-inf")
	}
	args = append(args, targetURL)
	return ytdlp.AppendProxyArgs(args)
}

// StartStream starts the configured stream command and returns its stdout pipe.
func StartStream(ctx context.Context, command StreamCommand) (*StreamPipe, error) {
	if ctx == nil {
		return nil, fmt.Errorf("stream context is nil")
	}
	if command.Binary == "" {
		return nil, fmt.Errorf("stream binary is empty")
	}
	commandContext := command.CommandContext
	if commandContext == nil {
		commandContext = exec.CommandContext
	}
	closeTimeout := command.CloseTimeout
	if closeTimeout <= 0 {
		closeTimeout = defaultStreamCloseTimeout
	}

	streamCtx, cancel := context.WithCancel(ctx)
	cmd := commandContext(streamCtx, command.Binary, command.Args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("create stream stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("create stream stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("start stream command: %w", err)
	}

	stderrDone := make(chan struct{})
	go drainStreamPipe(stderr, stderrDone)

	return &StreamPipe{
		cmd:          cmd,
		stdout:       stdout,
		stderr:       stderr,
		cancel:       cancel,
		closeTimeout: closeTimeout,
		stderrDone:   stderrDone,
	}, nil
}

func (p *StreamPipe) Read(buffer []byte) (int, error) {
	if p == nil || p.stdout == nil {
		return 0, io.EOF
	}
	return p.stdout.Read(buffer)
}

// Close terminates the underlying stream process and waits for cleanup.
func (p *StreamPipe) Close() error {
	if p == nil {
		return nil
	}
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}

	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	p.cancel()
	if p.stdout != nil {
		_ = p.stdout.Close()
	}
	if p.stderr != nil {
		_ = p.stderr.Close()
	}
	if p.stderrDone != nil {
		select {
		case <-p.stderrDone:
		case <-time.After(p.closeTimeout):
		}
	}

	done := make(chan error, 1)
	go func() {
		if p.cmd == nil || p.cmd.Process == nil {
			done <- nil
			return
		}
		done <- p.cmd.Wait()
	}()

	select {
	case err := <-done:
		return err
	case <-time.After(p.closeTimeout):
		if p.cmd != nil && p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
			<-done
		}
		return ErrStreamProcessForced
	}
}

func drainStreamPipe(stderr io.Reader, done chan<- struct{}) {
	defer close(done)
	if stderr == nil {
		return
	}
	_, _ = io.Copy(io.Discard, stderr)
}
