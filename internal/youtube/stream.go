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
const maxStreamDiagnosticBytes = 64 * 1024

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
	waitOnce     sync.Once
	waitErr      error
	stderrDone   chan struct{}
	stderrBuffer *streamDiagnosticBuffer

	endOfStreamErr error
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
		return nil, newStreamCommandError("startup", "", fmt.Errorf("create stream stdout pipe: %w", err))
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		cancel()
		return nil, newStreamCommandError("startup", "", fmt.Errorf("create stream stderr pipe: %w", err))
	}
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, newStreamCommandError("startup", "", fmt.Errorf("start stream command: %w", err))
	}

	stderrDone := make(chan struct{})
	stderrBuffer := &streamDiagnosticBuffer{}
	go drainStreamPipe(stderr, stderrBuffer, stderrDone)

	return &StreamPipe{
		cmd:          cmd,
		stdout:       stdout,
		stderr:       stderr,
		cancel:       cancel,
		closeTimeout: closeTimeout,
		stderrDone:   stderrDone,
		stderrBuffer: stderrBuffer,
	}, nil
}

func (p *StreamPipe) Read(buffer []byte) (int, error) {
	if p == nil || p.stdout == nil {
		return 0, io.EOF
	}
	if p.endOfStreamErr != nil {
		return 0, p.endOfStreamErr
	}
	n, err := p.stdout.Read(buffer)
	if err == nil {
		return n, nil
	}
	if errors.Is(err, io.EOF) {
		p.endOfStreamErr = p.commandResultAtEndOfStream()
		return n, p.endOfStreamErr
	}
	return n, newStreamCommandError("read", "", err)
}

func (p *StreamPipe) commandResultAtEndOfStream() error {
	if !p.waitForStderrDrainWithin(p.closeTimeout) {
		return io.EOF
	}
	completed, waitErr := p.waitForCommandWithin(p.closeTimeout)
	if !completed || waitErr == nil {
		return io.EOF
	}
	return newStreamCommandError("read", p.stderrRaw(waitErr), waitErr)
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

	done := make(chan error, 1)
	go func() {
		done <- p.waitForCommand()
	}()

	select {
	case err := <-done:
		p.waitForStderrDrain()
		if err != nil {
			return newStreamCommandError("close", p.stderrRaw(err), err)
		}
		return nil
	case <-time.After(p.closeTimeout):
		cause := ErrStreamProcessForced
		if p.cmd != nil && p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
			cause = errors.Join(ErrStreamProcessForced, <-done)
		}
		p.waitForStderrDrain()
		return newStreamCommandError("close", p.stderrRaw(ErrStreamProcessForced), cause)
	}
}

func (p *StreamPipe) waitForCommand() error {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	p.waitOnce.Do(func() {
		p.waitErr = p.cmd.Wait()
	})
	return p.waitErr
}

func (p *StreamPipe) waitForCommandWithin(timeout time.Duration) (bool, error) {
	if timeout <= 0 {
		return true, p.waitForCommand()
	}
	done := make(chan error, 1)
	go func() {
		done <- p.waitForCommand()
	}()
	select {
	case err := <-done:
		return true, err
	case <-time.After(timeout):
		return false, nil
	}
}

func (p *StreamPipe) waitForStderrDrain() {
	_ = p.waitForStderrDrainWithin(p.closeTimeout)
}

func (p *StreamPipe) waitForStderrDrainWithin(timeout time.Duration) bool {
	if p.stderrDone == nil {
		if p.stderr != nil {
			_ = p.stderr.Close()
		}
		return true
	}
	if timeout <= 0 {
		<-p.stderrDone
		return true
	}
	select {
	case <-p.stderrDone:
		return true
	case <-time.After(timeout):
		if p.stderr != nil {
			_ = p.stderr.Close()
		}
		return false
	}
}
