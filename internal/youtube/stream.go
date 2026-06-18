package youtube

import (
	"bytes"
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
	stderrDone   chan struct{}
	stderrBuffer *streamDiagnosticBuffer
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
	n, err := p.stdout.Read(buffer)
	if err == nil || errors.Is(err, io.EOF) {
		return n, err
	}
	return n, newStreamCommandError("read", "", err)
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
		if p.cmd == nil || p.cmd.Process == nil {
			done <- nil
			return
		}
		done <- p.cmd.Wait()
	}()

	select {
	case err := <-done:
		p.waitForStderrDrain()
		if err != nil {
			return newStreamCommandError("close", p.stderrRaw(err), err)
		}
		return nil
	case <-time.After(p.closeTimeout):
		if p.cmd != nil && p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
			<-done
		}
		p.waitForStderrDrain()
		return newStreamCommandError("close", p.stderrRaw(ErrStreamProcessForced), ErrStreamProcessForced)
	}
}

func (p *StreamPipe) waitForStderrDrain() {
	if p.stderr != nil {
		_ = p.stderr.Close()
	}
	if p.stderrDone == nil {
		return
	}
	select {
	case <-p.stderrDone:
	case <-time.After(p.closeTimeout):
	}
}

func (p *StreamPipe) stderrRaw(fallback error) string {
	if p == nil || p.stderrBuffer == nil {
		if fallback == nil {
			return ""
		}
		return fallback.Error()
	}
	if raw := p.stderrBuffer.String(); strings.TrimSpace(raw) != "" {
		return raw
	}
	if fallback == nil {
		return ""
	}
	return fallback.Error()
}

type streamDiagnosticBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *streamDiagnosticBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buffer.Len() < maxStreamDiagnosticBytes {
		remaining := maxStreamDiagnosticBytes - b.buffer.Len()
		_, _ = b.buffer.Write(data[:min(len(data), remaining)])
	}
	return len(data), nil
}

func (b *streamDiagnosticBuffer) String() string {
	if b == nil {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func drainStreamPipe(stderr io.Reader, diagnostics io.Writer, done chan<- struct{}) {
	defer close(done)
	if stderr == nil {
		return
	}
	if diagnostics == nil {
		_, _ = io.Copy(io.Discard, stderr)
		return
	}
	_, _ = io.Copy(io.MultiWriter(diagnostics, io.Discard), stderr)
}
