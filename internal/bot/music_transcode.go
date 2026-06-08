package bot

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const defaultMusicOpusTranscodeCloseTimeout = 5 * time.Second

type musicOpusTranscodeCommand struct {
	Binary         string
	Input          io.Reader
	CloseTimeout   time.Duration
	CommandContext func(context.Context, string, ...string) *exec.Cmd
}

type musicOpusTranscodeStream struct {
	cmd          *exec.Cmd
	stdout       io.ReadCloser
	stderr       io.ReadCloser
	inputCloser  io.Closer
	cancel       context.CancelFunc
	closeTimeout time.Duration
	closed       atomic.Bool
	closeMu      sync.Mutex
	stderrDone   chan struct{}
}

func startMusicOpusTranscode(ctx context.Context, command musicOpusTranscodeCommand) (*musicOpusTranscodeStream, error) {
	if ctx == nil {
		return nil, fmt.Errorf("music transcode context is nil")
	}
	if command.Input == nil {
		return nil, fmt.Errorf("music transcode input is nil")
	}
	binary := strings.TrimSpace(command.Binary)
	if binary == "" {
		binary = "ffmpeg"
	}
	commandContext := command.CommandContext
	if commandContext == nil {
		commandContext = exec.CommandContext
	}
	closeTimeout := command.CloseTimeout
	if closeTimeout <= 0 {
		closeTimeout = defaultMusicOpusTranscodeCloseTimeout
	}

	transcodeCtx, cancel := context.WithCancel(ctx)
	cmd := commandContext(transcodeCtx, binary,
		"-hide_banner",
		"-loglevel", "error",
		"-i", "pipe:0",
		"-vn",
		"-ac", "2",
		"-ar", "48000",
		"-c:a", "libopus",
		"-frame_duration", "20",
		"-f", "ogg",
		"pipe:1",
	)
	cmd.Stdin = command.Input
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("create music transcode stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("create music transcode stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("start music transcode: %w", err)
	}
	stderrDone := make(chan struct{})
	go drainMusicStreamPipe(stderr, stderrDone)
	stream := &musicOpusTranscodeStream{
		cmd:          cmd,
		stdout:       stdout,
		stderr:       stderr,
		cancel:       cancel,
		closeTimeout: closeTimeout,
		stderrDone:   stderrDone,
	}
	if inputCloser, ok := command.Input.(io.Closer); ok {
		stream.inputCloser = inputCloser
	}
	return stream, nil
}

func drainMusicStreamPipe(stderr io.Reader, done chan<- struct{}) {
	defer close(done)
	if stderr == nil {
		return
	}
	_, _ = io.Copy(io.Discard, stderr)
}

func (s *musicOpusTranscodeStream) Read(buffer []byte) (int, error) {
	if s == nil || s.stdout == nil {
		return 0, io.EOF
	}
	return s.stdout.Read(buffer)
}

func (s *musicOpusTranscodeStream) Close() error {
	if s == nil {
		return nil
	}
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	s.cancel()
	if s.inputCloser != nil {
		_ = s.inputCloser.Close()
	}
	if s.stdout != nil {
		_ = s.stdout.Close()
	}
	if s.stderr != nil {
		_ = s.stderr.Close()
	}
	if s.stderrDone != nil {
		select {
		case <-s.stderrDone:
		case <-time.After(s.closeTimeout):
		}
	}
	done := make(chan error, 1)
	go func() {
		if s.cmd == nil || s.cmd.Process == nil {
			done <- nil
			return
		}
		done <- s.cmd.Wait()
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(s.closeTimeout):
		if s.cmd != nil && s.cmd.Process != nil {
			_ = s.cmd.Process.Kill()
		}
		return fmt.Errorf("music transcode process forced to stop")
	}
}
