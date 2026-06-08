package bot

import (
	"context"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMusicOpusTranscodeCloseDoesNotWaitForeverAfterKillingProcess(t *testing.T) {
	input := newBlockingMusicTranscodeInput()
	stream, err := startMusicOpusTranscode(context.Background(), musicOpusTranscodeCommand{
		Input:          input,
		CloseTimeout:   25 * time.Millisecond,
		CommandContext: musicTranscodeHelperCommandContext,
	})
	if err != nil {
		t.Fatalf("startMusicOpusTranscode() error = %v", err)
	}

	closed := make(chan error, 1)
	start := time.Now()
	go func() {
		closed <- stream.Close()
	}()

	select {
	case err := <-closed:
		if err == nil || !strings.Contains(err.Error(), "music transcode process forced to stop") {
			t.Fatalf("Close() error = %v, want forced stop", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("Close() took %s, want bounded by close timeout", elapsed)
		}
	case <-time.After(500 * time.Millisecond):
		input.Unblock()
		t.Fatal("Close() waited for the transcode stdin reader after killing the process")
	}

	input.Unblock()
}

func TestMusicOpusTranscodeCloseClosesOwnedInput(t *testing.T) {
	input := newClosableBlockingMusicTranscodeInput()
	stream, err := startMusicOpusTranscode(context.Background(), musicOpusTranscodeCommand{
		Input:          input,
		CloseTimeout:   time.Second,
		CommandContext: musicTranscodeHelperCommandContext,
	})
	if err != nil {
		t.Fatalf("startMusicOpusTranscode() error = %v", err)
	}

	_ = stream.Close()
	if !input.Closed() {
		t.Fatal("Close() did not close the transcode input")
	}
}

func TestMusicTranscodeHelperProcess(t *testing.T) {
	if os.Getenv("POOLBOT_MUSIC_TRANSCODE_HELPER") != "1" {
		return
	}
	select {}
}

func musicTranscodeHelperCommandContext(ctx context.Context, _ string, _ ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestMusicTranscodeHelperProcess")
	cmd.Env = append(os.Environ(), "POOLBOT_MUSIC_TRANSCODE_HELPER=1")
	return cmd
}

type blockingMusicTranscodeInput struct {
	once    sync.Once
	unblock chan struct{}
}

func newBlockingMusicTranscodeInput() *blockingMusicTranscodeInput {
	return &blockingMusicTranscodeInput{unblock: make(chan struct{})}
}

func (i *blockingMusicTranscodeInput) Read(_ []byte) (int, error) {
	<-i.unblock
	return 0, io.EOF
}

func (i *blockingMusicTranscodeInput) Unblock() {
	i.once.Do(func() {
		close(i.unblock)
	})
}

type closableBlockingMusicTranscodeInput struct {
	blockingMusicTranscodeInput
	closed atomic.Bool
}

func newClosableBlockingMusicTranscodeInput() *closableBlockingMusicTranscodeInput {
	return &closableBlockingMusicTranscodeInput{
		blockingMusicTranscodeInput: blockingMusicTranscodeInput{unblock: make(chan struct{})},
	}
}

func (i *closableBlockingMusicTranscodeInput) Close() error {
	i.closed.Store(true)
	i.Unblock()
	return nil
}

func (i *closableBlockingMusicTranscodeInput) Closed() bool {
	return i.closed.Load()
}
