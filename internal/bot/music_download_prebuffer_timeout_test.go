package bot

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

type stalledMusicDownloadSource struct {
	closed    chan struct{}
	closeOnce sync.Once
}

func (s *stalledMusicDownloadSource) Read([]byte) (int, error) {
	<-s.closed
	return 0, io.ErrClosedPipe
}

func (s *stalledMusicDownloadSource) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}

func TestMusicDownloadPrebufferWaitGivesUpOnStalledDownload(t *testing.T) {
	playbackCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	spool, err := startMusicDownloadSpool(playbackCtx, &stalledMusicDownloadSource{closed: make(chan struct{})})
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	defer func() { _ = spool.Close() }()

	err = spool.WaitForBufferedWithin(playbackCtx, 1, time.Millisecond)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("prebuffer wait error = %v, want context.DeadlineExceeded", err)
	}
	if playbackCtx.Err() != nil {
		t.Fatalf("prebuffer timeout cancelled the playback context: %v", playbackCtx.Err())
	}
	if got := musicPlaybackFailureReasonClass(err, ""); got != "context_deadline_exceeded" {
		t.Fatalf("prebuffer timeout failure class = %q, want context_deadline_exceeded", got)
	}
}
