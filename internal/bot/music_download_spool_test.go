package bot

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"poolbot/internal/config"
)

type scriptedReadCloser struct {
	mu     sync.Mutex
	chunks [][]byte
	reads  int
	closes int
	closed bool
}

func (s *scriptedReadCloser) Read(buffer []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, io.EOF
	}
	if len(s.chunks) == 0 {
		return 0, io.EOF
	}
	chunk := s.chunks[0]
	s.chunks = s.chunks[1:]
	s.reads++
	return copy(buffer, chunk), nil
}

func (s *scriptedReadCloser) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closes++
	s.closed = true
	return nil
}

func (s *scriptedReadCloser) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

func (s *scriptedReadCloser) closeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closes
}

func TestMusicDownloadSpoolClosesSourceAfterCopyCompletesBeforeSpoolClose(t *testing.T) {
	source := &scriptedReadCloser{chunks: [][]byte{[]byte("alpha"), []byte("-beta")}}
	spool, err := startMusicDownloadSpool(context.Background(), source)
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	defer func() { _ = spool.Close() }()

	data, err := io.ReadAll(spool)
	if err != nil {
		t.Fatalf("ReadAll returned error: %v", err)
	}
	if !bytes.Equal(data, []byte("alpha-beta")) {
		t.Fatalf("unexpected spooled data: %q", data)
	}
	if got := source.closeCount(); got != 1 {
		t.Fatalf("source close count after copy completion before spool Close = %d, want 1", got)
	}
}

func TestMusicDownloadSpoolDownloadsAheadWithoutPlaybackReads(t *testing.T) {
	source := &scriptedReadCloser{chunks: [][]byte{[]byte("alpha"), []byte("-"), []byte("beta")}}
	spool, err := startMusicDownloadSpool(context.Background(), source)
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	defer func() { _ = spool.Close() }()

	deadline := time.After(2 * time.Second)
	for source.readCount() < 3 {
		select {
		case <-deadline:
			t.Fatalf("spool did not drain source ahead of playback; reads=%d", source.readCount())
		case <-time.After(5 * time.Millisecond):
		}
	}

	data, err := io.ReadAll(spool)
	if err != nil {
		t.Fatalf("ReadAll returned error: %v", err)
	}
	if !bytes.Equal(data, []byte("alpha-beta")) {
		t.Fatalf("unexpected spooled data: %q", data)
	}
}

func TestMusicDownloadSpoolCloseRemovesTempFile(t *testing.T) {
	source := &scriptedReadCloser{chunks: [][]byte{[]byte("data")}}
	spool, err := startMusicDownloadSpool(context.Background(), source)
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	path := spool.path
	if path == "" {
		t.Fatal("expected temp path")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected spool temp file to exist: %v", err)
	}
	if err := spool.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected spool temp file to be removed, stat err=%v", err)
	}
}

func TestMusicDownloadSpoolQuotaExceededStopsBeforeWritingBeyondMax(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 3}}
	source := &scriptedReadCloser{chunks: [][]byte{[]byte("abcdef")}}
	spool, err := startMusicDownloadSpool(context.Background(), source, b.newMusicDownloadSpoolQuota("guild-1"))
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	defer func() { _ = spool.Close() }()

	err = spool.WaitForBuffered(context.Background(), 1)
	if !errors.Is(err, errMusicDownloadSpoolQuotaExceeded) {
		t.Fatalf("WaitForBuffered error = %v, want quota exceeded", err)
	}
	if got := spool.BufferedBytes(); got > 3 {
		t.Fatalf("spool buffered %d bytes beyond max", got)
	}
}

func TestMusicDownloadSpoolQuotaReleaseAllowsSubsequentReserve(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 5}}
	source := &scriptedReadCloser{chunks: [][]byte{[]byte("abc")}}
	spool, err := startMusicDownloadSpool(context.Background(), source, b.newMusicDownloadSpoolQuota("guild-1"))
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	if err := spool.WaitForBuffered(context.Background(), 3); err != nil {
		t.Fatalf("WaitForBuffered returned error: %v", err)
	}
	if err := spool.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	next := b.newMusicDownloadSpoolQuota("guild-1")
	if err := next.Reserve(5); err != nil {
		t.Fatalf("reserve after spool close returned error: %v", err)
	}
	next.Release()
}

func TestMusicDownloadSpoolQuotaReleaseAfterEarlyClose(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 5}}
	source := &scriptedReadCloser{chunks: [][]byte{[]byte("abc")}}
	spool, err := startMusicDownloadSpool(context.Background(), source, b.newMusicDownloadSpoolQuota("guild-1"))
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	if err := spool.WaitForBuffered(context.Background(), 3); err != nil {
		t.Fatalf("WaitForBuffered returned error: %v", err)
	}
	if err := spool.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	next := b.newMusicDownloadSpoolQuota("guild-1")
	if err := next.Reserve(5); err != nil {
		t.Fatalf("reserve after early close returned error: %v", err)
	}
	next.Release()
}
