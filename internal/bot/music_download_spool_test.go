package bot

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/youtube"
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

func TestMusicDownloadSpoolReapsFinishedStreamProcessBeforeSpoolClose(t *testing.T) {
	if info, err := os.Stat("/proc"); err != nil || !info.IsDir() {
		t.Skipf("/proc is unavailable; cannot observe child process reaping: %v", err)
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skipf("/bin/sh is unavailable for fake stream process: %v", err)
	}

	pidPath := filepath.Join(t.TempDir(), "fake-child.pid")
	want := []byte("poolbot-fake-stream-bytes")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	stream, err := youtube.StartStream(ctx, youtube.StreamCommand{
		Binary:       "/bin/sh",
		Args:         []string{"-c", `printf '%s\n' "$$" > "$1"; printf '%s' "$2"`, "poolbot-fake-child", pidPath, string(want)},
		CloseTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartStream returned error: %v", err)
	}

	spool, err := startMusicDownloadSpool(ctx, stream)
	if err != nil {
		_ = stream.Close()
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	defer func() { _ = spool.Close() }()

	data, err := io.ReadAll(spool)
	if err != nil {
		t.Fatalf("ReadAll returned error: %v", err)
	}
	if !bytes.Equal(data, want) {
		t.Fatalf("spooled data = %q, want %q", data, want)
	}

	pidBytes, err := os.ReadFile(pidPath)
	if err != nil {
		t.Fatalf("read fake child pid: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
	if err != nil {
		t.Fatalf("parse fake child pid %q: %v", pidBytes, err)
	}

	assertProcReapedBeforeSpoolClose(t, pid)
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

func TestMusicDownloadSpoolKeepsNoTempFileOnDisk(t *testing.T) {
	tempDir := t.TempDir()
	t.Setenv("TMPDIR", tempDir)
	source := &scriptedReadCloser{chunks: [][]byte{[]byte("data")}}
	spool, err := startMusicDownloadSpool(context.Background(), source)
	if err != nil {
		t.Fatalf("startMusicDownloadSpool returned error: %v", err)
	}
	if err := spool.WaitForBuffered(context.Background(), 4); err != nil {
		t.Fatalf("WaitForBuffered returned error: %v", err)
	}
	assertNoMusicSpoolFiles(t, tempDir, "while the spool is active")
	data, err := io.ReadAll(spool)
	if err != nil || string(data) != "data" {
		t.Fatalf("ReadAll = (%q, %v), want spooled data readable without a file on disk", data, err)
	}
	if err := spool.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	assertNoMusicSpoolFiles(t, tempDir, "after Close")
}

func assertNoMusicSpoolFiles(t *testing.T, tempDir, when string) {
	t.Helper()
	leftovers, err := filepath.Glob(filepath.Join(tempDir, "poolbot-music-*.media"))
	if err != nil {
		t.Fatalf("glob spool temp files: %v", err)
	}
	if len(leftovers) != 0 {
		t.Fatalf("spool temp files on disk %s: %v", when, leftovers)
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

func assertProcReapedBeforeSpoolClose(t *testing.T, pid int) {
	t.Helper()

	procPath := filepath.Join("/proc", strconv.Itoa(pid))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		if _, err := os.Stat(procPath); os.IsNotExist(err) {
			return
		} else if err != nil {
			t.Fatalf("stat fake child process %s: %v", procPath, err)
		}

		select {
		case <-ctx.Done():
			t.Fatalf("fake child process %d still exists before spool.Close(); /proc status:\n%s", pid, readProcStatusForFailure(pid))
		case <-ticker.C:
		}
	}
}

func readProcStatusForFailure(pid int) string {
	status, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "status"))
	if err != nil {
		return err.Error()
	}
	return string(status)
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
