package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

const musicDownloadSpoolBufferSize = 128 * 1024

// musicDownloadSpool lets yt-dlp download ahead into a local temp file while
// ffmpeg reads the same bytes at playback pace. That breaks the otherwise
// direct yt-dlp -> ffmpeg -> Discord backpressure chain, so a fast downloader
// can build several minutes of local runway instead of being throttled to
// Discord's 20 ms frame cadence.
type musicDownloadSpool struct {
	ctx    context.Context
	cancel context.CancelFunc
	source io.ReadCloser
	file   *os.File
	done   chan struct{}

	pathStillOnDisk string

	mu              sync.Mutex
	cond            *sync.Cond
	size            int64
	offset          int64
	complete        bool
	err             error
	downloadFailure error
	closed          bool

	closeOnce       sync.Once
	closeErr        error
	sourceCloseOnce sync.Once
	quota           musicDownloadSpoolQuota
}

func startMusicDownloadSpool(ctx context.Context, source io.ReadCloser, quotas ...musicDownloadSpoolQuota) (*musicDownloadSpool, error) {
	if ctx == nil {
		return nil, fmt.Errorf("music download spool context is nil")
	}
	if source == nil {
		return nil, fmt.Errorf("music download spool source is nil")
	}
	var quota musicDownloadSpoolQuota = noopMusicDownloadSpoolQuota{}
	if len(quotas) > 0 && quotas[0] != nil {
		quota = quotas[0]
	}
	file, err := os.CreateTemp("", "poolbot-music-*.media")
	if err != nil {
		return nil, fmt.Errorf("create music download spool: %w", err)
	}
	pathStillOnDisk := file.Name()
	if err := os.Remove(pathStillOnDisk); err == nil {
		pathStillOnDisk = ""
	}
	spoolCtx, cancel := context.WithCancel(ctx)
	spool := &musicDownloadSpool{
		ctx:    spoolCtx,
		cancel: cancel,
		source: source,
		file:   file,
		done:   make(chan struct{}),
		quota:  quota,

		pathStillOnDisk: pathStillOnDisk,
	}
	spool.cond = sync.NewCond(&spool.mu)
	go spool.closeSourceOnCancel()
	go spool.copySource()
	return spool, nil
}

func (s *musicDownloadSpool) closeSourceOnCancel() {
	<-s.ctx.Done()
	s.closeSource()
}

func (s *musicDownloadSpool) closeSource() {
	s.sourceCloseOnce.Do(func() {
		if s.source != nil {
			_ = s.source.Close()
		}
	})
}

func (s *musicDownloadSpool) copySource() {
	defer close(s.done)
	defer s.closeSource()
	buffer := make([]byte, musicDownloadSpoolBufferSize)
	for {
		if err := s.ctx.Err(); err != nil {
			s.finishCopy(err)
			return
		}
		n, readErr := s.source.Read(buffer)
		if n > 0 {
			if err := s.quota.Reserve(int64(n)); err != nil {
				s.failCopy(fmt.Errorf("reserve music download spool: %w", err))
				return
			}
			if _, err := s.file.Write(buffer[:n]); err != nil {
				s.failCopy(fmt.Errorf("write music download spool: %w", err))
				return
			}
			s.mu.Lock()
			s.size += int64(n)
			s.cond.Broadcast()
			s.mu.Unlock()
		}
		if readErr == nil {
			continue
		}
		if errors.Is(readErr, io.EOF) {
			s.finishCopy(nil)
			return
		}
		if err := s.ctx.Err(); err != nil {
			s.finishCopy(err)
			return
		}
		s.failCopy(fmt.Errorf("read music download source: %w", readErr))
		return
	}
}

func (s *musicDownloadSpool) failCopy(failure error) {
	s.completeCopy(failure, failure)
}

func (s *musicDownloadSpool) finishCopy(err error) {
	s.completeCopy(err, nil)
}

func (s *musicDownloadSpool) completeCopy(err, downloadFailure error) {
	s.mu.Lock()
	if !s.complete {
		s.complete = true
		s.err = err
		s.downloadFailure = downloadFailure
		s.closeSource()
	}
	s.cond.Broadcast()
	s.mu.Unlock()
}

func (s *musicDownloadSpool) WaitForBuffered(ctx context.Context, bytes int64) error {
	if s == nil {
		return fmt.Errorf("music download spool is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if bytes <= 0 {
		return nil
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.cond.Broadcast()
			s.mu.Unlock()
		case <-done:
		}
	}()
	defer close(done)

	s.mu.Lock()
	defer s.mu.Unlock()
	for s.size < bytes && !s.complete && !s.closed {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.cond.Wait()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return io.EOF
	}
	if s.err != nil {
		return s.err
	}
	return nil
}

func (s *musicDownloadSpool) WaitForBufferedWithin(ctx context.Context, bytes int64, timeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return s.WaitForBuffered(waitCtx, bytes)
}

func (s *musicDownloadSpool) BufferedBytes() int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

func (s *musicDownloadSpool) Read(buffer []byte) (int, error) {
	if s == nil || s.file == nil {
		return 0, io.EOF
	}
	if len(buffer) == 0 {
		return 0, nil
	}
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return 0, io.EOF
		}
		if s.offset < s.size {
			available := s.size - s.offset
			if available > int64(len(buffer)) {
				available = int64(len(buffer))
			}
			offset := s.offset
			s.offset += available
			s.mu.Unlock()

			n, err := s.file.ReadAt(buffer[:int(available)], offset)
			if n > 0 {
				return n, nil
			}
			if errors.Is(err, io.EOF) {
				return 0, io.EOF
			}
			return n, err
		}
		if s.complete {
			err := s.err
			s.mu.Unlock()
			if err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		s.cond.Wait()
		s.mu.Unlock()
	}
}

func (s *musicDownloadSpool) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.cond.Broadcast()
		s.mu.Unlock()

		s.cancel()
		s.closeSource()
		if s.done != nil {
			<-s.done
		}
		s.mu.Lock()
		closeErr := s.downloadFailure
		s.mu.Unlock()
		if s.quota != nil {
			s.quota.Release()
		}
		if s.file != nil {
			if err := s.file.Close(); err != nil && closeErr == nil {
				closeErr = err
			}
		}
		if s.pathStillOnDisk != "" {
			if err := os.Remove(s.pathStillOnDisk); err != nil && !errors.Is(err, os.ErrNotExist) && closeErr == nil {
				closeErr = err
			}
		}
		s.closeErr = closeErr
	})
	return s.closeErr
}
