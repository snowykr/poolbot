package bot

import (
	"context"
	"os"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestMusicQueueDoesNotSpoolPendingTracks(t *testing.T) {
	started := make(chan string, 2)
	releaseFirst := make(chan struct{})
	b := &Bot{}
	b.playMusicTrackFn = func(ctx context.Context, track music.Track) error {
		started <- track.Title
		if track.Title == "first" {
			select {
			case <-releaseFirst:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	manager := b.getMusicSessionManager()
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{Title: "first", URL: "https://www.youtube.com/watch?v=1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	select {
	case got := <-started:
		if got != "first" {
			t.Fatalf("first started track = %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("first track did not start")
	}
	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{Title: "second", URL: "https://www.youtube.com/watch?v=2"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	select {
	case got := <-started:
		t.Fatalf("pending track started before current playback finished: %q", got)
	case <-time.After(25 * time.Millisecond):
	}
	close(releaseFirst)
	select {
	case got := <-started:
		if got != "second" {
			t.Fatalf("second started track = %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("second track did not start after first finished")
	}
}

func TestMusicSpoolCleanupOnSkipStopShutdown(t *testing.T) {
	tests := []struct {
		name    string
		control func(*music.SessionManager)
	}{
		{name: "skip", control: func(manager *music.SessionManager) { manager.Skip("guild-1") }},
		{name: "stop", control: func(manager *music.SessionManager) { manager.Stop("guild-1") }},
		{name: "shutdown", control: func(manager *music.SessionManager) { manager.Shutdown() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			started := make(chan string, 1)
			done := make(chan struct{}, 1)
			b := &Bot{}
			b.playMusicTrackFn = func(ctx context.Context, track music.Track) error {
				spool, err := startMusicDownloadSpool(ctx, &scriptedReadCloser{chunks: [][]byte{[]byte("data")}})
				if err != nil {
					t.Errorf("startMusicDownloadSpool returned error: %v", err)
					return err
				}
				if err := spool.WaitForBuffered(ctx, 4); err != nil {
					t.Errorf("WaitForBuffered returned error: %v", err)
					_ = spool.Close()
					return err
				}
				started <- spool.path
				<-ctx.Done()
				err = spool.Close()
				done <- struct{}{}
				return err
			}
			manager := b.getMusicSessionManager()
			if err := manager.Enqueue(context.Background(), "guild-1", music.Track{Title: "track", URL: "https://www.youtube.com/watch?v=1"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			var path string
			select {
			case path = <-started:
			case <-time.After(time.Second):
				t.Fatal("playback did not start")
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("expected temp file before control: %v", err)
			}
			tt.control(manager)
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("playback did not finish after control")
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("expected temp file cleanup after %s, stat err=%v", tt.name, err)
			}
		})
	}
}
