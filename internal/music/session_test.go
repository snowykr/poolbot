package music

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestQueueAddsTrackFIFO(t *testing.T) {
	queue := NewQueue()
	first := Track{URL: "https://example.test/1", Title: "first", RequestedByID: "user-1"}
	second := Track{URL: "https://example.test/2", Title: "second", RequestedByID: "user-2"}

	if err := queue.Enqueue(first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	if err := queue.Enqueue(second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}

	got := queue.Snapshot()
	if len(got) != 2 {
		t.Fatalf("queue len = %d, want 2", len(got))
	}
	if got[0].Title != "first" || got[1].Title != "second" {
		t.Fatalf("queue order = %q, %q; want first, second", got[0].Title, got[1].Title)
	}
}

func TestSessionStartsFirstTrack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 1)
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		return nil
	})

	track := Track{URL: "https://example.test/1", Title: "first", RequestedByID: "user-1"}
	if err := manager.Enqueue(ctx, "guild-1", track); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	select {
	case got := <-started:
		if got.Title != "first" {
			t.Fatalf("started track title = %q, want first", got.Title)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for first track playback")
	}
}

func TestSessionRejectsEmptyTrack(t *testing.T) {
	manager := NewSessionManager(func(context.Context, Track) error {
		t.Fatal("playback should not be called for invalid track")
		return nil
	})

	err := manager.Enqueue(context.Background(), "guild-1", Track{Title: "missing url"})
	if !errors.Is(err, ErrInvalidTrack) {
		t.Fatalf("Enqueue error = %v, want ErrInvalidTrack", err)
	}
}
