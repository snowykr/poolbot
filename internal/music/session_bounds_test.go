package music

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSessionEnqueueRejectsWhenQueueCapacityExceeded(t *testing.T) {
	started := make(chan struct{}, 1)
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}, WithMaxQueueSize(1))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://www.youtube.com/watch?v=1"}); err != nil {
		t.Fatalf("first enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for first playback")
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://www.youtube.com/watch?v=2"}); err != nil {
		t.Fatalf("second enqueue returned error: %v", err)
	}
	err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://www.youtube.com/watch?v=3"})
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("third enqueue error = %v, want ErrQueueFull", err)
	}
}

func TestSessionPlaybackTimeoutCancelsHungTrack(t *testing.T) {
	cancelled := make(chan struct{}, 1)
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	}, WithPlaybackTimeout(10*time.Millisecond))

	if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://www.youtube.com/watch?v=1"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("playback was not cancelled by timeout")
	}
}
