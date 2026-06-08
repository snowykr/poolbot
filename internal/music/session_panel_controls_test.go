package music

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSessionQueueCapacityAllows25PendingTracks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := make(chan Track, 1)
	manager := NewSessionManager(func(ctx context.Context, track Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	}, WithMaxQueueSize(25))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/current", Title: "current"}); err != nil {
		t.Fatalf("current enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for current playback")
	}
	for i := 0; i < 25; i++ {
		if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/pending", Title: "pending"}); err != nil {
			t.Fatalf("pending enqueue %d returned error: %v", i+1, err)
		}
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/overflow", Title: "overflow"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("overflow enqueue error = %v, want ErrQueueFull", err)
	}
	if got := len(manager.Snapshot("guild-1").Queue); got != 25 {
		t.Fatalf("pending queue length = %d, want 25", got)
	}
}

func TestSessionDefaultQueueCapacityAllows25PendingTracks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := make(chan Track, 1)
	manager := NewSessionManager(func(ctx context.Context, track Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/current", Title: "current"}); err != nil {
		t.Fatalf("current enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "current")
	for i := 0; i < 25; i++ {
		if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/pending", Title: "pending"}); err != nil {
			t.Fatalf("default pending enqueue %d returned error: %v", i+1, err)
		}
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/overflow", Title: "overflow"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("default overflow enqueue error = %v, want ErrQueueFull", err)
	}
}

func TestSessionPreviousRestartsThenPlaysHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	started := make(chan Track, 8)
	releaseA := make(chan struct{})
	manager := NewSessionManager(func(ctx context.Context, track Track) error {
		started <- track
		if track.Title == "A" {
			select {
			case <-releaseA:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		<-ctx.Done()
		return ctx.Err()
	})

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/a", Title: "A"}); err != nil {
		t.Fatalf("enqueue A returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "A")
	close(releaseA)
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool { return !snapshot.Playing })

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/b", Title: "B"}); err != nil {
		t.Fatalf("enqueue B returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "B")
	if !manager.Previous("guild-1") {
		t.Fatal("first Previous returned false")
	}
	mustStartTrack(ctx, t, started, "B")
	if snapshot := manager.Snapshot("guild-1"); !snapshot.RestartArmed {
		t.Fatalf("RestartArmed = false after first previous: %+v", snapshot)
	}
	if !manager.Previous("guild-1") {
		t.Fatal("second Previous returned false")
	}
	mustStartTrack(ctx, t, started, "A")
	if got := len(manager.Snapshot("guild-1").Queue); got != 0 {
		t.Fatalf("pending queue length after previous history = %d, want 0", got)
	}
}

func TestSessionPreviousRestartArmClearsAfterTrackAdvance(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	started := make(chan Track, 8)
	releaseA := make(chan struct{})
	releaseB := make(chan struct{})
	manager := NewSessionManager(func(ctx context.Context, track Track) error {
		started <- track
		switch track.Title {
		case "A":
			select {
			case <-releaseA:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		case "B":
			select {
			case <-releaseB:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		default:
			<-ctx.Done()
			return ctx.Err()
		}
	})

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/a", Title: "A"}); err != nil {
		t.Fatalf("enqueue A returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "A")
	close(releaseA)
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool { return !snapshot.Playing })

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/b", Title: "B"}); err != nil {
		t.Fatalf("enqueue B returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/c", Title: "C"}); err != nil {
		t.Fatalf("enqueue C returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "B")
	if !manager.Previous("guild-1") {
		t.Fatal("Previous restart returned false")
	}
	mustStartTrack(ctx, t, started, "B")
	close(releaseB)
	mustStartTrack(ctx, t, started, "C")
	if snapshot := manager.Snapshot("guild-1"); snapshot.RestartArmed {
		t.Fatalf("RestartArmed leaked onto C: %+v", snapshot)
	}
	if !manager.Previous("guild-1") {
		t.Fatal("Previous on C returned false")
	}
	mustStartTrack(ctx, t, started, "C")
}

func TestShutdownDoesNotAdvanceQueuedTracks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := make(chan Track, 2)
	manager := NewSessionManager(func(ctx context.Context, track Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/a", Title: "A"}); err != nil {
		t.Fatalf("enqueue A returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/b", Title: "B"}); err != nil {
		t.Fatalf("enqueue B returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "A")
	manager.Shutdown()
	select {
	case track := <-started:
		t.Fatalf("shutdown should not start queued track, got %q", track.Title)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestLifecycleContextCancelDoesNotAdvanceQueuedTracks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan Track, 2)
	manager := NewSessionManager(func(ctx context.Context, track Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/a", Title: "A"}); err != nil {
		t.Fatalf("enqueue A returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/b", Title: "B"}); err != nil {
		t.Fatalf("enqueue B returned error: %v", err)
	}
	mustStartTrack(context.Background(), t, started, "A")
	cancel()
	select {
	case track := <-started:
		t.Fatalf("lifecycle cancel should not start queued track, got %q", track.Title)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestLifecycleContextCancelAfterTrackCompletionDoesNotAdvanceQueuedTracks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan Track, 2)
	allowFinish := make(chan struct{})
	manager := NewSessionManager(func(ctx context.Context, track Track) error {
		started <- track
		if track.Title == "A" {
			<-allowFinish
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	})

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/a", Title: "A"}); err != nil {
		t.Fatalf("enqueue A returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/b", Title: "B"}); err != nil {
		t.Fatalf("enqueue B returned error: %v", err)
	}
	mustStartTrack(context.Background(), t, started, "A")
	cancel()
	close(allowFinish)
	select {
	case track := <-started:
		t.Fatalf("track-boundary cancel should not start queued track, got %q", track.Title)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestSessionPauseGateBlocksAndResumesPlayback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	frames := make(chan int, 2)
	readyForPause := make(chan struct{})
	continueToGate := make(chan struct{})
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		control := PlaybackControlFromContext(ctx)
		if control == nil {
			t.Fatal("playback context missing PlaybackControl")
		}
		frames <- 1
		close(readyForPause)
		<-continueToGate
		if err := control.WaitIfPaused(ctx); err != nil {
			return err
		}
		frames <- 2
		<-ctx.Done()
		return ctx.Err()
	})

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/a", Title: "A"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	<-readyForPause
	if !manager.Pause("guild-1") {
		t.Fatal("Pause returned false")
	}
	close(continueToGate)
	select {
	case frame := <-frames:
		if frame != 1 {
			t.Fatalf("first frame = %d, want 1", frame)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for first frame")
	}
	select {
	case frame := <-frames:
		t.Fatalf("received frame %d while paused", frame)
	case <-time.After(30 * time.Millisecond):
	}
	if !manager.Resume("guild-1") {
		t.Fatal("Resume returned false")
	}
	select {
	case frame := <-frames:
		if frame != 2 {
			t.Fatalf("second frame = %d, want 2", frame)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for resumed frame")
	}
}

func TestSessionEventCallbackRunsOutsideManagerLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var manager *SessionManager
	callbackCalled := make(chan struct{}, 1)
	manager = NewSessionManager(func(ctx context.Context, _ Track) error {
		<-ctx.Done()
		return ctx.Err()
	}, WithEventCallback(func(event SessionEvent) {
		_ = manager.Snapshot(event.GuildID)
		callbackCalled <- struct{}{}
	}))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.com/a", Title: "A"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-callbackCalled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for callback; callback may be blocked under manager lock")
	}
}

func mustStartTrack(ctx context.Context, t *testing.T, started <-chan Track, title string) {
	t.Helper()
	select {
	case track := <-started:
		if track.Title != title {
			t.Fatalf("started track = %q, want %q", track.Title, title)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for track %q", title)
	}
}

func waitForSnapshot(ctx context.Context, t *testing.T, manager *SessionManager, guildID string, ok func(SessionSnapshot) bool) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if ok(manager.Snapshot(guildID)) {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("timed out waiting for snapshot condition")
		}
	}
}
