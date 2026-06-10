package music

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSessionSnapshotReportsCurrentAndQueuedTracks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 1)
	release := make(chan struct{})
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		<-release
		return nil
	})
	defer close(release)

	first := Track{URL: "https://example.test/1", Title: "first"}
	second := Track{URL: "https://example.test/2", Title: "second"}
	if err := manager.Enqueue(ctx, "guild-1", first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for first track playback")
	}
	if err := manager.Enqueue(ctx, "guild-1", second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}

	snapshot := manager.Snapshot("guild-1")
	if !snapshot.Playing || snapshot.Current == nil || snapshot.Current.Title != "first" {
		t.Fatalf("snapshot current = %+v, playing=%v; want first playing", snapshot.Current, snapshot.Playing)
	}
	if len(snapshot.Queue) != 1 || snapshot.Queue[0].Title != "second" {
		t.Fatalf("snapshot queue = %+v, want second queued", snapshot.Queue)
	}
}

func TestSessionSkipCancelsCurrentAndStartsNextTrack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 4)
	cancelled := make(chan string, 3)
	manager := NewSessionManager(func(playCtx context.Context, track Track) error {
		started <- track
		<-playCtx.Done()
		cancelled <- track.Title
		return playCtx.Err()
	})

	first := Track{URL: "https://example.test/1", Title: "first"}
	second := Track{URL: "https://example.test/2", Title: "second"}
	if err := manager.Enqueue(ctx, "guild-1", first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "first" {
		t.Fatalf("first started track = %q, want first", got)
	}
	if err := manager.Enqueue(ctx, "guild-1", second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}

	if !manager.Skip("guild-1") {
		t.Fatal("Skip returned false, want true")
	}
	if got := waitString(ctx, t, cancelled); got != "first" {
		t.Fatalf("cancelled track = %q, want first", got)
	}
	if got := waitTrackTitle(ctx, t, started); got != "second" {
		t.Fatalf("second started track = %q, want second", got)
	}
	if !manager.Previous("guild-1") {
		t.Fatal("first Previous returned false, want current restart")
	}
	if got := waitTrackTitle(ctx, t, started); got != "second" {
		t.Fatalf("first Previous started track = %q, want second restart", got)
	}
	if !manager.Previous("guild-1") {
		t.Fatal("second Previous returned false, want skipped track")
	}
	if got := waitTrackTitle(ctx, t, started); got != "first" {
		t.Fatalf("second Previous started track = %q, want skipped first track", got)
	}
}

func TestSessionSkipContinuesWhenCancelledPlaybackReturnsNonContextError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 2)
	cancelled := make(chan string, 1)
	manager := NewSessionManager(func(playCtx context.Context, track Track) error {
		started <- track
		<-playCtx.Done()
		cancelled <- track.Title
		return errors.New("transcoder closed before cancellation propagated")
	})

	first := Track{URL: "https://example.test/1", Title: "first"}
	second := Track{URL: "https://example.test/2", Title: "second"}
	if err := manager.Enqueue(ctx, "guild-1", first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "first" {
		t.Fatalf("started track = %q, want first", got)
	}
	if err := manager.Enqueue(ctx, "guild-1", second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}

	if !manager.Skip("guild-1") {
		t.Fatal("Skip returned false, want true")
	}
	if got := waitString(ctx, t, cancelled); got != "first" {
		t.Fatalf("cancelled track = %q, want first", got)
	}
	if got := waitTrackTitle(ctx, t, started); got != "second" {
		t.Fatalf("next started track = %q, want second", got)
	}
	snapshot := manager.Snapshot("guild-1")
	if !snapshot.Playing || snapshot.Current == nil || snapshot.Current.Title != "second" {
		t.Fatalf("snapshot after skipped error = %+v, want second still playing", snapshot)
	}
}

func TestSessionPlaybackErrorStartsNextQueuedTrack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 2)
	firstCanFail := make(chan struct{})
	manager := NewSessionManager(func(playCtx context.Context, track Track) error {
		started <- track
		if track.Title == "first" {
			<-firstCanFail
			return errors.New("decoder failed")
		}
		<-playCtx.Done()
		return playCtx.Err()
	})
	defer manager.Shutdown()

	first := Track{URL: "https://example.test/1", Title: "first"}
	second := Track{URL: "https://example.test/2", Title: "second"}
	if err := manager.Enqueue(ctx, "guild-1", first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "first" {
		t.Fatalf("started track = %q, want first", got)
	}
	if err := manager.Enqueue(ctx, "guild-1", second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}

	close(firstCanFail)
	if got := waitTrackTitle(ctx, t, started); got != "second" {
		t.Fatalf("next started track = %q, want second", got)
	}
	snapshot := manager.Snapshot("guild-1")
	if !snapshot.Playing || snapshot.Current == nil || snapshot.Current.Title != "second" {
		t.Fatalf("snapshot after playback error = %+v, want second playing", snapshot)
	}
}

func TestSessionPlaybackTimeoutStartsNextQueuedTrack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 2)
	manager := NewSessionManager(func(playCtx context.Context, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	}, WithPlaybackTimeout(10*time.Millisecond))
	defer manager.Shutdown()

	first := Track{URL: "https://example.test/1", Title: "first"}
	second := Track{URL: "https://example.test/2", Title: "second"}
	if err := manager.Enqueue(ctx, "guild-1", first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "first" {
		t.Fatalf("started track = %q, want first", got)
	}
	if err := manager.Enqueue(ctx, "guild-1", second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}

	if got := waitTrackTitle(ctx, t, started); got != "second" {
		t.Fatalf("next started track = %q, want second", got)
	}
	snapshot := manager.Snapshot("guild-1")
	if !snapshot.Playing || snapshot.Current == nil || snapshot.Current.Title != "second" {
		t.Fatalf("snapshot after playback timeout = %+v, want second playing", snapshot)
	}
}

func TestSessionStopCancelsCurrentAndClearsQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 1)
	cancelled := make(chan string, 1)
	manager := NewSessionManager(func(playCtx context.Context, track Track) error {
		started <- track
		<-playCtx.Done()
		cancelled <- track.Title
		return playCtx.Err()
	})

	first := Track{URL: "https://example.test/1", Title: "first"}
	second := Track{URL: "https://example.test/2", Title: "second"}
	if err := manager.Enqueue(ctx, "guild-1", first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "first" {
		t.Fatalf("started track = %q, want first", got)
	}
	if err := manager.Enqueue(ctx, "guild-1", second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}

	if !manager.Stop("guild-1") {
		t.Fatal("Stop returned false, want true")
	}
	if got := waitString(ctx, t, cancelled); got != "first" {
		t.Fatalf("cancelled track = %q, want first", got)
	}
	snapshot := manager.Snapshot("guild-1")
	if snapshot.Playing || snapshot.Current != nil || len(snapshot.Queue) != 0 {
		t.Fatalf("snapshot after stop = %+v, want idle empty session", snapshot)
	}
}

func TestSessionStopThenImmediateEnqueueKeepsNewPlaybackControllable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 2)
	finished := make(chan string, 2)
	firstCanReturn := make(chan struct{})
	secondCancelled := make(chan struct{}, 1)
	manager := NewSessionManager(func(playCtx context.Context, track Track) error {
		started <- track
		if track.Title == "first" {
			<-playCtx.Done()
			<-firstCanReturn
			finished <- track.Title
			return playCtx.Err()
		}
		<-playCtx.Done()
		secondCancelled <- struct{}{}
		finished <- track.Title
		return playCtx.Err()
	})

	first := Track{URL: "https://example.test/1", Title: "first"}
	second := Track{URL: "https://example.test/2", Title: "second"}
	if err := manager.Enqueue(ctx, "guild-1", first); err != nil {
		t.Fatalf("Enqueue first returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "first" {
		t.Fatalf("started track = %q, want first", got)
	}
	stopResult := make(chan bool, 1)
	go func() {
		stopResult <- manager.Stop("guild-1")
	}()
	close(firstCanReturn)
	select {
	case ok := <-stopResult:
		if !ok {
			t.Fatal("Stop returned false, want true")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for Stop")
	}
	if err := manager.Enqueue(ctx, "guild-1", second); err != nil {
		t.Fatalf("Enqueue second returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "second" {
		t.Fatalf("started track = %q, want second", got)
	}

	if got := waitString(ctx, t, finished); got != "first" {
		t.Fatalf("finished track = %q, want first", got)
	}
	snapshot := manager.Snapshot("guild-1")
	if !snapshot.Playing || snapshot.Current == nil || snapshot.Current.Title != "second" {
		t.Fatalf("snapshot after old loop exit = %+v, want second still playing", snapshot)
	}
	if !manager.Skip("guild-1") {
		t.Fatal("Skip returned false after stop/re-enqueue, want true")
	}
	select {
	case <-secondCancelled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for second track cancellation")
	}
}

func TestSessionStalePlayLoopDoesNotStartDequeuedTrack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 1)
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		return nil
	})
	session := &guildSession{queue: NewQueue(), playing: false, generation: 2}
	if err := session.queue.Enqueue(Track{URL: "https://example.test/1", Title: "stale"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	manager.sessions["guild-1"] = session

	done := make(chan struct{})
	manager.playLoop(ctx, "guild-1", session, 1, done)

	select {
	case track := <-started:
		t.Fatalf("stale playLoop started %q, want no playback", track.Title)
	default:
	}
	got := session.queue.Snapshot()
	if len(got) != 1 || got[0].Title != "stale" {
		t.Fatalf("stale playLoop queue = %+v, want stale track preserved", got)
	}
}

func TestSessionMoveAndRemoveQueuedTracksUpdateSnapshotOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan Track, 1)
	release := make(chan struct{})
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		<-release
		return nil
	})
	defer close(release)

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/current", Title: "current"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitTrackTitle(ctx, t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/first", Title: "first", QueueItemID: "q-first"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/second", Title: "second", QueueItemID: "q-second"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	if !manager.MoveQueuedTrack("guild-1", "q-second", -1) {
		t.Fatal("MoveQueuedTrack returned false, want true")
	}
	snapshot := manager.Snapshot("guild-1")
	if len(snapshot.Queue) != 2 || snapshot.Queue[0].Title != "second" || snapshot.Queue[1].Title != "first" {
		t.Fatalf("queue after move = %+v, want second then first", snapshot.Queue)
	}
	if !manager.RemoveQueuedTrack("guild-1", "q-second") {
		t.Fatal("RemoveQueuedTrack returned false, want true")
	}
	snapshot = manager.Snapshot("guild-1")
	if len(snapshot.Queue) != 1 || snapshot.Queue[0].Title != "first" {
		t.Fatalf("queue after remove = %+v, want first only", snapshot.Queue)
	}
}

func waitTrackTitle(ctx context.Context, t *testing.T, tracks <-chan Track) string {
	t.Helper()
	select {
	case track := <-tracks:
		return track.Title
	case <-ctx.Done():
		t.Fatal("timed out waiting for track")
		return ""
	}
}

func waitString(ctx context.Context, t *testing.T, values <-chan string) string {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatal("timed out waiting for value")
		return ""
	}
}
