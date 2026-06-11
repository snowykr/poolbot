package music

import (
	"context"
	"testing"
	"time"
)

func TestSessionSnapshotReportsPlaybackTimes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	fixed := time.Unix(1710000000, 0)
	started := make(chan Track, 1)
	release := make(chan struct{})
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		<-release
		return nil
	})
	manager.now = func() time.Time { return fixed }
	defer close(release)

	track := Track{URL: "https://example.test/1", Title: "first", Duration: "3:21"}
	if err := manager.Enqueue(ctx, "guild-1", track); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")

	snapshot := manager.Snapshot("guild-1")
	if !snapshot.CurrentStartedAt.Equal(fixed) {
		t.Fatalf("CurrentStartedAt = %v, want %v", snapshot.CurrentStartedAt, fixed)
	}
	wantEnd := fixed.Add(3*time.Minute + 21*time.Second)
	if !snapshot.CurrentEstimatedEndAt.Equal(wantEnd) {
		t.Fatalf("CurrentEstimatedEndAt = %v, want %v", snapshot.CurrentEstimatedEndAt, wantEnd)
	}
}
func TestSessionSnapshotExtendsEstimatedEndAfterPause(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	startedAt := time.Unix(1710000000, 0)
	now := startedAt
	started := make(chan Track, 1)
	release := make(chan struct{})
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		<-release
		return nil
	})
	manager.now = func() time.Time { return now }
	defer close(release)

	track := Track{URL: "https://example.test/1", Title: "first", Duration: "3:21"}
	if err := manager.Enqueue(ctx, "guild-1", track); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")

	originalEnd := startedAt.Add(3*time.Minute + 21*time.Second)
	if got := manager.Snapshot("guild-1").CurrentEstimatedEndAt; !got.Equal(originalEnd) {
		t.Fatalf("CurrentEstimatedEndAt before pause = %v, want %v", got, originalEnd)
	}

	now = startedAt.Add(30 * time.Second)
	if !manager.Pause("guild-1") {
		t.Fatal("Pause returned false")
	}
	now = startedAt.Add(90 * time.Second)
	if !manager.Resume("guild-1") {
		t.Fatal("Resume returned false")
	}

	wantEnd := originalEnd.Add(60 * time.Second)
	if got := manager.Snapshot("guild-1").CurrentEstimatedEndAt; !got.Equal(wantEnd) {
		t.Fatalf("CurrentEstimatedEndAt after pause = %v, want %v", got, wantEnd)
	}
}

func TestSessionSnapshotPlaybackEndTimeUncomputable(t *testing.T) {
	tests := []struct {
		name  string
		track Track
	}{
		{name: "unknown", track: Track{URL: "https://example.test/unknown", Title: "unknown", Duration: ""}},
		{name: "unparseable", track: Track{URL: "https://example.test/unparseable", Title: "unparseable", Duration: "not-a-duration"}},
		{name: "live", track: Track{URL: "https://example.test/live", Title: "live", Duration: "3:21", IsLive: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			fixed := time.Unix(1710000000, 0)
			started := make(chan Track, 1)
			release := make(chan struct{})
			manager := NewSessionManager(func(_ context.Context, track Track) error {
				started <- track
				<-release
				return nil
			})
			manager.now = func() time.Time { return fixed }
			defer close(release)

			if err := manager.Enqueue(ctx, "guild-1", tt.track); err != nil {
				t.Fatalf("Enqueue returned error: %v", err)
			}
			mustStartTrack(ctx, t, started, tt.track.Title)

			snapshot := manager.Snapshot("guild-1")
			if !snapshot.CurrentStartedAt.Equal(fixed) {
				t.Fatalf("CurrentStartedAt = %v, want %v", snapshot.CurrentStartedAt, fixed)
			}
			if !snapshot.CurrentEstimatedEndAt.IsZero() {
				t.Fatalf("CurrentEstimatedEndAt = %v, want zero", snapshot.CurrentEstimatedEndAt)
			}
		})
	}
}

func TestSessionSnapshotClearsPlaybackTimesAfterStop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	fixed := time.Unix(1710000000, 0)
	started := make(chan Track, 1)
	manager := NewSessionManager(func(playCtx context.Context, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})
	manager.now = func() time.Time { return fixed }

	track := Track{URL: "https://example.test/1", Title: "first", Duration: "3:21"}
	if err := manager.Enqueue(ctx, "guild-1", track); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if !manager.Stop("guild-1") {
		t.Fatal("Stop returned false, want true")
	}
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return snapshot.Current == nil && !snapshot.Playing
	})
	snapshot := manager.Snapshot("guild-1")
	if !snapshot.CurrentStartedAt.IsZero() || !snapshot.CurrentEstimatedEndAt.IsZero() {
		t.Fatalf("playback times after stop = %v/%v, want zero", snapshot.CurrentStartedAt, snapshot.CurrentEstimatedEndAt)
	}
}

func TestSessionSnapshotClearsPlaybackTimesAfterTerminalEmpty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	fixed := time.Unix(1710000000, 0)
	started := make(chan Track, 1)
	release := make(chan struct{})
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		<-release
		return nil
	})
	manager.now = func() time.Time { return fixed }

	track := Track{URL: "https://example.test/1", Title: "first", Duration: "3:21"}
	if err := manager.Enqueue(ctx, "guild-1", track); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	close(release)

	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return snapshot.Current == nil && !snapshot.Playing
	})
	snapshot := manager.Snapshot("guild-1")
	if !snapshot.CurrentStartedAt.IsZero() || !snapshot.CurrentEstimatedEndAt.IsZero() {
		t.Fatalf("playback times after terminal empty = %v/%v, want zero", snapshot.CurrentStartedAt, snapshot.CurrentEstimatedEndAt)
	}
}
