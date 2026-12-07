package music

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type stopTeardownHarness struct {
	manager         *SessionManager
	started         chan Track
	teardownReached chan struct{}
	releaseTeardown func()
}

type stopTeardownConn struct {
	disconnect func()
}

func (c *stopTeardownConn) GuildID() string   { return "guild-1" }
func (c *stopTeardownConn) ChannelID() string { return "voice-1" }
func (c *stopTeardownConn) Disconnect() error {
	c.disconnect()
	return nil
}

func newStopTeardownHarness(blockInDisconnect bool) *stopTeardownHarness {
	harness := &stopTeardownHarness{
		started:         make(chan Track, 4),
		teardownReached: make(chan struct{}),
	}
	release := make(chan struct{})
	var releaseOnce, reachedOnce sync.Once
	harness.releaseTeardown = func() { releaseOnce.Do(func() { close(release) }) }
	holdTeardown := func() {
		first := false
		reachedOnce.Do(func() {
			first = true
			close(harness.teardownReached)
		})
		if first {
			<-release
		}
	}

	lifecycle := VoiceLifecycleFunc(func(context.Context, string, string) (VoiceConnection, error) {
		return &stopTeardownConn{disconnect: func() {
			if blockInDisconnect {
				holdTeardown()
			}
		}}, nil
	})
	player := TrackPlayerFunc(func(ctx context.Context, _ VoiceConnection, track Track) error {
		harness.started <- track
		<-ctx.Done()
		if !blockInDisconnect {
			holdTeardown()
		}
		return ctx.Err()
	})
	harness.manager = NewSessionManager(nil, WithVoiceLifecycle(lifecycle, player))
	return harness
}

func (h *stopTeardownHarness) startAndRequestStop(ctx context.Context, t *testing.T) {
	t.Helper()
	if err := h.manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, h.started, "first")
	if !h.manager.RequestStop("guild-1") {
		t.Fatal("RequestStop reported no active session")
	}
	select {
	case <-h.teardownReached:
	case <-ctx.Done():
		t.Fatal("timed out waiting for stop teardown to begin")
	}
}

type doneObservingContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *doneObservingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestSessionEnqueueDuringStopTeardownPlaysTrackAfterTeardown(t *testing.T) {
	tests := []struct {
		name              string
		blockInDisconnect bool
	}{
		{name: "player has not returned after cancel", blockInDisconnect: false},
		{name: "voice disconnect in progress", blockInDisconnect: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			harness := newStopTeardownHarness(tt.blockInDisconnect)
			t.Cleanup(func() {
				harness.releaseTeardown()
				harness.manager.Shutdown()
			})
			harness.startAndRequestStop(ctx, t)

			enqueueCtx := &doneObservingContext{Context: context.Background(), observed: make(chan struct{})}
			enqueued := make(chan error, 1)
			go func() {
				enqueued <- harness.manager.Enqueue(enqueueCtx, "guild-1", Track{URL: "https://example.test/2", Title: "late", VoiceChannelID: "voice-1"})
			}()
			select {
			case err := <-enqueued:
				enqueued <- err
			case <-enqueueCtx.observed:
			case <-ctx.Done():
				t.Fatal("timed out waiting for enqueue to reach stop teardown")
			}

			harness.releaseTeardown()
			select {
			case err := <-enqueued:
				if err != nil {
					t.Fatalf("enqueue during stop teardown returned error: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("timed out waiting for enqueue after stop teardown")
			}
			mustStartTrack(ctx, t, harness.started, "late")
		})
	}
}

func TestSessionEnqueueDuringStopTeardownReportsErrorWhenCallerGivesUp(t *testing.T) {
	tests := []struct {
		name      string
		waitLimit time.Duration
		cancelCtx bool
		wantCause error
	}{
		{name: "caller context cancelled", waitLimit: time.Hour, cancelCtx: true, wantCause: context.Canceled},
		{name: "teardown outlasts wait limit", waitLimit: time.Nanosecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			harness := newStopTeardownHarness(true)
			harness.manager.stopTeardownEnqueueWait = tt.waitLimit
			t.Cleanup(func() {
				harness.releaseTeardown()
				harness.manager.Shutdown()
			})
			harness.startAndRequestStop(ctx, t)

			enqueueCtx, cancelEnqueue := context.WithCancel(context.Background())
			defer cancelEnqueue()
			if tt.cancelCtx {
				cancelEnqueue()
			}
			err := harness.manager.Enqueue(enqueueCtx, "guild-1", Track{URL: "https://example.test/2", Title: "late", VoiceChannelID: "voice-1"})
			if !errors.Is(err, ErrStopInProgress) {
				t.Fatalf("enqueue during stop teardown error = %v, want ErrStopInProgress", err)
			}
			if tt.wantCause != nil && !errors.Is(err, tt.wantCause) {
				t.Fatalf("enqueue during stop teardown error = %v, want cause %v", err, tt.wantCause)
			}

			harness.releaseTeardown()
			waitForSnapshot(ctx, t, harness.manager, "guild-1", func(snapshot SessionSnapshot) bool {
				return !snapshot.Playing && snapshot.Current == nil && len(snapshot.Queue) == 0
			})
			select {
			case track := <-harness.started:
				t.Fatalf("rejected track %q was played", track.Title)
			default:
			}
		})
	}
}
