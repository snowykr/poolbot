package music

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestEnqueueDuringStopTeardown(t *testing.T) {
	tests := []struct {
		name             string
		holdInDisconnect bool
		cancelCaller     bool
		wantErr          error
		wantCause        error
		wantWait         time.Duration
	}{
		{name: "waits for a player that has not returned"},
		{name: "waits for the voice disconnect", holdInDisconnect: true},
		{name: "gives up when the caller does", holdInDisconnect: true, cancelCaller: true, wantErr: ErrStopInProgress, wantCause: context.Canceled},
		{name: "gives up when teardown outlasts the wait limit", holdInDisconnect: true, wantErr: ErrStopInProgress, wantWait: defaultStopTeardownEnqueueWait},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				hold := make(chan struct{})
				release := sync.OnceFunc(func() { close(hold) })
				t.Cleanup(release)
				if tt.holdInDisconnect {
					h.voice.onDisconnect = func(int) { <-hold }
				} else {
					h.onCancel = func(Track) error {
						<-hold
						return nil
					}
				}
				h.enqueue("first")
				h.expectPlay("first")
				if !h.manager.RequestStop(testGuild) {
					t.Fatal("RequestStop returned false")
				}
				synctest.Wait()

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if tt.cancelCaller {
					cancel()
				}
				enqueuedAt := time.Now()
				enqueued := make(chan error, 1)
				go func() { enqueued <- h.manager.Enqueue(ctx, testGuild, track("late")) }()

				if tt.wantErr != nil {
					err := await(t, enqueued, "Enqueue to give up")
					if !errors.Is(err, tt.wantErr) || tt.wantCause != nil && !errors.Is(err, tt.wantCause) {
						t.Fatalf("Enqueue error = %v, want %v (cause %v)", err, tt.wantErr, tt.wantCause)
					}
					if waited := time.Since(enqueuedAt); waited != tt.wantWait {
						t.Fatalf("Enqueue gave up after %v, want %v", waited, tt.wantWait)
					}
					release()
					h.expectIdle()
					h.expectNoPlay()
					return
				}
				expectPending(t, enqueued, "Enqueue during stop teardown")
				release()
				if err := await(t, enqueued, "Enqueue after teardown"); err != nil {
					t.Fatalf("Enqueue after teardown = %v", err)
				}
				h.expectPlay("late")
			})
		})
	}
}

func TestEnqueueDuringQueueEndDisconnectRejoinsAfterIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		release := make(chan struct{})
		t.Cleanup(sync.OnceFunc(func() { close(release) }))
		h.voice.onDisconnect = func(attempt int) {
			if attempt == 1 {
				<-release
			}
		}
		h.enqueue("first")
		h.expectPlay("first").finish(nil)
		synctest.Wait()

		h.enqueue("second")

		h.expectNoPlay()
		h.expectCounts(1, 0)
		release <- struct{}{}
		h.expectPlay("second").finish(nil)
		h.expectIdle()
		h.expectCounts(2, 2)
	})
}
