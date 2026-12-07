package bot

import (
	"sync/atomic"
	"testing"
	"time"
)

const (
	backgroundWorkTestTimeout = 30 * time.Second
	handlerReturnTestTimeout  = 5 * time.Second
)

func waitForBackgroundWork(t *testing.T, b *Bot) {
	t.Helper()
	if !b.backgroundWork.wait(backgroundWorkTestTimeout) {
		t.Fatal("timed out waiting for background work to finish")
	}
}

func requireReturnsWhileWorkIsBlocked(t *testing.T, description string, call func()) {
	t.Helper()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		call()
	}()
	select {
	case <-returned:
	case <-time.After(handlerReturnTestTimeout):
		t.Fatalf("%s did not return while its long-running work was blocked", description)
	}
}

func requireSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(backgroundWorkTestTimeout):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func requireReceive[T any](t *testing.T, values <-chan T, description string) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(backgroundWorkTestTimeout):
		t.Fatalf("timed out waiting for %s", description)
		var zero T
		return zero
	}
}

func TestStopWaitsForInFlightBackgroundWork(t *testing.T) {
	b := newTestBot()
	sawShutdown := make(chan struct{})
	release := make(chan struct{})
	var workFinished atomic.Bool
	var sessionClosedAfterWork atomic.Bool
	b.sessionCloseFn = func() error {
		sessionClosedAfterWork.Store(workFinished.Load())
		return nil
	}

	if !b.goBackground("test_work", func() {
		<-b.backgroundContext().Done()
		close(sawShutdown)
		<-release
		workFinished.Store(true)
	}) {
		t.Fatal("expected background work to start before shutdown")
	}

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		b.Stop()
	}()
	requireSignal(t, sawShutdown, "background work to observe shutdown")
	select {
	case <-stopped:
		t.Fatal("Stop returned while background work was still running")
	default:
	}

	close(release)
	requireSignal(t, stopped, "Stop to return after background work finished")
	if !sessionClosedAfterWork.Load() {
		t.Fatal("Stop closed the Discord session before background work finished")
	}
}

func TestBackgroundWorkLifecycle(t *testing.T) {
	t.Run("refuses work after stop", func(t *testing.T) {
		b := newTestBot()
		b.Stop()

		ran := make(chan struct{})
		if b.goBackground("late_work", func() { close(ran) }) {
			t.Fatal("expected background work to be refused after Stop")
		}
		select {
		case <-ran:
			t.Fatal("refused background work must not run")
		default:
		}
	})

	t.Run("recovers a panic and keeps accepting work", func(t *testing.T) {
		b := newTestBot()
		if !b.goBackground("panicking_work", func() { panic("boom") }) {
			t.Fatal("expected panicking work to start")
		}
		waitForBackgroundWork(t, b)

		ran := make(chan struct{})
		if !b.goBackground("next_work", func() { close(ran) }) {
			t.Fatal("expected work to be accepted after a recovered panic")
		}
		requireSignal(t, ran, "work started after a recovered panic")
		waitForBackgroundWork(t, b)
	})

	t.Run("bounds the stop wait when work does not finish", func(t *testing.T) {
		b := newTestBot()
		release := make(chan struct{})
		if !b.goBackground("stuck_work", func() { <-release }) {
			t.Fatal("expected stuck work to start")
		}

		if b.stopBackgroundWork(time.Millisecond) {
			t.Fatal("expected bounded stop wait to report unfinished work")
		}
		close(release)
		waitForBackgroundWork(t, b)
	})
}
