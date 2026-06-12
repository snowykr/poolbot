package music

import (
	"context"
	"testing"
	"time"
)

func TestSessionRequestStopClearsHiddenRetryWithoutWaitingForDisconnect(t *testing.T) {
	manager := NewSessionManager(nil)
	cancelCalled := make(chan struct{}, 1)
	done := make(chan struct{})
	currentTrack := Track{URL: "https://example.test/current", Title: "current", VoiceChannelID: "voice-1"}
	retryTrack := Track{URL: "https://example.test/retry", Title: "retry", VoiceChannelID: "voice-1"}
	returnTrack := Track{URL: "https://example.test/return", Title: "return", VoiceChannelID: "voice-1"}
	previousTrack := Track{URL: "https://example.test/previous", Title: "previous", VoiceChannelID: "voice-1"}

	queue := NewQueue()
	if err := queue.Enqueue(Track{URL: "https://example.test/queued", Title: "queued", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue fixture track returned error: %v", err)
	}

	manager.mu.Lock()
	manager.sessions["guild-1"] = &guildSession{
		queue:                queue,
		playing:              true,
		current:              &currentTrack,
		currentCancel:        func() { cancelCalled <- struct{}{} },
		loopCancel:           func() {},
		done:                 done,
		targetVoiceChannelID: "voice-1",
		skipRequested:        true,
		previousRequested:    true,
		paused:               true,
		restartArmed:         true,
		history:              []Track{previousTrack},
		returnSlot:           &returnTrack,
		previousSlot:         &previousTrack,
		retrySlot: &playbackAttempt{
			Track:         retryTrack,
			ResumeMS:      1000,
			ResumeAttempt: 1,
			SentPackets:   100,
		},
		queueGeneration: 7,
	}
	manager.mu.Unlock()

	result := make(chan bool, 1)
	go func() {
		result <- manager.RequestStop("guild-1")
	}()

	select {
	case stopped := <-result:
		if !stopped {
			t.Fatal("RequestStop returned false, want true")
		}
	case <-time.After(25 * time.Millisecond):
		close(done)
		t.Fatal("RequestStop waited for session completion")
	}

	select {
	case <-cancelCalled:
	default:
		t.Fatal("RequestStop did not cancel active playback")
	}

	manager.mu.Lock()
	session := manager.sessions["guild-1"]
	if session == nil {
		manager.mu.Unlock()
		t.Fatal("session was removed, want stop intent recorded on existing session")
	}
	if !session.stopRequested {
		manager.mu.Unlock()
		t.Fatal("stopRequested = false, want true")
	}
	if session.skipRequested || session.previousRequested || session.paused || session.restartArmed {
		manager.mu.Unlock()
		t.Fatalf("control flags = skip:%t previous:%t paused:%t restart:%t, want all false", session.skipRequested, session.previousRequested, session.paused, session.restartArmed)
	}
	if session.retrySlot != nil || session.returnSlot != nil || session.previousSlot != nil {
		manager.mu.Unlock()
		t.Fatalf("hidden pending slots = retry:%t return:%t previous:%t, want all cleared", session.retrySlot != nil, session.returnSlot != nil, session.previousSlot != nil)
	}
	if queueLen := session.queue.len(); queueLen != 0 {
		manager.mu.Unlock()
		t.Fatalf("queue len = %d, want 0", queueLen)
	}
	manager.mu.Unlock()
}

func TestSessionStopWaitsAfterSharedStopIntent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &retryBlockingDisconnectLifecycle{disconnectStarted: make(chan struct{}), releaseDisconnect: make(chan struct{})}
	started := make(chan Track, 1)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")

	stopReturned := make(chan bool, 1)
	go func() {
		stopReturned <- manager.Stop("guild-1")
	}()

	select {
	case <-lifecycle.disconnectStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for stop-triggered disconnect")
	}
	select {
	case stopped := <-stopReturned:
		t.Fatalf("Stop returned %t before disconnect completed", stopped)
	case <-time.After(30 * time.Millisecond):
	}

	close(lifecycle.releaseDisconnect)
	select {
	case stopped := <-stopReturned:
		if !stopped {
			t.Fatal("Stop returned false, want true")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for Stop to return after disconnect completed")
	}
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return !snapshot.Playing && snapshot.Current == nil && len(snapshot.Queue) == 0
	})
}
