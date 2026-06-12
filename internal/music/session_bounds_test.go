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

func TestSessionPlaybackTimeoutIgnoresPausedDuration(t *testing.T) {
	const timeout = 20 * time.Millisecond

	started := make(chan struct{}, 1)
	allowWait := make(chan struct{})
	finished := make(chan error, 1)
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		started <- struct{}{}
		<-allowWait
		err := PlaybackControlFromContext(ctx).WaitIfPaused(ctx)
		finished <- err
		return err
	}, WithPlaybackTimeout(timeout))
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://www.youtube.com/watch?v=1"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("playback did not start")
	}
	if !manager.Pause("guild-1") {
		t.Fatal("Pause returned false")
	}
	close(allowWait)

	select {
	case err := <-finished:
		t.Fatalf("playback finished while paused with error %v", err)
	case <-time.After(3 * timeout):
	}

	if !manager.Resume("guild-1") {
		t.Fatal("Resume returned false")
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("playback returned error after resume: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("playback did not resume")
	}
}

func TestSessionPlaybackTimeoutCancelsAfterPausedDuration(t *testing.T) {
	const timeout = 30 * time.Millisecond

	started := make(chan struct{}, 1)
	allowWait := make(chan struct{})
	cancelled := make(chan struct{}, 1)
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		started <- struct{}{}
		<-allowWait
		if err := PlaybackControlFromContext(ctx).WaitIfPaused(ctx); err != nil {
			cancelled <- struct{}{}
			return err
		}
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	}, WithPlaybackTimeout(timeout))
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://www.youtube.com/watch?v=1"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("playback did not start")
	}
	if !manager.Pause("guild-1") {
		t.Fatal("Pause returned false")
	}
	close(allowWait)

	select {
	case <-cancelled:
		t.Fatal("playback timeout elapsed while paused")
	case <-time.After(3 * timeout):
	}

	if !manager.Resume("guild-1") {
		t.Fatal("Resume returned false")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("playback was not cancelled after resumed timeout elapsed")
	}
}

func TestSessionPlaybackTimeoutPreservesRemainingBudgetAfterPause(t *testing.T) {
	const timeout = 300 * time.Millisecond
	const activeBeforePause = 180 * time.Millisecond

	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		started <- struct{}{}
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	}, WithPlaybackTimeout(timeout))
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://www.youtube.com/watch?v=1"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("playback did not start")
	}

	time.Sleep(activeBeforePause)
	if !manager.Pause("guild-1") {
		t.Fatal("Pause returned false")
	}
	select {
	case <-cancelled:
		t.Fatal("playback timeout elapsed before pause")
	default:
	}
	select {
	case <-cancelled:
		t.Fatal("playback timeout elapsed while paused")
	case <-time.After(timeout):
	}

	resumedAt := time.Now()
	if !manager.Resume("guild-1") {
		t.Fatal("Resume returned false")
	}
	select {
	case <-cancelled:
		if elapsed := time.Since(resumedAt); elapsed > timeout-activeBeforePause+100*time.Millisecond {
			t.Fatalf("playback timeout elapsed after %v, want remaining active budget", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("playback was not cancelled after resumed timeout elapsed")
	}
}

func TestSessionPlaybackDefaultHasNoFixedTimeout(t *testing.T) {
	manager := NewSessionManager(nil)
	if got := manager.playbackTimeout(Track{}); got != unlimitedPlaybackTime {
		t.Fatalf("default playback timeout = %v, want unlimited", got)
	}
}

func TestSessionPlaybackTimeoutFuncReceivesCurrentTrack(t *testing.T) {
	seen := make(chan Track, 1)
	cancelled := make(chan struct{}, 1)
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	}, WithPlaybackTimeoutFunc(func(track Track) time.Duration {
		seen <- track
		return 10 * time.Millisecond
	}))

	track := Track{URL: "https://www.youtube.com/watch?v=1", Title: "current"}
	if err := manager.Enqueue(context.Background(), "guild-1", track); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	select {
	case got := <-seen:
		if got.Title != track.Title {
			t.Fatalf("timeout policy saw track %+v, want %+v", got, track)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout policy was not called")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("playback was not cancelled by timeout function")
	}
}

func TestUnknownDurationPlaybackCancellation(t *testing.T) {
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	manager := NewSessionManager(func(ctx context.Context, _ Track) error {
		started <- struct{}{}
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	}, WithPlaybackTimeoutFunc(func(Track) time.Duration { return 0 }))
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://www.youtube.com/watch?v=1"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("playback did not start")
	}
	if !manager.Stop("guild-1") {
		t.Fatal("Stop returned false")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("cancel-only playback was not cancelled by stop")
	}
}

func TestSessionRejectsDifferentVoiceChannelWhileGuildLocked(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	manager := NewSessionManager(func(_ context.Context, _ Track) error {
		started <- struct{}{}
		<-release
		return nil
	})
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", Track{
		URL:            "https://www.youtube.com/watch?v=1",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("first enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first playback")
	}

	err := manager.Enqueue(context.Background(), "guild-1", Track{
		URL:            "https://www.youtube.com/watch?v=2",
		VoiceChannelID: "voice-2",
	})
	if !errors.Is(err, ErrVoiceChannelConflict) {
		t.Fatalf("second enqueue error = %v, want ErrVoiceChannelConflict", err)
	}
	close(release)
}

func TestSessionReleasesVoiceChannelAfterQueueDrains(t *testing.T) {
	release := make(chan struct{})
	manager := NewSessionManager(func(_ context.Context, _ Track) error {
		<-release
		return nil
	})
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", Track{
		URL:            "https://www.youtube.com/watch?v=1",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("first enqueue returned error: %v", err)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "voice-1" {
		t.Fatalf("target voice channel = %q, want voice-1", got)
	}
	close(release)
	awaitMusicTargetVoiceChannel(t, manager, "guild-1", "")

	if err := manager.Enqueue(context.Background(), "guild-1", Track{
		URL:            "https://www.youtube.com/watch?v=2",
		VoiceChannelID: "voice-2",
	}); err != nil {
		t.Fatalf("enqueue after drain returned error: %v", err)
	}
}

func TestSessionStopKeepsVoiceLockUntilPlaybackCleanup(t *testing.T) {
	started := make(chan struct{}, 1)
	observedTarget := make(chan string, 1)
	var manager *SessionManager
	manager = NewSessionManager(func(ctx context.Context, _ Track) error {
		started <- struct{}{}
		<-ctx.Done()
		observedTarget <- manager.CurrentTargetVoiceChannelID("guild-1")
		return ctx.Err()
	})
	defer manager.Shutdown()

	if err := manager.Enqueue(context.Background(), "guild-1", Track{
		URL:            "https://www.youtube.com/watch?v=1",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback")
	}

	stopped := make(chan bool, 1)
	go func() {
		stopped <- manager.Stop("guild-1")
	}()

	select {
	case got := <-observedTarget:
		if got != "voice-1" {
			t.Fatalf("target voice channel during cleanup = %q, want voice-1", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback cleanup")
	}
	select {
	case ok := <-stopped:
		if !ok {
			t.Fatal("Stop returned false")
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not wait for playback cleanup")
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("target voice channel after stop = %q, want empty", got)
	}
}

func awaitMusicTargetVoiceChannel(t *testing.T, manager *SessionManager, guildID, expected string) {
	t.Helper()
	deadline := time.After(time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if got := manager.CurrentTargetVoiceChannelID(guildID); got == expected {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for target voice channel %q", expected)
		case <-tick.C:
		}
	}
}
