package music

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSessionRecoverableTransportFailureRetriesSameTrackBeforeQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 3)
	attempts := make(chan PlaybackAttempt, 3)
	failedFirst := false
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		attempt, _ := PlaybackAttemptFromContext(playCtx)
		attempts <- attempt
		if track.Title == "first" && !failedFirst {
			failedFirst = true
			return &RecoverableTransportPlaybackError{SentPackets: 3118, ResumeMS: 59360, ResumeAttempt: attempt.ResumeAttempt, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", Duration: "3:00", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", Duration: "3:00", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}

	mustStartTrack(ctx, t, started, "first")
	mustStartTrack(ctx, t, started, "first")
	mustStartTrack(ctx, t, started, "second")
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return !snapshot.Playing && snapshot.Current == nil && len(snapshot.Queue) == 0
	})

	firstAttempt := <-attempts
	retryAttempt := <-attempts
	if firstAttempt.ResumeAttempt != 0 || firstAttempt.ResumeMS != 0 {
		t.Fatalf("first attempt metadata = %#v, want zero metadata", firstAttempt)
	}
	if retryAttempt.ResumeAttempt != 1 || retryAttempt.ResumeMS != 59360 || retryAttempt.SentPackets != 3118 || retryAttempt.Classification != "udp_write" {
		t.Fatalf("retry attempt metadata = %#v, want resume attempt metadata", retryAttempt)
	}
	joins, disconnects := lifecycle.counts()
	if joins != 2 || disconnects != 2 {
		t.Fatalf("joins/disconnects = %d/%d, want 2/2", joins, disconnects)
	}
}

func TestSessionRecoverableTransportRetryIsBounded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 3)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(_ context.Context, _ VoiceConnection, track Track) error {
		started <- track
		if track.Title == "first" {
			return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 0, ResumeAttempt: -1, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}

	mustStartTrack(ctx, t, started, "first")
	mustStartTrack(ctx, t, started, "first")
	mustStartTrack(ctx, t, started, "second")
	select {
	case track := <-started:
		t.Fatalf("unexpected extra playback %q", track.Title)
	case <-time.After(25 * time.Millisecond):
	}
}

func TestSessionRecoverableTransportRetryPolicyBlocksRetryAndClearsQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 3)
	releaseFirst := make(chan struct{})
	logged := make(chan SessionLogEvent, 4)
	manager := NewSessionManager(nil,
		WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(_ context.Context, _ VoiceConnection, track Track) error {
			started <- track
			if track.Title == "first" {
				<-releaseFirst
				return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 1000, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
			}
			return nil
		})),
		WithRecoverableRetryPolicy(func(_, _ string) bool { return false }),
		WithLogCallback(func(event SessionLogEvent) { logged <- event }),
	)

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	close(releaseFirst)

	select {
	case track := <-started:
		t.Fatalf("unexpected retry or queued playback after retry policy blocked recovery: %q", track.Title)
	case <-time.After(50 * time.Millisecond):
	}
	snapshot := manager.Snapshot("guild-1")
	if snapshot.Playing || snapshot.Current != nil || len(snapshot.Queue) != 0 {
		t.Fatalf("snapshot after blocked retry = %+v, want terminal empty session", snapshot)
	}
	joins, disconnects := lifecycle.counts()
	if joins != 1 || disconnects != 1 {
		t.Fatalf("joins/disconnects = %d/%d, want 1/1", joins, disconnects)
	}

	foundBlockedLog := false
	for {
		select {
		case event := <-logged:
			if event.Reason == "recoverable_voice_transport_retry_blocked" && event.ClearQueue {
				foundBlockedLog = true
			}
		default:
			if !foundBlockedLog {
				t.Fatal("missing retry blocked log with clear_queue=true")
			}
			return
		}
	}
}

func TestSessionRecoverableTransportFailureDoesNotOverrideSkip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 3)
	release := make(chan struct{})
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		if track.Title == "first" {
			<-release
			return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 0, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if !manager.Skip("guild-1") {
		t.Fatal("Skip returned false")
	}
	close(release)
	mustStartTrack(ctx, t, started, "second")
}

type retryBlockingDisconnectLifecycle struct {
	disconnectStarted chan struct{}
	releaseDisconnect chan struct{}
	joins             int
}

func (l *retryBlockingDisconnectLifecycle) Join(context.Context, string, string) (VoiceConnection, error) {
	l.joins++
	return &retryBlockingDisconnectConn{lifecycle: l, guildID: "guild-1", channelID: "voice-1"}, nil
}

type retryBlockingDisconnectConn struct {
	lifecycle *retryBlockingDisconnectLifecycle
	guildID   string
	channelID string
}

func (c *retryBlockingDisconnectConn) GuildID() string   { return c.guildID }
func (c *retryBlockingDisconnectConn) ChannelID() string { return c.channelID }
func (c *retryBlockingDisconnectConn) Disconnect() error {
	select {
	case <-c.lifecycle.disconnectStarted:
	default:
		close(c.lifecycle.disconnectStarted)
	}
	<-c.lifecycle.releaseDisconnect
	return nil
}

func TestSessionRetryGapSuppressesMisleadingIdleEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &retryBlockingDisconnectLifecycle{disconnectStarted: make(chan struct{}), releaseDisconnect: make(chan struct{})}
	started := make(chan Track, 3)
	events := make(chan SessionEvent, 8)
	manager := NewSessionManager(nil,
		WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
			started <- track
			if track.Title == "first" {
				return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 0, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
			}
			return nil
		})),
		WithEventCallback(func(event SessionEvent) { events <- event }),
	)

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	<-lifecycle.disconnectStarted
	time.Sleep(25 * time.Millisecond)

	drainEvents := true
	for drainEvents {
		select {
		case <-events:
		default:
			drainEvents = false
		}
	}

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	select {
	case event := <-events:
		if event.Snapshot.Current == nil {
			t.Fatalf("received misleading idle event while retry hidden: %#v", event.Snapshot)
		}
	case <-time.After(25 * time.Millisecond):
	}

	close(lifecycle.releaseDisconnect)
	mustStartTrack(ctx, t, started, "first")
	mustStartTrack(ctx, t, started, "second")
}

func TestSessionSkipClearsHiddenRetryDuringDisconnectGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &retryBlockingDisconnectLifecycle{disconnectStarted: make(chan struct{}), releaseDisconnect: make(chan struct{})}
	started := make(chan Track, 3)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		if track.Title == "first" {
			return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 0, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	<-lifecycle.disconnectStarted

	if !manager.Skip("guild-1") {
		t.Fatal("Skip returned false during hidden retry gap")
	}
	close(lifecycle.releaseDisconnect)
	mustStartTrack(ctx, t, started, "second")
	select {
	case track := <-started:
		t.Fatalf("unexpected retry after skip during gap: %q", track.Title)
	case <-time.After(25 * time.Millisecond):
	}
}

func TestSessionPreviousDuringHiddenRetryRestartsInterruptedTrack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &retryBlockingDisconnectLifecycle{disconnectStarted: make(chan struct{}), releaseDisconnect: make(chan struct{})}
	started := make(chan Track, 3)
	attempts := make(chan PlaybackAttempt, 3)
	failedFirst := false
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		attempt, _ := PlaybackAttemptFromContext(playCtx)
		attempts <- attempt
		if track.Title == "first" && !failedFirst {
			failedFirst = true
			return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 0, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	<-lifecycle.disconnectStarted
	<-attempts

	if !manager.Previous("guild-1") {
		t.Fatal("Previous returned false during hidden retry gap")
	}
	close(lifecycle.releaseDisconnect)
	mustStartTrack(ctx, t, started, "first")
	restartAttempt := <-attempts
	if restartAttempt.ResumeAttempt != 0 || restartAttempt.ResumeMS != 0 {
		t.Fatalf("previous restart attempt metadata = %#v, want normal restart metadata", restartAttempt)
	}
	mustStartTrack(ctx, t, started, "second")
}

func TestSessionPauseAppliesToHiddenRetryDuringDisconnectGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &retryBlockingDisconnectLifecycle{disconnectStarted: make(chan struct{}), releaseDisconnect: make(chan struct{})}
	started := make(chan Track, 3)
	retryStarted := make(chan struct{})
	releaseRetry := make(chan struct{})
	failedFirst := false
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		attempt, _ := PlaybackAttemptFromContext(playCtx)
		if track.Title == "first" && !failedFirst {
			failedFirst = true
			return &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 0, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("closed udp")}
		}
		if attempt.ResumeAttempt == 1 {
			close(retryStarted)
			<-releaseRetry
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	<-lifecycle.disconnectStarted

	if !manager.Pause("guild-1") {
		t.Fatal("Pause returned false during hidden retry gap")
	}
	close(lifecycle.releaseDisconnect)
	mustStartTrack(ctx, t, started, "first")
	<-retryStarted
	if snapshot := manager.Snapshot("guild-1"); !snapshot.Paused {
		t.Fatalf("retry snapshot Paused = false, want true")
	}
	if !manager.Resume("guild-1") {
		t.Fatal("Resume returned false for paused retry")
	}
	close(releaseRetry)
}

func TestFixedPlaybackTimeoutIsNotResumeAdjusted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &recordingLifecycle{}
	retryStarted := make(chan PlaybackAttempt, 1)
	retrySurvivedInitialWindow := make(chan struct{}, 1)
	retryCancelled := make(chan struct{}, 1)
	failedFirst := false
	manager := NewSessionManager(nil,
		WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
			attempt, _ := PlaybackAttemptFromContext(playCtx)
			if track.Title == "first" && !failedFirst {
				failedFirst = true
				return &RecoverableTransportPlaybackError{SentPackets: 100, ResumeMS: 1000, ResumeAttempt: attempt.ResumeAttempt, Classification: "udp_write", Err: errors.New("closed udp")}
			}
			retryStarted <- attempt
			select {
			case <-playCtx.Done():
				t.Fatalf("fixed timeout retry was canceled immediately after resume offset: %v", playCtx.Err())
			case <-time.After(20 * time.Millisecond):
				retrySurvivedInitialWindow <- struct{}{}
			}
			<-playCtx.Done()
			retryCancelled <- struct{}{}
			return playCtx.Err()
		})),
		WithPlaybackTimeout(50*time.Millisecond),
	)
	defer manager.Shutdown()

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case attempt := <-retryStarted:
		if attempt.ResumeAttempt != 1 || attempt.ResumeMS != 1000 {
			t.Fatalf("retry attempt metadata = %#v, want resume attempt metadata", attempt)
		}
	case <-ctx.Done():
		t.Fatal("retry attempt did not start")
	}
	select {
	case <-retrySurvivedInitialWindow:
	case <-ctx.Done():
		t.Fatal("retry did not survive initial fixed-timeout window")
	}
	select {
	case <-retryCancelled:
	case <-ctx.Done():
		t.Fatal("retry was not eventually canceled by fixed timeout")
	}
}

func TestPlaybackTimeoutFuncRetryResumeOffsetCanExhaustBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	lifecycle := &recordingLifecycle{}
	retryStarted := make(chan PlaybackAttempt, 1)
	retryCancelled := make(chan error, 1)
	failedFirst := false
	manager := NewSessionManager(nil,
		WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
			attempt, _ := PlaybackAttemptFromContext(playCtx)
			if track.Title == "first" && !failedFirst {
				failedFirst = true
				return &RecoverableTransportPlaybackError{SentPackets: 100, ResumeMS: 1000, ResumeAttempt: attempt.ResumeAttempt, Classification: "udp_write", Err: errors.New("closed udp")}
			}
			retryStarted <- attempt
			<-playCtx.Done()
			retryCancelled <- playCtx.Err()
			return playCtx.Err()
		})),
		WithPlaybackTimeoutFunc(func(Track) time.Duration { return 50 * time.Millisecond }),
	)
	defer manager.Shutdown()

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case attempt := <-retryStarted:
		if attempt.ResumeAttempt != 1 || attempt.ResumeMS != 1000 {
			t.Fatalf("retry attempt metadata = %#v, want resume attempt metadata", attempt)
		}
	case <-ctx.Done():
		t.Fatal("retry attempt did not start")
	}
	select {
	case err := <-retryCancelled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("retry cancellation error = %v, want context cancellation", err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("retry with exhausted timeout budget was not canceled")
	}
}
