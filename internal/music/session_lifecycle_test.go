package music

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type recordingLifecycle struct {
	mu          sync.Mutex
	joins       int
	disconnects int
}

func (l *recordingLifecycle) Join(context.Context, string, string) (VoiceConnection, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.joins++
	return &recordingLifecycleConn{lifecycle: l, guildID: "guild-1", channelID: "voice-1"}, nil
}

func (l *recordingLifecycle) counts() (int, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.joins, l.disconnects
}

type failOnceLifecycle struct {
	recordingLifecycle
	failed bool
}

func (l *failOnceLifecycle) Join(ctx context.Context, guildID, channelID string) (VoiceConnection, error) {
	l.mu.Lock()
	if !l.failed {
		l.failed = true
		l.mu.Unlock()
		return nil, errors.New("join failed once")
	}
	l.mu.Unlock()
	return l.recordingLifecycle.Join(ctx, guildID, channelID)
}

type blockingLifecycle struct {
	started chan struct{}
}

func (l blockingLifecycle) Join(ctx context.Context, _, _ string) (VoiceConnection, error) {
	close(l.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

type canceledJoinLifecycle struct {
	mu          sync.Mutex
	started     chan struct{}
	canceled    chan struct{}
	release     chan struct{}
	disconnects int
}

func newCanceledJoinLifecycle() *canceledJoinLifecycle {
	return &canceledJoinLifecycle{
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
		release:  make(chan struct{}),
	}
}

func (l *canceledJoinLifecycle) Join(ctx context.Context, _, _ string) (VoiceConnection, error) {
	close(l.started)
	<-ctx.Done()
	close(l.canceled)
	<-l.release
	return &canceledJoinConn{lifecycle: l, guildID: "guild-1", channelID: "voice-1"}, nil
}

func (l *canceledJoinLifecycle) disconnectCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.disconnects
}

type canceledJoinConn struct {
	lifecycle *canceledJoinLifecycle
	guildID   string
	channelID string
}

func (c *canceledJoinConn) GuildID() string   { return c.guildID }
func (c *canceledJoinConn) ChannelID() string { return c.channelID }

func (c *canceledJoinConn) Disconnect() error {
	c.lifecycle.mu.Lock()
	c.lifecycle.disconnects++
	c.lifecycle.mu.Unlock()
	return nil
}

type recordingLifecycleConn struct {
	lifecycle *recordingLifecycle
	guildID   string
	channelID string
}

func (c *recordingLifecycleConn) GuildID() string   { return c.guildID }
func (c *recordingLifecycleConn) ChannelID() string { return c.channelID }

func (c *recordingLifecycleConn) Disconnect() error {
	c.lifecycle.mu.Lock()
	c.lifecycle.disconnects++
	c.lifecycle.mu.Unlock()
	return nil
}

func TestSessionVoiceLifecycleKeepsConnectionAcrossNext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 2)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	if !manager.Next("guild-1") {
		t.Fatal("Next returned false")
	}
	mustStartTrack(ctx, t, started, "second")
	joins, disconnects := lifecycle.counts()
	if joins != 1 || disconnects != 0 {
		t.Fatalf("during transition joins/disconnects = %d/%d, want 1/0", joins, disconnects)
	}
	if !manager.Stop("guild-1") {
		t.Fatal("Stop returned false")
	}
	joins, disconnects = lifecycle.counts()
	if joins != 1 || disconnects != 1 {
		t.Fatalf("after stop joins/disconnects = %d/%d, want 1/1", joins, disconnects)
	}
}

func TestSessionVoiceLifecycleKeepsConnectionAcrossPrevious(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 3)
	releaseFirst := make(chan struct{})
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		if track.Title == "first" {
			select {
			case <-releaseFirst:
				return nil
			case <-playCtx.Done():
				return playCtx.Err()
			}
		}
		<-playCtx.Done()
		return playCtx.Err()
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	close(releaseFirst)
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool { return !snapshot.Playing })
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "second")
	if !manager.Previous("guild-1") {
		t.Fatal("Previous returned false")
	}
	mustStartTrack(ctx, t, started, "second")
	joins, disconnects := lifecycle.counts()
	if joins != 2 || disconnects != 1 {
		t.Fatalf("restart previous joins/disconnects = %d/%d, want 2/1 after idle boundary", joins, disconnects)
	}
	if !manager.Stop("guild-1") {
		t.Fatal("Stop returned false")
	}
}
func TestSessionVoiceLifecycleKeepsConnectionAcrossNaturalNext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 2)
	releaseFirst := make(chan struct{})
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		if track.Title == "first" {
			<-releaseFirst
			return nil
		}
		<-playCtx.Done()
		return playCtx.Err()
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	close(releaseFirst)
	mustStartTrack(ctx, t, started, "second")
	joins, disconnects := lifecycle.counts()
	if joins != 1 || disconnects != 0 {
		t.Fatalf("during natural transition joins/disconnects = %d/%d, want 1/0", joins, disconnects)
	}
	if !manager.Stop("guild-1") {
		t.Fatal("Stop returned false")
	}
}

func TestSessionVoiceLifecycleDisconnectsAtQueueEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 1)
	releaseTrack := make(chan struct{})
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(_ context.Context, _ VoiceConnection, track Track) error {
		started <- track
		<-releaseTrack
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "only", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "only")
	close(releaseTrack)
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return !snapshot.Playing && snapshot.Current == nil && len(snapshot.Queue) == 0
	})
	joins, disconnects := lifecycle.counts()
	if joins != 1 || disconnects != 1 {
		t.Fatalf("after queue end joins/disconnects = %d/%d, want 1/1", joins, disconnects)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("target voice after queue end = %q, want empty", got)
	}
}

func TestSessionVoiceLifecyclePlaybackErrorPreservesQueueAndRejoins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 2)
	failFirst := make(chan struct{})
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		if track.Title == "first" {
			<-failFirst
			return errors.New("decoder failed")
		}
		<-playCtx.Done()
		return playCtx.Err()
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	close(failFirst)
	mustStartTrack(ctx, t, started, "second")
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return snapshot.Playing && snapshot.Current != nil && snapshot.Current.Title == "second" && len(snapshot.Queue) == 0
	})
	joins, disconnects := lifecycle.counts()
	if joins != 2 || disconnects != 1 {
		t.Fatalf("after recoverable playback error joins/disconnects = %d/%d, want 2/1", joins, disconnects)
	}
}

func TestSessionVoiceLifecycleJoinFailurePreservesQueuedTracks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &failOnceLifecycle{}
	started := make(chan Track, 1)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "second")
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return snapshot.Playing && snapshot.Current != nil && snapshot.Current.Title == "second" && len(snapshot.Queue) == 0
	})
}

func TestSessionVoiceLifecycleTimeoutPreservesQueueAndRejoins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 2)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})), WithPlaybackTimeout(10*time.Millisecond))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "second")
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return snapshot.Playing && snapshot.Current != nil && snapshot.Current.Title == "second" && len(snapshot.Queue) == 0
	})
	joins, disconnects := lifecycle.counts()
	if joins != 2 || disconnects != 1 {
		t.Fatalf("after timeout recovery joins/disconnects = %d/%d, want 2/1", joins, disconnects)
	}
}

func TestSessionVoiceLifecyclePlaybackErrorLogsQueuePreservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 2)
	failFirst := make(chan struct{})
	logged := make(chan SessionLogEvent, 8)
	manager := NewSessionManager(nil,
		WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(_ context.Context, _ VoiceConnection, track Track) error {
			started <- track
			if track.Title == "first" {
				<-failFirst
				return errors.New("transport closed 4014")
			}
			<-ctx.Done()
			return ctx.Err()
		})),
		WithLogCallback(func(event SessionLogEvent) {
			logged <- event
		}),
	)

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}
	close(failFirst)
	mustStartTrack(ctx, t, started, "second")

	for {
		select {
		case event := <-logged:
			if event.Action == "play_track" && event.Outcome == "failure" {
				if event.ClearQueue {
					t.Fatal("playback failure log unexpectedly cleared queue")
				}
				if event.QueueLen != 1 || event.Error == nil {
					t.Fatalf("unexpected playback failure log: %+v", event)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for playback failure log")
		}
	}
}

func TestSessionStopDisconnectsAndDoesNotRejoinQueuedTrack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
	started := make(chan Track, 2)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second returned error: %v", err)
	}

	stopped := make(chan bool, 1)
	go func() {
		stopped <- manager.Stop("guild-1")
	}()
	select {
	case ok := <-stopped:
		if !ok {
			t.Fatal("Stop returned false")
		}
	case <-ctx.Done():
		t.Fatal("Stop did not return before context deadline")
	}

	snapshot := manager.Snapshot("guild-1")
	if snapshot.Current != nil || len(snapshot.Queue) != 0 || snapshot.Playing {
		t.Fatalf("snapshot after stop = %+v, want terminal empty session", snapshot)
	}
	joins, disconnects := lifecycle.counts()
	if joins != 1 || disconnects != 1 {
		t.Fatalf("after stop joins/disconnects = %d/%d, want 1/1", joins, disconnects)
	}
	select {
	case track := <-started:
		t.Fatalf("Stop started queued track %q", track.Title)
	default:
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("target voice after stop = %q, want empty", got)
	}
}
func TestSessionVoiceLifecycleStopIsIdempotent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := &recordingLifecycle{}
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
	if !manager.Stop("guild-1") {
		t.Fatal("first Stop returned false")
	}
	if manager.Stop("guild-1") {
		t.Fatal("second Stop returned true, want false after terminal cleanup")
	}
	joins, disconnects := lifecycle.counts()
	if joins != 1 || disconnects != 1 {
		t.Fatalf("after double stop joins/disconnects = %d/%d, want 1/1", joins, disconnects)
	}
}

func TestSessionVoiceLifecycleStopCancelsPendingJoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	joinStarted := make(chan struct{})
	manager := NewSessionManager(nil, WithVoiceLifecycle(blockingLifecycle{started: joinStarted}, TrackPlayerFunc(func(context.Context, VoiceConnection, Track) error {
		t.Fatal("player should not run while join is blocked")
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-joinStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for join start")
	}
	stopped := make(chan bool, 1)
	go func() {
		stopped <- manager.Stop("guild-1")
	}()
	select {
	case ok := <-stopped:
		if !ok {
			t.Fatal("Stop returned false")
		}
	case <-ctx.Done():
		t.Fatal("Stop did not cancel pending join")
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("target voice after canceled join = %q, want empty", got)
	}
}

func TestSessionVoiceLifecycleStopAfterCanceledJoinDoesNotStartPlayback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := newCanceledJoinLifecycle()
	started := make(chan Track, 1)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(context.Context, VoiceConnection, Track) error {
		started <- Track{Title: "player should not run after Stop canceled join"}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-lifecycle.started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for join start")
	}
	stopped := make(chan bool, 1)
	go func() {
		stopped <- manager.Stop("guild-1")
	}()
	select {
	case <-lifecycle.canceled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for join cancellation")
	}
	close(lifecycle.release)
	select {
	case ok := <-stopped:
		if !ok {
			t.Fatal("Stop returned false")
		}
	case <-ctx.Done():
		t.Fatal("Stop did not finish after canceled join released")
	}
	select {
	case track := <-started:
		t.Fatalf("player started after Stop canceled join: %q", track.Title)
	default:
	}
	if got := lifecycle.disconnectCount(); got != 1 {
		t.Fatalf("disconnect count after Stop canceled join = %d, want 1", got)
	}
}

func TestSessionVoiceLifecycleShutdownAfterCanceledJoinDoesNotStartPlayback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := newCanceledJoinLifecycle()
	started := make(chan Track, 1)
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(context.Context, VoiceConnection, Track) error {
		started <- Track{Title: "player should not run after Shutdown canceled join"}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-lifecycle.started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for join start")
	}
	shutdownDone := make(chan struct{})
	go func() {
		manager.Shutdown()
		close(shutdownDone)
	}()
	select {
	case <-lifecycle.canceled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for join cancellation")
	}
	close(lifecycle.release)
	select {
	case <-shutdownDone:
	case <-ctx.Done():
		t.Fatal("Shutdown did not finish after canceled join released")
	}
	select {
	case track := <-started:
		t.Fatalf("player started after Shutdown canceled join: %q", track.Title)
	default:
	}
	if got := lifecycle.disconnectCount(); got != 1 {
		t.Fatalf("disconnect count after Shutdown canceled join = %d, want 1", got)
	}
}
