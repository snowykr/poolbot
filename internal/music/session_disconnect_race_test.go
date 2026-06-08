package music

import (
	"context"
	"sync"
	"testing"
	"time"
)

type blockingDisconnectLifecycle struct {
	mu              sync.Mutex
	joins           int
	disconnects     int
	firstDisconnect chan struct{}
	releaseFirst    chan struct{}
	secondJoin      chan struct{}
}

func newBlockingDisconnectLifecycle() *blockingDisconnectLifecycle {
	return &blockingDisconnectLifecycle{
		firstDisconnect: make(chan struct{}),
		releaseFirst:    make(chan struct{}),
		secondJoin:      make(chan struct{}),
	}
}

func (l *blockingDisconnectLifecycle) Join(_ context.Context, guildID, channelID string) (VoiceConnection, error) {
	l.mu.Lock()
	l.joins++
	joins := l.joins
	if joins == 2 {
		close(l.secondJoin)
	}
	l.mu.Unlock()
	return &blockingDisconnectConn{lifecycle: l, guildID: guildID, channelID: channelID}, nil
}

func (l *blockingDisconnectLifecycle) counts() (int, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.joins, l.disconnects
}

type blockingDisconnectConn struct {
	lifecycle *blockingDisconnectLifecycle
	guildID   string
	channelID string
}

func (c *blockingDisconnectConn) GuildID() string   { return c.guildID }
func (c *blockingDisconnectConn) ChannelID() string { return c.channelID }

func (c *blockingDisconnectConn) Disconnect() error {
	c.lifecycle.mu.Lock()
	c.lifecycle.disconnects++
	disconnects := c.lifecycle.disconnects
	c.lifecycle.mu.Unlock()
	if disconnects == 1 {
		close(c.lifecycle.firstDisconnect)
		<-c.lifecycle.releaseFirst
	}
	return nil
}

func TestSessionVoiceLifecycleSerializesEnqueueUntilDisconnectCompletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lifecycle := newBlockingDisconnectLifecycle()
	started := make(chan Track, 2)
	releaseFirstTrack := make(chan struct{})
	releaseSecondTrack := make(chan struct{})
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(_ context.Context, _ VoiceConnection, track Track) error {
		started <- track
		if track.Title == "first" {
			<-releaseFirstTrack
		}
		if track.Title == "second" {
			<-releaseSecondTrack
		}
		return nil
	})))

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue first returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")
	close(releaseFirstTrack)
	select {
	case <-lifecycle.firstDisconnect:
	case <-ctx.Done():
		t.Fatal("timed out waiting for first disconnect")
	}

	if err := manager.Enqueue(ctx, "guild-1", Track{URL: "https://example.test/2", Title: "second", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue second during disconnect returned error: %v", err)
	}
	select {
	case <-lifecycle.secondJoin:
		t.Fatal("second join started before first disconnect completed")
	case <-time.After(30 * time.Millisecond):
	}

	close(lifecycle.releaseFirst)
	select {
	case <-lifecycle.secondJoin:
	case <-ctx.Done():
		t.Fatal("timed out waiting for second join after first disconnect completed")
	}
	mustStartTrack(ctx, t, started, "second")
	joins, disconnects := lifecycle.counts()
	if joins != 2 || disconnects != 1 {
		t.Fatalf("joins/disconnects while second track plays = %d/%d, want 2/1", joins, disconnects)
	}
	close(releaseSecondTrack)
	waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
		return !snapshot.Playing && snapshot.Current == nil && len(snapshot.Queue) == 0
	})
	joins, disconnects = lifecycle.counts()
	if joins != 2 || disconnects != 2 {
		t.Fatalf("joins/disconnects after second track drains = %d/%d, want 2/2", joins, disconnects)
	}
}
