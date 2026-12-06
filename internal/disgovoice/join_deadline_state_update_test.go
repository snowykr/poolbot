package disgovoice

import (
	"context"
	"errors"
	"testing"
	"time"
)

type blockedVoiceStateSession struct {
	entered  chan struct{}
	released chan error
}

func (s *blockedVoiceStateSession) VoiceStateUpdate(ctx context.Context, _ string, channelID string, _ bool, _ bool) error {
	if channelID == "" {
		return nil
	}
	close(s.entered)
	<-ctx.Done()
	s.released <- ctx.Err()
	return ctx.Err()
}

func TestJoinDeadlineReleasesABlockedVoiceStateUpdate(t *testing.T) {
	session := &blockedVoiceStateSession{entered: make(chan struct{}), released: make(chan error, 1)}
	manager, err := NewManager(session, "33")
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	joinCtx, expireJoinDeadline := context.WithCancel(context.Background())
	defer expireJoinDeadline()
	joined := make(chan error, 1)
	go func() {
		_, err := manager.Join(joinCtx, "11", "22", JoinConfig{})
		joined <- err
	}()

	select {
	case <-session.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Join never sent the voice state update")
	}
	expireJoinDeadline()

	select {
	case err := <-session.released:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("voice state update was released with %v, want the join context's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked voice state update did not observe the join context")
	}
	select {
	case err := <-joined:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Join error = %v, want the join context's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Join did not return after its context ended")
	}
}
