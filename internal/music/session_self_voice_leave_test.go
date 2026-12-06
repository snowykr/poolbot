package music

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type selfVoiceLeaveClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *selfVoiceLeaveClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *selfVoiceLeaveClock) Advance(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(duration)
}

func TestSessionSelfInitiatedVoiceLeaveIsConsumedOnceWithinGrace(t *testing.T) {
	plainFailure := errors.New("stream failed")
	transportFailure := &RecoverableTransportPlaybackError{SentPackets: 10, ResumeMS: 0, Classification: "udp_write", Err: errors.New("closed udp")}
	tests := []struct {
		name           string
		firstTrackErr  error
		failFirstJoin  bool
		resumedTitle   string
		leaveChannelID string
		elapsed        time.Duration
		wantConsumed   bool
	}{
		{name: "playback error rejoin", firstTrackErr: plainFailure, resumedTitle: "second", leaveChannelID: "voice-1", wantConsumed: true},
		{name: "voice transport failure retry", firstTrackErr: transportFailure, resumedTitle: "first", leaveChannelID: "voice-1", wantConsumed: false},
		{name: "failed join without knowing where the bot is", failFirstJoin: true, resumedTitle: "second", leaveChannelID: "voice-1", wantConsumed: false},
		{name: "just inside grace", firstTrackErr: plainFailure, resumedTitle: "second", leaveChannelID: "voice-1", elapsed: selfVoiceLeaveGrace - time.Nanosecond, wantConsumed: true},
		{name: "grace elapsed", firstTrackErr: plainFailure, resumedTitle: "second", leaveChannelID: "voice-1", elapsed: selfVoiceLeaveGrace, wantConsumed: false},
		{name: "other channel", firstTrackErr: plainFailure, resumedTitle: "second", leaveChannelID: "voice-2", wantConsumed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			clock := &selfVoiceLeaveClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
			var failJoinOnce sync.Once
			lifecycle := VoiceLifecycleFunc(func(context.Context, string, string) (VoiceConnection, error) {
				failed := false
				if tt.failFirstJoin {
					failJoinOnce.Do(func() { failed = true })
				}
				if failed {
					return nil, errors.New("join failed")
				}
				return &stopTeardownConn{disconnect: func() {}}, nil
			})
			started := make(chan Track, 4)
			var failTrackOnce sync.Once
			manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
				started <- track
				failed := false
				if tt.firstTrackErr != nil && track.Title == "first" {
					failTrackOnce.Do(func() { failed = true })
				}
				if failed {
					return tt.firstTrackErr
				}
				<-playCtx.Done()
				return playCtx.Err()
			})))
			manager.now = clock.Now
			t.Cleanup(manager.Shutdown)

			for _, title := range []string{"first", "second"} {
				if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: "voice-1"}); err != nil {
					t.Fatalf("enqueue %s returned error: %v", title, err)
				}
			}
			if !tt.failFirstJoin {
				mustStartTrack(ctx, t, started, "first")
			}
			mustStartTrack(ctx, t, started, tt.resumedTitle)

			clock.Advance(tt.elapsed)
			if got := manager.ConsumeSelfInitiatedVoiceLeave("guild-1", tt.leaveChannelID); got != tt.wantConsumed {
				t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
			}
			if manager.ConsumeSelfInitiatedVoiceLeave("guild-1", tt.leaveChannelID) {
				t.Fatal("self-initiated voice leave was consumed twice")
			}
		})
	}
}

func TestSessionVoiceLeaveIsNotSelfInitiatedWhileConnectionIsHeld(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := make(chan Track, 1)
	manager := NewSessionManager(nil, WithVoiceLifecycle(&recordingLifecycle{}, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})))
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	mustStartTrack(ctx, t, started, "first")

	if manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1") {
		t.Fatal("voice leave during steady playback was attributed to the session")
	}
}
