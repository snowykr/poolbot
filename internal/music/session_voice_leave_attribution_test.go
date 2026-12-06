package music

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type ownVoiceChannelProbe struct {
	mu        sync.Mutex
	channelID string
	known     bool
}

func (p *ownVoiceChannelProbe) set(channelID string, known bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.channelID = channelID
	p.known = known
}

func (p *ownVoiceChannelProbe) lookup(string) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.channelID, p.known
}

func TestSessionVoiceLeaveDuringFirstJoinIsNotSelfInitiated(t *testing.T) {
	joinEntered := make(chan struct{})
	releaseJoin := make(chan struct{})
	lifecycle := VoiceLifecycleFunc(func(context.Context, string, string) (VoiceConnection, error) {
		close(joinEntered)
		<-releaseJoin
		return nil, errors.New("voice handshake aborted")
	})
	manager := NewSessionManager(nil, WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(context.Context, VoiceConnection, Track) error {
		return nil
	})))
	t.Cleanup(manager.Shutdown)
	t.Cleanup(func() { close(releaseJoin) })

	if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://example.test/1", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-joinEntered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the first voice join to begin")
	}

	if manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1") {
		t.Fatal("voice leave during a fresh session's first join was attributed to the session")
	}
}

func TestSessionSelfVoiceLeaveExpectationIsBoundedWhileDisconnectIsRunning(t *testing.T) {
	tests := []struct {
		name         string
		elapsed      time.Duration
		wantConsumed bool
	}{
		{name: "leave observed while disconnecting", elapsed: selfVoiceLeaveGrace - time.Nanosecond, wantConsumed: true},
		{name: "disconnect outlasts the grace", elapsed: selfVoiceLeaveGrace, wantConsumed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			clock := &selfVoiceLeaveClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
			harness := newStopTeardownHarness(true)
			harness.manager.now = clock.Now
			t.Cleanup(harness.manager.Shutdown)
			t.Cleanup(harness.releaseTeardown)
			harness.startAndRequestStop(ctx, t)

			clock.Advance(tt.elapsed)

			if got := harness.manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1"); got != tt.wantConsumed {
				t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
			}
		})
	}
}

func TestSessionStopExpectsSelfVoiceLeaveOnlyWhenBotIsStillInChannel(t *testing.T) {
	tests := []struct {
		name         string
		stop         func(*SessionManager) bool
		wantConsumed bool
	}{
		{name: "stop requested by a user", stop: func(m *SessionManager) bool { return m.RequestStop("guild-1") }, wantConsumed: true},
		{name: "stop after the bot was seen leaving", stop: func(m *SessionManager) bool { return m.RequestStopAfterObservedVoiceLeave("guild-1") }, wantConsumed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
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

			if !tt.stop(manager) {
				t.Fatal("stop reported no active session")
			}
			waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
				return !snapshot.Playing && manager.CurrentTargetVoiceChannelID("guild-1") == ""
			})

			if got := manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1"); got != tt.wantConsumed {
				t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
			}
		})
	}
}

func TestSessionVoiceTransportFailureAttributesLeaveByOwnVoiceChannel(t *testing.T) {
	type presence struct {
		channelID string
		known     bool
	}
	inChannel := presence{channelID: "voice-1", known: true}
	tests := []struct {
		name               string
		presenceAtFailures []presence
		wantStarts         []string
		wantSelfLeaves     int
		wantStopped        bool
		wantJoins          int
	}{
		{name: "still in the channel", presenceAtFailures: []presence{inChannel}, wantStarts: []string{"first", "first"}, wantSelfLeaves: 1, wantJoins: 2},
		{name: "still in the channel on a second consecutive failure", presenceAtFailures: []presence{inChannel, inChannel}, wantStarts: []string{"first", "first", "second"}, wantSelfLeaves: 2, wantJoins: 3},
		{name: "removed from the channel", presenceAtFailures: []presence{{known: true}}, wantStarts: []string{"first"}, wantStopped: true, wantJoins: 1},
		{name: "moved to another channel", presenceAtFailures: []presence{{channelID: "voice-2", known: true}}, wantStarts: []string{"first"}, wantStopped: true, wantJoins: 1},
		{name: "removed before a second consecutive failure", presenceAtFailures: []presence{inChannel, {known: true}}, wantStarts: []string{"first", "first"}, wantSelfLeaves: 1, wantStopped: true, wantJoins: 2},
		{name: "presence unknown", presenceAtFailures: []presence{{}}, wantStarts: []string{"first", "first"}, wantJoins: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			probe := &ownVoiceChannelProbe{channelID: "voice-1", known: true}
			lifecycle := &recordingLifecycle{}
			started := make(chan Track, 4)
			var failuresMu sync.Mutex
			failures := 0
			manager := NewSessionManager(nil,
				WithOwnVoiceChannel(probe.lookup),
				WithVoiceLifecycle(lifecycle, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
					started <- track
					failuresMu.Lock()
					failure := failures
					failures++
					failuresMu.Unlock()
					if failure < len(tt.presenceAtFailures) {
						probe.set(tt.presenceAtFailures[failure].channelID, tt.presenceAtFailures[failure].known)
						return &RecoverableTransportPlaybackError{SentPackets: 10, Classification: "udp_write", Err: errors.New("closed udp")}
					}
					<-playCtx.Done()
					return playCtx.Err()
				})),
			)
			t.Cleanup(manager.Shutdown)

			for _, title := range []string{"first", "second"} {
				if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: "voice-1"}); err != nil {
					t.Fatalf("enqueue %s returned error: %v", title, err)
				}
			}
			for _, title := range tt.wantStarts {
				mustStartTrack(ctx, t, started, title)
			}
			if tt.wantStopped {
				waitForSnapshot(ctx, t, manager, "guild-1", func(snapshot SessionSnapshot) bool {
					return !snapshot.Playing && snapshot.Current == nil && len(snapshot.Queue) == 0
				})
				select {
				case track := <-started:
					t.Fatalf("session removed from its voice channel started %q", track.Title)
				default:
				}
			}

			for leave := 0; leave < tt.wantSelfLeaves; leave++ {
				if !manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1") {
					t.Fatalf("self-initiated voice leave %d of %d was not expected by the session", leave+1, tt.wantSelfLeaves)
				}
			}
			if manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1") {
				t.Fatalf("session expected more than %d self-initiated voice leaves", tt.wantSelfLeaves)
			}
			if joins, _ := lifecycle.counts(); joins != tt.wantJoins {
				t.Fatalf("voice joins = %d, want %d", joins, tt.wantJoins)
			}
		})
	}
}

func TestSessionFailedVoiceJoinExpectsLeaveOnlyWhenBotReachedChannel(t *testing.T) {
	tests := []struct {
		name         string
		channelID    string
		known        bool
		wantConsumed bool
	}{
		{name: "bot reached the channel before the join failed", channelID: "voice-1", known: true, wantConsumed: true},
		{name: "bot never reached the channel", known: true, wantConsumed: false},
		{name: "presence unknown", wantConsumed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			probe := &ownVoiceChannelProbe{channelID: tt.channelID, known: tt.known}
			started := make(chan Track, 2)
			manager := NewSessionManager(nil,
				WithOwnVoiceChannel(probe.lookup),
				WithVoiceLifecycle(&failOnceLifecycle{}, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
					started <- track
					<-playCtx.Done()
					return playCtx.Err()
				})),
			)
			t.Cleanup(manager.Shutdown)

			for _, title := range []string{"first", "second"} {
				if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: "voice-1"}); err != nil {
					t.Fatalf("enqueue %s returned error: %v", title, err)
				}
			}
			mustStartTrack(ctx, t, started, "second")

			if got := manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1"); got != tt.wantConsumed {
				t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
			}
		})
	}
}
