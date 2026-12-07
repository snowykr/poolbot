package music

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type presenceProbe struct {
	mu        sync.Mutex
	channelID string
	known     bool
}

func (p *presenceProbe) set(channelID string, known bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.channelID, p.known = channelID, known
}

func (p *presenceProbe) lookup(string) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.channelID, p.known
}

func blockFirstDisconnect(t *testing.T, h *harness) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h.voice.onDisconnect = func(attempt int) {
		if attempt == 1 {
			<-release
		}
	}
}

func rejoinAfterPlaybackError(t *testing.T, h *harness) {
	h.enqueue("first", "second")
	h.expectPlay("first").finish(errors.New("stream failed"))
	h.expectPlay("second")
}

func stopWith(stop func(*SessionManager, string) bool) func(*testing.T, *harness) {
	return func(t *testing.T, h *harness) {
		h.enqueue("first")
		h.expectPlay("first")
		if !stop(h.manager, testGuild) {
			t.Fatal("stop reported no active session")
		}
		synctest.Wait()
	}
}

func TestSessionExpectsOnlyTheVoiceLeavesItCauses(t *testing.T) {
	tests := []struct {
		name         string
		scenario     func(*testing.T, *harness)
		elapsed      time.Duration
		leaveChannel string
		wantConsumed bool
	}{
		{name: "steady playback", scenario: func(t *testing.T, h *harness) {
			h.enqueue("first")
			h.expectPlay("first")
		}},
		{name: "first join in progress", scenario: func(t *testing.T, h *harness) {
			h.voice.onJoin = func(ctx context.Context, _ int) error {
				<-ctx.Done()
				return errors.New("voice handshake aborted")
			}
			h.enqueue("first")
			synctest.Wait()
		}},
		{name: "rejoin after a playback error", scenario: rejoinAfterPlaybackError, wantConsumed: true},
		{name: "rejoin after a playback error, just inside the grace", scenario: rejoinAfterPlaybackError, elapsed: selfVoiceLeaveGrace - time.Nanosecond, wantConsumed: true},
		{name: "rejoin after a playback error, grace elapsed", scenario: rejoinAfterPlaybackError, elapsed: selfVoiceLeaveGrace},
		{name: "rejoin after a playback error, other channel", scenario: rejoinAfterPlaybackError, leaveChannel: "voice-2"},
		{name: "slow disconnect restarts the grace when it returns", scenario: func(t *testing.T, h *harness) {
			h.voice.onDisconnect = func(int) { time.Sleep(selfVoiceLeaveGrace - time.Second) }
			rejoinAfterPlaybackError(t, h)
		}, elapsed: selfVoiceLeaveGrace - time.Second, wantConsumed: true},
		{name: "transport failure retry while presence is unknown", scenario: func(t *testing.T, h *harness) {
			h.enqueue("first", "second")
			h.expectPlay("first").finish(transportFailure(0))
			h.expectPlay("first")
		}},
		{name: "join failure while presence is unknown", scenario: func(t *testing.T, h *harness) {
			h.voice.onJoin = func(_ context.Context, attempt int) error {
				if attempt == 1 {
					return &JoinCleanupLeaveError{ChannelID: testChannel, Err: errors.New("voice handshake timed out")}
				}
				return nil
			}
			h.enqueue("first", "second")
			h.expectPlay("second")
		}},
		{name: "user stop", scenario: stopWith((*SessionManager).RequestStop), wantConsumed: true},
		{name: "stop after the leave was observed", scenario: stopWith((*SessionManager).RequestStopAfterObservedVoiceLeave)},
		{name: "disconnect still running inside the grace", scenario: func(t *testing.T, h *harness) {
			blockFirstDisconnect(t, h)
			stopWith((*SessionManager).RequestStop)(t, h)
		}, elapsed: selfVoiceLeaveGrace - time.Nanosecond, wantConsumed: true},
		{name: "disconnect outlasts the grace", scenario: func(t *testing.T, h *harness) {
			blockFirstDisconnect(t, h)
			stopWith((*SessionManager).RequestStop)(t, h)
		}, elapsed: selfVoiceLeaveGrace},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				tt.scenario(t, h)

				time.Sleep(tt.elapsed)

				channel := tt.leaveChannel
				if channel == "" {
					channel = testChannel
				}
				if got := h.manager.ConsumeSelfInitiatedVoiceLeave(testGuild, channel); got != tt.wantConsumed {
					t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
				}
				if h.manager.ConsumeSelfInitiatedVoiceLeave(testGuild, channel) {
					t.Fatal("one voice leave was consumed twice")
				}
			})
		})
	}
}

func TestFailedVoiceJoinExpectsALeaveOnlyWhenItsCleanupLeftTheChannel(t *testing.T) {
	cleanupLeft := &JoinCleanupLeaveError{ChannelID: testChannel, Err: errors.New("voice handshake timed out")}
	tests := []struct {
		name         string
		joinErr      error
		presence     *presenceProbe
		wantConsumed bool
	}{
		{name: "cleanup left while the gateway still shows the bot there", joinErr: cleanupLeft, presence: &presenceProbe{channelID: testChannel, known: true}, wantConsumed: true},
		{name: "cleanup left after the gateway already showed the bot gone", joinErr: cleanupLeft, presence: &presenceProbe{known: true}},
		{name: "plain join error while the gateway shows the bot there", joinErr: errors.New("join failed"), presence: &presenceProbe{channelID: testChannel, known: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t, WithOwnVoiceChannel(tt.presence.lookup))
				h.voice.onJoin = func(_ context.Context, attempt int) error {
					if attempt == 1 {
						return tt.joinErr
					}
					return nil
				}
				h.enqueue("first", "second")
				h.expectPlay("second")

				if got := h.manager.ConsumeSelfInitiatedVoiceLeave(testGuild, testChannel); got != tt.wantConsumed {
					t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
				}
				if h.manager.ConsumeSelfInitiatedVoiceLeave(testGuild, testChannel) {
					t.Fatal("one voice leave was consumed twice")
				}
			})
		})
	}
}

func TestVoiceTransportFailureAttributesTheLeaveByWhereTheBotIs(t *testing.T) {
	type presence struct {
		channelID string
		known     bool
	}
	inChannel := presence{channelID: testChannel, known: true}
	tests := []struct {
		name               string
		presenceAtFailures []presence
		wantStarts         []string
		wantSelfLeaves     int
		wantRemoved        bool
		wantJoins          int
	}{
		{name: "still in the channel", presenceAtFailures: []presence{inChannel}, wantStarts: []string{"first", "first"}, wantSelfLeaves: 1, wantJoins: 2},
		{name: "still in the channel on a second consecutive failure", presenceAtFailures: []presence{inChannel, inChannel}, wantStarts: []string{"first", "first", "second"}, wantSelfLeaves: 2, wantJoins: 3},
		{name: "removed from the channel", presenceAtFailures: []presence{{known: true}}, wantStarts: []string{"first"}, wantRemoved: true, wantJoins: 1},
		{name: "moved to another channel", presenceAtFailures: []presence{{channelID: "voice-2", known: true}}, wantStarts: []string{"first"}, wantRemoved: true, wantJoins: 1},
		{name: "removed before a second consecutive failure", presenceAtFailures: []presence{inChannel, {known: true}}, wantStarts: []string{"first", "first"}, wantSelfLeaves: 1, wantRemoved: true, wantJoins: 2},
		{name: "presence unknown", presenceAtFailures: []presence{{}}, wantStarts: []string{"first", "first"}, wantJoins: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				probe := &presenceProbe{channelID: testChannel, known: true}
				h := newHarness(t, WithOwnVoiceChannel(probe.lookup))
				h.enqueue("first", "second")

				for i, title := range tt.wantStarts {
					p := h.expectPlay(title)
					if i < len(tt.presenceAtFailures) {
						probe.set(tt.presenceAtFailures[i].channelID, tt.presenceAtFailures[i].known)
						p.finish(transportFailure(0))
					}
				}

				if tt.wantRemoved {
					h.expectIdle()
					h.expectNoPlay()
				}
				removed := h.logsWhere(func(event SessionLogEvent) bool { return event.Reason == SessionLogReasonRemovedFromVoiceChannel })
				if got := len(removed) == 1 && removed[0].GuildID == testGuild; got != tt.wantRemoved {
					t.Fatalf("removed-from-channel logs = %+v, want removed %t", removed, tt.wantRemoved)
				}
				for leave := range tt.wantSelfLeaves {
					if !h.manager.ConsumeSelfInitiatedVoiceLeave(testGuild, testChannel) {
						t.Fatalf("self-initiated voice leave %d of %d was not expected", leave+1, tt.wantSelfLeaves)
					}
				}
				if h.manager.ConsumeSelfInitiatedVoiceLeave(testGuild, testChannel) {
					t.Fatalf("session expected more than %d self-initiated voice leaves", tt.wantSelfLeaves)
				}
				if joins, _ := h.voice.counts(); joins != tt.wantJoins {
					t.Fatalf("voice joins = %d, want %d", joins, tt.wantJoins)
				}
			})
		})
	}
}
