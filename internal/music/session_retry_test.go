package music

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func transportFailure(resumeMS int) error {
	return &RecoverableTransportPlaybackError{SentPackets: 3118, ResumeMS: resumeMS, Classification: "udp_write", Err: errors.New("closed udp")}
}

func TestRecoverableTransportFailureRetriesTheTrackOnceFromWhereItStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.enqueue("first", "second")
		first := h.expectPlay("first")
		if first.Attempt != (PlaybackAttempt{}) {
			t.Fatalf("first attempt = %+v, want a fresh start", first.Attempt)
		}

		first.finish(transportFailure(59360))

		retry := h.expectPlay("first")
		if want := (PlaybackAttempt{ResumeMS: 59360, ResumeAttempt: 1, SentPackets: 3118, Classification: "udp_write"}); retry.Attempt != want {
			t.Fatalf("retry attempt = %+v, want %+v", retry.Attempt, want)
		}
		h.expectCounts(2, 1)
		if failures := h.failureLogs(); len(failures) != 0 {
			t.Fatalf("a retried failure was reported as a playback failure: %+v", failures)
		}
		retrying := h.logsWhere(func(event SessionLogEvent) bool { return event.Outcome == "retrying" })
		if len(retrying) != 1 || retrying[0].QueueItemID != "q-1" || !retrying[0].HiddenPending || !retrying[0].RetryPending {
			t.Fatalf("retrying logs = %+v, want one for q-1 with the retry pending", retrying)
		}

		retry.finish(transportFailure(60000))

		h.expectPlay("second").finish(nil)
		h.expectIdle()
		h.expectCounts(3, 3)
		if failures := h.failureLogs(); len(failures) != 1 || failures[0].QueueItemID != "q-1" {
			t.Fatalf("failure logs = %+v, want the failed retry of q-1", failures)
		}
	})
}

func TestRecoverableTransportFailureIsNotRetried(t *testing.T) {
	tests := []struct {
		name         string
		refuse       bool
		control      func(*SessionManager) bool
		wantNext     string
		wantFailures int
	}{
		{name: "when the retry policy refuses", refuse: true, wantFailures: 1},
		{name: "after Next", control: func(m *SessionManager) bool { return m.Next(testGuild) }, wantNext: "second"},
		{name: "after Previous", control: func(m *SessionManager) bool { return m.Previous(testGuild) }, wantNext: "first"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var policyCalls recorder[[2]string]
				h := newHarness(t, WithRecoverableRetryPolicy(func(guildID, channelID string) bool {
					policyCalls.add([2]string{guildID, channelID})
					return !tt.refuse
				}))
				h.onCancel = func(Track) error { return transportFailure(1000) }
				h.enqueue("first", "second")
				first := h.expectPlay("first")

				if tt.control != nil {
					if !tt.control(h.manager) {
						t.Fatal("control returned false while a track was playing")
					}
				} else {
					first.finish(transportFailure(1000))
				}

				if tt.wantNext == "" {
					h.expectIdle()
					h.expectNoPlay()
					h.expectCounts(1, 1)
				} else {
					next := h.expectPlay(tt.wantNext)
					if next.Attempt != (PlaybackAttempt{}) {
						t.Fatalf("%s started with retry metadata %+v", tt.wantNext, next.Attempt)
					}
				}
				if failures := h.failureLogs(); len(failures) != tt.wantFailures {
					t.Fatalf("failure logs = %+v, want %d", failures, tt.wantFailures)
				}
				calls := policyCalls.all()
				if len(calls) == 0 || slices.ContainsFunc(calls, func(call [2]string) bool { return call != [2]string{testGuild, testChannel} }) {
					t.Fatalf("retry policy calls = %q, want only %s/%s", calls, testGuild, testChannel)
				}
			})
		})
	}
}

func TestControlsDuringTheHiddenRetryGap(t *testing.T) {
	const resumed = " (resumed)"
	tests := []struct {
		name            string
		control         func(*testing.T, *harness)
		wantPlays       []string
		wantRetryPaused bool
	}{
		{name: "none", wantPlays: []string{"first" + resumed, "second"}},
		{name: "Enqueue publishes no idle snapshot", control: func(t *testing.T, h *harness) {
			h.events.reset()
			h.enqueue("third")
			synctest.Wait()
			if events := h.events.all(); len(events) != 0 {
				t.Fatalf("published %d snapshots while the retry was hidden: %+v", len(events), events)
			}
		}, wantPlays: []string{"first" + resumed, "second", "third"}},
		{name: "Next skips the interrupted track", control: func(t *testing.T, h *harness) {
			if !h.manager.Next(testGuild) {
				t.Fatal("Next returned false")
			}
			if !h.manager.Snapshot(testGuild).PreviousAvailable {
				t.Fatal("the skipped track is not available to Previous")
			}
		}, wantPlays: []string{"second"}},
		{name: "Previous restarts the interrupted track", control: func(t *testing.T, h *harness) {
			if !h.manager.Previous(testGuild) {
				t.Fatal("Previous returned false")
			}
		}, wantPlays: []string{"first", "second"}},
		{name: "Pause carries over to the retry", control: func(t *testing.T, h *harness) {
			if paused, changed := h.manager.TogglePause(testGuild); !paused || !changed {
				t.Fatalf("TogglePause = %t, %t", paused, changed)
			}
		}, wantPlays: []string{"first" + resumed, "second"}, wantRetryPaused: true},
		{name: "RequestStop drops the retry without waiting", control: func(t *testing.T, h *harness) {
			h.manager.TogglePause(testGuild)
			h.enqueue("third")
			if !h.manager.RequestStop(testGuild) {
				t.Fatal("RequestStop returned false")
			}
			if snapshot := h.manager.Snapshot(testGuild); snapshot.Paused || len(snapshot.Queue) != 0 || snapshot.PreviousAvailable {
				t.Fatalf("snapshot after RequestStop = %+v, want nothing left to play", snapshot)
			}
			if _, changed := h.manager.TogglePause(testGuild); changed {
				t.Fatal("TogglePause still controls the dropped retry")
			}
			if h.manager.Previous(testGuild) {
				t.Fatal("Previous still restarts the dropped retry")
			}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				releaseGap := h.holdDisconnect(1)
				h.enqueue("first", "second")
				h.expectPlay("first").finish(transportFailure(1000))
				synctest.Wait()

				if tt.control != nil {
					tt.control(t, h)
				}
				releaseGap()

				for i, want := range tt.wantPlays {
					title, isRetry := strings.CutSuffix(want, resumed)
					p := h.expectPlay(title)
					if got := p.Attempt.ResumeAttempt == 1 && p.Attempt.ResumeMS == 1000; got != isRetry {
						t.Fatalf("%s attempt = %+v, want resumed %t", title, p.Attempt, isRetry)
					}
					if i == 0 && h.manager.Snapshot(testGuild).Paused != tt.wantRetryPaused {
						t.Fatalf("Paused when %s started = %t, want %t", title, !tt.wantRetryPaused, tt.wantRetryPaused)
					}
					p.finish(nil)
				}
				h.expectIdle()
				h.expectNoPlay()
				if len(tt.wantPlays) == 0 {
					terminal := h.logsWhere(func(event SessionLogEvent) bool { return event.Action == "terminal_clear" })
					if len(terminal) != 1 || !terminal[0].HiddenPending || !terminal[0].RetryPending || !terminal[0].ClearQueue {
						t.Fatalf("terminal logs = %+v, want one recording the dropped retry", terminal)
					}
				}
			})
		})
	}
}

func TestArmedPreviousDuringTheHiddenRetryGapStepsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		releaseGap := h.holdDisconnect(1)
		h.enqueue("zero", "first", "second")
		h.expectPlay("zero").finish(nil)
		h.expectPlay("first")
		if !h.manager.Previous(testGuild) {
			t.Fatal("Previous returned false")
		}
		h.expectPlay("first").finish(transportFailure(1000))
		synctest.Wait()

		if !h.manager.Previous(testGuild) {
			t.Fatal("Previous returned false during the hidden retry gap")
		}
		releaseGap()

		for _, title := range []string{"zero", "first", "second"} {
			p := h.expectPlay(title)
			if p.Attempt != (PlaybackAttempt{}) {
				t.Fatalf("%s started with retry metadata %+v", title, p.Attempt)
			}
			p.finish(nil)
		}
	})
}

func TestRetryPlaybackTimeoutBudget(t *testing.T) {
	tests := []struct {
		name   string
		option SessionOption
		want   time.Duration
	}{
		{name: "fixed timeout starts over", option: WithPlaybackTimeout(3 * time.Second), want: 3 * time.Second},
		{name: "policy timeout keeps what is left after the resume point", option: WithPlaybackTimeoutFunc(func(Track) time.Duration { return 3 * time.Second }), want: 2 * time.Second},
		{name: "policy timeout already spent", option: WithPlaybackTimeoutFunc(func(Track) time.Duration { return 500 * time.Millisecond }), want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t, tt.option)
				h.enqueue("first")
				h.expectPlay("first").finish(transportFailure(1000))
				retry := h.expectPlay("first")
				startedAt := time.Now()

				<-retry.Ctx.Done()

				if elapsed := time.Since(startedAt); elapsed < tt.want || elapsed > tt.want+activePlaybackTimeoutCheckInterval(tt.want) {
					t.Fatalf("retry cancelled after %v, want %v", elapsed, tt.want)
				}
			})
		})
	}
}
