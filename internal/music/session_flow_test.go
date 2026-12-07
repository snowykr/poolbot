package music

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestEnqueueRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		guildID string
		track   Track
	}{
		{name: "missing URL", guildID: testGuild, track: Track{Title: "missing url", VoiceChannelID: testChannel}},
		{name: "blank URL", guildID: testGuild, track: Track{URL: "  ", VoiceChannelID: testChannel}},
		{name: "blank guild", guildID: " ", track: track("first")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manager := NewSessionManager(nil)

			err := manager.Enqueue(context.Background(), tt.guildID, tt.track)

			if !errors.Is(err, ErrInvalidTrack) {
				t.Fatalf("Enqueue error = %v, want ErrInvalidTrack", err)
			}
			if got := manager.ActiveGuildIDs(); len(got) != 0 {
				t.Fatalf("ActiveGuildIDs = %q, want no session for rejected input", got)
			}
		})
	}
}

func TestQueueCapacity(t *testing.T) {
	tests := []struct {
		name        string
		options     []SessionOption
		wantPending int
		unlimited   bool
	}{
		{name: "configured", options: []SessionOption{WithMaxQueueSize(1)}, wantPending: 1},
		{name: "default", wantPending: defaultMaxQueueSize},
		{name: "zero is unlimited", options: []SessionOption{WithMaxQueueSize(0)}, wantPending: 60, unlimited: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t, tt.options...)
				h.enqueue("current")
				h.expectPlay("current")

				for i := range tt.wantPending {
					if err := h.manager.CanEnqueue(testGuild, testChannel); err != nil {
						t.Fatalf("CanEnqueue before pending track %d = %v", i+1, err)
					}
					h.enqueue(fmt.Sprintf("pending-%d", i+1))
				}

				if tt.unlimited {
					return
				}
				if err := h.manager.CanEnqueue(testGuild, testChannel); !errors.Is(err, ErrQueueFull) {
					t.Fatalf("CanEnqueue at capacity = %v, want ErrQueueFull", err)
				}
				if err := h.manager.Enqueue(context.Background(), testGuild, track("overflow")); !errors.Is(err, ErrQueueFull) {
					t.Fatalf("Enqueue at capacity = %v, want ErrQueueFull", err)
				}
				if got := len(h.manager.Snapshot(testGuild).Queue); got != tt.wantPending {
					t.Fatalf("pending tracks = %d, want %d", got, tt.wantPending)
				}
			})
		})
	}
}

func TestSnapshotReportsCurrentAndQueuedTracksInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.enqueue("first", "second")
		named := track("third")
		named.QueueItemID = "custom-id"
		if err := h.manager.Enqueue(context.Background(), testGuild, named); err != nil {
			t.Fatalf("Enqueue returned error: %v", err)
		}
		h.expectPlay("first")

		snapshot := h.manager.Snapshot(testGuild)

		if !snapshot.Playing || snapshot.Current == nil || snapshot.Current.Title != "first" || snapshot.Current.QueueItemID != "q-1" {
			t.Fatalf("current = %+v (playing %t), want first as q-1", snapshot.Current, snapshot.Playing)
		}
		var queued []string
		for _, track := range snapshot.Queue {
			queued = append(queued, track.Title+"/"+track.QueueItemID)
		}
		if want := []string{"second/q-2", "third/custom-id"}; !slices.Equal(queued, want) {
			t.Fatalf("queue = %q, want %q", queued, want)
		}
		if !snapshot.PreviousAvailable {
			t.Fatal("PreviousAvailable = false while a track is playing")
		}
		if other := h.manager.Snapshot("other-guild"); other.Current != nil || len(other.Queue) != 0 || other.Playing || other.PreviousAvailable {
			t.Fatal("unknown guild has a non-empty snapshot")
		}
	})
}

func TestMoveAndRemoveQueuedTracks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.enqueue("current", "a", "b", "c")
		h.expectPlay("current")
		ids := map[string]string{"a": "q-2", "b": "q-3", "c": "q-4"}
		steps := []struct {
			name      string
			apply     func() bool
			wantOK    bool
			wantQueue []string
		}{
			{name: "move c up", apply: func() bool { return h.manager.MoveQueuedTrack(testGuild, ids["c"], -1) }, wantOK: true, wantQueue: []string{"a", "c", "b"}},
			{name: "move first up", apply: func() bool { return h.manager.MoveQueuedTrack(testGuild, ids["a"], -1) }, wantQueue: []string{"a", "c", "b"}},
			{name: "move last down", apply: func() bool { return h.manager.MoveQueuedTrack(testGuild, ids["b"], 1) }, wantQueue: []string{"a", "c", "b"}},
			{name: "move by zero", apply: func() bool { return h.manager.MoveQueuedTrack(testGuild, ids["a"], 0) }, wantQueue: []string{"a", "c", "b"}},
			{name: "move unknown", apply: func() bool { return h.manager.MoveQueuedTrack(testGuild, "q-99", 1) }, wantQueue: []string{"a", "c", "b"}},
			{name: "remove c", apply: func() bool { return h.manager.RemoveQueuedTrack(testGuild, " "+ids["c"]+" ") }, wantOK: true, wantQueue: []string{"a", "b"}},
			{name: "remove c again", apply: func() bool { return h.manager.RemoveQueuedTrack(testGuild, ids["c"]) }, wantQueue: []string{"a", "b"}},
			{name: "remove the playing track", apply: func() bool { return h.manager.RemoveQueuedTrack(testGuild, "q-1") }, wantQueue: []string{"a", "b"}},
		}

		for _, step := range steps {
			before := h.manager.Snapshot(testGuild).QueueGeneration
			if got := step.apply(); got != step.wantOK {
				t.Fatalf("%s returned %t, want %t", step.name, got, step.wantOK)
			}
			snapshot := h.manager.Snapshot(testGuild)
			var titles []string
			for _, track := range snapshot.Queue {
				titles = append(titles, track.Title)
			}
			if !slices.Equal(titles, step.wantQueue) {
				t.Fatalf("after %s queue = %q, want %q", step.name, titles, step.wantQueue)
			}
			if changed := snapshot.QueueGeneration != before; changed != step.wantOK {
				t.Fatalf("after %s QueueGeneration changed = %t, want %t", step.name, changed, step.wantOK)
			}
		}
	})
}

func TestActiveGuildIDsListsGuildsWithSessionsUntilShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		for _, guildID := range []string{"guild-b", " guild-a "} {
			if err := h.manager.Enqueue(context.Background(), guildID, track("first")); err != nil {
				t.Fatalf("Enqueue(%q) returned error: %v", guildID, err)
			}
			h.expectPlay("first")
		}

		if got, want := h.manager.ActiveGuildIDs(), []string{"guild-a", "guild-b"}; !slices.Equal(got, want) {
			t.Fatalf("ActiveGuildIDs = %q, want %q", got, want)
		}
		h.manager.Shutdown()
		if got := h.manager.ActiveGuildIDs(); len(got) != 0 {
			t.Fatalf("ActiveGuildIDs after Shutdown = %q, want none", got)
		}
	})
}

func TestNextAdvancesWhateverTheCancelledPlaybackReturns(t *testing.T) {
	tests := []struct {
		name      string
		cancelErr error
	}{
		{name: "context error"},
		{name: "unrelated error", cancelErr: errors.New("transcoder closed before cancellation propagated")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.onCancel = func(Track) error { return tt.cancelErr }
				h.enqueue("first", "second")
				first := h.expectPlay("first")

				if !h.manager.Next(testGuild) {
					t.Fatal("Next returned false while a track was playing")
				}

				if first.Ctx.Err() == nil {
					t.Fatal("Next did not cancel the current track")
				}
				h.expectPlay("second")
				if current := h.manager.Snapshot(testGuild).Current; current == nil || current.Title != "second" {
					t.Fatalf("current = %+v, want second", current)
				}
				h.expectCounts(1, 0)
				if failures := h.failureLogs(); len(failures) != 0 {
					t.Fatalf("Next reported playback failures: %+v", failures)
				}
				if h.manager.Next("other-guild") {
					t.Fatal("Next returned true for a guild without a session")
				}
			})
		})
	}
}

func TestPreviousRestartsThenStepsBackThroughHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.enqueue("A")
		h.expectPlay("A").finish(nil)
		h.expectIdle()
		h.enqueue("B", "C")
		h.expectPlay("B")

		if !h.manager.Previous(testGuild) {
			t.Fatal("first Previous returned false")
		}
		h.expectPlay("B")
		if !h.manager.Snapshot(testGuild).RestartArmed {
			t.Fatal("RestartArmed = false after restarting the current track")
		}

		if !h.manager.Previous(testGuild) {
			t.Fatal("second Previous returned false")
		}
		h.expectPlay("A").finish(nil)
		h.expectPlay("B").finish(nil)
		h.expectPlay("C")
		if h.manager.Snapshot(testGuild).RestartArmed {
			t.Fatal("RestartArmed carried over to the next track")
		}

		if !h.manager.Previous(testGuild) {
			t.Fatal("Previous on C returned false")
		}
		h.expectPlay("C")
		h.expectCounts(2, 1)
		if h.manager.Previous("other-guild") {
			t.Fatal("Previous returned true for a guild without a session")
		}

		h.events.reset()
		h.manager.Next(testGuild)
		synctest.Wait()
		for _, event := range h.events.all() {
			if event.Snapshot.RestartArmed {
				t.Fatalf("Next published a snapshot with the restart still armed: %+v", event.Snapshot)
			}
		}
	})
}

func TestPreviousStepsBackThroughAtMostTheLast25Tracks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const finished = 27
		h := newHarness(t, WithMaxQueueSize(0))
		for i := 1; i <= finished; i++ {
			h.enqueue(fmt.Sprintf("t%d", i))
		}
		h.enqueue("current")
		for i := 1; i <= finished; i++ {
			h.expectPlay(fmt.Sprintf("t%d", i)).finish(nil)
		}
		h.expectPlay("current")

		want := []string{"current"}
		for i := finished; i > finished-25; i-- {
			want = append(want, fmt.Sprintf("t%d", i))
		}
		want = append(want, want[len(want)-1])
		for _, title := range want {
			if !h.manager.Previous(testGuild) {
				t.Fatalf("Previous returned false before %s", title)
			}
			h.expectPlay(title)
		}
	})
}

func TestPauseControls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		if paused, changed := h.manager.TogglePause(testGuild); paused || changed {
			t.Fatalf("TogglePause without a session = %t, %t", paused, changed)
		}
		h.enqueue("first")
		first := h.expectPlay("first")
		armRestart := func() {
			if !h.manager.Previous(testGuild) {
				t.Fatal("Previous returned false")
			}
			first = h.expectPlay("first")
		}

		steps := []struct {
			name       string
			apply      func() bool
			wantOK     bool
			wantPaused bool
		}{
			{name: "toggle on", apply: func() bool { paused, changed := h.manager.TogglePause(testGuild); return paused && changed }, wantOK: true, wantPaused: true},
			{name: "pause again", apply: func() bool { return h.manager.Pause(testGuild) }, wantPaused: true},
			{name: "resume", apply: func() bool { return h.manager.Resume(testGuild) }, wantOK: true},
			{name: "resume again", apply: func() bool { return h.manager.Resume(testGuild) }},
			{name: "pause", apply: func() bool { return h.manager.Pause(testGuild) }, wantOK: true, wantPaused: true},
			{name: "toggle off", apply: func() bool { paused, changed := h.manager.TogglePause(testGuild); return !paused && changed }, wantOK: true},
		}
		for _, step := range steps {
			if step.wantOK {
				armRestart()
			}
			if got := step.apply(); got != step.wantOK {
				t.Fatalf("%s returned %t, want %t", step.name, got, step.wantOK)
			}
			snapshot := h.manager.Snapshot(testGuild)
			if snapshot.Paused != step.wantPaused || snapshot.RestartArmed {
				t.Fatalf("after %s Paused = %t RestartArmed = %t, want Paused %t and the restart disarmed", step.name, snapshot.Paused, snapshot.RestartArmed, step.wantPaused)
			}
		}

		h.manager.TogglePause(testGuild)
		waited := make(chan error, 1)
		go func() { waited <- PlaybackControlFromContext(first.Ctx).WaitIfPaused(first.Ctx) }()
		expectPending(t, waited, "WaitIfPaused while paused")
		if !h.manager.Stop(testGuild) {
			t.Fatal("Stop returned false")
		}
		if err := await(t, waited, "WaitIfPaused to return"); !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitIfPaused after Stop = %v, want context.Canceled", err)
		}
		if h.manager.Snapshot(testGuild).Paused {
			t.Fatal("session stayed paused after Stop")
		}
	})
}

func TestPausedPlaybackWaitsAndKeepsItsRemainingTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 300 * time.Millisecond
		const activeBeforePause = 185 * time.Millisecond
		interval := activePlaybackTimeoutCheckInterval(timeout)
		h := newHarness(t, WithPlaybackTimeout(timeout))
		h.enqueue("first")
		first := h.expectPlay("first")

		time.Sleep(activeBeforePause)
		if paused, _ := h.manager.TogglePause(testGuild); !paused {
			t.Fatal("TogglePause did not pause")
		}
		waited := make(chan error, 1)
		go func() { waited <- PlaybackControlFromContext(first.Ctx).WaitIfPaused(first.Ctx) }()
		time.Sleep(10 * timeout)
		expectPending(t, waited, "WaitIfPaused while paused")
		if err := first.Ctx.Err(); err != nil {
			t.Fatalf("paused playback was cancelled: %v", err)
		}

		resumedAt := time.Now()
		if paused, _ := h.manager.TogglePause(testGuild); paused {
			t.Fatal("TogglePause did not resume")
		}
		if err := await(t, waited, "WaitIfPaused to return after resume"); err != nil {
			t.Fatalf("WaitIfPaused after resume = %v, want nil", err)
		}
		<-first.Ctx.Done()

		remaining := timeout - activeBeforePause
		if elapsed := time.Since(resumedAt); elapsed < remaining-interval || elapsed > remaining+interval {
			t.Fatalf("playback cancelled %v after resume, want the remaining %v (±%v)", elapsed, remaining, interval)
		}
	})
}

func TestPlaybackTimeout(t *testing.T) {
	tests := []struct {
		name        string
		option      SessionOption
		wantTimeout time.Duration
	}{
		{name: "fixed", option: WithPlaybackTimeout(50 * time.Millisecond), wantTimeout: 50 * time.Millisecond},
		{name: "per track", option: WithPlaybackTimeoutFunc(func(track Track) time.Duration {
			if track.Title == "first" {
				return 2 * time.Second
			}
			return 0
		}), wantTimeout: 2 * time.Second},
		{name: "default is unlimited"},
		{name: "zero from the policy is unlimited", option: WithPlaybackTimeoutFunc(func(Track) time.Duration { return 0 })},
		{name: "nil policy is unlimited", option: WithPlaybackTimeoutFunc(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var options []SessionOption
				if tt.option != nil {
					options = append(options, tt.option)
				}
				h := newHarness(t, options...)
				h.enqueue("first", "second")
				first := h.expectPlay("first")
				startedAt := time.Now()

				if tt.wantTimeout == 0 {
					time.Sleep(24 * time.Hour)
					synctest.Wait()
					if err := first.Ctx.Err(); err != nil {
						t.Fatalf("unlimited playback was cancelled: %v", err)
					}
					return
				}
				<-first.Ctx.Done()
				if elapsed := time.Since(startedAt); elapsed < tt.wantTimeout || elapsed > tt.wantTimeout+activePlaybackTimeoutCheckInterval(tt.wantTimeout) {
					t.Fatalf("playback cancelled after %v, want %v", elapsed, tt.wantTimeout)
				}
				h.expectPlay("second")
				h.expectCounts(2, 1)
				if failures := h.failureLogs(); len(failures) != 1 || failures[0].QueueItemID != "q-1" {
					t.Fatalf("failure logs = %+v, want one for the timed-out track", failures)
				}
			})
		})
	}
}

func TestStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.enqueue("first", "second")
		first := h.expectPlay("first")

		if !h.manager.Stop(testGuild) {
			t.Fatal("Stop returned false while a track was playing")
		}

		if first.Ctx.Err() == nil {
			t.Fatal("Stop did not cancel the current track")
		}
		h.expectIdle()
		h.expectNoPlay()
		h.expectCounts(1, 1)
		if failures := h.failureLogs(); len(failures) != 0 {
			t.Fatalf("Stop reported playback failures: %+v", failures)
		}
		if h.manager.Stop(testGuild) || h.manager.RequestStop(testGuild) {
			t.Fatal("stopping an idle session reported work")
		}
		if h.manager.Stop("other-guild") {
			t.Fatal("Stop returned true for a guild without a session")
		}
		h.enqueue("again")
		again := h.expectPlay("again")
		if !h.manager.Next(testGuild) || again.Ctx.Err() == nil {
			t.Fatal("Next did not control the playback started after Stop")
		}
	})
}

func TestStopWaitsForTheVoiceDisconnect(t *testing.T) {
	tests := []struct {
		name     string
		stop     func(*SessionManager) bool
		waitsFor bool
	}{
		{name: "Stop", stop: func(m *SessionManager) bool { return m.Stop(testGuild) }, waitsFor: true},
		{name: "RequestStop", stop: func(m *SessionManager) bool { return m.RequestStop(testGuild) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				release := h.holdDisconnect(1)
				h.enqueue("first")
				h.expectPlay("first")

				stopped := make(chan bool, 1)
				go func() { stopped <- tt.stop(h.manager) }()

				if tt.waitsFor {
					expectPending(t, stopped, "Stop before the disconnect finished")
					release()
				}
				if !await(t, stopped, "stop to return") {
					t.Fatal("stop returned false while a track was playing")
				}
			})
		})
	}
}

func TestStopOrShutdownDuringAVoiceJoin(t *testing.T) {
	tests := []struct {
		name            string
		terminate       func(*SessionManager)
		joinReturnsConn bool
		wantJoins       int
		wantDisconnects int
	}{
		{name: "Stop while the join fails on cancellation", terminate: func(m *SessionManager) { m.Stop(testGuild) }},
		{name: "Stop while the join completes anyway", terminate: func(m *SessionManager) { m.Stop(testGuild) }, joinReturnsConn: true, wantJoins: 1, wantDisconnects: 1},
		{name: "Shutdown while the join completes anyway", terminate: func(m *SessionManager) { m.Shutdown() }, joinReturnsConn: true, wantJoins: 1, wantDisconnects: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				joining := make(chan struct{})
				h.voice.onJoin = func(ctx context.Context, _ int) error {
					close(joining)
					<-ctx.Done()
					if tt.joinReturnsConn {
						return nil
					}
					return ctx.Err()
				}
				h.enqueue("first")
				<-joining

				tt.terminate(h.manager)

				synctest.Wait()
				if started := h.started.all(); len(started) != 0 {
					t.Fatalf("player ran for %q after its join was cancelled", started)
				}
				h.expectCounts(tt.wantJoins, tt.wantDisconnects)
				if got := h.manager.CurrentTargetVoiceChannelID(testGuild); got != "" {
					t.Fatalf("target voice channel = %q, want it released", got)
				}
			})
		})
	}
}

func TestTerminationDoesNotAdvanceTheQueue(t *testing.T) {
	tests := []struct {
		name string
		end  func(h *harness, first *play, cancelEnqueueCtx context.CancelFunc)
	}{
		{name: "Shutdown", end: func(h *harness, _ *play, _ context.CancelFunc) { h.manager.Shutdown() }},
		{name: "enqueue context cancelled during playback", end: func(_ *harness, _ *play, cancel context.CancelFunc) { cancel() }},
		{name: "enqueue context cancelled as the track ends", end: func(_ *harness, first *play, cancel context.CancelFunc) {
			cancel()
			first.finish(nil)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				for _, title := range []string{"Z", "A", "B"} {
					if err := h.manager.Enqueue(ctx, testGuild, track(title)); err != nil {
						t.Fatalf("Enqueue(%q) returned error: %v", title, err)
					}
				}
				h.expectPlay("Z").finish(nil)
				first := h.expectPlay("A")

				tt.end(h, first, cancel)

				h.expectNoPlay()
				h.expectCounts(1, 1)
				if snapshot := h.manager.Snapshot(testGuild); snapshot.Playing || len(snapshot.Queue) != 0 || snapshot.PreviousAvailable {
					t.Fatalf("snapshot = %+v, want the queue and history dropped", snapshot)
				}
			})
		})
	}
}

func TestQueueEndDisconnectsAndReleasesTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.enqueue("first", "second")
		h.expectPlay("first").finish(nil)
		second := h.expectPlay("second")
		h.expectCounts(1, 0)

		second.finish(nil)

		h.expectIdle()
		h.expectCounts(1, 1)
		var successes []string
		for _, event := range h.logsWhere(func(event SessionLogEvent) bool { return event.Action == "play_track" && event.Outcome == "success" }) {
			successes = append(successes, event.QueueItemID)
		}
		slices.Sort(successes)
		if want := []string{"q-1", "q-2"}; !slices.Equal(successes, want) {
			t.Fatalf("play_track success logs = %q, want %q", successes, want)
		}
		other := track("elsewhere")
		other.VoiceChannelID = "voice-2"
		if err := h.manager.Enqueue(context.Background(), testGuild, other); err != nil {
			t.Fatalf("Enqueue into another channel after the queue ended = %v", err)
		}
		h.expectPlay("elsewhere")
	})
}

func TestFailureMovesToTheNextQueuedTrack(t *testing.T) {
	tests := []struct {
		name            string
		options         []SessionOption
		failJoin        bool
		fail            func(*play)
		wantJoins       int
		wantDisconnects int
		wantAction      string
	}{
		{name: "playback error", fail: func(p *play) { p.finish(errors.New("decoder failed")) }, wantJoins: 2, wantDisconnects: 1, wantAction: "play_track"},
		{name: "playback timeout", options: []SessionOption{WithPlaybackTimeout(50 * time.Millisecond)}, fail: func(*play) {}, wantJoins: 2, wantDisconnects: 1, wantAction: "play_track"},
		{name: "voice join error", failJoin: true, wantJoins: 1, wantAction: "join"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t, tt.options...)
				if tt.failJoin {
					h.voice.onJoin = func(_ context.Context, attempt int) error {
						if attempt == 1 {
							return errors.New("join failed")
						}
						return nil
					}
				}
				h.enqueue("first", "second")
				if !tt.failJoin {
					tt.fail(h.expectPlay("first"))
				}

				h.expectPlay("second")

				h.expectCounts(tt.wantJoins, tt.wantDisconnects)
				failures := h.failureLogs()
				if len(failures) != 1 || failures[0].Action != tt.wantAction || failures[0].QueueItemID != "q-1" || failures[0].Error == nil {
					t.Fatalf("failure logs = %+v, want one %s failure for q-1", failures, tt.wantAction)
				}
				if snapshot := h.manager.Snapshot(testGuild); len(snapshot.Queue) != 0 || snapshot.Current == nil || snapshot.Current.Title != "second" {
					t.Fatalf("snapshot = %+v, want second playing", snapshot)
				}
			})
		})
	}
}

func TestPlaybackFuncWithoutVoiceLifecycleAdvancesAfterAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan Track)
		results := make(chan error)
		var logs recorder[SessionLogEvent]
		manager := NewSessionManager(func(ctx context.Context, track Track) error {
			started <- track
			select {
			case err := <-results:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}, WithLogCallback(logs.add))
		t.Cleanup(manager.Shutdown)
		for _, title := range []string{"first", "second"} {
			if err := manager.Enqueue(context.Background(), testGuild, Track{URL: "https://example.test/" + title, Title: title}); err != nil {
				t.Fatalf("Enqueue(%q) returned error: %v", title, err)
			}
		}

		if got := await(t, started, "first track"); got.Title != "first" {
			t.Fatalf("started %q, want first", got.Title)
		}
		results <- errors.New("decoder failed")
		if got := await(t, started, "second track"); got.Title != "second" {
			t.Fatalf("started %q, want second", got.Title)
		}
		results <- errors.New("decoder failed")
		synctest.Wait()
		if snapshot := manager.Snapshot(testGuild); snapshot.Playing || snapshot.Current != nil {
			t.Fatalf("snapshot = %+v, want the session idle after its last track failed", snapshot)
		}
		var failed []string
		for _, event := range logs.all() {
			if event.Outcome == "failure" {
				failed = append(failed, event.QueueItemID)
			}
		}
		if want := []string{"q-2"}; !slices.Equal(failed, want) {
			t.Fatalf("failure logs for %q, want only the last track %q", failed, want)
		}
	})
}

func TestVoiceChannelLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		targetDuringCleanup := make(chan string, 1)
		h.onCancel = func(Track) error {
			targetDuringCleanup <- h.manager.CurrentTargetVoiceChannelID(testGuild)
			return nil
		}
		h.enqueue("first")
		h.expectPlay("first")
		elsewhere := track("elsewhere")
		elsewhere.VoiceChannelID = "voice-2"
		anywhere := track("anywhere")
		anywhere.VoiceChannelID = ""

		if err := h.manager.Enqueue(context.Background(), testGuild, elsewhere); !errors.Is(err, ErrVoiceChannelConflict) {
			t.Fatalf("Enqueue into another channel = %v, want ErrVoiceChannelConflict", err)
		}
		if err := h.manager.CanEnqueue(testGuild, "voice-2"); !errors.Is(err, ErrVoiceChannelConflict) {
			t.Fatalf("CanEnqueue for another channel = %v, want ErrVoiceChannelConflict", err)
		}
		if err := h.manager.Enqueue(context.Background(), testGuild, anywhere); err != nil {
			t.Fatalf("Enqueue without a channel = %v, want it to join the locked session", err)
		}
		if got := h.manager.CurrentTargetVoiceChannelID(testGuild); got != testChannel {
			t.Fatalf("target voice channel = %q, want %q", got, testChannel)
		}

		if !h.manager.Stop(testGuild) {
			t.Fatal("Stop returned false")
		}
		if got := await(t, targetDuringCleanup, "playback cleanup"); got != testChannel {
			t.Fatalf("target voice channel during playback cleanup = %q, want %q", got, testChannel)
		}
		if err := h.manager.Enqueue(context.Background(), testGuild, elsewhere); err != nil {
			t.Fatalf("Enqueue into another channel after Stop = %v", err)
		}
		h.expectPlay("elsewhere")
	})
}

func TestStalePlayLoopDoesNotStartDequeuedTrack(t *testing.T) {
	started := make(chan Track, 1)
	manager := NewSessionManager(func(_ context.Context, track Track) error {
		started <- track
		return nil
	})
	session := &guildSession{queue: NewQueue(), generation: 2}
	if err := session.queue.Enqueue(Track{URL: "https://example.test/1", Title: "stale"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	manager.sessions[testGuild] = session

	manager.playLoop(context.Background(), testGuild, session, 1, make(chan struct{}))

	select {
	case track := <-started:
		t.Fatalf("stale playLoop started %q", track.Title)
	default:
	}
	if got := session.queue.Snapshot(); len(got) != 1 || got[0].Title != "stale" {
		t.Fatalf("queue = %+v, want the stale track preserved", got)
	}
}

func TestSlowCallbacksDoNotStallPlayback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stuck := make(chan struct{})
		h := newHarness(t, WithEventCallback(func(SessionEvent) { <-stuck }), WithLogCallback(func(SessionLogEvent) { <-stuck }))
		t.Cleanup(func() { close(stuck) })

		h.enqueue("first", "second")

		h.expectPlay("first").finish(nil)
		h.expectPlay("second")
	})
}

func TestCallbacksMayCallBackIntoTheManager(t *testing.T) {
	var manager *SessionManager
	reentered := make(chan string, 64)
	reenter := func(kind string) {
		manager.Snapshot(testGuild)
		manager.CurrentTargetVoiceChannelID(testGuild)
		reentered <- kind
	}
	manager = NewSessionManager(nil,
		WithVoiceLifecycle(&fakeVoice{}, TrackPlayerFunc(func(context.Context, VoiceConnection, Track) error { return nil })),
		WithEventCallback(func(SessionEvent) { reenter("event") }),
		WithLogCallback(func(event SessionLogEvent) {
			if event.Action == "terminal_clear" {
				reenter("terminal log")
			}
		}),
	)
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(context.Background(), testGuild, track("first")); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	seen := map[string]bool{}
	deadline := time.After(10 * time.Second)
	for !seen["event"] || !seen["terminal log"] {
		select {
		case kind := <-reentered:
			seen[kind] = true
		case <-deadline:
			t.Fatalf("callbacks re-entering the manager did not complete: %v", seen)
		}
	}
}
