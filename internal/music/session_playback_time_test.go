package music

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestSnapshotPlaybackTimes(t *testing.T) {
	const fullLength = 3*time.Minute + 21*time.Second
	tests := []struct {
		name          string
		duration      string
		live          bool
		resumeMS      int
		pause         time.Duration
		wantEnd       bool
		wantRemaining time.Duration
	}{
		{name: "known duration", duration: "3:21", wantEnd: true, wantRemaining: fullLength},
		{name: "pause pushes the end back", duration: "3:21", pause: time.Minute, wantEnd: true, wantRemaining: fullLength + time.Minute},
		{name: "resumed retry ends sooner", duration: "3:21", resumeMS: 59360, wantEnd: true, wantRemaining: fullLength - 59360*time.Millisecond},
		{name: "resume point past the end", duration: "3:21", resumeMS: 250000, wantEnd: true},
		{name: "unknown duration", duration: ""},
		{name: "unparseable duration", duration: "not-a-duration"},
		{name: "live", duration: "3:21", live: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				timed := track("first")
				timed.Duration, timed.IsLive = tt.duration, tt.live
				if err := h.manager.Enqueue(context.Background(), testGuild, timed); err != nil {
					t.Fatalf("Enqueue returned error: %v", err)
				}
				if tt.resumeMS > 0 {
					h.expectPlay("first").finish(transportFailure(tt.resumeMS))
				}
				h.expectPlay("first")
				startedAt := time.Now()
				if tt.pause > 0 {
					time.Sleep(30 * time.Second)
					h.manager.TogglePause(testGuild)
					time.Sleep(tt.pause)
					h.manager.TogglePause(testGuild)
				}

				snapshot := h.manager.Snapshot(testGuild)

				if !snapshot.CurrentStartedAt.Equal(startedAt) {
					t.Fatalf("CurrentStartedAt = %v, want %v", snapshot.CurrentStartedAt, startedAt)
				}
				wantEnd := time.Time{}
				if tt.wantEnd {
					wantEnd = startedAt.Add(tt.wantRemaining)
				}
				if !snapshot.CurrentEstimatedEndAt.Equal(wantEnd) {
					t.Fatalf("CurrentEstimatedEndAt = %v, want %v", snapshot.CurrentEstimatedEndAt, wantEnd)
				}
			})
		})
	}
}
