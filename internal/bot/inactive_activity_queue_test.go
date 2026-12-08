package bot

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestInactiveActivityQueueDrainsFIFOAndRetires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		fence := newInactiveActivityFence(4, 4)
		var queue inactiveActivityQueue
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()

		var order []int
		for i := range 3 {
			credit := admitInactiveActivityQueueTestCredit(t, fence, "first")
			if !queue.enqueue(b, fence, "first", credit, func(context.Context) {
				order = append(order, i)
				if i == 0 {
					<-release
				}
			}, nil, nil) {
				t.Fatalf("enqueue first channel job %d refused", i)
			}
		}
		otherRan := false
		credit := admitInactiveActivityQueueTestCredit(t, fence, "other")
		if !queue.enqueue(b, fence, "other", credit, func(context.Context) { otherRan = true }, nil, nil) {
			t.Fatal("enqueue other channel refused")
		}
		synctest.Wait()
		if !otherRan || !slices.Equal(order, []int{0}) {
			t.Fatalf("while first job blocked: order=%v, other channel ran=%t", order, otherRan)
		}
		b.backgroundWork.mu.Lock()
		running := b.backgroundWork.running
		b.backgroundWork.mu.Unlock()
		if running != 1 {
			t.Fatalf("tracked workers while first channel blocked = %d, want one", running)
		}

		unblock()
		synctest.Wait()
		if !slices.Equal(order, []int{0, 1, 2}) {
			t.Fatalf("first channel order = %v, want [0 1 2]", order)
		}
		requireInactiveActivityQueueTestIdle(t, b, &queue)

		credit = admitInactiveActivityQueueTestCredit(t, fence, "first")
		if !queue.enqueue(b, fence, "first", credit, func(context.Context) { order = append(order, 3) }, nil, nil) {
			t.Fatal("enqueue retired channel refused")
		}
		synctest.Wait()
		if !slices.Equal(order, []int{0, 1, 2, 3}) {
			t.Fatalf("order after reusing channel = %v, want [0 1 2 3]", order)
		}
		requireInactiveActivityQueueTestIdle(t, b, &queue)
	})
}

func TestInactiveActivityQueueHoldsCreditThroughRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		fence := newInactiveActivityFence(1, 1)
		var queue inactiveActivityQueue
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()

		started := false
		pendingAtWake := -1
		credit := admitInactiveActivityQueueTestCredit(t, fence, "busy")
		if !queue.enqueue(b, fence, "busy", credit, func(context.Context) {
			started = true
			<-release
		}, nil, func() {
			pendingAtWake = fence.snapshot("busy").pending
		}) {
			t.Fatal("enqueue busy channel refused")
		}
		synctest.Wait()
		if !started || pendingAtWake != -1 || fence.snapshot("busy").pending != 1 {
			t.Fatalf("blocked job: started=%t, pending at wake=%d, current pending=%d", started, pendingAtWake, fence.snapshot("busy").pending)
		}
		if extra := fence.admit("guild", "other", time.Time{}, true); extra != nil {
			t.Fatal("blocked running job released its admission capacity")
		}

		unblock()
		synctest.Wait()
		if pendingAtWake != 0 {
			t.Fatalf("pending at settlement wake = %d, want zero", pendingAtWake)
		}
		if !fence.settle(admitInactiveActivityQueueTestCredit(t, fence, "other")) {
			t.Fatal("could not return the recovered admission capacity")
		}
	})
}

func TestInactiveActivityQueueStopAbandonsOnlyUnstartedJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		fence := newInactiveActivityFence(3, 3)
		var queue inactiveActivityQueue
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()

		var ran, abandoned, pendingAtWakes []int
		observedCancellation := false
		for i := range 3 {
			credit := admitInactiveActivityQueueTestCredit(t, fence, "channel")
			if !queue.enqueue(b, fence, "channel", credit, func(ctx context.Context) {
				ran = append(ran, i)
				if i == 0 {
					<-ctx.Done()
					observedCancellation = true
					<-release
				}
			}, func() { abandoned = append(abandoned, i) }, func() {
				pendingAtWakes = append(pendingAtWakes, fence.snapshot("channel").pending)
			}) {
				t.Fatalf("enqueue job %d refused", i)
			}
		}
		synctest.Wait()
		if !slices.Equal(ran, []int{0}) {
			t.Fatalf("order before Stop = %v, want [0]", ran)
		}

		stopped := make(chan struct{})
		go func() {
			b.Stop()
			close(stopped)
		}()
		synctest.Wait()
		if !observedCancellation || len(pendingAtWakes) != 0 {
			t.Fatalf("running job after Stop: observed cancellation=%t, settlement wakes=%v", observedCancellation, pendingAtWakes)
		}
		select {
		case <-stopped:
			t.Fatal("Stop returned before the running job finished")
		default:
		}

		unblock()
		<-stopped
		if !slices.Equal(ran, []int{0}) || !slices.Equal(abandoned, []int{1, 2}) || !slices.Equal(pendingAtWakes, []int{2, 1, 0}) {
			t.Fatalf("after Stop: ran=%v, abandoned=%v, pending at wakes=%v", ran, abandoned, pendingAtWakes)
		}
		requireInactiveActivityQueueTestIdle(t, b, &queue)
	})
}

func TestInactiveActivityQueueLaunchRefusalConsumesCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		b.backgroundWork.refuseNew()
		fence := newInactiveActivityFence(1, 1)
		var queue inactiveActivityQueue
		var outcome []string
		run := func(context.Context) { outcome = append(outcome, "ran") }
		abandon := func() { outcome = append(outcome, "abandoned") }
		settled := func() { outcome = append(outcome, "settled") }
		if queue.enqueue(b, fence, "channel", nil, run, abandon, settled) || len(outcome) != 0 {
			t.Fatalf("nil credit was accepted or triggered callbacks: %v", outcome)
		}

		credit := admitInactiveActivityQueueTestCredit(t, fence, "channel")
		if queue.enqueue(b, fence, "channel", credit, run, abandon, settled) {
			t.Fatal("enqueue accepted after the background tracker refused new work")
		}
		if !slices.Equal(outcome, []string{"abandoned", "settled"}) || fence.snapshot("channel").pending != 0 {
			t.Fatalf("refused job: callbacks=%v, pending=%d", outcome, fence.snapshot("channel").pending)
		}
		requireInactiveActivityQueueTestIdle(t, b, &queue)
	})
}

func TestInactiveActivityQueueRecoversCallbacksAndContinuesDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		fence := newInactiveActivityFence(2, 2)
		var queue inactiveActivityQueue
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()

		var outcome []string
		credit := admitInactiveActivityQueueTestCredit(t, fence, "channel")
		if !queue.enqueue(b, fence, "channel", credit, func(context.Context) {
			<-release
			panic("run")
		}, func() {
			outcome = append(outcome, "abandoned")
			panic("abandon")
		}, func() {
			outcome = append(outcome, "settled")
			panic("settlement wake")
		}) {
			t.Fatal("enqueue panicking job refused")
		}
		credit = admitInactiveActivityQueueTestCredit(t, fence, "channel")
		if !queue.enqueue(b, fence, "channel", credit, func(context.Context) {
			outcome = append(outcome, "successor")
		}, nil, nil) {
			t.Fatal("enqueue successor refused")
		}

		unblock()
		synctest.Wait()
		if !slices.Equal(outcome, []string{"abandoned", "settled", "successor"}) || fence.snapshot("channel").pending != 0 {
			t.Fatalf("after panics: callbacks=%v, pending=%d", outcome, fence.snapshot("channel").pending)
		}
		requireInactiveActivityQueueTestIdle(t, b, &queue)
	})
}

func admitInactiveActivityQueueTestCredit(t *testing.T, fence *inactiveActivityFence, channelID string) *inactiveActivityCredit {
	t.Helper()
	credit := fence.admit("guild", channelID, time.Time{}, true)
	if credit == nil {
		t.Fatalf("fence refused credit for %s", channelID)
	}
	return credit
}

func requireInactiveActivityQueueTestIdle(t *testing.T, b *Bot, queue *inactiveActivityQueue) {
	t.Helper()
	queue.mu.Lock()
	owners := len(queue.channels)
	queue.mu.Unlock()
	if owners != 0 || !b.backgroundWork.wait(0) {
		t.Fatalf("queue did not retire: channel owners=%d", owners)
	}
}
