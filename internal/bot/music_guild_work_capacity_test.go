package bot

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func musicCapacityBarrier(t *testing.T) (<-chan struct{}, func()) {
	t.Helper()
	barrier := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(barrier) }) }
	t.Cleanup(release)
	return barrier, release
}

func reserveMusicCapacitySlot(t *testing.T, b *Bot, guildID string) *musicGuildWorkSlot {
	t.Helper()
	slot, ok := b.reserveMusicGuildWork(guildID)
	if !ok || slot == nil {
		t.Fatalf("reservation for %s was refused", guildID)
	}
	return slot
}

func requireMusicCapacity(t *testing.T, b *Bot, accepted, active, guilds int) {
	t.Helper()
	lanes := &b.musicGuildWork
	lanes.mu.Lock()
	defer lanes.mu.Unlock()
	if lanes.accepted != accepted || len(lanes.active) != active || len(lanes.lanes) != guilds {
		t.Fatalf("music capacity = accepted:%d active:%d guilds:%d, want %d/%d/%d", lanes.accepted, len(lanes.active), len(lanes.lanes), accepted, active, guilds)
	}
	if lanes.accepted > maxMusicGuildWorkAccepted || len(lanes.active) > maxMusicGuildWorkActive || len(lanes.lanes) > maxMusicGuildWorkOwners {
		t.Fatal("music capacity exceeded its live, execution, or lane-owner bound")
	}
	live := 0
	for guildID, lane := range lanes.lanes {
		live += len(lane.slots)
		if len(lane.slots)+len(lane.notices) > maxMusicGuildWorkDepth {
			t.Fatalf("guild %s exceeded live plus notification depth", guildID)
		}
		for _, slot := range lane.slots {
			if slot.released {
				t.Fatalf("released slot remained live in guild %s", guildID)
			}
		}
		for _, slot := range lane.notices {
			if !slot.released || slot.running || slot.work == nil {
				t.Fatalf("guild %s notification retained live or execution ownership", guildID)
			}
		}
	}
	if live != lanes.accepted {
		t.Fatalf("live slots = %d, accepted accounting = %d", live, lanes.accepted)
	}
}

func requireMusicCapacityRecovered(t *testing.T, b *Bot) {
	t.Helper()
	var slots []*musicGuildWorkSlot
	for index := range maxMusicGuildWorkAccepted {
		slots = append(slots, reserveMusicCapacitySlot(t, b, fmt.Sprintf("recovered-%d", index)))
	}
	if slot, ok := b.reserveMusicGuildWork("overflow"); ok || slot != nil {
		t.Fatal("reservation beyond the recovered runtime limit was accepted")
	}
	for _, slot := range slots {
		slot.cancelUnlessStarted()
		slot.cancelUnlessStarted()
	}
	synctest.Wait()
	requireMusicCapacity(t, b, 0, 0, 0)
}

func TestMusicGuildWorkRuntimeAdmissionCountsActiveQueuedAndReserved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		release, unblock := musicCapacityBarrier(t)
		var runs atomic.Int32
		work := musicGuildWork{run: func(context.Context) {
			runs.Add(1)
			<-release
		}}
		for index := range maxMusicGuildWorkActive {
			reserveMusicCapacitySlot(t, b, fmt.Sprintf("active-%d", index)).start(work)
		}
		synctest.Wait()
		if got := runs.Load(); got != maxMusicGuildWorkActive {
			t.Fatalf("running callbacks = %d, want %d", got, maxMusicGuildWorkActive)
		}

		var reserved []*musicGuildWorkSlot
		for index := maxMusicGuildWorkActive; index < maxMusicGuildWorkAccepted; index++ {
			slot := reserveMusicCapacitySlot(t, b, fmt.Sprintf("pending-%d", index))
			if index%2 == 0 {
				slot.start(work)
			} else {
				reserved = append(reserved, slot)
			}
		}
		synctest.Wait()
		requireMusicCapacity(t, b, maxMusicGuildWorkAccepted, maxMusicGuildWorkActive, maxMusicGuildWorkAccepted)
		for index := range 2 * maxMusicGuildWorkAccepted {
			if slot, ok := b.reserveMusicGuildWork(fmt.Sprintf("overflow-%d", index)); ok || slot != nil {
				t.Fatalf("overflow reservation %d was accepted", index)
			}
		}
		synctest.Wait()
		if got := runs.Load(); got != maxMusicGuildWorkActive {
			t.Fatalf("overload started more callbacks: %d", got)
		}
		requireMusicCapacity(t, b, maxMusicGuildWorkAccepted, maxMusicGuildWorkActive, maxMusicGuildWorkAccepted)

		reserved[0].cancelUnlessStarted()
		reserved[0].cancelUnlessStarted()
		replacement := reserveMusicCapacitySlot(t, b, "replacement")
		replacement.cancelUnlessStarted()
		for _, slot := range reserved {
			slot.cancelUnlessStarted()
		}
		synctest.Wait()
		requireMusicCapacity(t, b, maxMusicGuildWorkAccepted-len(reserved), maxMusicGuildWorkActive, maxMusicGuildWorkAccepted-len(reserved))
		unblock()
		synctest.Wait()
		if got := int(runs.Load()); got != maxMusicGuildWorkAccepted-len(reserved) {
			t.Fatalf("completed callbacks = %d, want %d", got, maxMusicGuildWorkAccepted-len(reserved))
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireMusicCapacityRecovered(t, b)
	})
}

func TestMusicGuildWorkActiveLimitPreservesGuildFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		release, unblock := musicCapacityBarrier(t)
		var active atomic.Int32
		var peak atomic.Int32
		enter := func() {
			current := active.Add(1)
			for previous := peak.Load(); current > previous; previous = peak.Load() {
				if peak.CompareAndSwap(previous, current) {
					break
				}
			}
		}
		for index := range maxMusicGuildWorkActive {
			reserveMusicCapacitySlot(t, b, fmt.Sprintf("blocker-%d", index)).start(musicGuildWork{run: func(context.Context) {
				enter()
				<-release
				active.Add(-1)
			}})
		}
		synctest.Wait()
		if got := active.Load(); got != maxMusicGuildWorkActive {
			t.Fatalf("active callbacks = %d, want %d", got, maxMusicGuildWorkActive)
		}

		order := make(chan int, 3)
		advance := make(chan struct{}, 3)
		t.Cleanup(func() { close(advance) })
		slots := []*musicGuildWorkSlot{
			reserveMusicCapacitySlot(t, b, "ordered"),
			reserveMusicCapacitySlot(t, b, "ordered"),
			reserveMusicCapacitySlot(t, b, "ordered"),
		}
		for index := len(slots) - 1; index >= 0; index-- {
			slots[index].start(musicGuildWork{run: func(context.Context) {
				enter()
				order <- index
				<-advance
				active.Add(-1)
			}})
		}
		synctest.Wait()
		if len(order) != 0 {
			t.Fatal("a callback ran while all runtime workers were occupied")
		}
		unblock()
		for want := range slots {
			synctest.Wait()
			select {
			case got := <-order:
				if got != want {
					t.Fatalf("callback order = %d, want %d", got, want)
				}
			default:
				t.Fatalf("callback %d did not start", want)
			}
			if len(order) != 0 {
				t.Fatal("more than one callback for the same guild ran at once")
			}
			advance <- struct{}{}
		}
		synctest.Wait()
		if got := peak.Load(); got != maxMusicGuildWorkActive {
			t.Fatalf("peak running callbacks = %d, want %d", got, maxMusicGuildWorkActive)
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireMusicCapacityRecovered(t, b)
	})
}

func TestMusicGuildWorkCanceledWaitersReleaseAdmissionBeforeActiveWorkFinishes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		release, unblock := musicCapacityBarrier(t)
		for index := range maxMusicGuildWorkActive {
			reserveMusicCapacitySlot(t, b, fmt.Sprintf("active-%d", index)).start(musicGuildWork{run: func(context.Context) { <-release }})
		}
		synctest.Wait()
		var canceledRuns atomic.Int32
		reasons := make(chan error, maxMusicGuildWorkAccepted)
		work := musicGuildWork{
			run:       func(context.Context) { canceledRuns.Add(1) },
			abandoned: func(reason error) { reasons <- reason },
		}
		var waiting []*musicGuildWorkSlot
		for index := maxMusicGuildWorkActive; index < maxMusicGuildWorkAccepted; index++ {
			slot := reserveMusicCapacitySlot(t, b, fmt.Sprintf("waiting-%d", index))
			waiting = append(waiting, slot)
			if index != maxMusicGuildWorkActive {
				slot.start(work)
			}
		}
		synctest.Wait()
		for _, slot := range waiting {
			if !b.cancelMusicGuildWorkForStop(slot.guildID) {
				t.Fatalf("stop did not find pending work for %s", slot.guildID)
			}
		}
		synctest.Wait()
		requireMusicCapacity(t, b, maxMusicGuildWorkActive, maxMusicGuildWorkActive, maxMusicGuildWorkActive)
		waiting[0].start(work)
		for _, slot := range waiting {
			slot.cancelUnlessStarted()
			slot.cancel(errMusicRequestStopped)
		}
		synctest.Wait()
		if len(reasons) != len(waiting) {
			t.Fatalf("abandoned callbacks = %d, want %d", len(reasons), len(waiting))
		}
		for range waiting {
			if reason := <-reasons; !errors.Is(reason, errMusicRequestStopped) {
				t.Fatalf("abandon reason = %v, want stopped", reason)
			}
		}

		var replacement []*musicGuildWorkSlot
		for index := maxMusicGuildWorkActive; index < maxMusicGuildWorkAccepted; index++ {
			replacement = append(replacement, reserveMusicCapacitySlot(t, b, fmt.Sprintf("replacement-%d", index)))
		}
		if slot, ok := b.reserveMusicGuildWork("overflow"); ok || slot != nil {
			t.Fatal("cancellation released admission more than once")
		}
		for _, slot := range replacement {
			slot.cancelUnlessStarted()
		}
		for index := range maxMusicGuildWorkActive {
			b.cancelMusicGuildWorkForStop(fmt.Sprintf("active-%d", index))
		}
		synctest.Wait()
		requireMusicCapacity(t, b, maxMusicGuildWorkActive, maxMusicGuildWorkActive, maxMusicGuildWorkActive)
		unblock()
		synctest.Wait()
		if got := canceledRuns.Load(); got != 0 {
			t.Fatalf("canceled waiting callbacks ran %d times", got)
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireMusicCapacityRecovered(t, b)
	})
}

func TestMusicGuildWorkCancelingReservationUnblocksReadySuccessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		first := reserveMusicCapacitySlot(t, b, "ordered")
		second := reserveMusicCapacitySlot(t, b, "ordered")
		var ran atomic.Bool
		second.start(musicGuildWork{run: func(context.Context) { ran.Store(true) }})
		synctest.Wait()
		if ran.Load() {
			t.Fatal("ready work overtook an earlier reservation")
		}
		first.cancelUnlessStarted()
		first.cancelUnlessStarted()
		synctest.Wait()
		if !ran.Load() {
			t.Fatal("canceling the unstarted head left its successor blocked")
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireMusicCapacityRecovered(t, b)
	})
}

func TestMusicGuildWorkPanicReleasesRuntimeCapacity(t *testing.T) {
	for _, panicAbandoned := range []bool{false, true} {
		t.Run(fmt.Sprintf("abandoned_panics_%t", panicAbandoned), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				t.Cleanup(b.Stop)
				release, unblock := musicCapacityBarrier(t)
				reasons := make(chan error, 2)
				first := reserveMusicCapacitySlot(t, b, "ordered")
				first.start(musicGuildWork{
					run: func(context.Context) {
						<-release
						panic("lookup failed")
					},
					abandoned: func(reason error) {
						reasons <- reason
						if panicAbandoned {
							panic("notice failed")
						}
					},
				})
				var order []int
				reserveMusicCapacitySlot(t, b, "ordered").start(musicGuildWork{run: func(context.Context) { order = append(order, 1) }})
				var reserved []*musicGuildWorkSlot
				for index := 2; index < maxMusicGuildWorkAccepted; index++ {
					reserved = append(reserved, reserveMusicCapacitySlot(t, b, fmt.Sprintf("reserved-%d", index)))
				}
				synctest.Wait()
				requireMusicCapacity(t, b, maxMusicGuildWorkAccepted, 1, maxMusicGuildWorkAccepted-1)
				unblock()
				synctest.Wait()
				if !slices.Equal(order, []int{1}) || len(reasons) != 1 || !errors.Is(<-reasons, errMusicRequestFailed) {
					t.Fatalf("panic did not abandon once and advance FIFO: order=%v", order)
				}
				requireMusicCapacity(t, b, maxMusicGuildWorkAccepted-2, 0, maxMusicGuildWorkAccepted-2)
				for _, slot := range reserved {
					slot.cancelUnlessStarted()
				}
				synctest.Wait()
				requireMusicCapacityRecovered(t, b)
			})
		})
	}
}

func TestMusicGuildWorkAdmissionObservesShutdownBeforeChildCancellation(t *testing.T) {
	for _, occupied := range []int{0, maxMusicGuildWorkActive} {
		t.Run(fmt.Sprintf("occupied_%d", occupied), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				t.Cleanup(b.Stop)
				lanes := &b.musicGuildWork
				lanes.active = make(chan struct{}, maxMusicGuildWorkActive)
				for range occupied {
					lanes.active <- struct{}{}
				}
				slot := &musicGuildWorkSlot{bot: b, ctx: context.Background()}
				b.lifecycleCancel()
				if lanes.acquire(slot) {
					t.Fatal("execution admitted after parent cancellation while child was still live")
				}
				if reason := slot.abandonReason(); !errors.Is(reason, errMusicRequestShutdown) {
					t.Fatalf("abandon reason = %v, want shutdown before child cancellation", reason)
				}
				if len(lanes.active) != occupied {
					t.Fatal("shutdown admission leaked an execution permit")
				}
			})
		})
	}
}

func TestMusicGuildWorkShutdownReleasesActiveWaitingAndUnstartedAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		for index := range maxMusicGuildWorkActive {
			reserveMusicCapacitySlot(t, b, fmt.Sprintf("active-%d", index)).start(musicGuildWork{run: func(ctx context.Context) { <-ctx.Done() }})
		}
		synctest.Wait()
		var canceledRuns atomic.Int32
		reasons := make(chan error, maxMusicGuildWorkAccepted)
		work := musicGuildWork{
			run:       func(context.Context) { canceledRuns.Add(1) },
			abandoned: func(reason error) { reasons <- reason },
		}
		for index := maxMusicGuildWorkActive; index < maxMusicGuildWorkAccepted-1; index++ {
			reserveMusicCapacitySlot(t, b, fmt.Sprintf("waiting-%d", index)).start(work)
		}
		reserved := reserveMusicCapacitySlot(t, b, "unstarted")
		synctest.Wait()
		requireMusicCapacity(t, b, maxMusicGuildWorkAccepted, maxMusicGuildWorkActive, maxMusicGuildWorkAccepted)
		b.Stop()
		synctest.Wait()
		requireMusicCapacity(t, b, 0, 0, 0)
		reserved.start(work)
		reserved.cancelUnlessStarted()
		if len(reasons) != maxMusicGuildWorkAccepted-maxMusicGuildWorkActive {
			t.Fatalf("shutdown abandonments = %d, want %d", len(reasons), maxMusicGuildWorkAccepted-maxMusicGuildWorkActive)
		}
		for len(reasons) > 0 {
			if reason := <-reasons; !errors.Is(reason, errMusicRequestShutdown) {
				t.Fatalf("abandon reason = %v, want shutdown", reason)
			}
		}
		reserveMusicCapacitySlot(t, b, "after-shutdown").start(work)
		if len(reasons) != 1 || !errors.Is(<-reasons, errMusicRequestShutdown) || canceledRuns.Load() != 0 {
			t.Fatal("shutdown admission ran work or failed to abandon exactly once")
		}
		synctest.Wait()
		requireMusicCapacity(t, b, 0, 0, 0)
	})
}

func TestMusicGuildWorkCanceledResponseRemainsTrackedBehindReservation(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown_%t", shutdown), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				t.Cleanup(b.Stop)
				release, unblock := musicCapacityBarrier(t)
				reserveMusicCapacitySlot(t, b, "ordered")
				var ran atomic.Bool
				var answering atomic.Bool
				var answered atomic.Bool
				var closedAfterAnswer atomic.Bool
				b.sessionCloseFn = func() error {
					closedAfterAnswer.Store(answered.Load())
					return nil
				}
				reserveMusicCapacitySlot(t, b, "ordered").start(musicGuildWork{
					run: func(context.Context) { ran.Store(true) },
					abandoned: func(error) {
						answering.Store(true)
						<-release
						answered.Store(true)
					},
				})
				synctest.Wait()
				requireMusicCapacity(t, b, 2, 0, 1)
				stopped := make(chan struct{})
				if shutdown {
					go func() {
						b.Stop()
						close(stopped)
					}()
				} else {
					b.cancelMusicGuildWorkForStop("ordered")
				}
				synctest.Wait()
				if ran.Load() || !answering.Load() || answered.Load() {
					t.Fatal("canceled response did not reach its blocked notification callback")
				}
				requireMusicCapacity(t, b, 0, 0, 1)
				b.backgroundWork.mu.Lock()
				idle := b.backgroundWork.idle
				running := b.backgroundWork.running
				b.backgroundWork.mu.Unlock()
				if running != 1 || idle == nil {
					t.Fatalf("blocked notification has %d tracked workers, want one", running)
				}
				select {
				case <-idle:
					t.Fatal("background work became idle before its canceled response finished")
				case <-stopped:
					t.Fatal("shutdown returned before its canceled response finished")
				default:
				}
				unblock()
				synctest.Wait()
				waitForBackgroundWork(t, b)
				if !answered.Load() || shutdown && !closedAfterAnswer.Load() {
					t.Fatal("notification was not finished before background wait/runtime close")
				}
				requireMusicCapacity(t, b, 0, 0, 0)
			})
		})
	}
}

func TestMusicGuildWorkCanceledNotificationsHaveBoundedLaneOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		release, unblock := musicCapacityBarrier(t)
		var runs atomic.Int32
		var answers atomic.Int32
		for index := range maxMusicGuildWorkOwners {
			guildID := fmt.Sprintf("notifying-%d", index)
			reserveMusicCapacitySlot(t, b, guildID)
			reserveMusicCapacitySlot(t, b, guildID).start(musicGuildWork{
				run: func(context.Context) { runs.Add(1) },
				abandoned: func(reason error) {
					if !errors.Is(reason, errMusicRequestStopped) {
						t.Errorf("notification reason = %v, want stopped", reason)
					}
					<-release
					answers.Add(1)
				},
			})
			synctest.Wait()
			b.cancelMusicGuildWorkForStop(guildID)
			synctest.Wait()
			requireMusicCapacity(t, b, 0, 0, index+1)
		}
		if slot, ok := b.reserveMusicGuildWork("owner-overflow"); ok || slot != nil {
			t.Fatal("new guild exceeded the notification lane-owner bound despite zero live admission")
		}
		b.backgroundWork.mu.Lock()
		workers := b.backgroundWork.running
		b.backgroundWork.mu.Unlock()
		if workers != maxMusicGuildWorkOwners || runs.Load() != 0 || answers.Load() != 0 {
			t.Fatalf("blocked notification ownership = workers:%d runs:%d answers:%d", workers, runs.Load(), answers.Load())
		}
		for range maxMusicGuildWorkDepth - 1 {
			reserveMusicCapacitySlot(t, b, "notifying-0")
		}
		if slot, ok := b.reserveMusicGuildWork("notifying-0"); ok || slot != nil {
			t.Fatal("existing guild exceeded live-slot plus pending-notification depth")
		}
		b.cancelMusicGuildWorkForStop("notifying-0")
		synctest.Wait()
		requireMusicCapacity(t, b, 0, 0, maxMusicGuildWorkOwners)
		unblock()
		synctest.Wait()
		waitForBackgroundWork(t, b)
		if runs.Load() != 0 || answers.Load() != maxMusicGuildWorkOwners {
			t.Fatal("bounded cancellation notifications did not finish exactly once")
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireMusicCapacityRecovered(t, b)
	})
}

func TestMusicGuildWorkRefusedDrainReleasesRuntimeCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		var slots []*musicGuildWorkSlot
		for index := range maxMusicGuildWorkAccepted {
			slots = append(slots, reserveMusicCapacitySlot(t, b, fmt.Sprintf("reserved-%d", index)))
		}
		b.backgroundWork.refuseNew()
		var runs atomic.Int32
		reasons := make(chan error, maxMusicGuildWorkAccepted)
		for _, slot := range slots {
			slot.start(musicGuildWork{
				run:       func(context.Context) { runs.Add(1) },
				abandoned: func(reason error) { reasons <- reason },
			})
			slot.cancelUnlessStarted()
		}
		synctest.Wait()
		if runs.Load() != 0 || len(reasons) != maxMusicGuildWorkAccepted {
			t.Fatalf("refused drain ran %d callbacks and abandoned %d requests", runs.Load(), len(reasons))
		}
		for range slots {
			if reason := <-reasons; !errors.Is(reason, errMusicRequestShutdown) {
				t.Fatalf("abandon reason = %v, want shutdown", reason)
			}
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireMusicCapacityRecovered(t, b)
	})
}
