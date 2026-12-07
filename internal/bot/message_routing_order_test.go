package bot

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"poolbot/internal/config"
)

func admitRoutingForTest(t *testing.T, b *Bot, guildID string, run func()) *messageRoutingReservation {
	t.Helper()
	entry, err := b.admitMessageRouting(guildID, run)
	if err != nil || entry == nil {
		t.Fatalf("routing admission for %s = %v, %v", guildID, entry, err)
	}
	return entry
}

func requireRoutingCounts(t *testing.T, b *Bot, guilds, entries int) {
	t.Helper()
	state := &b.messageRouting
	state.mu.Lock()
	defer state.mu.Unlock()
	retained := 0
	for guildID, owner := range state.owners {
		retained += len(owner.entries)
		if len(owner.entries) > b.ttsQueueCapacityPerGuild() {
			t.Fatalf("guild %s retained %d entries beyond capacity", guildID, len(owner.entries))
		}
		for _, entry := range owner.entries {
			if entry.finished || entry.owner != owner {
				t.Fatal("finished or foreign reservation retained")
			}
		}
	}
	if len(state.owners) != guilds || retained != entries {
		t.Fatalf("routing owners/entries = %d/%d, want %d/%d", len(state.owners), retained, guilds, entries)
	}
}

func TestMessageRoutingOverlappingBarriersPreserveSourceOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		var order []int
		first := admitRoutingForTest(t, b, "guild", nil)
		admitRoutingForTest(t, b, "guild", func() { order = append(order, 2) })
		third := admitRoutingForTest(t, b, "guild", nil)
		admitRoutingForTest(t, b, "guild", func() { order = append(order, 4) })
		third.resolve(func() { order = append(order, 3) })
		synctest.Wait()
		if len(order) != 0 {
			t.Fatalf("later ready entries bypassed the unresolved head: %v", order)
		}
		requireRoutingCounts(t, b, 1, 4)
		first.resolve(func() { order = append(order, 1) })
		synctest.Wait()
		if !slices.Equal(order, []int{1, 2, 3, 4}) {
			t.Fatalf("routing order = %v", order)
		}
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestMessageRoutingReleasesOnlyTheIndependentlyResolvedPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		var order []int
		first := admitRoutingForTest(t, b, "guild", nil)
		admitRoutingForTest(t, b, "guild", func() { order = append(order, 2) })
		third := admitRoutingForTest(t, b, "guild", nil)
		admitRoutingForTest(t, b, "guild", func() { order = append(order, 4) })
		first.resolve(func() { order = append(order, 1) })
		synctest.Wait()
		if !slices.Equal(order, []int{1, 2}) {
			t.Fatalf("first decision released past the next unresolved barrier: %v", order)
		}
		requireRoutingCounts(t, b, 1, 2)
		third.resolve(func() { order = append(order, 3) })
		synctest.Wait()
		if !slices.Equal(order, []int{1, 2, 3, 4}) {
			t.Fatalf("independent resolution order = %v", order)
		}
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestMessageRoutingResolutionOnlyPublishesAndNilSkips(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		barrier := admitRoutingForTest(t, b, "guild", nil)
		release, unblock := musicCapacityBarrier(t)
		var running, later atomic.Int32
		second := admitRoutingForTest(t, b, "guild", nil)
		admitRoutingForTest(t, b, "guild", func() { later.Add(1) })
		second.resolve(func() {
			running.Add(1)
			<-release
		})
		barrier.resolve(nil)
		// Neither resolution waits for the callback that the drain now owns.
		synctest.Wait()
		if running.Load() != 1 || later.Load() != 0 {
			t.Fatal("skip did not release exactly the next callback")
		}
		barrier.resolve(func() { later.Add(100) })
		second.resolve(func() { later.Add(100) })
		unblock()
		synctest.Wait()
		if running.Load() != 1 || later.Load() != 1 {
			t.Fatal("duplicate resolution replaced or repeated a callback")
		}
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestMessageRoutingRecoversInlineAndDeferredPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		inline := admitRoutingForTest(t, b, "guild", func() { panic("inline") })
		if !inline.finished {
			t.Fatal("panicking inline entry did not release ownership")
		}
		requireRoutingCounts(t, b, 0, 0)
		first := admitRoutingForTest(t, b, "guild", nil)
		admitRoutingForTest(t, b, "guild", func() { panic("ordinary") })
		var runs atomic.Int32
		admitRoutingForTest(t, b, "guild", func() { runs.Add(1) })
		first.resolve(func() { panic("resolved") })
		synctest.Wait()
		if runs.Load() != 1 {
			t.Fatal("panic prevented the next accepted callback")
		}
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestMessageRoutingSkippedReservationReleasesCapacityBehindEarlierWork(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("running_%t", running), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				t.Cleanup(b.Stop)
				b.config = &config.Config{TTSQueueCapacityPerGuild: 2}
				release, unblock := musicCapacityBarrier(t)
				var order []int
				first := admitRoutingForTest(t, b, "guild", nil)
				if running {
					first.resolve(func() { order = append(order, 0); <-release })
				}
				skipped := admitRoutingForTest(t, b, "guild", nil)
				synctest.Wait()
				skipped.resolve(nil)
				skipped.resolve(func() { order = append(order, 99) })
				admitRoutingForTest(t, b, "guild", func() { order = append(order, 1) })
				synctest.Wait()
				wantBefore := []int(nil)
				if running {
					wantBefore = []int{0}
				}
				if !slices.Equal(order, wantBefore) {
					t.Fatalf("callbacks overtook earlier work: %v, want %v", order, wantBefore)
				}
				requireRoutingCounts(t, b, 1, 2)
				if running {
					unblock()
				} else {
					first.resolve(func() { order = append(order, 0) })
				}
				synctest.Wait()
				if !slices.Equal(order, []int{0, 1}) {
					t.Fatalf("callbacks after skip = %v, want [0 1]", order)
				}
				requireRoutingCounts(t, b, 0, 0)
			})
		})
	}
}

func TestMessageRoutingCapacityOneCountsUnresolvedInlineAndDrain(t *testing.T) {
	for _, mode := range []string{"unresolved", "inline", "drain"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				t.Cleanup(b.Stop)
				b.config = &config.Config{TTSQueueCapacityPerGuild: 1}
				release, unblock := musicCapacityBarrier(t)
				var runs atomic.Int32
				var entry *messageRoutingReservation
				var inlineDone chan error
				if mode == "inline" {
					inlineDone = make(chan error, 1)
					go func() {
						_, err := b.admitMessageRouting("guild", func() { runs.Add(1); <-release })
						inlineDone <- err
					}()
				} else {
					entry = admitRoutingForTest(t, b, "guild", nil)
					if mode == "drain" {
						entry.resolve(func() { runs.Add(1); <-release })
					}
				}
				synctest.Wait()
				if rejected, err := b.admitMessageRouting("guild", func() { runs.Add(100) }); rejected != nil || !errors.Is(err, errMessageRoutingFull) {
					t.Fatalf("capacity-one overload = %v, %v", rejected, err)
				}
				requireRoutingCounts(t, b, 1, 1)
				if mode == "unresolved" {
					entry.resolve(nil)
				}
				unblock()
				synctest.Wait()
				if inlineDone != nil {
					if err := <-inlineDone; err != nil {
						t.Fatal(err)
					}
				}
				requireRoutingCounts(t, b, 0, 0)
				admitRoutingForTest(t, b, "guild", func() { runs.Add(1) })
				want := int32(2)
				if mode == "unresolved" {
					want = 1
				}
				if runs.Load() != want {
					t.Fatalf("callbacks after recovery = %d, want %d", runs.Load(), want)
				}
			})
		})
	}
}

func TestMessageRoutingConfiguredDepthIsNotClampedToDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		capacity := defaultTTSQueueCapacityPerGuild + 1
		b.config = &config.Config{TTSQueueCapacityPerGuild: capacity}
		entries := make([]*messageRoutingReservation, capacity)
		for index := range entries {
			entries[index] = admitRoutingForTest(t, b, "guild", nil)
		}
		if rejected, err := b.admitMessageRouting("guild", nil); rejected != nil || !errors.Is(err, errMessageRoutingFull) {
			t.Fatalf("configured-depth overload = %v, %v", rejected, err)
		}
		requireRoutingCounts(t, b, 1, capacity)
		for _, entry := range entries {
			entry.resolve(nil)
		}
		synctest.Wait()
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestMessageRoutingOwnerLimitRejectsNewWithoutEvictionAndRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		entries := make([]*messageRoutingReservation, messageRoutingMaxGuilds)
		for index := range entries {
			entries[index] = admitRoutingForTest(t, b, fmt.Sprintf("guild-%d", index), nil)
		}
		var runs atomic.Int32
		if rejected, err := b.admitMessageRouting("overflow", func() { runs.Add(1) }); rejected != nil || !errors.Is(err, errMessageRoutingFull) {
			t.Fatalf("owner overload = %v, %v", rejected, err)
		}
		requireRoutingCounts(t, b, messageRoutingMaxGuilds, messageRoutingMaxGuilds)
		entries[0].resolve(nil)
		synctest.Wait()
		replacement := admitRoutingForTest(t, b, "replacement", nil)
		requireRoutingCounts(t, b, messageRoutingMaxGuilds, messageRoutingMaxGuilds)
		for _, entry := range entries {
			entry.resolve(nil)
		}
		replacement.resolve(nil)
		synctest.Wait()
		requireRoutingCounts(t, b, 0, 0)
		if runs.Load() != 0 {
			t.Fatal("overload executed its rejected callback")
		}
		admitRoutingForTest(t, b, "recovered", func() { runs.Add(1) })
		if runs.Load() != 1 {
			t.Fatal("capacity was not recovered")
		}
	})
}

func TestMessageRoutingInlineAndDrainRetainOwnershipThroughCallbacks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		inlineRelease, unblockInline := musicCapacityBarrier(t)
		drainRelease, unblockDrain := musicCapacityBarrier(t)
		inlineDone := make(chan error, 1)
		var order []int
		go func() {
			_, err := b.admitMessageRouting("guild", func() {
				order = append(order, 1)
				<-inlineRelease
			})
			inlineDone <- err
		}()
		synctest.Wait()
		second := admitRoutingForTest(t, b, "guild", func() {
			order = append(order, 2)
			<-drainRelease
		})
		third := admitRoutingForTest(t, b, "guild", nil)
		third.resolve(func() { order = append(order, 3) })
		synctest.Wait()
		if !slices.Equal(order, []int{1}) {
			t.Fatalf("backlog bypassed inline owner: %v", order)
		}
		unblockInline()
		synctest.Wait()
		if err := <-inlineDone; err != nil {
			t.Fatal(err)
		}
		fourth := admitRoutingForTest(t, b, "guild", func() { order = append(order, 4) })
		if second.owner != third.owner || third.owner != fourth.owner {
			t.Fatal("completion replaced an owner with accepted work")
		}
		if !slices.Equal(order, []int{1, 2}) {
			t.Fatalf("later entry bypassed drain owner: %v", order)
		}
		requireRoutingCounts(t, b, 1, 3)
		b.backgroundWork.mu.Lock()
		workers := b.backgroundWork.running
		b.backgroundWork.mu.Unlock()
		if workers != 1 {
			t.Fatalf("tracked drains = %d, want one", workers)
		}
		unblockDrain()
		synctest.Wait()
		if !slices.Equal(order, []int{1, 2, 3, 4}) {
			t.Fatalf("completion/admission order = %v", order)
		}
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestMessageRoutingStaleUnresolvedCompletionCannotAffectReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		old := admitRoutingForTest(t, b, "guild", nil)
		b.lifecycleCancel()
		synctest.Wait()
		requireRoutingCounts(t, b, 0, 0)
		// Install a fresh process context only to exercise owner-identity reuse.
		b.lifecycleCtx, b.lifecycleCancel = context.WithCancel(context.Background())
		replacement := admitRoutingForTest(t, b, "guild", nil)
		var runs atomic.Int32
		admitRoutingForTest(t, b, "guild", func() { runs.Add(1) })
		old.resolve(func() { runs.Add(100) })
		synctest.Wait()
		if old.owner == replacement.owner || runs.Load() != 0 {
			t.Fatal("stale completion affected the replacement owner")
		}
		requireRoutingCounts(t, b, 1, 2)
		replacement.resolve(nil)
		synctest.Wait()
		if runs.Load() != 1 {
			t.Fatal("replacement did not retain its own barrier")
		}
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestMessageRoutingShutdownDropsUnstartedAndRetiresDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		first := admitRoutingForTest(t, b, "guild", nil)
		var runs atomic.Int32
		second := admitRoutingForTest(t, b, "guild", func() { runs.Add(1) })
		b.lifecycleCancel()
		first.resolve(func() { runs.Add(100) })
		synctest.Wait()
		requireRoutingCounts(t, b, 0, 0)
		if !first.finished || !second.finished || runs.Load() != 0 {
			t.Fatal("shutdown forced an unstarted callback")
		}
		if rejected, err := b.admitMessageRouting("guild", func() { runs.Add(1000) }); rejected != nil || !errors.Is(err, errMessageRoutingClosed) {
			t.Fatalf("shutdown admission = %v, %v", rejected, err)
		}
		if !b.backgroundWork.wait(0) {
			t.Fatal("shutdown retained the tracked routing drain")
		}
	})
}

func TestMessageRoutingShutdownKeepsInlineOwnerUntilReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		release, unblock := musicCapacityBarrier(t)
		done := make(chan error, 1)
		var runs atomic.Int32
		go func() {
			_, err := b.admitMessageRouting("guild", func() { runs.Add(1); <-release })
			done <- err
		}()
		synctest.Wait()
		admitRoutingForTest(t, b, "guild", func() { runs.Add(100) })
		b.lifecycleCancel()
		synctest.Wait()
		requireRoutingCounts(t, b, 1, 1)
		if !b.backgroundWork.wait(0) {
			t.Fatal("drain stayed blocked on an inline callback after cancellation")
		}
		unblock()
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		requireRoutingCounts(t, b, 0, 0)
		if runs.Load() != 1 {
			t.Fatal("shutdown executed retained ordinary work")
		}
	})
}

func TestMessageRoutingRefusedLaunchRollsBackWithoutTouchingInlineOwner(t *testing.T) {
	for _, inline := range []bool{false, true} {
		t.Run(fmt.Sprintf("inline_%t", inline), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				t.Cleanup(b.Stop)
				release, unblock := musicCapacityBarrier(t)
				var done chan error
				if inline {
					done = make(chan error, 1)
					go func() {
						_, err := b.admitMessageRouting("guild", func() { <-release })
						done <- err
					}()
					synctest.Wait()
				}
				b.backgroundWork.refuseNew()
				var runs atomic.Int32
				var run func()
				if inline {
					run = func() { runs.Add(1) }
				}
				if rejected, err := b.admitMessageRouting("guild", run); rejected != nil || !errors.Is(err, errMessageRoutingClosed) {
					t.Fatalf("refused launch admission = %v, %v", rejected, err)
				}
				want := 0
				if inline {
					want = 1
				}
				requireRoutingCounts(t, b, want, want)
				unblock()
				synctest.Wait()
				if done != nil {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
				requireRoutingCounts(t, b, 0, 0)
				if runs.Load() != 0 {
					t.Fatal("refused launch executed its callback")
				}
			})
		})
	}
}
