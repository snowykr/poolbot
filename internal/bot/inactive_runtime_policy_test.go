package bot

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestInactiveRuntimeReplacementUsesExactPolicyRevision(t *testing.T) {
	for _, tt := range []struct {
		name          string
		ownerRevision int64
		ownerGen      int64
		liveRevision  int64
		wantInstall   bool
	}{
		{name: "same arm and generation from another revision", ownerRevision: 20, ownerGen: 2, liveRevision: 21, wantInstall: true},
		{name: "generation is not ordered across revisions", ownerRevision: 20, ownerGen: 9, liveRevision: 21, wantInstall: true},
		{name: "fresher generation within the same revision", ownerRevision: 21, ownerGen: 9, liveRevision: 21},
		{name: "persisted revision changed before the fresh read", ownerRevision: 20, ownerGen: 2, liveRevision: 22},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			target := cleanupChannelTarget{GuildID: "guild", ID: "channel"}
			armedAt := normalizeTimestamp(time.Now())
			live := models.Channel{
				GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive,
				Interval: 300, LastActivity: &armedAt, ConfigGeneration: 2, PolicyRevision: tt.liveRevision,
			}
			oldConfig := live
			oldConfig.PolicyRevision = tt.ownerRevision
			oldConfig.ConfigGeneration = tt.ownerGen
			oldCtx, cancelOld := context.WithCancel(b.backgroundContext())
			oldTask := newInactiveCleanupTaskFromConfig(target.ID, &oldConfig, cancelOld)
			b.cleanupTasks[target.taskKey()] = oldTask
			b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guildID, channelID string) (*models.Channel, error) {
				if guildID != target.GuildID || channelID != target.ID {
					t.Errorf("policy read for %s/%s, want %s/%s", guildID, channelID, target.GuildID, target.ID)
				}
				return &live, nil
			}
			armed := make(chan *CleanupTask, 1)
			b.afterInactiveStartupDelayComputedFn = func(_ string, task *CleanupTask, _ time.Duration) { armed <- task }

			installed, err := b.restartInactiveCleanupRuntimeForPolicy(t.Context(), target, live.Interval, &armedAt, 2, 21, oldTask)
			if err != nil || installed != tt.wantInstall {
				t.Fatalf("runtime install = %t, %v, want %t, nil", installed, err, tt.wantInstall)
			}
			current := b.currentCleanupTask(target.taskKey())
			if !tt.wantInstall {
				if current != oldTask || oldCtx.Err() != nil {
					t.Fatal("a refused install changed or canceled the previous owner")
				}
				return
			}
			if current == oldTask || !matchesInactiveCleanupTaskPolicy(current, &live) || oldCtx.Err() == nil {
				t.Fatal("new revision did not replace and cancel the stale owner")
			}
			if got := requireReceive(t, armed, "replacement inactive task to arm"); got != current {
				t.Fatal("the runtime did not arm its exact installed owner")
			}
		})
	}
}

func TestInactiveStartupRestoreRejectsSameArmRevisionChangeDuringLookup(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	channel := &discordChannel{GuildID: "guild", ID: "channel"}
	target := newCleanupChannelTarget(channel)
	armedAt := normalizeTimestamp(time.Now())
	live := models.Channel{
		GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive,
		Interval: 300, LastActivity: &armedAt, ConfigGeneration: 2, PolicyRevision: 21,
	}
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		return &live, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) { return channel, nil }
	b.afterInactiveStartupLookupFn = func(string, string, *discordChannel) { live.PolicyRevision++ }

	b.runInactiveStartupRestoreSnapshot(t.Context(), target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&live))
	if live.PolicyRevision != 22 || b.currentCleanupTask(target.taskKey()) != nil {
		t.Fatal("startup restore did not reject an otherwise identical arm from a different policy revision")
	}
}

func TestInactiveRuntimeStopCancelsAndJoinsFirstPolicyRead(t *testing.T) {
	b := newTestBot()
	target := cleanupChannelTarget{GuildID: "guild", ID: "channel"}
	armedAt := normalizeTimestamp(time.Now().Add(-time.Hour))
	live := models.Channel{
		GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive,
		Interval: 300, LastActivity: &armedAt, ConfigGeneration: 2, PolicyRevision: 21,
	}
	reading := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	releaseRead := sync.OnceFunc(func() { close(release) })
	t.Cleanup(b.Stop)
	t.Cleanup(releaseRead)
	var readReturning atomic.Bool
	var sessionClosedAfterRead atomic.Bool
	var delayComputed atomic.Bool
	b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
		close(reading)
		<-ctx.Done()
		close(canceled)
		<-release
		readReturning.Store(true)
		return &live, nil // Even a successful result after cancellation must not arm the worker.
	}
	b.afterInactiveStartupDelayComputedFn = func(string, *CleanupTask, time.Duration) { delayComputed.Store(true) }
	b.sessionCloseFn = func() error {
		sessionClosedAfterRead.Store(readReturning.Load())
		return nil
	}

	// This caller does not inherit cancellation from the bot lifecycle.
	if !b.installInactiveCleanupRuntime(t.Context(), target, &live, nil, requireOpenCleanupTopology(t, b, target.taskKey())) {
		t.Fatal("failed to start tracked inactive runtime")
	}
	requireSignal(t, reading, "inactive runtime to start the task-context read")
	stopped := make(chan struct{})
	go func() {
		b.Stop()
		close(stopped)
	}()
	requireSignal(t, canceled, "Stop to cancel the task-context read")
	select {
	case <-stopped:
		t.Fatal("Stop returned while the inactive runtime read was blocked")
	default:
	}
	releaseRead()
	requireSignal(t, stopped, "Stop to join the inactive runtime")
	if !sessionClosedAfterRead.Load() || delayComputed.Load() || b.currentCleanupTask(target.taskKey()) != nil {
		t.Fatal("Stop must join the read, retire the owner, and prevent scheduling its canceled payload")
	}
}

func TestInactiveRuntimeLaunchRefusalCompareDiscardsOwner(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		name := "owned task is discarded"
		if replaced {
			name = "replacement is retained"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			target := cleanupChannelTarget{GuildID: "guild", ID: "channel"}
			taskKey := target.taskKey()
			armedAt := normalizeTimestamp(time.Now())
			oldCtx, cancelOld := context.WithCancel(b.backgroundContext())
			t.Cleanup(cancelOld)
			oldTask := newInactiveCleanupTask(target.ID, 300, &armedAt, 2, cancelOld)
			b.cleanupTasks[taskKey] = oldTask
			var want *CleanupTask
			if replaced {
				want = newInactiveCleanupTask(target.ID, 300, &armedAt, 3, nil)
				b.cleanupTasks[taskKey] = want
			}
			b.backgroundWork.refuseNew()
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
				t.Error("refused inactive worker entered the config read")
				return nil, nil
			}
			if b.launchInactiveCleanupRuntimeTarget(oldCtx, target, taskKey, oldTask) {
				t.Fatal("inactive worker launch succeeded during shutdown")
			}
			if b.currentCleanupTask(taskKey) != want {
				t.Fatal("refusal did not compare-discard its own owner")
			}
			if !replaced && oldCtx.Err() == nil {
				t.Fatal("discarded inactive owner was not canceled")
			}
		})
	}
}
