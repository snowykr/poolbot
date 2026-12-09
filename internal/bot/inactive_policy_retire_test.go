package bot

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestInactivePolicyRetireDisableUsesOriginalRevision(t *testing.T) {
	for _, scenario := range []string{"same-revision refresh", "replacement", "ambiguous write"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
			b, run, observed := newInactiveActivityDispatchFixture(t, now)
			ctx := t.Context()
			b.lifecycleCtx = ctx
			observed.ConfigGeneration = 0 // Do not pass the normalized runtime generation to SQL.
			observed.Option = " periodic "
			observed.LastActivity = nil
			retryAt, suspendedAt := now.Add(time.Minute), now.Add(-time.Minute)
			observed.DeniedAttempts = models.CleanupPermissionDenialLimit
			observed.DeniedRetryAt, observed.PermissionSuspendedAt = &retryAt, &suspendedAt
			live := &observed
			changed := observed
			if scenario == "replacement" {
				changed.PolicyRevision++ // Every other retirement predicate is unchanged.
			} else {
				changed.ConfigGeneration++
				changed.LastActivity = &now
			}
			b.getInactiveCleanupChannelConfigFn = func(readCtx context.Context, guildID, channelID string) (*models.Channel, error) {
				if readCtx != ctx || guildID != observed.GuildID || channelID != observed.ChannelID {
					t.Fatal("disable did not read the lifecycle-scoped policy")
				}
				return live, nil
			}
			b.removeChannelConfigFn = func(string, string) error {
				t.Fatal("disable fell back to key-only removal")
				return nil
			}
			b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
				t.Fatal("disable fell back to the revisionless removal")
				return false, nil
			}
			ambiguous := errors.New("retirement reply lost")
			writes := 0
			b.removeInactivePolicyIfCurrentFn = func(writeCtx context.Context, expected models.Channel) (bool, error) {
				writes++
				if writeCtx != ctx || !b.cleanupStopInProgress(run.taskKey) || live == nil || !reflect.DeepEqual(expected, *live) {
					t.Fatalf("write %d: expected %+v under the stop gate, got %+v", writes, live, expected)
				}
				if writes == 1 {
					live = &changed
					if scenario == "ambiguous write" {
						return false, ambiguous
					}
					return false, nil
				}
				live = nil
				return true, nil
			}
			err := b.stopCleanupTask(observed.GuildID, observed.ChannelID)
			switch scenario {
			case "same-revision refresh":
				if err != nil || writes != 2 || live != nil {
					t.Fatalf("same-revision change not retired: err=%v writes=%d live=%+v", err, writes, live)
				}
			case "replacement":
				if !errors.Is(err, errCleanupConfigSurvivedStop) || writes != 1 || live != &changed {
					t.Fatalf("same-shaped replacement did not survive: err=%v writes=%d live=%+v", err, writes, live)
				}
			case "ambiguous write":
				if !errors.Is(err, ambiguous) || writes != 1 || live != &changed {
					t.Fatalf("ambiguous write refreshed the DELETE: err=%v writes=%d live=%+v", err, writes, live)
				}
			}
		})
	}
}

func TestInactivePolicyRetireDisableRestoresSurvivorAfterGate(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	b, run, original := newInactiveActivityDispatchFixture(t, now)
	b.lifecycleCtx = t.Context()
	cancelled := false
	run.task = newInactiveCleanupTaskFromConfig(original.ChannelID, &original, func() { cancelled = true })
	b.cleanupTasks[run.taskKey] = run.task
	live := original
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return &live, nil }
	b.removeInactivePolicyIfCurrentFn = func(_ context.Context, expected models.Channel) (bool, error) {
		if !reflect.DeepEqual(expected, original) || !b.cleanupStopInProgress(run.taskKey) {
			t.Fatalf("stop wrote the wrong policy: %+v", expected)
		}
		// The old DELETE succeeds before setup commits its successor, but the
		// stop gate prevents setup from installing the new runtime immediately.
		live.PolicyRevision++
		live.LastActivity = &now
		if b.installInactiveCleanupRuntime(t.Context(), run.channel, &live, run.task, requireOpenCleanupTopology(t, b, run.taskKey)) {
			t.Fatal("replacement installed while the stop gate was active")
		}
		return true, nil
	}
	restores := 0
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, arm *time.Time) {
		restores++
		if b.cleanupStopInProgress(run.taskKey) || !cancelled || guildID != live.GuildID || channelID != live.ChannelID || interval != live.Interval || !timestampsEqual(arm, live.LastActivity) {
			t.Fatal("stop did not restore the fresh survivor after releasing the gate and old owner")
		}
	}
	if err := b.stopCleanupTask(original.GuildID, original.ChannelID); err != nil || !cancelled || restores != 1 {
		t.Fatalf("stop did not converge the replacement: err=%v cancelled=%t restores=%d", err, cancelled, restores)
	}
}

func TestInactivePolicyRetireLateTerminalResultAfterLifetimeDrains(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	b, run, observed := newInactiveActivityDispatchFixture(t, now)
	b.lifecycleCtx = t.Context()
	live := &observed
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		return live, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		// Simulate a confirmed disable that finished while this REST request
		// was in flight, including the retirement owner's registry drain.
		live = nil
		b.discardCurrentCleanupTask(run.taskKey, run.task)
		if !b.inactiveActivity.unregister(observed.GuildID, observed.ChannelID) {
			t.Fatal("could not simulate draining the previously retired lifetime")
		}
		return nil, disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")
	}
	b.removeInactivePolicyIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
		t.Fatal("a late terminal response started retirement on an already absent lifetime")
		return false, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("a late terminal response waited for the retired lifetime to reappear")
		return false
	}
	b.runInactivePurgeUntilSettled(t.Context(), run, now, observed.DeniedAttempts)
	if live != nil || b.currentCleanupTask(run.taskKey) != nil || b.inactiveActivity.snapshot(observed.ChannelID).registered {
		t.Fatal("the late terminal observation did not leave the drained lifetime alone")
	}
}

func TestInactivePolicyRetireTerminalRoundRetriesWithoutAnotherDiscordRead(t *testing.T) {
	for _, producer := range []string{"startup history", "scheduled purge", "overflow"} {
		t.Run(producer, func(t *testing.T) {
			now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
			b, run, observed := newInactiveActivityDispatchFixture(t, now)
			ctx := t.Context()
			b.lifecycleCtx = ctx
			b.cleanupNowFn = func() time.Time { return now }
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal observation was not transferred to recovery")
				return false
			}
			runCtx, cancelOwner := context.WithCancel(ctx)
			defer cancelOwner()
			observation := disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")
			fetches := 0
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches++
				cancelOwner()
				return nil, observation
			}
			live := &observed
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
				return live, nil
			}
			writes := 0
			b.removeInactivePolicyIfCurrentFn = func(writeCtx context.Context, expected models.Channel) (bool, error) {
				writes++
				if writeCtx != ctx || runCtx.Err() == nil || !reflect.DeepEqual(expected, observed) || b.currentCleanupTask(run.taskKey) != nil || fetches != 1 {
					t.Fatalf("retirement lost its exact observation after owner exit: write %d got %+v owner=%p fetches=%d", writes, expected, b.currentCleanupTask(run.taskKey), fetches)
				}
				if writes == 1 {
					return false, errors.New("retirement reply lost")
				}
				if producer != "overflow" {
					return false, nil
				}
				if writes == 2 {
					return false, nil // A miss against the same row cannot complete retirement.
				}
				live = nil
				return true, nil
			}
			f := b.inactiveActivity
			pass := func() {
				t.Helper()
				snapshot, credit, next := f.claimDirty(now)
				if credit == nil {
					t.Fatalf("expected bounded recovery work at %v (next %v)", now, next)
				}
				b.resolveInactiveActivityRecovery(ctx, snapshot)
				f.settle(credit)
			}
			switch producer {
			case "startup history":
				failures := 0
				if b.persistedActivityIsStillNewest(runCtx, run, &failures) != nil {
					t.Fatal("terminal history armed the old task")
				}
			case "scheduled purge":
				b.runInactivePurgeUntilSettled(runCtx, run, now, observed.DeniedAttempts)
			case "overflow":
				credit := f.admit(observed.GuildID, observed.ChannelID, *observed.LastActivity, false)
				if credit == nil || f.admit(observed.GuildID, "unregistered-channel", *observed.LastActivity, false) != nil {
					t.Fatal("could not create a guild overflow witness")
				}
				f.settle(credit)
				pass()
				now = now.Add(computeTimerRetryDelay(0))
			}
			b.discardCurrentCleanupTask(run.taskKey, run.task)
			block, ok := f.snapshot(run.channel.ID).recoveryBlock.(*inactiveActivityReconcileBlocked)
			if !ok || !errors.Is(block.request, observation) || fetches != 1 || writes != 0 {
				t.Fatalf("terminal Discord outcome lost before first SQL: block=%v fetches=%d writes=%d", block, fetches, writes)
			}
			pass()
			now = now.Add(computeTimerRetryDelay(0))
			pass()
			if f.snapshot(run.channel.ID).recoveryBlock != block || fetches != 1 || writes != 2 {
				t.Fatalf("unresolved retirement was discarded or repeated Discord I/O: fetches=%d writes=%d", fetches, writes)
			}
			if producer != "overflow" {
				replacement := observed
				replacement.PolicyRevision++
				live = &replacement
			}
			now = now.Add(maxTimerRetryDelay)
			pass()
			if f.snapshot(run.channel.ID).recoveryBlock != nil || fetches != 1 || writes != 3 {
				t.Fatalf("retirement did not settle via SQL alone: fetches=%d writes=%d", fetches, writes)
			}
		})
	}
}

func TestInactivePolicyRetireAmbiguousAbsenceDrains(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	b, run, observed := newInactiveActivityDispatchFixture(t, now)
	b.lifecycleCtx = t.Context()
	b.cleanupNowFn = func() time.Time { return now }
	b.discardCurrentCleanupTask(run.taskKey, run.task)
	f := b.inactiveActivity
	_, pin := f.pin(observed.ChannelID)
	evidence := f.admit(observed.GuildID, observed.ChannelID, now, true)
	if evidence == nil || !f.retain(evidence, now, true) || !f.settle(evidence) {
		t.Fatal("could not retain old policy evidence")
	}
	block := handoffInactivePolicyRetirementTestBlock(t, b, observed)
	live := &observed
	reads, writes := 0, 0
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		reads++
		return live, nil
	}
	b.removeInactivePolicyIfCurrentFn = func(_ context.Context, expected models.Channel) (bool, error) {
		writes++
		if !reflect.DeepEqual(expected, observed) {
			t.Fatalf("retry changed the DELETE predicate: %+v", expected)
		}
		if writes == 1 {
			live = nil
			return false, errors.New("committed DELETE reply lost")
		}
		return false, nil
	}
	pass := func() {
		if !f.settle(resolveInactivePolicyRetirementTestPass(t, b, now)) {
			t.Fatal("recovery did not return its credit")
		}
	}
	pass()
	if s := f.snapshot(observed.ChannelID); s.recoveryBlock != block || s.retired != nil {
		t.Fatalf("ambiguous write without a definite miss consumed its block: %+v", s)
	}
	delay := computeTimerRetryDelay(0)
	now = now.Add(delay)
	pass() // Definite retry miss, then the first authoritative absent read.
	for range 2 {
		pass() // Repeated absence cannot discard a pin or old evidence yet.
		if s := f.snapshot(observed.ChannelID); s.recoveryBlock != nil || s.retired == nil ||
			s.retired.acknowledged || s.retired.prune || s.exact.clean() || s.pending != 0 {
			t.Fatalf("absence was not retained solely as a local drain: %+v", s)
		}
		now = now.Add(delay)
	}
	f.unpin(pin)
	pass()
	if s := f.snapshot(observed.ChannelID); s.cell != nil {
		t.Fatalf("repeated absence pinned the drained lifetime: %+v", s)
	}
	for range 2 {
		now = now.Add(maxTimerRetryDelay)
		if _, credit, next := f.claimDirty(now); credit != nil || !next.IsZero() {
			t.Fatalf("retired lifetime kept scheduling work at %v (next %v)", now, next)
		}
	}
	if reads != 4 || writes != 2 {
		t.Fatalf("local drain repeated the DELETE or skipped absence checks: reads=%d writes=%d", reads, writes)
	}
}

func TestInactivePolicyRetireAmbiguousAbsenceFencesConcurrentSetup(t *testing.T) {
	for _, crossing := range []string{"miss read", "drain read", "settlement", "matching setup receipt"} {
		t.Run(crossing, func(t *testing.T) {
			now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
			b, run, observed := newInactiveActivityDispatchFixture(t, now)
			b.lifecycleCtx = t.Context()
			b.cleanupNowFn = func() time.Time { return now }
			b.discardCurrentCleanupTask(run.taskKey, run.task)
			f := b.inactiveActivity
			original := f.snapshot(observed.ChannelID).cell
			block := handoffInactivePolicyRetirementTestBlock(t, b, observed)
			live := &observed
			reads, writes := 0, 0
			successor := observed
			successor.PolicyRevision++
			successorAt := now.Add(time.Minute)
			successor.LastActivity = &successorAt
			owner := newInactiveCleanupTaskFromConfig(successor.ChannelID, &successor, nil)
			installSuccessor := func() {
				t.Helper()
				intent := f.beginInactivePolicyIntent(successor.GuildID, successor.ChannelID, 0)
				if intent == nil {
					t.Fatal("successor setup was refused")
				}
				live = &successor
				b.cleanupTasksMux.Lock()
				b.cleanupTasks[run.taskKey] = owner
				b.cleanupTasksMux.Unlock()
				if crossing != "settlement" && f.admit(successor.GuildID, successor.ChannelID, successorAt, true) != nil {
					t.Fatal("the recovery credit should retain concurrent evidence in the fence")
				}
				if !f.finishInactivePolicyIntent(intent, inactiveActivityPolicyCommitted, true) {
					t.Fatal("successor setup did not finish")
				}
			}
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
				reads++
				current := live
				if crossing == "miss read" && reads == 1 || crossing == "drain read" && reads == 2 {
					installSuccessor() // Return the absence sampled before the setup committed.
				}
				return current, nil
			}
			b.removeInactivePolicyIfCurrentFn = func(_ context.Context, expected models.Channel) (bool, error) {
				writes++
				if !reflect.DeepEqual(expected, observed) {
					t.Fatalf("old retirement targeted the successor: %+v", expected)
				}
				if writes == 1 {
					live = nil
					return false, errors.New("committed DELETE reply lost")
				}
				return false, nil
			}
			settle := func(credit *inactiveActivityCredit) {
				t.Helper()
				if !f.settle(credit) {
					t.Fatal("recovery did not return its credit")
				}
			}
			pass := func() { settle(resolveInactivePolicyRetirementTestPass(t, b, now)) }
			pass()
			now = now.Add(computeTimerRetryDelay(0))
			pass()
			wantWrites := 2
			switch crossing {
			case "miss read":
				if s := f.snapshot(observed.ChannelID); s.retired != nil || s.recoveryBlock != block {
					t.Fatalf("stale absence replaced the terminal observation: %+v", s)
				}
				wantWrites++
			case "drain read":
				pass()
				if s := f.snapshot(observed.ChannelID); s.retired == nil || s.retired.prune {
					t.Fatalf("a crossed absence read prepared the successor for pruning: %+v", s)
				}
			case "settlement":
				credit := resolveInactivePolicyRetirementTestPass(t, b, now)
				if s := f.snapshot(observed.ChannelID); s.retired == nil || !s.retired.prune {
					t.Fatalf("expected a drain armed before recovery returned its credit: %+v", s)
				}
				installSuccessor()
				settle(credit)
				if s := f.snapshot(successor.ChannelID); s.cell != original || !s.registered {
					t.Fatalf("returning the stale drain credit pruned the successor: %+v", s)
				}
			case "matching setup receipt":
				intent := f.beginInactivePolicyIntent(observed.GuildID, observed.ChannelID, 0)
				if intent == nil {
					t.Fatal("setup intent was refused")
				}
				intent.commitRevision = observed.PolicyRevision
				if !f.finishInactivePolicyIntent(intent, inactiveActivityPolicyAmbiguous, false) {
					t.Fatal("could not retain the setup receipt")
				}
				pass()
				if s := f.snapshot(observed.ChannelID); s.cell != original || !s.policyTransition || s.retired == nil || s.retired.acknowledged || writes != wantWrites {
					t.Fatalf("absence proved a separate write: %+v writes=%d", s, writes)
				}
				return
			}
			pass() // The successor resolves only the old block or drain marker.
			if s := f.snapshot(successor.ChannelID); s.cell != original || !s.registered || s.retired != nil || s.recoveryBlock != nil ||
				live != &successor || b.currentCleanupTask(run.taskKey) != owner || writes != wantWrites ||
				crossing != "settlement" && (s.exact.humanAt != successorAt || !s.exact.repair) {
				t.Fatalf("old retirement affected the successor: %+v live=%+v writes=%d", s, live, writes)
			}
		})
	}
}

func handoffInactivePolicyRetirementTestBlock(t *testing.T, b *Bot, observed models.Channel) *inactiveActivityReconcileBlocked {
	t.Helper()
	block := &inactiveActivityReconcileBlocked{
		observed: copyInactiveRetirementPolicy(observed),
		failure:  discordRequestFailureChannelGone,
		request:  disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel"),
	}
	if !b.handoffInactiveActivityRetirement(block) {
		t.Fatal("terminal result did not transfer to recovery")
	}
	return block
}

func resolveInactivePolicyRetirementTestPass(t *testing.T, b *Bot, now time.Time) *inactiveActivityCredit {
	t.Helper()
	snapshot, credit, next := b.inactiveActivity.claimDirty(now)
	if credit == nil {
		t.Fatalf("expected retirement work at %v (next %v)", now, next)
	}
	b.resolveInactiveActivityRecovery(t.Context(), snapshot)
	return credit
}
