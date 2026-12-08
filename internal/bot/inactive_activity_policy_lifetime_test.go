package bot

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"
)

func TestInactiveActivityPolicyLifetimeSetupFencesBeforeBaseline(t *testing.T) {
	fence := newInactiveActivityFence(2, 2)
	fence.register("g", "target")
	fence.register("g", "sibling")
	fence.finishRegistration()
	stale := fence.snapshot("target")
	sibling := fence.snapshot("sibling")
	if !stale.clean() || !sibling.clean() {
		t.Fatal("fixture did not start with an authorized witness")
	}

	b := &Bot{inactiveActivity: fence}
	b.inactiveActivityRecovery.once.Do(func() { b.inactiveActivityRecovery.wake = make(chan struct{}, 1) })
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	baseline := models.Channel{GuildID: "g", ChannelID: "target", Enabled: true, Option: CleanupModeInactive, Interval: 30}
	b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, guildID, channelID string) (*models.Channel, error) {
		if ctx != t.Context() || guildID != baseline.GuildID || channelID != baseline.ChannelID {
			t.Error("setup baseline did not use the command context and exact target")
		}
		close(entered)
		<-release
		return &baseline, nil
	}
	b.replaceChannelConfigFn = func(*models.ChannelConfig, time.Time) error {
		if !fence.snapshot("target").policyTransition {
			t.Error("write escaped the setup transition")
		}
		return nil
	}
	b.startInactiveCleanupRuntimeFn = func(*discordChannel, int, *time.Time) error {
		return nil
	}
	done := make(chan error, 1)
	go func() {
		done <- b.applyAutoCleanupConfigTarget(t.Context(), cleanupChannelTarget{GuildID: "g", ID: "target"}, CleanupModeInactive, 60)
	}()
	requireReceive(t, entered, "setup baseline read")
	active := fence.snapshot("target")
	if active.cell != stale.cell || !active.policyTransition || active.clean() || fence.recheck(stale) || !fence.recheck(sibling) {
		t.Fatal("setup must invalidate only its target before reading the baseline")
	}
	if fence.beginFinalization(stale, baseline) != nil || fence.unregister("g", "target") {
		t.Fatal("a stale finalization or removal bypassed the active setup")
	}
	at := time.Unix(600, 0).UTC()
	credit := fence.admit("g", "target", at, true)
	if credit == nil || !fence.settle(credit) {
		t.Fatal("setup blocked publication or settlement of a gateway credit")
	}
	unblock()
	if err := requireReceive(t, done, "setup result"); err != nil {
		t.Fatal(err)
	}
	settled := fence.snapshot("target")
	if settled.cell != stale.cell || settled.policyTransition || settled.pending != 0 || !settled.exact.humanAt.Equal(at) || !settled.exact.repair {
		t.Fatal("setup lost a receipt processed across the policy transition")
	}
	requireReceive(t, b.inactiveActivityRecovery.wake, "setup recovery wake")
}

func TestInactiveActivityPolicyLifetimeUnchangedReclaimsOnlyTemporaryKeys(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.register("g", "configured")
	fence.finishRegistration()
	configured := fence.snapshot("configured")
	intent := fence.beginInactivePolicyIntent("g", "configured", 0)
	if !fence.finishInactivePolicyIntent(intent, inactiveActivityPolicyUnchanged, false) || fence.snapshot("configured").cell != configured.cell {
		t.Fatal("an unchanged attempt retired an existing policy")
	}
	for i := range cleanupSetupPermissionLimit * 3 {
		channelID := strconv.Itoa(i)
		intent := fence.beginInactivePolicyIntent("temporary-guild", channelID, 0)
		if !fence.finishInactivePolicyIntent(intent, inactiveActivityPolicyUnchanged, false) || fence.snapshot(channelID).cell != nil {
			t.Fatalf("unchanged setup leaked temporary channel %s", channelID)
		}
	}
	if fence.policyIntents != 0 || fence.guilds["temporary-guild"] != nil {
		t.Fatal("unchanged attempts leaked slots or guild coverage")
	}

	intent = fence.beginInactivePolicyIntent("g", "temporary", 0)
	credit := fence.admit("g", "temporary", time.Unix(600, 0).UTC(), true)
	if credit == nil || !fence.finishInactivePolicyIntent(intent, inactiveActivityPolicyUnchanged, false) || !fence.settle(credit) {
		t.Fatal("could not settle the temporary cell's command and gateway credit")
	}
	snapshot, recovery, _ := fence.claimDirty(time.Unix(700, 0).UTC())
	if recovery == nil || snapshot.cell != credit.cell || snapshot.exact.clean() {
		t.Fatal("temporary coverage was removed before proving its evidence irrelevant")
	}
	b := &Bot{inactiveActivity: fence, getInactiveCleanupChannelConfigFn: func(context.Context, string, string) (*models.Channel, error) {
		return nil, nil // No write was attempted, and the scoped row is absent.
	}}
	if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), snapshot); !handled || !retryAt.IsZero() || err != nil {
		t.Fatalf("absent provisional classification: handled=%t retryAt=%v err=%v", handled, retryAt, err)
	}
	if fence.snapshot("temporary").cell == nil || !fence.settle(recovery) || fence.snapshot("temporary").cell != nil || fence.policyIntents != 0 {
		t.Fatal("temporary key must retire only after evidence classification and final credit settlement")
	}
}

func TestInactiveActivityPolicyLifetimePreservesCrossedEvidence(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.register("g", "target")
	fence.finishRegistration()
	at := time.Unix(100, 0).UTC()
	arm := models.Channel{GuildID: "g", ChannelID: "target", LastActivity: &at}
	token := fence.beginFinalization(fence.snapshot("target"), arm)
	if token == nil {
		t.Fatal("could not open the fixture's clear handoff")
	}
	credit := fence.admit("g", "target", at, false)
	if credit == nil || credit.crossed != token || fence.admit("g", "unregistered-peer", at.Add(time.Second), true) != nil {
		t.Fatal("fixture did not publish a crossed credit and guild overflow")
	}
	intent := fence.beginInactivePolicyIntent("g", "target", 0)
	if !fence.finishInactivePolicyIntent(intent, inactiveActivityPolicyUnchanged, true) {
		t.Fatal("could not finish fixture intent")
	}
	snapshot := fence.snapshot("target")
	if snapshot.finalizing != token || snapshot.pending != 1 || !snapshot.overflow.humanAt.Equal(at.Add(time.Second)) ||
		!snapshot.overflow.repair || snapshot.overflow.crossings.human != token || snapshot.overflow.crossings.repair != token {
		t.Fatal("setup changed existing pending work, guild overflow, or clear token")
	}
}

func TestInactiveActivityPolicyLifetimeRejectsOverlappingSuccessor(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.finishRegistration()
	first := fence.beginInactivePolicyIntent("g", "target", 0)
	active := fence.snapshot("target")
	b := &Bot{inactiveActivity: fence}
	target := cleanupChannelTarget{GuildID: "g", ID: "target"}
	for _, reactivationRevision := range []int64{0, 40} {
		if successor, err := b.beginCleanupPolicyIntent(t.Context(), target, reactivationRevision); successor != nil || err == nil {
			t.Fatal("overlapping successor was allowed to start the same-key write")
		}
	}
	if first == nil || !fence.recheck(active) || fence.policyIntents != 1 {
		t.Fatal("rejecting the successor changed the active witness or used another slot")
	}
	other := fence.beginInactivePolicyIntent("g", "sibling", 0)
	if !fence.finishInactivePolicyIntent(other, inactiveActivityPolicyUnchanged, false) {
		t.Fatal("active command blocked an independent channel")
	}
	if !fence.finishInactivePolicyIntent(first, inactiveActivityPolicyAmbiguous, false) {
		t.Fatal("could not settle the original attempt")
	}
	snapshot := fence.snapshot("target")
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		return &models.Channel{GuildID: "g", ChannelID: "target", Enabled: true, Option: CleanupModeInactive, Interval: 30, PolicyRevision: 1000}, nil
	}
	if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), snapshot); !handled || retryAt.IsZero() || err != nil || fence.snapshot("target").clean() {
		t.Fatal("an unrelated fresh revision classified an unconditional ambiguous write")
	}
	for i := range cleanupSetupPermissionLimit - 1 {
		intent := fence.beginInactivePolicyIntent("g", strconv.Itoa(i), 0)
		if !fence.finishInactivePolicyIntent(intent, inactiveActivityPolicyAmbiguous, false) {
			t.Fatal("could not occupy the available policy lifetime slots")
		}
	}
	if fence.beginInactivePolicyIntent("different-guild", "new", 0) != nil || fence.snapshot("new").cell != nil {
		t.Fatal("unclassified attempts exceeded the registry's retained-slot bound")
	}
	later := fence.beginInactivePolicyIntent("g", "target", 0)
	if !fence.finishInactivePolicyIntent(later, inactiveActivityPolicyCommitted, false) || !fence.snapshot("target").clean() {
		t.Fatal("later successful write failed to reuse and classify its prior uncertainty")
	}
	if fence.beginInactivePolicyIntent("different-guild", "new", 0) == nil {
		t.Fatal("classified uncertainty did not free its retained slot")
	}
}

func TestInactiveActivityPolicyLifetimeIndeterminateWriteUsesAssignedRevision(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.finishRegistration()
	intent := fence.beginInactivePolicyIntent("g", "target", 0)
	if got := cleanupPolicyWriteFailure(intent, errors.New("statement rejected before commit"), true); got != inactiveActivityPolicyUnchanged {
		t.Fatal("a definite repository abort retained an ambiguity fence")
	}
	const assigned = 41
	result := cleanupPolicyWriteFailure(intent, &database.CleanupPolicyCommitError{PolicyRevision: assigned}, true)
	if result != inactiveActivityPolicyAmbiguous || !fence.finishInactivePolicyIntent(intent, result, false) {
		t.Fatal("indeterminate commit did not retain its exact revision")
	}
	var row *models.Channel
	b := &Bot{inactiveActivity: fence, getInactiveCleanupChannelConfigFn: func(context.Context, string, string) (*models.Channel, error) {
		return row, nil
	}}
	for _, candidate := range []*models.Channel{nil, {GuildID: "g", ChannelID: "target", Enabled: true, Option: CleanupModeInactive, Interval: 60, PolicyRevision: assigned + 1}} {
		row = candidate
		if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), fence.snapshot("target")); !handled || retryAt.IsZero() || err != nil {
			t.Fatalf("unrelated or absent policy resolved a late commit: %+v", row)
		}
	}
	row.PolicyRevision = assigned
	if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), fence.snapshot("target")); !handled || !retryAt.IsZero() || err != nil || !fence.snapshot("target").clean() {
		t.Fatal("exact durable revision did not resolve the ambiguity")
	}
}

func TestInactiveActivityPolicyLifetimeLatestReceiptUsesAdmissionOrder(t *testing.T) {
	for _, mode := range []string{CleanupModeInactive, CleanupModeTimer} {
		t.Run(mode, func(t *testing.T) {
			fence := newInactiveActivityFence(1, 1)
			fence.finishRegistration()
			target := cleanupChannelTarget{GuildID: "g", ID: "target"}
			now := time.Unix(700, 0).UTC()
			b := newTestBot()
			t.Cleanup(b.Stop)
			b.inactiveActivity = fence
			b.inactiveActivityRecovery.once.Do(func() { b.inactiveActivityRecovery.wake = make(chan struct{}, 1) })
			b.cleanupNowFn = func() time.Time { return now }
			var current atomic.Pointer[models.Channel]
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
				return current.Load(), nil
			}
			armed := make(chan *CleanupTask, 1)
			b.afterInactiveStartupDelayComputedFn = func(_ string, task *CleanupTask, _ time.Duration) { armed <- task }

			// Revisions are identities, not evidence of command or commit order.
			const earlier, latest = 43, 41
			for _, revision := range []int64{earlier, latest} {
				b.replaceChannelConfigFn = func(*models.ChannelConfig, time.Time) error {
					return &database.CleanupPolicyCommitError{PolicyRevision: revision}
				}
				var receipt *database.CleanupPolicyCommitError
				err := b.applyAutoCleanupConfigTarget(t.Context(), target, mode, 60)
				if !errors.As(err, &receipt) || receipt.PolicyRevision != revision || fence.policyIntents != 1 {
					t.Fatalf("attempt %d did not retain its lost acknowledgement and one slot: %v", revision, err)
				}
			}
			requireReceive(t, b.inactiveActivityRecovery.wake, "ambiguous setup recovery wake")

			row := models.Channel{
				GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: mode,
				Interval: 60, ConfigGeneration: 2, PolicyRevision: latest,
			}
			if mode == CleanupModeInactive {
				row.LastActivity = &now
			}
			stale, unrelated := row, row
			stale.PolicyRevision, unrelated.PolicyRevision = earlier, earlier+1
			for _, candidate := range []*models.Channel{nil, &stale, &unrelated} {
				current.Store(candidate)
				snapshot := fence.snapshot(target.ID)
				if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), snapshot); !handled || retryAt.IsZero() || err != nil ||
					!fence.snapshot(target.ID).policyTransition || b.currentCleanupTask(target.taskKey()) != nil {
					t.Fatalf("missing, stale, or unrelated row settled the latest commit: %+v", candidate)
				}
			}

			current.Store(&row)
			snapshot, credit, _ := fence.claimDirty(now)
			if credit == nil {
				t.Fatal("latest receipt was not claimable")
			}
			if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), snapshot); !handled || !retryAt.IsZero() || err != nil {
				t.Fatalf("latest exact durable receipt did not settle: handled=%t retryAt=%v err=%v", handled, retryAt, err)
			}
			if !fence.settle(credit) || fence.policyIntents != 0 || fence.snapshot(target.ID).policyTransition {
				t.Fatal("exact commit proof did not release the transition and retained slot")
			}
			if mode == CleanupModeTimer {
				repair, repairCredit, _ := fence.claimDirty(now)
				if repairCredit == nil || !repair.exact.repair || repair.policyTransition || !fence.settle(repairCredit) {
					t.Fatal("proven timer setup did not publish claimable timer repair")
				}
				return
			}
			task := requireReceive(t, armed, "proven inactive setup to arm its runtime")
			if !matchesInactiveCleanupTaskPolicy(task, &row) || b.currentCleanupTask(target.taskKey()) != task || !fence.snapshot(target.ID).clean() {
				t.Fatal("proven inactive setup did not converge the exact runtime")
			}
		})
	}
}

func TestInactiveActivityPolicyLifetimeReceiptDoesNotCoverLaterUnacknowledgedAttempt(t *testing.T) {
	for _, tt := range []struct {
		name                 string
		reactivationRevision int64
		result               inactiveActivityPolicyResult
		wantProof            bool
	}{
		{name: "definite abort preserves proof", result: inactiveActivityPolicyUnchanged, wantProof: true},
		{name: "new unreceipted replacement", result: inactiveActivityPolicyAmbiguous},
		{name: "new unreceipted CAS on the proven row", reactivationRevision: 41, result: inactiveActivityPolicyAmbiguous},
		{name: "new unreceipted CAS on an obsolete row", reactivationRevision: 40, result: inactiveActivityPolicyAmbiguous, wantProof: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fence := newInactiveActivityFence(1, 1)
			fence.finishRegistration()
			const assigned = 41
			first := fence.beginInactivePolicyIntent("g", "target", 0)
			result := cleanupPolicyWriteFailure(first, &database.CleanupPolicyCommitError{PolicyRevision: assigned}, true)
			if !fence.finishInactivePolicyIntent(first, result, false) {
				t.Fatal("could not retain the original receipt")
			}
			later := fence.beginInactivePolicyIntent("g", "target", tt.reactivationRevision)
			result = cleanupPolicyWriteFailure(later, context.Canceled, tt.result == inactiveActivityPolicyUnchanged)
			if result != tt.result || !fence.finishInactivePolicyIntent(later, result, false) {
				t.Fatal("could not preserve the later attempt's cancellation outcome")
			}
			b := &Bot{inactiveActivity: fence, getInactiveCleanupChannelConfigFn: func(context.Context, string, string) (*models.Channel, error) {
				return &models.Channel{GuildID: "g", ChannelID: "target", Enabled: true, Option: CleanupModeInactive, Interval: 60, PolicyRevision: assigned}, nil
			}}
			handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), fence.snapshot("target"))
			if !handled || err != nil || retryAt.IsZero() != tt.wantProof || fence.snapshot("target").clean() != tt.wantProof {
				t.Fatalf("proof covered later attempt = %t, want %t (handled=%t err=%v)", retryAt.IsZero(), tt.wantProof, handled, err)
			}
		})
	}
}

func TestInactiveActivityPolicyLifetimeReactivationUsesExactDurableProof(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.register("g", "target")
	fence.finishRegistration()
	b := &Bot{inactiveActivity: fence}
	fence.finishInactivePolicyIntent(fence.beginInactivePolicyIntent("g", "target", 20), inactiveActivityPolicyAmbiguous, true)
	original := fence.snapshot("target")
	current := &models.Channel{GuildID: "g", ChannelID: "target", Enabled: true, Option: CleanupModeInactive, Interval: 30, PolicyRevision: 20}
	for _, row := range []*models.Channel{nil, current} {
		b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return row, nil }
		if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), original); !handled || retryAt.IsZero() || err != nil || fence.snapshot("target").clean() {
			t.Fatal("missing or old durable policy released the ambiguous reactivation")
		}
	}
	current.PolicyRevision++
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		intent := fence.beginInactivePolicyIntent("g", "target", current.PolicyRevision)
		fence.finishInactivePolicyIntent(intent, inactiveActivityPolicyAmbiguous, true)
		return current, nil
	}
	if handled, _, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), original); !handled || err != nil || fence.snapshot("target").clean() {
		t.Fatal("a read racing a new reactivation cleared its newer uncertainty")
	}
	current.PolicyRevision++
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return current, nil }
	if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), fence.snapshot("target")); !handled || !retryAt.IsZero() || err != nil || !fence.snapshot("target").clean() {
		t.Fatal("fresh newer policy did not obsolete the ambiguous reactivation CAS scopes")
	}
}

func TestInactiveActivityPolicyLifetimeReactivationPublishesOnlyAfterAuthorization(t *testing.T) {
	held := suspendedCleanupCommandConfig(CleanupModeInactive)
	fence := newInactiveActivityFence(1, 1)
	fence.finishRegistration()
	b := &Bot{inactiveActivity: fence}
	b.inactiveActivityRecovery.once.Do(func() { b.inactiveActivityRecovery.wake = make(chan struct{}, 1) })
	var allowed bool
	b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
		if fence.snapshot(held.ChannelID).cell != nil {
			t.Error("reactivation registered the target before the caller proof")
		}
		return int64(targetChannelTestCleanupCapable), allowed, nil
	}
	var mutations int
	b.reactivateCleanupPermissionSuspensionFn = func(context.Context, string, string, int64, time.Time) (*models.Channel, error) {
		mutations++
		snapshot := fence.snapshot(held.ChannelID)
		if !snapshot.registered || !snapshot.policyTransition || snapshot.clean() {
			t.Error("authorized mutation did not own a published policy intent")
		}
		return nil, errors.New("lost commit response")
	}
	var message string
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) { message = description }
	caller := poolBotInteractionContext{MemberUserID: "300", MemberRoleIDs: []string{"400"}}
	target := cleanupChannelTarget{GuildID: held.GuildID, ID: held.ChannelID}
	b.handleCleanupPermissionReactivationHandle(t.Context(), commandInteractionHandle{}, caller, target, CleanupModeInactive, held.Interval, held)
	if mutations != 0 || message != deleteCommandDeniedMessage || fence.snapshot(held.ChannelID).cell != nil {
		t.Fatal("denied caller mutated, registered, or received held-policy details")
	}
	allowed = true
	b.handleCleanupPermissionReactivationHandle(t.Context(), commandInteractionHandle{}, caller, target, CleanupModeInactive, held.Interval, held)
	if mutations != 1 || !fence.snapshot(held.ChannelID).policyTransition {
		t.Fatal("possibly committed authorized reactivation lost its fence on return")
	}
}
