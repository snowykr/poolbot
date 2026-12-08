package bot

import (
	"context"
	"errors"
	"fmt"
	"time"

	"poolbot/internal/database"
)

type inactiveActivityPolicyResult uint8

const (
	inactiveActivityPolicyUnchanged inactiveActivityPolicyResult = iota
	inactiveActivityPolicyCommitted
	inactiveActivityPolicyAmbiguous
)

// A receipt names the revision returned by a successful mutation statement
// before an indeterminate COMMIT. The same-key database lock serializes that
// write with earlier admitted writes, regardless of the revision numbers.
// Seeing that exact revision covers the prefix through its receipt, but not
// any later attempts that produced no receipt.
type inactiveActivityPolicyUncertainty struct {
	commitRevision int64
	all            inactiveActivityPolicyScopes
	afterReceipt   inactiveActivityPolicyScopes
}

type inactiveActivityPolicyScopes struct {
	reactivationRevision int64
	unconditional        bool
}

func (scopes *inactiveActivityPolicyScopes) add(reactivationRevision int64) {
	scopes.reactivationRevision = max(scopes.reactivationRevision, reactivationRevision)
	scopes.unconditional = scopes.unconditional || reactivationRevision == 0
}

// A positive successor can make an older reactivation CAS inapplicable; it
// does not acknowledge that write. Absence and unchanged rows are not proof.
func (scopes inactiveActivityPolicyScopes) obsoleteAt(revision int64) bool {
	return !scopes.unconditional && (scopes.reactivationRevision == 0 || revision > scopes.reactivationRevision)
}

func (uncertainty inactiveActivityPolicyUncertainty) matchesReceipt(revision int64) bool {
	return uncertainty.commitRevision > 0 && revision == uncertainty.commitRevision
}

func (uncertainty inactiveActivityPolicyUncertainty) provenBy(revision int64) bool {
	return uncertainty.matchesReceipt(revision) && uncertainty.afterReceipt.obsoleteAt(revision) || uncertainty.all.obsoleteAt(revision)
}

type inactiveActivityPolicyIntent struct {
	cell                 *inactiveActivityCell
	reactivationRevision int64 // Zero for ordinary replacement.
	commitRevision       int64
}

// A cell uses one slot while a command is running or it has unclassified
// state. A same-key retry can reuse that slot once the command finishes.
func (cell *inactiveActivityCell) policyIntentSlots() int {
	if cell.policyIntents != 0 || cell.policyProvisional || cell.policyUncertain != nil {
		return 1
	}
	return 0
}

func (f *inactiveActivityFence) beginInactivePolicyIntent(guildID, channelID string, reactivationRevision int64) *inactiveActivityPolicyIntent {
	if guildID == "" || channelID == "" {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	cell := f.channels[channelID]
	// Refuse overlapping commands before either ownership or epochs change.
	// Different keys can still use the remaining global slots independently.
	if cell != nil && (cell.policyIntents != 0 || cell.registered && cell.guildID != guildID) {
		return nil
	}
	reuse := cell != nil && cell.policyIntentSlots() != 0
	if !reuse && f.policyIntents >= cleanupSetupPermissionLimit {
		return nil
	}
	if cell == nil {
		cell = f.newCellLocked(guildID, channelID)
	}
	if !cell.registered {
		f.guildLocked(guildID).registered++
		cell.guildID = guildID
		cell.registered = true
		cell.policyProvisional = true
	}
	if !reuse {
		f.policyIntents++
	}
	cell.policyIntents = 1
	cell.epoch++
	cell.policyEpoch++
	return &inactiveActivityPolicyIntent{cell: cell, reactivationRevision: reactivationRevision}
}

// Completion changes only registration/authorization state. Release the
// command's ownership without clearing any activity, recovery or clear token.
func (f *inactiveActivityFence) finishInactivePolicyIntent(intent *inactiveActivityPolicyIntent, result inactiveActivityPolicyResult, observedPolicy bool) bool {
	if intent == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	cell := intent.cell
	if cell == nil || f.channels[cell.channelID] != cell {
		return false
	}
	intent.cell = nil
	slots := cell.policyIntentSlots()
	cell.policyIntents = 0
	// An observed baseline is registration authority only in the synthetic,
	// unseeded path. It is not proof that this runtime created the policy.
	if result == inactiveActivityPolicyCommitted || !f.startupInventorySeeded && observedPolicy {
		cell.policyProvisional = false
	}
	switch result {
	case inactiveActivityPolicyCommitted:
		// This acknowledged write acquired the same-key database lock after
		// all prior commands ended. No later command could have started yet.
		cell.policyUncertain = nil
	case inactiveActivityPolicyAmbiguous:
		var uncertainty inactiveActivityPolicyUncertainty
		if prior := cell.policyUncertain; prior != nil {
			uncertainty = *prior // Keep the recovery reader's copy immutable.
		}
		uncertainty.all.add(intent.reactivationRevision)
		if intent.commitRevision > 0 {
			uncertainty.commitRevision = intent.commitRevision
			uncertainty.afterReceipt = inactiveActivityPolicyScopes{}
		} else {
			uncertainty.afterReceipt.add(intent.reactivationRevision)
		}
		cell.policyUncertain = &uncertainty
		cell.retryDirtyAt = time.Time{}
	}
	cell.epoch++
	cell.policyEpoch++
	f.policyIntents += cell.policyIntentSlots() - slots
	f.pruneInactivePolicyCellLocked(cell)
	return true
}

// Caller holds f.mu. Startup has an authoritative enabled row; even then an
// independent ambiguous write must retain its fence.
func (f *inactiveActivityFence) confirmInactivePolicyCellLocked(cell *inactiveActivityCell) {
	if !cell.policyProvisional {
		return
	}
	slots := cell.policyIntentSlots()
	cell.policyEpoch++
	cell.policyProvisional = false
	f.policyIntents += cell.policyIntentSlots() - slots
}

// Caller holds f.mu. Never remove an already configured registration or
// discard a credit, pin, clear token, or unresolved evidence to reclaim one.
func (f *inactiveActivityFence) pruneInactivePolicyCellLocked(cell *inactiveActivityCell) {
	if f.channels[cell.channelID] != cell || !cell.policyProvisional || cell.policyIntents != 0 || cell.policyUncertain != nil ||
		cell.pending != 0 || cell.pins != 0 || cell.finalizing != nil || cell.ambiguousClear != nil ||
		cell.recoveryBlock != nil || cell.retired != nil || !cell.exact.clean() || !f.overflowLocked(cell).clean() {
		return
	}
	f.policyIntents--
	delete(f.channels, cell.channelID)
	f.guilds[cell.guildID].registered--
	f.pruneGuildLocked(cell.guildID)
}

func (b *Bot) beginCleanupPolicyIntent(ctx context.Context, target cleanupChannelTarget, reactivationRevision int64) (*inactiveActivityPolicyIntent, error) {
	if b.inactiveActivity == nil {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	intent := b.inactiveActivity.beginInactivePolicyIntent(target.GuildID, target.ID, reactivationRevision)
	if intent == nil {
		return nil, fmt.Errorf("cleanup policy intent unavailable for %s", target.taskKey())
	}
	return intent, nil
}

func cleanupPolicyWriteFailure(intent *inactiveActivityPolicyIntent, err error, authoritative bool) inactiveActivityPolicyResult {
	var receipt *database.CleanupPolicyCommitError
	if errors.As(err, &receipt) {
		if intent != nil {
			intent.commitRevision = receipt.PolicyRevision
		}
		return inactiveActivityPolicyAmbiguous
	}
	if authoritative || errors.Is(err, database.ErrCleanupPermissionSuspended) {
		return inactiveActivityPolicyUnchanged
	}
	return inactiveActivityPolicyAmbiguous
}

func (b *Bot) finishCleanupPolicyIntent(intent *inactiveActivityPolicyIntent, result inactiveActivityPolicyResult, observedPolicy bool) {
	if intent != nil && b.inactiveActivity.finishInactivePolicyIntent(intent, result, observedPolicy) {
		b.signalInactiveActivityRecovery()
	}
}

// The recovery worker owns the claimed witness but does not hold the registry
// lock across the read. A racing setup, receipt, or overflow invalidates this
// classification before it can release a fence or acknowledge evidence.
func (b *Bot) classifyInactiveActivityPolicyLifetime(ctx context.Context, s inactiveActivitySnapshot) (handled bool, retryAt time.Time, err error) {
	if !s.policyTransition {
		return false, time.Time{}, nil
	}
	f := b.inactiveActivity
	f.mu.Lock()
	if !f.matchesLocked(s) || s.cell.policyIntents != 0 {
		f.mu.Unlock()
		return true, time.Time{}, nil
	}
	uncertainty := s.cell.policyUncertain
	seeded, provisional := f.startupInventorySeeded, s.cell.policyProvisional
	f.mu.Unlock()

	target := cleanupChannelTarget{GuildID: s.guildID, ID: s.cell.channelID}
	current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil {
		return true, time.Time{}, err
	}
	quietRetry := b.cleanupNow().Add(maxTimerRetryDelay)
	var exactReceipt, retiredProof bool
	if uncertainty != nil {
		liveProof := current != nil && uncertainty.provenBy(current.PolicyRevision)
		exactReceipt = liveProof && uncertainty.matchesReceipt(current.PolicyRevision)
		// The acknowledged DELETE could only remove the exact revision
		// assigned by a committed write. Absence alone proves nothing, and
		// this receipt does not cover any later unproven attempt.
		retiredProof = current == nil && s.retired != nil && s.retired.acknowledged &&
			uncertainty.matchesReceipt(s.retired.revision) && uncertainty.afterReceipt == (inactiveActivityPolicyScopes{})
		if !liveProof && !retiredProof {
			return true, quietRetry, nil
		}
	}
	mode := inactiveActivityReconcileMode(current)
	// CAS obsolescence can settle uncertainty, but it cannot identify a
	// managed write or authorize recovery against a seeded runtime's first row.
	managedConfig := mode != "" && (!seeded || !provisional || exactReceipt)
	if uncertainty != nil && managedConfig && mode == CleanupModeInactive && current.LastActivity != nil && current.PermissionSuspendedAt == nil &&
		!b.convergeInactiveGatewayRuntime(ctx, target, current) {
		return true, quietRetry, ctx.Err()
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil || !f.matchesLocked(s) {
		return true, time.Time{}, ctx.Err()
	}
	cell := s.cell
	if !managedConfig && cell.policyProvisional && (cell.recoveryBlock != nil || cell.crossing() != nil) {
		return true, quietRetry, nil
	}
	slots := cell.policyIntentSlots()
	cell.policyUncertain = nil
	if managedConfig {
		cell.policyProvisional = false
		if uncertainty != nil && mode == CleanupModeTimer {
			// The command did not get a commit acknowledgement, so it
			// could not launch recovery for messages arriving in the gap.
			cell.exact.repair = true
		}
	} else if cell.policyProvisional {
		// No managed configured row and no potentially late write. Only this
		// temporary registration's captured evidence is irrelevant.
		cell.exact = inactiveActivityEvidence{}
		guild := f.guilds[cell.guildID]
		cell.humanAck, cell.repairAck = guild.overflow.humanEpoch, guild.overflow.repairEpoch
		cell.guildCrossings = inactiveActivityCrossings{}
		if !seeded && cell.retired != nil {
			// Preserve retirement handoff in the synthetic unseeded path.
			cell.policyProvisional = false
		} else {
			// Even an exact retired receipt proves only that the old write
			// is gone, not that a future row is managed. Dispose of the
			// marker with its witness and leave pruning to credit settlement.
			cell.retired = nil
		}
	}
	cell.epoch++
	cell.policyEpoch++
	f.policyIntents += cell.policyIntentSlots() - slots
	f.pruneInactivePolicyCellLocked(cell)
	return true, time.Time{}, nil
}
