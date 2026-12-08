package bot

import (
	"context"
	"time"

	"poolbot/internal/models"
)

// Retirement drains one local policy lifetime. Only an acknowledged exact
// DELETE can witness the revision of a previous setup write.
type inactiveActivityRetirement struct {
	acknowledged bool
	revision     int64
	prune        bool
	epoch        uint64
	guildEpoch   uint64
}

func (b *Bot) retireInactivePolicyWithLifetime(ctx context.Context, expected models.Channel) (bool, error) {
	return b.retireCleanupPolicyWithLifetime(expected, func() (bool, error) {
		return b.removeInactivePolicyIfCurrent(ctx, expected)
	})
}

func (b *Bot) retireTimerPolicyWithLifetime(ctx context.Context, expected models.Channel) (bool, error) {
	return b.retireCleanupPolicyWithLifetime(expected, func() (bool, error) {
		return b.db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(ctx, expected.GuildID, expected.ChannelID, expected.Interval, expected.ConfigGeneration, expected.PolicyRevision)
	})
}

func (b *Bot) retireCleanupPolicyWithLifetime(expected models.Channel, remove func() (bool, error)) (bool, error) {
	fence := b.inactiveActivity
	if fence == nil {
		return remove()
	}
	fence.mu.Lock()
	cell := fence.channels[expected.ChannelID]
	if cell == nil || !cell.registered || cell.guildID != expected.GuildID {
		cell = nil
	}
	fence.mu.Unlock()

	removed, err := remove()
	if err != nil || !removed || cell == nil {
		return removed, err
	}

	fence.mu.Lock()
	if fence.channels[expected.ChannelID] == cell {
		cell.retired = &inactiveActivityRetirement{acknowledged: true, revision: expected.PolicyRevision}
		cell.epoch++
		cell.retryDirtyAt = time.Time{}
	}
	fence.mu.Unlock()
	b.signalInactiveActivityRecovery()
	return true, nil
}

// A task may exit immediately after it transfers the original REST outcome.
// Do not replace another pending write, including in a race with reconciliation.
func (b *Bot) handoffInactiveActivityRetirement(block *inactiveActivityReconcileBlocked) bool {
	fence := b.inactiveActivity
	if fence == nil || block == nil || b.backgroundContext().Err() != nil {
		return false
	}
	row := block.observed
	fence.mu.Lock()
	cell := fence.channels[row.ChannelID]
	// A matching acknowledged retirement already covers this late result.
	// An unregistered cell is not by itself proof of durable absence.
	if cell != nil && cell.registered && cell.guildID == row.GuildID &&
		cell.retired != nil && cell.retired.acknowledged && cell.retired.revision == row.PolicyRevision {
		fence.mu.Unlock()
		return true
	}
	ok := cell != nil && cell.registered && cell.guildID == row.GuildID && cell.recoveryBlock == nil
	if ok {
		cell.recoveryBlock = block
		cell.epoch++
		cell.retryDirtyAt = time.Time{}
	}
	fence.mu.Unlock()
	if ok {
		b.signalInactiveActivityRecovery()
	}
	return ok
}

// Transfer only the recovery credit's own block. A racing registration,
// intent, or activity invalidates the absence read; a later pass rechecks it.
// The drain will read again before discarding any local evidence.
func (f *inactiveActivityFence) stageAbsentInactiveActivityRetirement(ctx context.Context, s inactiveActivitySnapshot, block *inactiveActivityReconcileBlocked) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil || !s.registered || s.recoveryBlock != block ||
		!f.matchesLocked(s) || s.cell.recoveryBlock != block {
		return false
	}
	cell := s.cell
	cell.recoveryBlock = nil
	if cell.retired == nil {
		cell.retired = &inactiveActivityRetirement{revision: block.observed.PolicyRevision}
	}
	cell.epoch++
	cell.retryDirtyAt = time.Time{}
	return true
}

func (b *Bot) classifyInactiveActivityRetirement(ctx context.Context, s inactiveActivitySnapshot) (time.Time, error) {
	f := b.inactiveActivity
	target := cleanupChannelTarget{GuildID: s.guildID, ID: s.cell.channelID}
	current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil || ctx.Err() != nil {
		return time.Time{}, err
	}
	retryAt := b.cleanupNow().Add(computeTimerRetryDelay(0))
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.matchesLocked(s) || s.cell.retired != s.retired {
		return time.Time{}, nil
	}
	cell := s.cell
	if current != nil {
		// A surviving row or a later setup owns the registration. Never
		// discard any receipt or permission observation from that lifetime.
		cell.retired = nil
		cell.epoch++
		return time.Time{}, nil
	}
	if cell.pins != 0 || cell.pending != 1 || cell.finalizing != nil || cell.recoveryBlock != nil || cell.policyIntentSlots() != 0 {
		return retryAt, nil
	}
	// Same-lifetime absence makes only this channel's old evidence irrelevant.
	// Unlink after the queue returns its own credit, provided nothing else
	// changes before that settlement.
	cell.exact = inactiveActivityEvidence{}
	guild := f.guilds[cell.guildID]
	cell.humanAck, cell.repairAck = guild.overflow.humanEpoch, guild.overflow.repairEpoch
	cell.guildCrossings = inactiveActivityCrossings{}
	cell.ambiguousClear = nil
	cell.epoch++
	cell.retired.prune = true
	cell.retired.epoch = cell.epoch
	cell.retired.guildEpoch = guild.overflow.epoch
	return time.Time{}, nil
}

// Caller holds f.mu. settle has already advanced the cell epoch once for its
// credit; any additional admission or lifetime change invalidates the proof.
func (f *inactiveActivityFence) pruneRetiredInactivePolicyCellLocked(cell *inactiveActivityCell) {
	r := cell.retired
	if r == nil || !r.prune || cell.epoch != r.epoch+1 ||
		cell.pending != 0 || cell.pins != 0 || cell.finalizing != nil || cell.ambiguousClear != nil ||
		cell.recoveryBlock != nil || cell.policyIntentSlots() != 0 || !cell.exact.clean() {
		return
	}
	guild := f.guilds[cell.guildID]
	if guild.overflow.epoch != r.guildEpoch {
		return
	}
	delete(f.channels, cell.channelID)
	guild.registered--
	f.pruneGuildLocked(cell.guildID)
}
