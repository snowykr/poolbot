package bot

import (
	"context"
	"fmt"
	"time"

	"poolbot/internal/models"
)

// A blocked Discord round still owns its authoritative observation. The
// scheduler retains it per channel across witness epochs and calls
// retryInactiveActivityReconcileBlock before allowing another Discord round.
type inactiveActivityReconcileBlocked struct {
	observed            models.Channel
	failure             discordRequestFailure
	request             error
	cause               error
	retirementAmbiguous bool
}

func (e *inactiveActivityReconcileBlocked) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("reconcile cleanup for %s: %v (Discord: %v)", e.observed.ChannelID, e.cause, e.request)
	}
	return e.request.Error()
}

func (e *inactiveActivityReconcileBlocked) Unwrap() error { return e.cause }

func (e *inactiveActivityReconcileBlocked) isInactiveRetirement() bool {
	return e.failure == discordRequestFailureChannelGone && inactiveActivityReconcileMode(&e.observed) == CleanupModeInactive
}

// reconcileInactiveActivity classifies one claimed witness. Only the caller
// may acknowledge (against the original epochs), defer or return the credit.
// A zero retryAt with unresolved evidence uses the scheduler's normal backoff.
func (b *Bot) reconcileInactiveActivity(ctx context.Context, s inactiveActivitySnapshot) (exact, overflow inactiveActivityMask, retryAt time.Time, err error) {
	if s.cell == nil || !s.registered || s.guildID == "" || s.cell.channelID == "" {
		return 0, 0, time.Time{}, fmt.Errorf("inactive activity reconciliation requires a registered channel")
	}
	target := cleanupChannelTarget{GuildID: s.guildID, ID: s.cell.channelID}
	recovery := b.beginCleanupTopologyRecovery(ctx, target.taskKey())
	if recovery == nil {
		return 0, 0, time.Time{}, ctx.Err()
	}
	defer b.endCleanupTopologyRecovery(recovery)
	ctx = recovery.ctx
	topology := recovery.topology
	defer func() {
		if !b.cleanupTopologyMatches(topology) {
			exact, overflow, retryAt, err = 0, 0, time.Time{}, context.Canceled
			return
		}
		if canceled := ctx.Err(); canceled != nil {
			exact, overflow, retryAt = 0, 0, time.Time{}
			if block, ok := err.(*inactiveActivityReconcileBlocked); !ok || !block.isInactiveRetirement() {
				err = canceled
			}
		}
	}()
	config, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil || !b.cleanupTopologyMatches(topology) {
		return 0, 0, time.Time{}, err
	}
	exact, overflow = inactiveActivityEvidenceMask(s.exact), inactiveActivityEvidenceMask(s.overflow)
	switch inactiveActivityReconcileMode(config) {
	case CleanupModeInactive:
		exact &= inactiveActivityTimerRepair
		overflow &= inactiveActivityTimerRepair
		if !s.exact.humanAt.IsZero() {
			var settled bool
			config, settled, retryAt, err = b.reconcileInactiveActivityReceipt(ctx, target, s.exact.humanAt, s.exact.crossings.human, nil)
			if !settled {
				// A mode change can make repair applicable too. Classify it
				// on a subsequent fresh read, not against the old mode.
				return 0, 0, retryAt, err
			}
			exact |= inactiveActivityHuman
		}
		if s.overflow.humanAt.IsZero() {
			return exact, overflow, time.Time{}, nil
		}
		settled, retryAt, err := b.reconcileInactiveActivityGuildHuman(ctx, target, config, s.overflow, topology)
		if err != nil {
			return 0, 0, retryAt, err
		}
		if settled {
			overflow |= inactiveActivityHuman
		}
		return exact, overflow, retryAt, err
	case CleanupModeTimer:
		if (exact|overflow)&inactiveActivityTimerRepair == 0 {
			return exact, overflow, time.Time{}, nil
		}
		settled, retryAt, err := b.reconcileInactiveActivityTimer(ctx, target, config, topology)
		if !settled {
			// Keep human evidence too until the timer observation holds;
			// a replacement inactive policy may still need it.
			return 0, 0, retryAt, err
		}
		return exact, overflow, time.Time{}, nil
	default:
		return exact, overflow, time.Time{}, nil
	}
}

func inactiveActivityEvidenceMask(e inactiveActivityEvidence) (mask inactiveActivityMask) {
	if !e.humanAt.IsZero() {
		mask |= inactiveActivityHuman
	}
	if e.repair {
		mask |= inactiveActivityTimerRepair
	}
	return mask
}

func inactiveActivityReconcileMode(config *models.Channel) string {
	if config == nil || !config.Enabled {
		return ""
	}
	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return ""
	}
	return mode
}

func (b *Bot) readInactiveActivityReconcilePolicy(ctx context.Context, target cleanupChannelTarget) (*models.Channel, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	config, err := b.getInactiveCleanupChannelConfig(ctx, target.GuildID, target.ID)
	if err != nil {
		return nil, fmt.Errorf("read cleanup policy for %s: %w", target.taskKey(), err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if config != nil && (config.GuildID != target.GuildID || config.ChannelID != target.ID) {
		return nil, fmt.Errorf("cleanup policy read for %s returned a different channel", target.taskKey())
	}
	return config, nil
}

func (b *Bot) inactiveActivityReconcilePermissionRetry(config *models.Channel) time.Time {
	now := b.cleanupNow()
	if config.PermissionSuspendedAt != nil || config.DeniedAttempts >= models.CleanupPermissionDenialLimit {
		// Check only persisted policy on later passes, not Discord, until a
		// policy change or an explicit permission reactivation is visible.
		return now.Add(maxTimerRetryDelay)
	}
	if config.DeniedRetryAt != nil && config.DeniedRetryAt.After(now) {
		return *config.DeniedRetryAt
	}
	return time.Time{}
}

func (b *Bot) reconcileInactiveActivityReceipt(ctx context.Context, target cleanupChannelTarget, at time.Time, crossed *inactiveActivityFinalization, observed *models.Channel) (*models.Channel, bool, time.Time, error) {
	topology, open := b.captureCleanupTopology(target.taskKey())
	if !open {
		return nil, false, time.Time{}, nil
	}
	disposition, armed, err := b.persistInactiveActivity(ctx, target, at, crossed, observed)
	if err != nil || disposition != inactiveActivityPersistenceAdvanced && disposition != inactiveActivityPersistenceCovered {
		return nil, false, time.Time{}, err
	}

	// Converge only the arm actually returned by persistence. In particular,
	// an equal or older receipt may be covered by a later durable timestamp.
	taskKey := target.taskKey()
	owner := b.currentCleanupTask(taskKey)
	current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil {
		return nil, false, time.Time{}, err
	}
	if inactiveActivityReconcileMode(current) != CleanupModeInactive || !sameInactiveActivityArm(*current, *armed) || current.LastActivity == nil {
		return nil, false, time.Time{}, nil
	}
	if current.PermissionSuspendedAt != nil {
		return current, true, time.Time{}, nil // Activity persists, but no task may be started.
	}
	if retryAt := b.inactiveActivityReconcilePermissionRetry(current); !retryAt.IsZero() {
		return nil, false, retryAt, nil
	}
	if matchesInactiveCleanupTaskPolicy(owner, current) {
		_, owned, err := b.inactiveCleanupRunOwner(ctx, taskKey, owner)
		return current, owned, time.Time{}, err
	}
	if owner == nil || owner.Mode == CleanupModeInactive {
		if b.installInactiveCleanupRuntime(ctx, target, current, owner, topology) {
			return current, true, time.Time{}, nil
		}
	}
	return nil, false, time.Time{}, nil
}

func (b *Bot) reconcileInactiveActivityGuildHuman(ctx context.Context, target cleanupChannelTarget, config *models.Channel, e inactiveActivityEvidence, topology cleanupTopologyWitness) (bool, time.Time, error) {
	observed := *config
	lowerBound := e.humanAt.Add(time.Duration(observed.Interval) * time.Second)
	if retryAt := b.inactiveActivityReconcilePermissionRetry(&observed); !retryAt.IsZero() {
		return false, retryAt, nil
	}
	dispatch := &cleanupMessageDispatch{ctx: ctx, checkPolicy: func() (bool, error) {
		current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
		if err != nil || inactiveActivityReconcileMode(current) != CleanupModeInactive || !sameInactiveActivityArm(*current, observed) {
			return false, err
		}
		if err := b.checkInactiveCleanupRoundPolicy(current, &observed); err != nil {
			return false, err
		}
		b.cleanupTasksMux.RLock()
		defer b.cleanupTasksMux.RUnlock()
		return b.cleanupTaskStops[target.taskKey()] == 0 && b.cleanupTopologyMatches(topology) && ctx.Err() == nil, ctx.Err()
	}}
	human, err := b.newestInactiveActivityReconcileHuman(ctx, target, observed.LastActivity, dispatch)
	if ctx.Err() != nil || !b.cleanupTopologyMatches(topology) {
		return false, time.Time{}, context.Canceled
	}
	if err != nil {
		retryAt, err := b.resolveInactiveActivityReconcileFailure(ctx, &observed, err)
		return false, retryAt, err
	}
	if err := dispatch.validate(); err != nil {
		return false, time.Time{}, err
	}
	accounted := human != nil && !human.Before(e.humanAt)
	if human != nil && (accounted || observed.LastActivity == nil || human.After(*observed.LastActivity)) {
		_, settled, retryAt, err := b.reconcileInactiveActivityReceipt(ctx, target, *human, e.crossings.human, &observed)
		if !settled {
			if retryAt.IsZero() && err == nil {
				err = &cleanupMessageDispatchRejected{}
			}
			return false, retryAt, err
		}
	}
	if accounted || !b.cleanupNow().Before(lowerBound) {
		return true, time.Time{}, nil
	}
	// A negative history result is not proof that the receipt didn't occur.
	// The next pass validates policy and history again after the lower bound.
	return false, lowerBound, nil
}

// The downtime helper fetches with an unscoped REST call, so it cannot be used
// with a claimed witness. Use its newest-human/snowflake rules, but keep this
// pass bounded even with a very old arm and guard each actual REST dispatch.
// Only positive results are history evidence; exhausting this window is not.
func (b *Bot) newestInactiveActivityReconcileHuman(ctx context.Context, target cleanupChannelTarget, arm *time.Time, dispatch *cleanupMessageDispatch) (*time.Time, error) {
	beforeID := ""
	for page := 0; page < inactiveDowntimeVerificationMaxPages; page++ {
		if page > 0 && !b.waitForCleanupDelay(ctx, PageSleep) {
			return nil, fmt.Errorf("stopped paging newest cleanup messages: %w", errInactiveActivityUnverified)
		}
		messages, err := b.fetchChannelMessagesPageWithDispatch(dispatch, target, beforeID)
		if err != nil {
			return nil, err
		}
		var newest, oldest time.Time
		oldestID := ""
		for _, message := range messages {
			if !hasMessageID(message) {
				continue
			}
			posted, err := messageSnowflakeTimestamp(messageID(message))
			if err != nil {
				continue
			}
			posted = normalizeTimestamp(posted)
			if oldestID == "" || posted.Before(oldest) {
				oldest, oldestID = posted, messageID(message)
			}
			if hasMessageAuthor(message) && !messageAuthorIsBot(message) && posted.After(newest) {
				newest = posted
			}
		}
		if !newest.IsZero() {
			return &newest, nil
		}
		if len(messages) < MessageFetchBatchSize || arm != nil && oldestID != "" && !oldest.After(*arm) {
			return nil, nil
		}
		if oldestID == "" || oldestID == beforeID {
			return nil, errInactiveActivityUnverified
		}
		beforeID = oldestID
	}
	return nil, nil
}

func (b *Bot) reconcileInactiveActivityTimer(ctx context.Context, target cleanupChannelTarget, config *models.Channel, topology cleanupTopologyWitness) (bool, time.Time, error) {
	observed := *config
	scope := timerQueueRecoveryScope{policyRevision: observed.PolicyRevision, configGeneration: observed.ConfigGeneration}
	if !scope.isScoped() {
		return false, time.Time{}, fmt.Errorf("missing exact timer policy version for %s", target.taskKey())
	}
	if retryAt := b.inactiveActivityReconcilePermissionRetry(&observed); !retryAt.IsZero() {
		return false, retryAt, nil
	}
	if err := b.scanTimerRecoveryMessagesWithTopology(ctx, target, &observed, true, scope, topology); err != nil {
		if ctx.Err() != nil || !b.cleanupTopologyMatches(topology) {
			return false, time.Time{}, context.Canceled
		}
		retryAt, err := b.resolveInactiveActivityReconcileFailure(ctx, &observed, err)
		return false, retryAt, err
	}
	if err := ctx.Err(); err != nil {
		return false, time.Time{}, err
	}
	// The scanner also returns nil when any exact policy check says the
	// scope is gone. Do not count that as a completed backfill. In durable
	// state, enable/mode/interval changes advance the generation, replacement
	// allocates a new revision, and neither value can move back in a policy.
	// A permission hold is an error, not a nil policy miss. This final exact
	// check therefore distinguishes completion from these interruptions.
	matches, err := b.validateExpectedTimerCleanupConfigForBackfill(ctx, target.GuildID, target.ID, observed.Interval, observed.ConfigGeneration, observed.PolicyRevision, scope)
	return matches && b.cleanupTopologyMatches(topology), time.Time{}, err
}

func (b *Bot) resolveInactiveActivityReconcileFailure(ctx context.Context, observed *models.Channel, requestErr error) (time.Time, error) {
	failure := classifyInactiveCleanupRequestFailure(requestErr)
	if failure != discordRequestFailureAccessDenied && failure != discordRequestFailureChannelGone {
		return time.Time{}, requestErr
	}
	block := &inactiveActivityReconcileBlocked{observed: *observed, failure: failure, request: requestErr}
	if block.isInactiveRetirement() {
		// The scheduler must own this exact observation before attempting SQL.
		block.observed = copyInactiveRetirementPolicy(block.observed)
		return time.Time{}, block
	}
	blocked, retryAt, err := b.retryInactiveActivityReconcileBlock(ctx, block)
	if blocked {
		block.cause = err
		return retryAt, block
	}
	return retryAt, requestErr
}

// Retry the same durable transition, never the Discord request that caused it.
// Returning blocked=false allows the scheduler to discard this observation and
// obtain a fresh policy on a later pass. It does not acknowledge the witness.
func (b *Bot) retryInactiveActivityReconcileBlock(ctx context.Context, block *inactiveActivityReconcileBlocked) (bool, time.Time, error) {
	return b.retryInactiveActivityReconcileBlockForSnapshot(ctx, block, inactiveActivitySnapshot{})
}

func (b *Bot) retryInactiveActivityReconcileBlockForSnapshot(ctx context.Context, block *inactiveActivityReconcileBlocked, s inactiveActivitySnapshot) (blocked bool, retryAt time.Time, err error) {
	observed := &block.observed
	target := cleanupChannelTarget{GuildID: observed.GuildID, ID: observed.ChannelID}
	if block.isInactiveRetirement() {
		return b.retryInactiveActivityRetirement(ctx, target, block, s)
	}
	current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil {
		return true, time.Time{}, err
	}
	mode := inactiveActivityReconcileMode(observed)
	if inactiveActivityReconcileMode(current) != mode || current.PolicyRevision != observed.PolicyRevision || current.Interval != observed.Interval {
		return false, time.Time{}, nil
	}
	if mode == CleanupModeTimer && current.ConfigGeneration != observed.ConfigGeneration {
		return false, time.Time{}, nil
	}
	if mode == CleanupModeInactive {
		b.cleanupTasksMux.RLock()
		stopping := b.cleanupTaskStops[target.taskKey()] > 0
		b.cleanupTasksMux.RUnlock()
		if stopping {
			return true, time.Time{}, errInactiveCleanupStopOverlap
		}
	}
	if block.failure == discordRequestFailureAccessDenied {
		if retryAt := b.inactiveActivityReconcilePermissionRetry(current); !retryAt.IsZero() {
			return false, retryAt, nil
		}
		if current.DeniedAttempts != observed.DeniedAttempts || !timestampsEqual(current.DeniedRetryAt, observed.DeniedRetryAt) {
			return false, time.Time{}, nil // The original observation no longer owns the denial CAS.
		}
		if b.db == nil && b.recordCleanupPermissionDenialFn == nil {
			return true, time.Time{}, fmt.Errorf("database is unavailable for recording cleanup permission denial")
		}
		updated, err := b.recordCleanupPermissionDenial(ctx, observed)
		if err != nil {
			return true, time.Time{}, err
		}
		if updated == nil {
			return false, time.Time{}, nil // CAS miss: obtain a fresh policy, not a second charge.
		}
		return false, b.inactiveActivityReconcilePermissionRetry(updated), nil
	}

	if mode != CleanupModeTimer {
		return true, b.cleanupNow().Add(maxTimerRetryDelay), nil
	}
	request := timerQueueRecoveryLaunchRequest{
		guildID: target.GuildID, channelID: target.ID,
		scope: timerQueueRecoveryScope{policyRevision: observed.PolicyRevision, configGeneration: observed.ConfigGeneration},
	}
	retired, err := b.retireTimerQueueRecoveryConfig(ctx, request, observed)
	if err != nil {
		return true, time.Time{}, err
	}
	// A failed CAS isn't proof the old policy is irrelevant. Revalidate the
	// original observation without repeating that terminal Discord request.
	return !retired, time.Time{}, nil
}

func (b *Bot) retryInactiveActivityRetirement(ctx context.Context, target cleanupChannelTarget, block *inactiveActivityReconcileBlocked, s inactiveActivitySnapshot) (bool, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return true, time.Time{}, err
	}
	if b.cleanupStopInProgress(target.taskKey()) {
		return true, time.Time{}, errInactiveCleanupStopOverlap
	}
	observed := block.observed
	previouslyAmbiguous := block.retirementAmbiguous
	block.retirementAmbiguous = true // A panic can also interrupt an in-flight write.
	removed, err := b.retireInactivePolicyWithLifetime(ctx, observed)
	if err != nil {
		return true, time.Time{}, err
	}
	block.retirementAmbiguous = previouslyAmbiguous
	if removed {
		return false, time.Time{}, nil
	}

	// A miss does not acknowledge an earlier uncertain write. A successor
	// makes the CAS obsolete; absence permits a guarded local drain only.
	current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil {
		return true, time.Time{}, err
	}
	if current == nil && previouslyAmbiguous {
		if f := b.inactiveActivity; f != nil && !f.stageAbsentInactiveActivityRetirement(ctx, s, block) {
			return true, time.Time{}, ctx.Err()
		}
		return false, time.Time{}, nil
	}
	if inactiveRetirementPolicySuperseded(current, observed) {
		return false, time.Time{}, nil
	}
	if !block.retirementAmbiguous && (inactiveActivityReconcileMode(current) != CleanupModeInactive ||
		!sameInactiveActivityArm(*current, observed) || current.DeniedAttempts != observed.DeniedAttempts ||
		!timestampsEqual(current.DeniedRetryAt, observed.DeniedRetryAt) || !timestampsEqual(current.PermissionSuspendedAt, observed.PermissionSuspendedAt)) {
		return false, time.Time{}, nil // This observation no longer matches; no retirement was acknowledged.
	}
	return true, b.cleanupNow().Add(maxTimerRetryDelay), nil
}

func inactiveRetirementPolicySuperseded(current *models.Channel, observed models.Channel) bool {
	return current != nil && (current.PolicyRevision > observed.PolicyRevision ||
		current.PolicyRevision == observed.PolicyRevision && current.ConfigGeneration > observed.ConfigGeneration)
}
