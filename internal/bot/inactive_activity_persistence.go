package bot

import (
	"context"
	"fmt"
	"time"

	"poolbot/internal/models"
)

type inactiveActivityPersistenceDisposition uint8

const (
	inactiveActivityPersistenceFailed inactiveActivityPersistenceDisposition = iota
	inactiveActivityPersistenceRetry                                         // CAS missed; try again from a fresh read, keeping the original scope and crossing.
	inactiveActivityPersistenceIneligible
	inactiveActivityPersistenceCovered
	inactiveActivityPersistenceAdvanced
)

func (b *Bot) persistInactiveActivity(ctx context.Context, target cleanupChannelTarget, at time.Time, crossed *inactiveActivityFinalization, observed *models.Channel) (inactiveActivityPersistenceDisposition, *models.Channel, error) {
	var advance func(context.Context, models.Channel, time.Time, bool) (*models.Channel, error)
	if b.db != nil {
		advance = b.db.AdvanceInactiveActivity
	}
	return persistInactiveActivity(ctx, target, at, crossed, observed, b.getInactiveCleanupChannelConfig, advance)
}

// persistInactiveActivity makes one attempt off the listener and outside any
// task/fence locks. Use the lifecycle context, not the task being replaced.
// A live receipt has no observed scope; history must supply the exact policy
// from which the scan was authorized. Retry and failure do not resolve evidence.
//
// Covered and advanced return the actual row, including any permission hold.
// The caller revalidates its arm, exact revision/generation and permission
// state with context before scheduling, independently of durable settlement.
// The existing if-missing restore would neither replace a stale owner nor use
// a context-aware read, so this helper doesn't install or retire any runtime.
func persistInactiveActivity(
	ctx context.Context,
	target cleanupChannelTarget,
	at time.Time,
	crossed *inactiveActivityFinalization,
	observed *models.Channel,
	read func(context.Context, string, string) (*models.Channel, error),
	advance func(context.Context, models.Channel, time.Time, bool) (*models.Channel, error),
) (inactiveActivityPersistenceDisposition, *models.Channel, error) {
	if err := ctx.Err(); err != nil {
		return inactiveActivityPersistenceFailed, nil, err
	}
	if target.GuildID == "" || target.ID == "" || at.IsZero() {
		return inactiveActivityPersistenceFailed, nil, fmt.Errorf("inactive activity requires an exact channel target and receipt time")
	}
	if crossed != nil {
		if crossed.expected.GuildID != target.GuildID || crossed.expected.ChannelID != target.ID {
			return inactiveActivityPersistenceFailed, nil, fmt.Errorf("inactive activity crossed finalization for a different channel")
		}
		select {
		case <-crossed.done:
		case <-ctx.Done():
			return inactiveActivityPersistenceFailed, nil, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return inactiveActivityPersistenceFailed, nil, err
		}
	}

	config, err := read(ctx, target.GuildID, target.ID)
	if err != nil {
		return inactiveActivityPersistenceFailed, nil, fmt.Errorf("read inactive activity policy for %s: %w", target.taskKey(), err)
	}
	if err := ctx.Err(); err != nil {
		return inactiveActivityPersistenceFailed, nil, err
	}
	if !isEligibleInactiveActivityConfig(config) || config.GuildID != target.GuildID || config.ChannelID != target.ID ||
		(observed != nil && !sameInactiveActivityPolicy(config, observed)) {
		return inactiveActivityPersistenceIneligible, nil, nil
	}

	at = normalizeTimestamp(at)
	// A clear error need not mean the SQL did not commit. When the same arm
	// is still visible, fence a possibly late clear by advancing its exact
	// generation, even if the receipt's timestamp is already covered.
	protectArmed := crossed != nil && (crossed.err != nil || crossed.ambiguous) && crossed.expected.LastActivity != nil &&
		sameInactiveActivityPolicy(config, &crossed.expected) && timestampsEqual(config.LastActivity, crossed.expected.LastActivity)
	if !protectArmed && config.LastActivity != nil && !at.After(normalizeTimestamp(*config.LastActivity)) {
		return inactiveActivityPersistenceCovered, config, nil
	}

	if advance == nil {
		return inactiveActivityPersistenceFailed, nil, fmt.Errorf("inactive activity persistence requires a database")
	}
	updated, err := advance(ctx, *config, at, protectArmed)
	if err != nil {
		return inactiveActivityPersistenceFailed, nil, fmt.Errorf("advance inactive activity for %s: %w", target.taskKey(), err)
	}
	if updated == nil {
		return inactiveActivityPersistenceRetry, nil, nil
	}
	return inactiveActivityPersistenceAdvanced, updated, nil
}

func isEligibleInactiveActivityConfig(config *models.Channel) bool {
	if config == nil || !config.Enabled {
		return false
	}
	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	return err == nil && mode == CleanupModeInactive
}

// The current row has already passed eligibility checks. History stays on the
// same exact policy version, but may rearm after a clear at that version.
// Permission accounting is independent of an activity write's policy scope.
func sameInactiveActivityPolicy(current, observed *models.Channel) bool {
	return current.GuildID == observed.GuildID && current.ChannelID == observed.ChannelID &&
		current.Interval == observed.Interval && current.ConfigGeneration == observed.ConfigGeneration &&
		current.PolicyRevision == observed.PolicyRevision && isEligibleInactiveActivityConfig(observed)
}
