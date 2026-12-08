package bot

import (
	"context"
	"errors"
	"fmt"

	"poolbot/internal/logger"
	"poolbot/internal/models"
)

// One existing history producer may own a scan per registered channel. A scan
// pins the registration but only positive evidence fences destructive work.
// Neither step consumes a gateway queue credit.
type inactiveActivityHistory struct {
	cell      *inactiveActivityCell
	observed  models.Channel
	crossed   *inactiveActivityFinalization
	published bool
}

func (f *inactiveActivityFence) beginInactiveActivityHistory(target cleanupChannelTarget, observed models.Channel) *inactiveActivityHistory {
	f.mu.Lock()
	defer f.mu.Unlock()
	cell := f.channels[target.ID]
	if cell == nil || !cell.registered || cell.guildID != target.GuildID || cell.history != nil {
		return nil
	}
	history := &inactiveActivityHistory{cell: cell, observed: observed}
	history.captureFinalizationLocked(cell.ambiguousClear)
	history.captureFinalizationLocked(cell.finalizing)
	cell.history = history
	cell.pins++
	return history
}

// Capture under the authorization lock, not at publication: an unpublished
// scan may outlive its clear, and a successor's token is not its witness.
func (h *inactiveActivityHistory) captureFinalizationLocked(token *inactiveActivityFinalization) {
	if h != nil && token != nil && sameInactiveActivityArm(h.observed, token.expected) && (h.crossed == nil || !h.crossed.cleared) {
		h.crossed = token
	}
}

func (f *inactiveActivityFence) publishInactiveActivityHistory(history *inactiveActivityHistory) *inactiveActivityFinalization {
	f.mu.Lock()
	defer f.mu.Unlock()
	cell := history.cell
	history.published = true
	cell.pending++
	cell.epoch++
	return history.crossed
}

func (f *inactiveActivityFence) finishInactiveActivityHistory(history *inactiveActivityHistory) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cell := history.cell
	cell.history = nil
	cell.pins--
	if history.published {
		cell.pending--
		cell.epoch++
	}
	f.pruneInactivePolicyCellLocked(cell)
}

// A true result means history found no newer activity and the original scope
// still holds. Positive evidence is handled here; neither caller may replay it
// or continue arming its old snapshot. checkPolicy is a durable-only REST gate.
func (b *Bot) verifyInactiveActivityHistory(ctx context.Context, target cleanupChannelTarget, observed models.Channel, checkPolicy func(*models.Channel) (bool, error)) (bool, error) {
	observed.LastActivity = copyInactiveActivityTime(observed.LastActivity)
	observed.DeniedRetryAt = copyInactiveActivityTime(observed.DeniedRetryAt)
	fence := b.inactiveActivity
	history := fence.beginInactiveActivityHistory(target, observed)
	if history == nil {
		return false, fmt.Errorf("inactive history scan unavailable for %s", target.taskKey())
	}
	lifecycle := b.backgroundContext()
	defer func() {
		if history != nil && (!history.published || lifecycle.Err() != nil) {
			fence.finishInactiveActivityHistory(history)
		}
	}()

	dispatch := &cleanupMessageDispatch{ctx: ctx, checkPolicy: func() (bool, error) {
		return checkPolicy(&observed)
	}}
	missed, err := b.newestHumanActivityInChannel(ctx, target, observed.LastActivity, dispatch, nil)
	if err == nil && (missed == nil || observed.LastActivity != nil && !missed.After(*observed.LastActivity)) {
		err = dispatch.validate()
		if err == nil {
			return true, nil
		}
	}
	if err != nil {
		var rejected *cleanupMessageDispatchRejected
		if errors.As(err, &rejected) && rejected.cause == nil {
			return false, nil // The original scope no longer authorizes the read.
		}
		return false, err
	}

	// Even if the scan owner was canceled or replaced during REST, retain the
	// positive result until its original policy is durably classified.
	crossed := fence.publishInactiveActivityHistory(history)
	for failures := 0; lifecycle.Err() == nil && b.waitForCleanupTaskStopResolution(lifecycle, target.taskKey(), nil); {
		disposition, actual, err := b.persistInactiveActivity(lifecycle, target, *missed, crossed, &observed)
		switch disposition {
		case inactiveActivityPersistenceIneligible, inactiveActivityPersistenceCovered, inactiveActivityPersistenceAdvanced:
			fence.finishInactiveActivityHistory(history)
			history = nil
			b.signalInactiveActivityRecovery()
			if actual != nil {
				b.convergeInactiveGatewayRuntime(lifecycle, target, actual)
			}
			return false, nil
		}
		if err != nil {
			logger.Warn("Retrying observed inactive history for channel %s: %v", target.ID, err)
		}
		if !b.waitForInactiveCleanupRetry(lifecycle, &failures) {
			break
		}
	}
	return false, nil
}
