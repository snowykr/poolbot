package bot

import (
	"context"
	"errors"
	"sync"
	"time"

	"poolbot/internal/logger"
)

// One wake and one deadline cover all dirty channels. Reconciliation uses the
// same credit budget and queue lifetime as live activity, never a new worker
// for a saturated receipt.
type inactiveActivityRecovery struct {
	once sync.Once
	wake chan struct{}
}

func (b *Bot) signalInactiveActivityRecovery() {
	if b.inactiveActivity == nil || b.backgroundContext().Err() != nil {
		return
	}
	state := &b.inactiveActivityRecovery
	state.once.Do(func() {
		state.wake = make(chan struct{}, 1)
		b.goBackground("inactive_activity_recovery", func() {
			b.drainInactiveActivityRecovery(b.backgroundContext(), state.wake)
		})
	})
	select {
	case state.wake <- struct{}{}:
	default:
	}
}

func (b *Bot) drainInactiveActivityRecovery(ctx context.Context, wake <-chan struct{}) {
	fence := b.inactiveActivity
	for ctx.Err() == nil {
		now := b.cleanupNow()
		snapshot, credit, next := fence.claimDirty(now)
		if credit != nil {
			if !b.inactiveActivityQueue.enqueue(b, fence, snapshot.cell.channelID, credit, func(ctx context.Context) {
				b.resolveInactiveActivityRecovery(ctx, snapshot)
			}, nil, b.signalInactiveActivityRecovery) {
				return
			}
			continue
		}
		if next.IsZero() {
			select {
			case <-ctx.Done():
				return
			case <-wake:
				continue
			}
		}
		timer := time.NewTimer(next.Sub(now))
		select {
		case <-ctx.Done():
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (b *Bot) resolveInactiveActivityRecovery(ctx context.Context, snapshot inactiveActivitySnapshot) {
	fence := b.inactiveActivity
	if ctx.Err() != nil || !fence.recheck(snapshot) {
		return
	}
	defer func() {
		if value := recover(); value != nil {
			b.deferInactiveActivityRecovery(ctx, snapshot, time.Time{}, nil)
			panic(value) // Preserve queue recovery and credit settlement.
		}
	}()
	if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(ctx, snapshot); handled {
		if !retryAt.IsZero() || err != nil {
			b.deferInactiveActivityRecovery(ctx, snapshot, retryAt, err)
		}
		return
	}
	var block *inactiveActivityReconcileBlocked
	if errors.As(snapshot.recoveryBlock, &block) {
		blocked, retryAt, err := b.retryInactiveActivityReconcileBlockForSnapshot(ctx, block, snapshot)
		if blocked || err != nil {
			b.deferInactiveActivityRecovery(ctx, snapshot, retryAt, err)
			return
		}
		fence.setRecoveryBlock(snapshot, nil)
		// Credit settlement wakes recovery with a fresh witness, including
		// any retirement marker or blocker published by this write.
		return
	}

	if snapshot.retired != nil {
		retryAt, err := b.classifyInactiveActivityRetirement(ctx, snapshot)
		if !retryAt.IsZero() || err != nil {
			b.deferInactiveActivityRecovery(ctx, snapshot, retryAt, err)
		}
		return
	}

	exact, overflow, retryAt, err := b.reconcileInactiveActivity(ctx, snapshot)
	if errors.As(err, &block) {
		// Retain an ambiguous durable write even if a new receipt arrived
		// during the operation. Its exact policy is rechecked without REST.
		fence.setRecoveryBlock(snapshot, block)
	}
	if ctx.Err() != nil {
		return
	}
	if !retryAt.IsZero() || err != nil || exact == 0 && overflow == 0 {
		// Do this before acknowledgement, which advances the cell epoch.
		b.deferInactiveActivityRecovery(ctx, snapshot, retryAt, err)
	}
	if exact != 0 || overflow != 0 {
		fence.acknowledge(snapshot, exact, overflow)
	}
}

func (b *Bot) deferInactiveActivityRecovery(ctx context.Context, snapshot inactiveActivitySnapshot, retryAt time.Time, err error) {
	if ctx.Err() != nil {
		return
	}
	now := b.cleanupNow()
	if !retryAt.After(now) {
		retryAt = now.Add(computeTimerRetryDelay(0))
	}
	if err != nil {
		logger.Warn("Retrying overflow activity recovery for channel %s: %v", snapshot.cell.channelID, err)
	}
	b.inactiveActivity.deferDirty(snapshot, retryAt)
}
