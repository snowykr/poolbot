package bot

import (
	"container/list"
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/logger"
)

// Topology receipts have their own inbox: exhausting a cleanup worker's
// credits cannot discard the only authoritative observation of a deletion.
// The mutex protects receipt ordering only; no database or Discord work runs
// with it held.
type cleanupTopologyInbox struct {
	mu        sync.Mutex
	queue     list.List // Only unclaimed scope heads, including retries.
	pending   map[cleanupTopologyScope]cleanupTopologyPending
	lifetimes map[cleanupTopologyScope]cleanupTopologyLifetime
	// Non-nil after the pre-Open census. True means a positive primary
	// gateway observation, not that a pending retirement has settled.
	guilds map[string]bool
}

type cleanupTopologyLifetime struct {
	epoch               uint64
	blocked             bool
	membershipConfirmed bool // Guild only; set after an acknowledged activation.
}

type cleanupTopologyWitness struct {
	scope          cleanupTopologyScope
	guild, channel uint64
}

// Publication takes the task lock before the inbox lock. This makes the
// receipt's fence atomic with final task installation and dispatch checks.
func (b *Bot) publishCleanupTopology(scope cleanupTopologyScope, removed bool) bool {
	b.cleanupTasksMux.Lock()
	published := b.cleanupTopology.inbox.publish(scope, removed)
	var cancellations []context.CancelFunc
	if published && removed {
		cancellations = b.detachStaleInactiveStartupRestoresLocked()
		for recovery := range b.cleanupTopology.recoveries {
			if !b.cleanupTopologyMatches(recovery.topology) {
				delete(b.cleanupTopology.recoveries, recovery)
				cancellations = append(cancellations, recovery.cancel)
			}
		}
		if scope.channelID != "" {
			cancellations = b.detachCleanupTopologyTaskLocked(scope.guildID+":"+scope.channelID, cancellations)
		} else {
			prefix := scope.guildID + ":"
			for key := range b.cleanupTasks {
				if strings.HasPrefix(key, prefix) {
					cancellations = b.detachCleanupTopologyTaskLocked(key, cancellations)
				}
			}
		}
	}
	b.cleanupTasksMux.Unlock()
	for _, cancel := range cancellations {
		cancel()
	}
	return published
}

func (b *Bot) detachCleanupTopologyTaskLocked(key string, cancellations []context.CancelFunc) []context.CancelFunc {
	task, _ := b.removeCleanupTaskLocked(key)
	if task != nil && task.cancel != nil {
		return append(cancellations, task.cancel)
	}
	return cancellations
}

func (b *Bot) settleCleanupTopologyReceipt(receipt *cleanupTopologyReceipt, retryAt time.Time) {
	b.cleanupTasksMux.Lock()
	b.cleanupTopology.inbox.settle(receipt, retryAt)
	b.cleanupTasksMux.Unlock()
}

func (b *Bot) captureCleanupTopology(taskKey string) (cleanupTopologyWitness, bool) {
	guildID, channelID, _ := strings.Cut(taskKey, ":")
	return b.cleanupTopology.inbox.witness(cleanupTopologyScope{guildID, channelID})
}

func (b *Bot) cleanupTopologyMatches(witness cleanupTopologyWitness) bool {
	current, open := b.cleanupTopology.inbox.witness(witness.scope)
	return open && current == witness
}

// Dormant evidence must not create history probes for guilds this process has
// not positively observed, even when PostgreSQL still considers them active.
func (b *Bot) confirmedMusicNoticeGuildIDs() []string {
	q := &b.cleanupTopology.inbox
	q.mu.Lock()
	defer q.mu.Unlock()
	var ids []string
	for scope, lifetime := range q.lifetimes {
		if scope.channelID == "" && lifetime.membershipConfirmed && !lifetime.blocked {
			ids = append(ids, scope.guildID)
		}
	}
	return ids
}

func (b *Bot) captureMusicNoticeRecoveryTopology(guildID, channelID string) (cleanupTopologyWitness, bool) {
	q := &b.cleanupTopology.inbox
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.lifetimes[cleanupTopologyScope{guildID: guildID}].membershipConfirmed {
		return cleanupTopologyWitness{}, false
	}
	return q.witnessLocked(cleanupTopologyScope{guildID: guildID, channelID: channelID})
}

func (q *cleanupTopologyInbox) witness(scope cleanupTopologyScope) (cleanupTopologyWitness, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.witnessLocked(scope)
}

func (q *cleanupTopologyInbox) witnessLocked(scope cleanupTopologyScope) (cleanupTopologyWitness, bool) {
	guild := q.lifetimes[cleanupTopologyScope{guildID: scope.guildID}]
	channel := q.lifetimes[scope]
	return cleanupTopologyWitness{scope, guild.epoch, channel.epoch},
		(q.guilds == nil || q.guilds[scope.guildID]) && !guild.blocked && !channel.blocked
}

type cleanupTopologyStore interface {
	ReadCleanupTopology(context.Context, string, string) (database.CleanupTopologyVersion, bool, error)
	RetireCleanupTopology(context.Context, string, string, database.CleanupTopologyVersion, func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error)
	ActivateCleanupTopologyGuild(context.Context, string, func() bool) (bool, error)
}

type cleanupTopologyWorker struct {
	inbox         cleanupTopologyInbox
	once          sync.Once
	wake          chan struct{}
	storeOverride cleanupTopologyStore
	recoveries    map[*cleanupTopologyRecovery]struct{} // Under cleanupTasksMux.
}

type cleanupTopologyRecovery struct {
	ctx      context.Context
	cancel   context.CancelFunc
	topology cleanupTopologyWitness
}

// Registry overflow work owns no CleanupTask or timer queue lane. Register
// just its active context so publication can cancel it without losing evidence.
func (b *Bot) beginCleanupTopologyRecovery(parent context.Context, taskKey string) *cleanupTopologyRecovery {
	b.cleanupTasksMux.Lock()
	defer b.cleanupTasksMux.Unlock()
	topology, open := b.captureCleanupTopology(taskKey)
	if !open || parent.Err() != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	recovery := &cleanupTopologyRecovery{ctx: ctx, cancel: cancel, topology: topology}
	if b.cleanupTopology.recoveries == nil {
		b.cleanupTopology.recoveries = make(map[*cleanupTopologyRecovery]struct{})
	}
	b.cleanupTopology.recoveries[recovery] = struct{}{}
	return recovery
}

func (b *Bot) endCleanupTopologyRecovery(recovery *cleanupTopologyRecovery) {
	b.cleanupTasksMux.Lock()
	delete(b.cleanupTopology.recoveries, recovery)
	b.cleanupTasksMux.Unlock()
	recovery.cancel()
}

func (b *Bot) seedCleanupTopologyGuilds(ctx context.Context) error {
	if b.db == nil {
		return nil
	}
	ids, err := b.db.ListActiveCleanupTopologyGuildIDs(ctx)
	if err != nil {
		return err
	}
	b.cleanupTopology.inbox.seedGuilds(ids)
	return nil
}

func (q *cleanupTopologyInbox) seedGuilds(ids []string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.guilds = make(map[string]bool, len(ids))
	for _, id := range ids {
		q.guilds[id] = false
	}
}

// observeCleanupTopologyReady runs synchronously at the primary, unsharded
// gateway boundary. The pre-Open census includes version-zero cleanup rows;
// subsequent snapshots also cover every guild observed by this process.
// Publish the complement before bootstrap and before the gateway can deliver
// a later join. A join can then queue activation, but cannot overtake retirement.
func (b *Bot) observeCleanupTopologyReady(present map[string]struct{}) {
	q := &b.cleanupTopology.inbox
	q.mu.Lock()
	var absent []string
	for id := range q.guilds {
		if _, ok := present[id]; !ok {
			absent = append(absent, id)
		}
	}
	q.mu.Unlock()
	for _, id := range absent {
		b.observeCleanupTopology(id, "", true)
	}
	for id := range present {
		b.observeCleanupTopology(id, "", false)
	}
}

// observeCleanupTopology runs at the primary typed callback boundary. The
// lifecycle worker owns all storage waits, retries, and runtime teardown.
func (b *Bot) observeCleanupTopology(guildID, channelID string, removed bool) {
	state := &b.cleanupTopology
	store := state.storeOverride
	if store == nil && b.db != nil {
		store = b.db
	}
	if store == nil || b.backgroundContext().Err() != nil {
		return
	}
	if !b.publishCleanupTopology(cleanupTopologyScope{guildID: guildID, channelID: channelID}, removed) {
		return
	}
	if removed {
		b.cancelStaleTimerTopologyRecoveries()
	}
	state.once.Do(func() {
		state.wake = make(chan struct{}, 1)
		b.goBackground("cleanup_topology", func() { b.runCleanupTopology(b.backgroundContext(), state, store) })
	})
	select {
	case state.wake <- struct{}{}:
	default:
	}
}

func (b *Bot) runCleanupTopology(ctx context.Context, state *cleanupTopologyWorker, store cleanupTopologyStore) {
	for ctx.Err() == nil {
		receipt, next := state.inbox.claim(time.Now())
		if receipt != nil {
			err := b.applyCleanupTopology(ctx, state, store, receipt)
			if ctx.Err() != nil {
				return
			}
			var retryAt time.Time
			if err != nil {
				logger.Warn("cleanup topology persistence failed for guild %s channel %s: %v", receipt.scope.guildID, receipt.scope.channelID, err)
				retryAt = time.Now().Add(maxTimerRetryDelay)
			}
			b.settleCleanupTopologyReceipt(receipt, retryAt)
			continue
		}
		if next.IsZero() {
			select {
			case <-ctx.Done():
			case <-state.wake:
			}
			continue
		}
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
		case <-state.wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (b *Bot) applyCleanupTopology(ctx context.Context, state *cleanupTopologyWorker, store cleanupTopologyStore, receipt *cleanupTopologyReceipt) error {
	scope := receipt.scope
	current := func() bool { return ctx.Err() == nil && state.inbox.current(receipt) }
	if !current() {
		return nil
	}
	if !receipt.removed {
		applied, err := store.ActivateCleanupTopologyGuild(ctx, scope.guildID, current)
		if err == nil && !applied && current() {
			return fmt.Errorf("cleanup topology activation not acknowledged")
		}
		return err
	}
	version, _, err := store.ReadCleanupTopology(ctx, scope.guildID, scope.channelID)
	if err != nil {
		return err
	}
	retired, deleted, err := store.RetireCleanupTopology(ctx, scope.guildID, scope.channelID, version, current)
	if err != nil {
		return err
	}
	if retired {
		b.acknowledgeTopologyDeletedPolicies(deleted)
	} else {
		if !current() {
			return nil
		}
		latest, active, err := store.ReadCleanupTopology(ctx, scope.guildID, scope.channelID)
		if err != nil {
			return err
		}
		// An unacknowledged commit can settle only with a durable tombstone.
		// A rolled-back sweep keeps this head pending; a queued rejoin cannot
		// reopen the scope or make the rollback look like a newer lifetime.
		if active || (scope.channelID != "" && latest.Channel == 0) {
			return fmt.Errorf("cleanup topology changed before retirement")
		}
	}
	return nil
}

// The committed revisions are evidence of deletion, not permission to unlink
// a cell. Its existing recovery path rechecks the row and protects successor
// intent, unresolved writes, and queued evidence.
func (b *Bot) acknowledgeTopologyDeletedPolicies(deleted []database.CleanupTopologyDeletedPolicy) {
	f := b.inactiveActivity
	if f == nil || len(deleted) == 0 {
		return
	}
	changed := false
	f.mu.Lock()
	for _, policy := range deleted {
		cell := f.channels[policy.ChannelID]
		if cell == nil || cell.guildID != policy.GuildID || !cell.registered {
			continue
		}
		if prior := cell.retired; prior != nil && (prior.revision > policy.PolicyRevision || (prior.revision == policy.PolicyRevision && prior.acknowledged)) {
			continue
		}
		cell.retired = &inactiveActivityRetirement{revision: policy.PolicyRevision, acknowledged: true}
		cell.epoch++
		cell.retryDirtyAt = time.Time{}
		changed = true
	}
	f.mu.Unlock()
	if changed {
		b.signalInactiveActivityRecovery()
	}
}

type cleanupTopologyScope struct {
	guildID   string
	channelID string // Empty denotes the whole guild.
}

type cleanupTopologyPending struct {
	head, tail *cleanupTopologyReceipt
}

type cleanupTopologyReceipt struct {
	scope   cleanupTopologyScope
	removed bool
	next    *cleanupTopologyReceipt // Next observation of the same scope.
	retryAt time.Time
}

func (q *cleanupTopologyInbox) publish(scope cleanupTopologyScope, removed bool) bool {
	if scope.guildID == "" || scope.guildID == "0" || scope.channelID == "0" || (!removed && scope.channelID != "") {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.pending == nil {
		q.pending = make(map[cleanupTopologyScope]cleanupTopologyPending)
	}
	if scope.channelID == "" && q.guilds != nil {
		if removed {
			delete(q.guilds, scope.guildID)
		} else {
			q.guilds[scope.guildID] = true
		}
	}
	pending := q.pending[scope]
	if pending.tail != nil && pending.tail.removed == removed {
		return false
	}
	receipt := &cleanupTopologyReceipt{scope: scope, removed: removed}
	if pending.tail == nil {
		q.queue.PushBack(receipt)
		pending.head = receipt
	} else {
		pending.tail.next = receipt
	}
	pending.tail = receipt
	q.pending[scope] = pending
	if removed {
		if q.lifetimes == nil {
			q.lifetimes = make(map[cleanupTopologyScope]cleanupTopologyLifetime)
		}
		lifetime := q.lifetimes[scope]
		lifetime.epoch++
		lifetime.blocked = true
		lifetime.membershipConfirmed = false
		q.lifetimes[scope] = lifetime
	}
	return true
}

// There is a single consumer. A claimed receipt remains the scope head until
// it settles successfully, even if contradictory observations arrive or it retries.
func (q *cleanupTopologyInbox) claim(now time.Time) (*cleanupTopologyReceipt, time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var next time.Time
	for elem := q.queue.Front(); elem != nil; elem = elem.Next() {
		receipt := elem.Value.(*cleanupTopologyReceipt)
		if receipt.retryAt.After(now) {
			if next.IsZero() || receipt.retryAt.Before(next) {
				next = receipt.retryAt
			}
			continue
		}
		q.queue.Remove(elem)
		return receipt, time.Time{}
	}
	return nil, next
}

func (q *cleanupTopologyInbox) current(receipt *cleanupTopologyReceipt) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pending[receipt.scope].head == receipt
}

// settle returns true only for an activation with no later removal pending.
func (q *cleanupTopologyInbox) settle(receipt *cleanupTopologyReceipt, retryAt time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	scope := receipt.scope
	pending := q.pending[scope]
	if pending.head != receipt {
		return false
	}
	if !retryAt.IsZero() {
		receipt.retryAt = retryAt
		q.queue.PushBack(receipt)
		return false
	}
	if receipt.next != nil {
		pending.head = receipt.next
		receipt.next = nil
		q.pending[scope] = pending
		q.queue.PushBack(pending.head)
		return false
	}
	delete(q.pending, scope)
	if receipt.removed {
		return false
	}
	if q.lifetimes == nil {
		q.lifetimes = make(map[cleanupTopologyScope]cleanupTopologyLifetime)
	}
	lifetime := q.lifetimes[scope]
	lifetime.blocked = false
	lifetime.membershipConfirmed = true
	q.lifetimes[scope] = lifetime
	return true
}
