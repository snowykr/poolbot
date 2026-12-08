package bot

import (
	"sync"
	"time"

	"poolbot/internal/models"
)

const (
	inactiveActivityTotalLimit = 128
	inactiveActivityGuildLimit = 16
)

type inactiveActivityMask uint8

const (
	inactiveActivityHuman inactiveActivityMask = 1 << iota
	inactiveActivityTimerRepair
)

// The fence owns only witnesses and credits, not work order or scheduling. Its
// mutex may nest inside cleanupTasksMux, never the reverse. No caller runs work,
// I/O, or waits for finalization while holding either lock.
type inactiveActivityFence struct {
	mu       sync.Mutex
	channels map[string]*inactiveActivityCell
	guilds   map[string]*inactiveActivityGuild

	totalLimit             int
	guildLimit             int
	used                   int
	policyIntents          int
	startupInventorySeeded bool
	ready                  bool
}

type inactiveActivityCell struct {
	channelID  string
	guildID    string
	registered bool
	epoch      uint64
	pending    int
	pins       int

	exact             inactiveActivityEvidence
	humanAck          uint64
	repairAck         uint64
	guildCrossings    inactiveActivityCrossings
	finalizing        *inactiveActivityFinalization
	ambiguousClear    *inactiveActivityFinalization
	retryDirtyAt      time.Time
	retryGuildEpoch   uint64
	recoveryBlock     error
	policyIntents     int
	policyProvisional bool
	policyUncertain   *inactiveActivityPolicyUncertainty
	policyEpoch       uint64
	history           *inactiveActivityHistory
	retired           *inactiveActivityRetirement
}

type inactiveActivityGuild struct {
	registered int
	used       int
	overflow   inactiveActivityOverflow
}

type inactiveActivityOverflow struct {
	epoch       uint64
	humanEpoch  uint64
	repairEpoch uint64
	humanAt     time.Time
}

type inactiveActivityCrossings struct {
	human  *inactiveActivityFinalization
	repair *inactiveActivityFinalization
}

type inactiveActivityEvidence struct {
	humanAt   time.Time
	repair    bool
	crossings inactiveActivityCrossings
}

func (e inactiveActivityEvidence) clean() bool {
	return e.humanAt.IsZero() && !e.repair
}

func (e *inactiveActivityEvidence) publish(humanAt time.Time, repair bool, token *inactiveActivityFinalization) {
	if !humanAt.IsZero() {
		if humanAt.After(e.humanAt) {
			e.humanAt = humanAt
		}
		if token != nil {
			e.crossings.human = token
		}
	}
	if repair {
		e.repair = true
		if token != nil {
			e.crossings.repair = token
		}
	}
}

type inactiveActivitySnapshot struct {
	cell             *inactiveActivityCell
	guildID          string
	epoch            uint64
	guildEpoch       uint64
	policyEpoch      uint64
	ready            bool
	registered       bool
	pending          int
	exact            inactiveActivityEvidence
	overflow         inactiveActivityEvidence
	finalizing       *inactiveActivityFinalization
	recoveryBlock    error
	policyTransition bool
	retired          *inactiveActivityRetirement
}

func (s inactiveActivitySnapshot) clean() bool {
	return s.ready && s.registered && s.pending == 0 && s.exact.clean() && s.overflow.clean() &&
		s.finalizing == nil && s.recoveryBlock == nil && !s.policyTransition && s.retired == nil
}

type inactiveActivityPin struct {
	cell *inactiveActivityCell
}

type inactiveActivityCredit struct {
	cell        *inactiveActivityCell
	guildID     string // The admission bucket, even after provisional cell adoption.
	crossed     *inactiveActivityFinalization
	policyEpoch uint64
	settled     bool
}

// A live policy attempt spans classification, cleanup effects and completion.
// Unrelated receipts do not invalidate it; local policy lifetime changes do.
type inactiveGatewayPolicyWitness struct {
	fence      *inactiveActivityFence
	credit     *inactiveActivityCredit
	target     cleanupChannelTarget
	beforeRead inactiveActivitySnapshot
}

func (w *inactiveGatewayPolicyWitness) eligibility() (eligible, retry bool) {
	return w.fence.gatewayPolicyEligibility(w.credit, w.target.GuildID, w.beforeRead)
}

func (w *inactiveGatewayPolicyWitness) confirmProvisionalPolicy() bool {
	f := w.fence
	f.mu.Lock()
	defer f.mu.Unlock()
	if eligible, _ := f.gatewayPolicyEligibilityLocked(w.credit, w.target.GuildID, w.beforeRead); !eligible ||
		!f.confirmProvisionalPolicyLocked(w.credit, w.target.GuildID) {
		return false
	}
	// Only this attempt's own adoption may advance its witness. Do not
	// take a new snapshot after unlocking, where setup could cross it.
	w.beforeRead = f.snapshotLocked(w.credit.cell)
	return true
}

type inactiveActivityFinalization struct {
	cell     *inactiveActivityCell
	expected models.Channel
	done     chan struct{}

	// Written once before done is closed. Readers outside mu must receive from done first.
	cleared   bool
	err       error
	ambiguous bool // The exact old arm may still be cleared by this or an earlier attempt.
}

func newInactiveActivityFence(totalLimit, guildLimit int) *inactiveActivityFence {
	return &inactiveActivityFence{totalLimit: totalLimit, guildLimit: guildLimit}
}

// register installs the cell for an authoritative durable policy. An existing
// cell keeps its pending work and evidence, but its prior witnesses are invalidated.
func (f *inactiveActivityFence) register(guildID, channelID string) bool {
	if guildID == "" || channelID == "" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	cell := f.channels[channelID]
	if cell != nil && cell.registered {
		if cell.guildID != guildID {
			return false
		}
		cell.epoch++
		cell.retryDirtyAt = time.Time{}
		f.confirmInactivePolicyCellLocked(cell)
		return true
	}
	if cell == nil {
		cell = f.newCellLocked(guildID, channelID)
	}
	f.registerCellLocked(cell, guildID)
	return true
}

func (f *inactiveActivityFence) registerCellLocked(cell *inactiveActivityCell, guildID string) {
	f.guildLocked(guildID).registered++
	cell.guildID = guildID
	cell.registered = true
	cell.epoch++
	cell.policyEpoch++
}

// Durable cells are seeded before gateway ingress. READY still gates recovery
// and destructive work until the initial restore has its policy list.
func (f *inactiveActivityFence) finishRegistration() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ready = true
}

// unregister is called only after durable removal is confirmed and serialized
// against re-registration. False leaves the cell unchanged; callers retry after
// owners release or classify evidence.
func (f *inactiveActivityFence) unregister(guildID, channelID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	cell := f.channels[channelID]
	if cell == nil || !cell.registered || cell.guildID != guildID || cell.pins != 0 || cell.pending != 0 ||
		cell.finalizing != nil || cell.recoveryBlock != nil || cell.retired != nil || cell.policyIntentSlots() != 0 ||
		!cell.exact.clean() || !f.overflowLocked(cell).clean() {
		return false
	}
	delete(f.channels, channelID)
	f.guilds[guildID].registered--
	f.pruneGuildLocked(guildID)
	return true
}

// admit publishes first and returns a queued-or-running credit, or records
// bounded overflow and returns nil. A zero humanAt is not human evidence;
// repair requests guarded timer backfill if this event cannot be queued. The
// caller validates IDs, filters ineligible events and owns the event record and
// its scheduling.
func (f *inactiveActivityFence) admit(guildID, channelID string, humanAt time.Time, repair bool) *inactiveActivityCredit {
	if channelID == "" || (humanAt.IsZero() && !repair) {
		return nil
	}
	if !humanAt.IsZero() {
		humanAt = humanAt.UTC().Truncate(time.Microsecond)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	cell := f.channels[channelID]
	if cell != nil && cell.registered {
		if guildID != "" && guildID != cell.guildID {
			return nil
		}
		guildID = cell.guildID
	}
	guild := f.guilds[guildID]
	if cell != nil {
		cell.retryDirtyAt = time.Time{}
	}
	if !f.hasCreditLocked(guild) {
		if cell != nil {
			cell.epoch++
			cell.exact.publish(humanAt, repair, cell.crossing())
			if cell.registered {
				return nil
			}
		}
		scope := guildID
		if scope == "" && cell != nil {
			scope = cell.guildID
		}
		f.publishOverflowLocked(scope, humanAt, repair)
		return nil
	}
	if cell == nil {
		cell = f.newCellLocked(guildID, channelID)
	}
	if guild == nil {
		guild = f.guildLocked(guildID)
	}
	if cell.policyIntentSlots() != 0 {
		// The queued receipt may read the previous policy during replacement.
		// Keep its evidence until the transition is classified durably.
		cell.exact.publish(humanAt, repair, cell.crossing())
	}
	return f.reserveCreditLocked(cell, guild, guildID)
}

// claimDirty reserves the same bounded capacity as gateway records. The
// caller processes the captured evidence off the listener and acknowledges it
// only on a still-current witness. Returning the credit never clears evidence.
func (f *inactiveActivityFence) claimDirty(now time.Time) (inactiveActivitySnapshot, *inactiveActivityCredit, time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.ready || !f.hasCreditLocked(nil) {
		return inactiveActivitySnapshot{}, nil, time.Time{}
	}
	var next time.Time
	for _, cell := range f.channels {
		if !cell.registered || cell.pending != 0 || cell.finalizing != nil || cell.policyIntents != 0 {
			continue
		}
		guild := f.guilds[cell.guildID]
		if !f.hasCreditLocked(guild) || cell.retired == nil && cell.recoveryBlock == nil &&
			cell.policyIntentSlots() == 0 && cell.exact.clean() && f.overflowLocked(cell).clean() {
			continue
		}
		if cell.retryGuildEpoch == guild.overflow.epoch && cell.retryDirtyAt.After(now) {
			if next.IsZero() || cell.retryDirtyAt.Before(next) {
				next = cell.retryDirtyAt
			}
			continue
		}
		credit := f.reserveCreditLocked(cell, guild, cell.guildID)
		return f.snapshotLocked(cell), credit, time.Time{}
	}
	return inactiveActivitySnapshot{}, nil, next
}

// deferDirty schedules another look without retaining a queued work credit.
// A new exact receipt or guild epoch can make this channel eligible sooner.
func (f *inactiveActivityFence) deferDirty(s inactiveActivitySnapshot, at time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.matchesLocked(s) || !s.registered {
		return false
	}
	s.cell.retryDirtyAt = at
	s.cell.retryGuildEpoch = s.guildEpoch
	return true
}

// setRecoveryBlock retains an unsettled write across receipt epochs without
// replacing another handoff installed after this registered snapshot.
func (f *inactiveActivityFence) setRecoveryBlock(s inactiveActivitySnapshot, block error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if cell := s.cell; cell != nil && cell.registered && f.channels[cell.channelID] == cell && cell.recoveryBlock == s.recoveryBlock {
		cell.recoveryBlock = block
	}
}

func (f *inactiveActivityFence) hasCreditLocked(guild *inactiveActivityGuild) bool {
	totalLimit, guildLimit := f.totalLimit, f.guildLimit
	if totalLimit <= 0 {
		totalLimit = inactiveActivityTotalLimit
	}
	if guildLimit <= 0 {
		guildLimit = inactiveActivityGuildLimit
	}
	return f.used < totalLimit && (guild == nil || guild.used < guildLimit)
}

func (f *inactiveActivityFence) reserveCreditLocked(cell *inactiveActivityCell, guild *inactiveActivityGuild, guildID string) *inactiveActivityCredit {
	cell.epoch++
	cell.pending++
	guild.used++
	f.used++
	return &inactiveActivityCredit{cell: cell, guildID: guildID, crossed: cell.crossing(), policyEpoch: cell.policyEpoch}
}

func (cell *inactiveActivityCell) crossing() *inactiveActivityFinalization {
	if cell.finalizing != nil {
		return cell.finalizing
	}
	return cell.ambiguousClear
}

// resolveProvisionalGuild binds a worker-resolved guild without changing the
// admission bucket or asserting that the channel has a durable cleanup policy.
func (f *inactiveActivityFence) resolveProvisionalGuild(credit *inactiveActivityCredit, guildID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if credit == nil || credit.settled || guildID == "" {
		return false
	}
	cell := credit.cell
	if f.channels[cell.channelID] != cell || cell.guildID != "" && cell.guildID != guildID {
		return false
	}
	if cell.guildID == "" {
		cell.guildID = guildID
		cell.epoch++
	}
	return true
}

// confirmProvisionalPolicy verifies the original credit after guild resolution.
// Only direct, unseeded fixtures may adopt a worker-discovered policy.
func (f *inactiveActivityFence) confirmProvisionalPolicy(credit *inactiveActivityCredit, guildID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.confirmProvisionalPolicyLocked(credit, guildID)
}

func (f *inactiveActivityFence) confirmProvisionalPolicyLocked(credit *inactiveActivityCredit, guildID string) bool {
	if credit == nil || credit.settled || guildID == "" {
		return false
	}
	cell := credit.cell
	if f.channels[cell.channelID] != cell || cell.guildID != guildID || cell.policyEpoch != credit.policyEpoch || cell.policyIntentSlots() != 0 {
		return false
	}
	if !cell.registered && !f.startupInventorySeeded {
		f.registerCellLocked(cell, guildID)
		credit.policyEpoch = cell.policyEpoch
	}
	return true
}

func (cell *inactiveActivityCell) managedPolicy(guildID string) bool {
	return cell != nil && cell.registered && cell.guildID == guildID && !cell.policyProvisional
}

func (f *inactiveActivityFence) hasManagedPolicy(guildID, channelID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.channels[channelID].managedPolicy(guildID)
}

// A scoped read is not registration authority. Validate the cell and policy
// epoch from before the read, not from admission: setup can commit while any
// receipt is reading its policy, regardless of how the guild was resolved.
func (f *inactiveActivityFence) gatewayPolicyEligibility(credit *inactiveActivityCredit, guildID string, beforeRead inactiveActivitySnapshot) (eligible, retry bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gatewayPolicyEligibilityLocked(credit, guildID, beforeRead)
}

func (f *inactiveActivityFence) gatewayPolicyEligibilityLocked(credit *inactiveActivityCredit, guildID string, beforeRead inactiveActivitySnapshot) (eligible, retry bool) {
	cell := credit.cell
	if credit.settled || beforeRead.cell != cell || f.channels[cell.channelID] != cell || cell.guildID != "" && cell.guildID != guildID {
		return false, false
	}
	if cell.policyIntentSlots() != 0 {
		// Only wait on a command that still owns setup. Recovery needs
		// this credit returned before it can classify retained evidence.
		return false, cell.policyIntents != 0
	}
	managed := cell.managedPolicy(guildID)
	if cell.policyEpoch != beforeRead.policyEpoch || cell.retired != beforeRead.retired {
		return false, managed
	}
	return !f.startupInventorySeeded || managed, false
}

// crossedPolicyTransition ignores unrelated activity arriving while this
// credit was active. Only policy lifetime transitions require a resolved
// receipt to be retained for fresh classification.
func (f *inactiveActivityFence) crossedPolicyTransition(credit *inactiveActivityCredit) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	cell := credit.cell
	return f.channels[cell.channelID] == cell && (cell.policyEpoch != credit.policyEpoch || cell.policyIntentSlots() != 0)
}

// retain publishes an unresolved queued record before its credit is returned.
// Exact evidence survives adoption. An unregistered cell may retire on final
// settlement, so also preserve evidence in its existing registered guild.
func (f *inactiveActivityFence) retain(credit *inactiveActivityCredit, humanAt time.Time, repair bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if credit == nil || credit.settled || f.channels[credit.cell.channelID] != credit.cell || humanAt.IsZero() && !repair {
		return false
	}
	cell := credit.cell
	if !humanAt.IsZero() {
		humanAt = humanAt.UTC().Truncate(time.Microsecond)
	}
	cell.epoch++
	cell.retryDirtyAt = time.Time{}
	cell.exact.publish(humanAt, repair, credit.crossed)
	if !cell.registered {
		scope := credit.guildID
		if scope == "" {
			scope = cell.guildID
		}
		f.publishOverflowLocked(scope, humanAt, repair)
	}
	return true
}

// settle returns only this credit once its work is resolved. It never
// acknowledges overflow. If a provisional cell is relevant to a durable policy,
// adopt it with register before settling the last credit.
func (f *inactiveActivityFence) settle(credit *inactiveActivityCredit) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if credit == nil || f.channels[credit.cell.channelID] != credit.cell || credit.settled {
		return false
	}
	cell := credit.cell
	credit.settled = true
	cell.epoch++
	cell.pending--
	f.used--
	f.guilds[credit.guildID].used--
	f.pruneGuildLocked(credit.guildID)
	if !cell.registered && cell.pending == 0 {
		delete(f.channels, cell.channelID)
	} else if cell.registered {
		f.pruneRetiredInactivePolicyCellLocked(cell)
		f.pruneInactivePolicyCellLocked(cell)
	}
	return true
}

func (f *inactiveActivityFence) snapshot(channelID string) inactiveActivitySnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapshotLocked(f.channels[channelID])
}

// pin takes the snapshot and prevents registered-cell removal in one section.
func (f *inactiveActivityFence) pin(channelID string) (inactiveActivitySnapshot, *inactiveActivityPin) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cell := f.channels[channelID]
	if cell == nil || !cell.registered {
		return inactiveActivitySnapshot{}, nil
	}
	cell.pins++
	return f.snapshotLocked(cell), &inactiveActivityPin{cell: cell}
}

func (f *inactiveActivityFence) unpin(pin *inactiveActivityPin) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if pin != nil && pin.cell != nil && f.channels[pin.cell.channelID] == pin.cell {
		cell := pin.cell
		cell.pins--
		pin.cell = nil
		f.pruneInactivePolicyCellLocked(cell)
	}
}

// recheck compares identity and epochs, not cleanliness. Destructive callers
// require a clean snapshot and also recheck the owner and exact durable policy.
func (f *inactiveActivityFence) recheck(s inactiveActivitySnapshot) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.matchesLocked(s)
}

// acknowledge clears only the indicated evidence of an unchanged snapshot.
// Callers must first prove the receipt applied, covered, or irrelevant.
func (f *inactiveActivityFence) acknowledge(s inactiveActivitySnapshot, exact, overflow inactiveActivityMask) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.matchesLocked(s) || !s.registered || s.cell.finalizing != nil || s.policyTransition {
		return false
	}
	cell := s.cell
	changed := false
	if exact&inactiveActivityHuman != 0 && !s.exact.humanAt.IsZero() {
		cell.exact.humanAt = time.Time{}
		cell.exact.crossings.human = nil
		changed = true
	}
	if exact&inactiveActivityTimerRepair != 0 && s.exact.repair {
		cell.exact.repair = false
		cell.exact.crossings.repair = nil
		changed = true
	}
	guild := f.guilds[cell.guildID]
	if overflow&inactiveActivityHuman != 0 && !s.overflow.humanAt.IsZero() {
		cell.humanAck = guild.overflow.humanEpoch
		cell.guildCrossings.human = nil
		changed = true
	}
	if overflow&inactiveActivityTimerRepair != 0 && s.overflow.repair {
		cell.repairAck = guild.overflow.repairEpoch
		cell.guildCrossings.repair = nil
		changed = true
	}
	if changed {
		cell.epoch++
	}
	f.pruneInactivePolicyCellLocked(cell)
	return true
}

// beginFinalization acquires the token only for the same clean witness. The
// caller checks task ownership, cancellation and the fresh SQL policy before
// begin, and performs the CAS outside both locks.
func (f *inactiveActivityFence) beginFinalization(s inactiveActivitySnapshot, expected models.Channel) *inactiveActivityFinalization {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !s.clean() || !f.matchesLocked(s) || expected.ChannelID != s.cell.channelID || expected.GuildID != s.guildID {
		return nil
	}
	expected.LastActivity = copyInactiveActivityTime(expected.LastActivity)
	expected.DeniedRetryAt = copyInactiveActivityTime(expected.DeniedRetryAt)
	expected.PermissionSuspendedAt = copyInactiveActivityTime(expected.PermissionSuspendedAt)
	token := &inactiveActivityFinalization{cell: s.cell, expected: expected, done: make(chan struct{})}
	s.cell.finalizing = token
	s.cell.history.captureFinalizationLocked(token)
	s.cell.epoch++
	return token
}

// completeFinalization publishes the SQL result even for a miss or ambiguous
// error. Crossed evidence survives until its owner settles or acknowledges it.
func (f *inactiveActivityFence) completeFinalization(token *inactiveActivityFinalization, cleared bool, err error) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if token == nil || f.channels[token.cell.channelID] != token.cell || token.cell.finalizing != token {
		return false
	}
	cell := token.cell
	// Overflow arriving during this token is tracked per channel without
	// walking all finalizing channels on every refused event.
	cell.guildCrossings = f.overflowLocked(cell).crossings
	cell.finalizing = nil
	cell.epoch++
	token.cleared, token.err = cleared, err
	prior := cell.ambiguousClear
	token.ambiguous = !cleared && (err != nil || prior != nil && sameInactiveActivityArm(prior.expected, token.expected))
	switch {
	case token.ambiguous:
		cell.ambiguousClear = token
	case cleared:
		cell.ambiguousClear = nil
	}
	close(token.done)
	return true
}

func (f *inactiveActivityFence) snapshotLocked(cell *inactiveActivityCell) inactiveActivitySnapshot {
	if cell == nil {
		return inactiveActivitySnapshot{}
	}
	s := inactiveActivitySnapshot{
		cell: cell, guildID: cell.guildID, epoch: cell.epoch, policyEpoch: cell.policyEpoch, ready: f.ready, registered: cell.registered,
		pending: cell.pending, exact: cell.exact, finalizing: cell.finalizing, recoveryBlock: cell.recoveryBlock,
		policyTransition: cell.policyIntentSlots() != 0, retired: cell.retired,
	}
	if cell.registered {
		s.guildEpoch = f.guilds[cell.guildID].overflow.epoch
		s.overflow = f.overflowLocked(cell)
	}
	return s
}

func (f *inactiveActivityFence) matchesLocked(s inactiveActivitySnapshot) bool {
	cell := s.cell
	if cell == nil || f.channels[cell.channelID] != cell || cell.epoch != s.epoch || f.ready != s.ready {
		return false
	}
	return !cell.registered || f.guilds[cell.guildID].overflow.epoch == s.guildEpoch
}

func (f *inactiveActivityFence) overflowLocked(cell *inactiveActivityCell) inactiveActivityEvidence {
	guild := f.guilds[cell.guildID]
	var e inactiveActivityEvidence
	if guild.overflow.humanEpoch != cell.humanAck {
		e.humanAt = guild.overflow.humanAt
		e.crossings.human = cell.guildCrossings.human
		if token := cell.crossing(); token != nil {
			e.crossings.human = token
		}
	}
	if guild.overflow.repairEpoch != cell.repairAck {
		e.repair = true
		e.crossings.repair = cell.guildCrossings.repair
		if cell.finalizing != nil {
			e.crossings.repair = cell.finalizing
		}
	}
	return e
}

func (o *inactiveActivityOverflow) publish(humanAt time.Time, repair bool) {
	if humanAt.IsZero() && !repair {
		return
	}
	o.epoch++
	if !humanAt.IsZero() {
		o.humanEpoch = o.epoch
		if humanAt.After(o.humanAt) {
			o.humanAt = humanAt
		}
	}
	if repair {
		o.repairEpoch = o.epoch
	}
}

func (f *inactiveActivityFence) newCellLocked(guildID, channelID string) *inactiveActivityCell {
	if f.channels == nil {
		f.channels = make(map[string]*inactiveActivityCell)
	}
	cell := &inactiveActivityCell{channelID: channelID, guildID: guildID}
	f.channels[channelID] = cell
	return cell
}

func (f *inactiveActivityFence) guildLocked(guildID string) *inactiveActivityGuild {
	if f.guilds == nil {
		f.guilds = make(map[string]*inactiveActivityGuild)
	}
	guild := f.guilds[guildID]
	if guild == nil {
		guild = &inactiveActivityGuild{}
		f.guilds[guildID] = guild
	}
	return guild
}

func (f *inactiveActivityFence) publishOverflowLocked(guildID string, humanAt time.Time, repair bool) {
	// Refusals do not allocate new scope. Setup registers before reading its
	// baseline, so its in-flight policy also belongs to this population.
	if guild := f.guilds[guildID]; guild != nil && guild.registered != 0 {
		guild.overflow.publish(humanAt, repair)
	}
}

func (f *inactiveActivityFence) pruneGuildLocked(guildID string) {
	guild := f.guilds[guildID]
	if guild.registered == 0 {
		if guild.used == 0 {
			delete(f.guilds, guildID)
		} else {
			// Credits keep their admission bucket, not the retired policy's evidence.
			guild.overflow = inactiveActivityOverflow{}
		}
	}
}

func sameInactiveActivityArm(a, b models.Channel) bool {
	return a.GuildID == b.GuildID && a.ChannelID == b.ChannelID && a.PolicyRevision == b.PolicyRevision &&
		a.ConfigGeneration == b.ConfigGeneration && a.Interval == b.Interval && timestampsEqual(a.LastActivity, b.LastActivity)
}

func copyInactiveActivityTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}
