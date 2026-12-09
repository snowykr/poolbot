package bot

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/models"
)

func TestInactiveActivityFenceStartupKeepsSeededPoliciesBeforeRestore(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
	fence := newInactiveActivityFence(1, 1)
	b.inactiveActivity = fence
	now := time.Unix(100, 0).UTC()
	if !fence.register("g1", "timer") || !fence.register("g2", "held") {
		t.Fatal("failed to seed startup policies")
	}
	fence.startupInventorySeeded = true
	credit := fence.admit("g2", "holder", now, false)
	if credit == nil || fence.admit("", "held", now, true) != nil {
		t.Fatal("failed to refuse the guild-less receipt on the seeded policy")
	}
	t.Cleanup(func() { fence.settle(credit) })
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "g1", ChannelID: "timer", Enabled: true, Option: CleanupModeTimer, Interval: 600},
			{GuildID: "g2", ChannelID: "held", Enabled: true, Option: CleanupModeInactive, Interval: 600, PermissionSuspendedAt: &now},
			{GuildID: "g2", ChannelID: "invalid", Enabled: true, Option: "unsupported", Interval: 600},
		}, nil
	}
	launches := 0
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
		launches++
		if guildID != "g1" || channelID != "timer" {
			t.Fatalf("unexpected restore target %s/%s", guildID, channelID)
		}
		if s := fence.snapshot("timer"); !s.clean() {
			t.Fatalf("unrelated timer was not registered and clean at first restore: %+v", s)
		}
		if s := fence.snapshot("held"); !s.registered || !s.ready || !s.exact.humanAt.Equal(now) || !s.exact.repair || !s.overflow.clean() {
			t.Fatalf("held policy lost exact guild-less evidence at first restore: %+v", s)
		}
		if fence.snapshot("invalid").registered {
			t.Fatal("invalid row was registered")
		}
	}
	if err := b.loadPersistentData(); err != nil || launches != 1 {
		t.Fatalf("loadPersistentData: err=%v timer launches=%d", err, launches)
	}
}

func TestInactiveActivityFenceReconcilesDirtyChannelsWithinAdmissionLimits(t *testing.T) {
	fence := newInactiveActivityFence(2, 1)
	fence.register("a", "a1")
	fence.register("a", "a2")
	fence.register("b", "b1")
	fence.finishRegistration()
	at := time.Unix(100, 0).UTC()
	first := fence.admit("a", "a1", at, true)
	second := fence.admit("b", "b1", at, true)
	if first == nil || second == nil || fence.admit("a", "a2", at, true) != nil || fence.admit("b", "b1", at, true) != nil {
		t.Fatal("failed to saturate both guilds")
	}
	if _, credit, _ := fence.claimDirty(at); credit != nil {
		t.Fatal("reconciliation bypassed total cap")
	}
	fence.settle(second)
	s, credit, _ := fence.claimDirty(at)
	if credit == nil || s.guildID != "b" || !s.exact.repair || !s.exact.humanAt.Equal(at) {
		t.Fatalf("full guild prevented independent dirty work: %+v", s)
	}
	if _, duplicate, _ := fence.claimDirty(at); duplicate != nil {
		t.Fatal("dirty work duplicated or exceeded credit")
	}
	fence.settle(credit)
	s, credit, _ = fence.claimDirty(at)
	if credit == nil || s.guildID != "b" || !s.exact.repair {
		t.Fatalf("settlement erased unacknowledged evidence: %+v", s)
	}
	if !fence.acknowledge(s, inactiveActivityHuman|inactiveActivityTimerRepair, 0) {
		t.Fatal("resolved exact witness could not be acknowledged")
	}
	fence.settle(credit)
	fence.settle(first)
	s, credit, _ = fence.claimDirty(at)
	if credit == nil || s.guildID != "a" || s.cell.channelID != "a2" || !s.exact.repair {
		t.Fatalf("released capacity did not admit the remaining guild: %+v", s)
	}
	fence.settle(credit)
}

func TestInactiveActivityFenceDirtyRetryFreesCreditAndResamplesNewOverflow(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.register("g", "target")
	fence.finishRegistration()
	at := time.Unix(500, 0).UTC()
	other := fence.admit("g", "other", at, true)
	if other == nil || fence.admit("g", "target", at, true) != nil {
		t.Fatal("failed to create dirty evidence")
	}
	fence.settle(other)
	s, dirty, _ := fence.claimDirty(at)
	until := at.Add(time.Minute)
	if dirty == nil || !fence.deferDirty(s, until) || !fence.settle(dirty) {
		t.Fatal("failed to defer dirty evidence and free its credit")
	}
	if _, credit, next := fence.claimDirty(at); credit != nil || !next.Equal(until) {
		t.Fatalf("deferred witness admitted early: %v, retry at %v", credit, next)
	}
	other = fence.admit("g", "other", at, true)
	if other == nil || fence.admit("g", "uncovered", at.Add(time.Second), true) != nil {
		t.Fatal("deferred reconciliation held a credit or failed to capture overflow")
	}
	fence.settle(other)
	s, dirty, _ = fence.claimDirty(at)
	if dirty == nil || !s.exact.humanAt.Equal(at) || !s.overflow.humanAt.Equal(at.Add(time.Second)) {
		t.Fatalf("new overflow did not supersede retry delay: %+v", s)
	}
	fence.settle(dirty)
}

func TestInactiveActivityFenceSaturationScope(t *testing.T) {
	f := newInactiveActivityFence(2, 1)
	f.register("guild", "exact")
	f.register("guild", "sibling")
	f.register("other", "unrelated")
	f.finishRegistration()

	now := time.Unix(100, 123456789).UTC()
	want := now.Truncate(time.Microsecond)
	sibling := f.snapshot("sibling")
	unrelated := f.snapshot("unrelated")
	credit := f.admit("guild", "exact", now, true)
	if credit == nil {
		t.Fatal("first credit refused")
	}
	if f.admit("", "exact", now, false) != nil || f.admit("guild", "exact", now.Add(-time.Second), true) != nil {
		t.Fatal("known channel bypassed quota")
	}
	exact := f.snapshot("exact")
	if !exact.exact.humanAt.Equal(want) || !exact.exact.repair || exact.clean() {
		t.Fatalf("exact receipt not fenced: %+v", exact)
	}
	if !sibling.clean() || !f.recheck(sibling) {
		t.Fatal("known-channel saturation fenced a sibling")
	}
	if f.admit("guild", "unregistered", now, true) != nil || f.recheck(sibling) {
		t.Fatal("unknown channel did not publish guild overflow")
	}
	sibling = f.snapshot("sibling")
	if sibling.clean() || !sibling.overflow.humanAt.Equal(want) || !sibling.overflow.repair {
		t.Fatalf("guild overflow missing: %+v", sibling)
	}
	// An acknowledgement covers only the sampled channel, not its guild peers.
	if !f.acknowledge(sibling, 0, inactiveActivityHuman|inactiveActivityTimerRepair) || !f.snapshot("sibling").clean() || f.snapshot("exact").overflow.clean() {
		t.Fatal("guild acknowledgement was not channel-scoped")
	}
	if !f.recheck(unrelated) || !f.snapshot("unrelated").clean() {
		t.Fatal("guild overflow fenced a different guild")
	}
	other := f.admit("other", "unrelated", now, false)
	if other == nil {
		t.Fatal("one guild exhausted another guild's credit")
	}
	for i := 0; i < 32; i++ {
		id := strconv.Itoa(i)
		if f.admit(id, id, now, true) != nil {
			t.Fatal("global quota bypassed")
		}
	}
	if len(f.channels) != 3 || len(f.guilds) != 2 {
		t.Fatalf("rejected unknown events grew registry: %d channels, %d guilds", len(f.channels), len(f.guilds))
	}
}

func TestInactiveActivityFenceSettlementPreservesNewerReceipts(t *testing.T) {
	f := newInactiveActivityFence(1, 1)
	f.register("guild", "channel")
	f.finishRegistration()
	now := time.Unix(100, 0).UTC()
	credit := f.admit("guild", "channel", now, false)
	if credit == nil {
		t.Fatal("first credit refused")
	}
	f.admit("guild", "channel", now, true)
	f.admit("guild", "unknown", now, true)
	stale := f.snapshot("channel")
	all := inactiveActivityHuman | inactiveActivityTimerRepair
	// Even an older later-arriving receipt can require another repair pass.
	f.admit("guild", "channel", now.Add(-time.Second), true)
	if f.acknowledge(stale, all, 0) {
		t.Fatal("stale acknowledgement consumed a later exact receipt")
	}
	stale = f.snapshot("channel")
	f.admit("guild", "unknown", now.Add(time.Second), false)
	if f.acknowledge(stale, 0, all) {
		t.Fatal("stale acknowledgement consumed later guild overflow")
	}
	if !f.settle(credit) || f.settle(credit) {
		t.Fatal("settlement did not return exactly one credit")
	}
	current := f.snapshot("channel")
	if current.pending != 0 || !current.exact.humanAt.Equal(now) || !current.exact.repair ||
		!current.overflow.humanAt.Equal(now.Add(time.Second)) || !current.overflow.repair {
		t.Fatalf("settlement modified pending evidence: %+v", current)
	}
	if !f.acknowledge(current, inactiveActivityHuman, inactiveActivityTimerRepair) {
		t.Fatal("current selective acknowledgement refused")
	}
	current = f.snapshot("channel")
	if !current.exact.humanAt.IsZero() || !current.exact.repair || current.overflow.humanAt.IsZero() || current.overflow.repair {
		t.Fatalf("human and timer evidence were not independent: %+v", current)
	}
	if !f.acknowledge(current, inactiveActivityTimerRepair, inactiveActivityHuman) || !f.snapshot("channel").clean() {
		t.Fatal("last evidence did not settle")
	}
}

func TestInactiveActivityFenceWitnessDetectsWorkAndCellABA(t *testing.T) {
	f := newInactiveActivityFence(1, 1)
	f.register("guild", "channel")
	f.finishRegistration()
	old, pin := f.pin("channel")
	if pin == nil || !old.clean() || f.unregister("guild", "channel") {
		t.Fatal("pin did not protect clean registration")
	}
	f.unpin(pin)
	f.unpin(pin)
	credit := f.admit("guild", "channel", time.Unix(100, 0), false)
	if credit == nil || f.unregister("guild", "channel") || !f.settle(credit) {
		t.Fatal("pending credit did not protect registration")
	}
	policy := models.Channel{GuildID: "guild", ChannelID: "channel"}
	if !f.snapshot("channel").clean() || f.recheck(old) || f.beginFinalization(old, policy) != nil {
		t.Fatal("admission followed by settlement validated a pre-read witness")
	}
	if !f.unregister("guild", "channel") || !f.register("guild", "channel") {
		t.Fatal("idle configured channel could not be replaced")
	}
	current := f.snapshot("channel")
	if current.epoch != old.epoch || !current.clean() || f.recheck(old) || f.beginFinalization(old, policy) != nil {
		t.Fatal("recreated cell was not distinguished from the same-epoch original")
	}
}

func TestInactiveActivityFenceFinalizationCrossings(t *testing.T) {
	f := newInactiveActivityFence(1, 1)
	f.register("guild", "one")
	f.register("guild", "two")
	f.register("guild", "idle")
	f.finishRegistration()
	now := time.Unix(100, 0).UTC()
	oldArm := now
	policy := models.Channel{
		GuildID: "guild", ChannelID: "one", Enabled: true, Option: "inactive", Interval: 60,
		ConfigGeneration: 8, PolicyRevision: 3, LastActivity: &oldArm,
	}
	one := f.beginFinalization(f.snapshot("one"), policy)
	policy.ChannelID = "two"
	two := f.beginFinalization(f.snapshot("two"), policy)
	if one == nil || two == nil || f.unregister("guild", "one") || f.beginFinalization(f.snapshot("two"), policy) != nil {
		t.Fatal("finalization did not protect registration or exclude a second owner")
	}
	oldArm = now.Add(time.Second)
	credit := f.admit("guild", "one", now, false)
	f.admit("", "two", now, true)
	f.admit("guild", "unknown", now, true)
	if credit == nil || credit.crossed != one {
		t.Fatal("admitted receipt did not capture its token")
	}
	select {
	case <-one.done:
		t.Fatal("waiters signaled before completion")
	default:
	}
	whileActive := f.snapshot("two")
	if whileActive.exact.crossings.human != two || whileActive.overflow.crossings.human != two || f.acknowledge(whileActive, inactiveActivityHuman, inactiveActivityHuman) {
		t.Fatal("in-flight finalization did not protect crossed evidence")
	}
	ambiguous := errors.New("ambiguous SQL outcome")
	if !f.completeFinalization(two, false, ambiguous) || !f.completeFinalization(one, true, nil) || f.completeFinalization(two, true, nil) {
		t.Fatal("finalization did not complete each active token exactly once")
	}
	select {
	case <-one.done:
		if !one.cleared || one.err != nil || one.expected.ChannelID != "one" ||
			one.expected.LastActivity == nil || !one.expected.LastActivity.Equal(now) {
			t.Fatalf("waiter saw wrong finalized outcome or expected row: %+v", one)
		}
	default:
		t.Fatal("successful clear did not signal waiters")
	}
	select {
	case <-two.done:
		if two.cleared || !errors.Is(two.err, ambiguous) {
			t.Fatalf("waiter did not get ambiguous outcome: %+v", two)
		}
	default:
		t.Fatal("ambiguous clear did not signal waiters")
	}
	first, second, idle := f.snapshot("one"), f.snapshot("two"), f.snapshot("idle")
	if first.overflow.crossings.human != one || second.overflow.crossings.human != two ||
		first.overflow.crossings.repair != one || second.overflow.crossings.repair != two ||
		second.exact.crossings.human != two || second.exact.crossings.repair != two || idle.overflow.crossings.human != nil ||
		first.clean() || second.clean() || idle.clean() {
		t.Fatal("completion lost or shared channel-specific token witnesses")
	}
}

func TestInactiveActivityFenceProtectsLateReceiptsAfterAmbiguousClear(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.register("g", "target")
	fence.finishRegistration()
	at := time.Unix(100, 0).UTC()
	policy := models.Channel{GuildID: "g", ChannelID: "target", LastActivity: &at, PolicyRevision: 2, ConfigGeneration: 5}
	first := fence.beginFinalization(fence.snapshot("target"), policy)
	if first == nil || !fence.completeFinalization(first, false, errors.New("uncertain commit")) {
		t.Fatal("failed to create ambiguous clear")
	}
	late := fence.admit("g", "target", at, true)
	if late == nil || late.crossed != first {
		t.Fatal("equal-time receipt after token completion lost old-arm protection")
	}
	fence.settle(late)
	second := fence.beginFinalization(fence.snapshot("target"), policy)
	if second == nil || !fence.completeFinalization(second, false, nil) || !second.ambiguous {
		t.Fatal("a later CAS miss erased the first clear's ambiguity")
	}
	other := fence.admit("g", "other", at, true)
	if other == nil || fence.admit("g", "target", at, true) != nil {
		t.Fatal("failed to saturate late receipt")
	}
	if s := fence.snapshot("target"); s.exact.crossings.human != second || s.clean() {
		t.Fatalf("saturated receipt did not inherit clear ambiguity: %+v", s)
	}
}

func TestInactiveActivityFenceRetainsUnresolvedCreditBeforeSettlement(t *testing.T) {
	fence := newInactiveActivityFence(1, 1)
	fence.register("g", "target")
	fence.finishRegistration()
	at := time.Unix(100, 0).UTC()
	credit := fence.admit("g", "target", at, true)
	if credit == nil || !fence.retain(credit, at, true) || !fence.settle(credit) {
		t.Fatal("failed to hand off unresolved work before returning credit")
	}
	if fence.retain(credit, at.Add(time.Second), true) {
		t.Fatal("settled credit still published evidence")
	}
	s, recovery, _ := fence.claimDirty(at)
	if recovery == nil || !s.exact.humanAt.Equal(at) || !s.exact.repair {
		t.Fatalf("settlement lost unresolved receipt: %+v", s)
	}
	fence.settle(recovery)
}

func TestInactiveActivityFenceProvisionalConfirmationPreservesQuotaAndRejectsCrossedPolicy(t *testing.T) {
	fence := newInactiveActivityFence(3, 1)
	fence.finishRegistration()
	at := time.Unix(100, 0).UTC()
	credit := fence.admit("", "target", at, true)
	if credit == nil || !fence.resolveProvisionalGuild(credit, "g") || fence.resolveProvisionalGuild(credit, "wrong") {
		t.Fatal("failed to bind provisional scope once")
	}
	if !fence.confirmProvisionalPolicy(credit, "g") || fence.crossedPolicyTransition(credit) || fence.admit("", "different", at, true) != nil {
		t.Fatal("adoption changed the original quota or invalidated its own receipt")
	}
	if !fence.settle(credit) || !fence.snapshot("target").clean() {
		t.Fatal("confirmed policy did not remain registered after settlement")
	}

	stale := fence.admit("", "changing", at, true)
	if stale == nil || !fence.resolveProvisionalGuild(stale, "g") {
		t.Fatal("failed to admit another provisional receipt")
	}
	intent := fence.beginInactivePolicyIntent("g", "changing", 0)
	if intent == nil || !fence.finishInactivePolicyIntent(intent, inactiveActivityPolicyCommitted, true) {
		t.Fatal("failed to cross the provisional receipt with a policy change")
	}
	if fence.confirmProvisionalPolicy(stale, "g") || !fence.crossedPolicyTransition(stale) {
		t.Fatal("a prior read confirmed policy across a completed replacement")
	}
	if !fence.retain(stale, at, true) || !fence.settle(stale) || !fence.snapshot("changing").exact.humanAt.Equal(at) {
		t.Fatal("crossed receipt did not survive for fresh classification")
	}
}

func TestInactiveActivityFenceStartupKnownGuildOverflowStaysScoped(t *testing.T) {
	f := newInactiveActivityFence(2, 1)
	at := time.Unix(100, 0).UTC()
	f.register("a", "target")
	f.register("b", "unrelated")
	held := f.admit("a", "held", at, false)
	if held == nil || f.admit("a", "uncovered", at, true) != nil {
		t.Fatal("failed to saturate guild a with global credit still available")
	}
	if _, credit, _ := f.claimDirty(at); credit != nil {
		t.Fatal("startup recovered evidence before READY")
	}
	f.finishRegistration()
	if s := f.snapshot("target"); s.clean() || !s.exact.clean() || !s.overflow.humanAt.Equal(at) || !s.overflow.repair {
		t.Fatalf("known-guild startup receipt did not dirty its own guild: %+v", s)
	}
	if s := f.snapshot("unrelated"); !s.clean() {
		t.Fatalf("known-guild startup receipt fenced another guild: %+v", s)
	}
	if f.admit("a", "another", at, false) != nil || !f.settle(held) {
		t.Fatal("startup changed the held receipt's original quota bucket")
	}
	s, credit, _ := f.claimDirty(at)
	if credit == nil || s.cell.channelID != "target" || !s.overflow.humanAt.Equal(at) || !s.overflow.repair || !f.settle(credit) {
		t.Fatalf("same-guild evidence was not recoverable after READY: %+v", s)
	}
}

func TestInactiveActivityFenceStartupRetainedReceiptUsesKnownCreditGuild(t *testing.T) {
	f := newInactiveActivityFence(2, 1)
	at := time.Unix(100, 0).UTC()
	f.register("a", "target")
	f.register("b", "unrelated")
	provisional := f.admit("", "provisional", at, false)
	known := f.admit("a", "provisional", at, true)
	if provisional == nil || known == nil || !f.retain(known, at, true) || !f.settle(known) || !f.settle(provisional) {
		t.Fatal("could not retain known-guild receipt on an unresolved provisional cell")
	}
	if _, credit, _ := f.claimDirty(at); credit != nil {
		t.Fatal("retained evidence was recoverable before READY despite released credits")
	}
	f.finishRegistration()
	if s := f.snapshot("target"); !s.overflow.humanAt.Equal(at) || !s.overflow.repair {
		t.Fatalf("retained known-guild receipt lost its scope: %+v", s)
	}
	if s := f.snapshot("unrelated"); !s.clean() {
		t.Fatalf("retained known-guild receipt fenced another guild: %+v", s)
	}
}

func TestInactiveActivityFenceStartupUnknownGuildRefusalsDoNotCreateScope(t *testing.T) {
	f := newInactiveActivityFence(1, 1)
	at := time.Unix(100, 0).UTC()
	f.register("a", "target-a")
	f.register("b", "target-b")
	held := f.admit("holder", "held", at, false)
	if held == nil || f.admit("a", "uncovered", at, false) != nil || f.admit("a", "uncovered", time.Time{}, true) != nil {
		t.Fatal("failed to refuse guild a's human and timer receipts at total capacity")
	}
	// Exceed both the old exact staging capacity and the old hash spill width.
	newer := at.Add(time.Minute)
	for i := range 1024 {
		id := strconv.Itoa(i)
		if f.admit(id, id, newer, true) != nil {
			t.Fatalf("unknown guild %s bypassed the total cap", id)
		}
	}
	if f.admit("", "ambiguous", newer, true) != nil || f.admit("holder", "quota-only", newer, true) != nil {
		t.Fatal("ambiguous or quota-only scope bypassed the total cap")
	}
	if len(f.guilds) != 3 || len(f.channels) != 3 || f.used != 1 {
		t.Fatalf("refused IDs grew the admission registry: %d guilds, %d cells, %d credits", len(f.guilds), len(f.channels), f.used)
	}
	if !f.settle(held) || f.guilds["holder"] != nil {
		t.Fatal("quota-only bucket survived settlement")
	}
	// A policy first configured after these refusals must not inherit them.
	lateGuilds := []string{"999", "holder"}
	for _, id := range lateGuilds {
		if !f.finishInactivePolicyIntent(f.beginInactivePolicyIntent(id, id, 0), inactiveActivityPolicyCommitted, true) {
			t.Fatalf("could not establish a new policy in guild %s", id)
		}
	}
	f.finishRegistration()
	if s := f.snapshot("target-a"); !s.exact.clean() || !s.overflow.humanAt.Equal(at) || !s.overflow.repair {
		t.Fatalf("guild a lost its evidence or inherited an unrelated watermark: %+v", s)
	}
	if s := f.snapshot("target-b"); !s.clean() {
		t.Fatalf("arbitrary guild refusals fenced guild b: %+v", s)
	}
	for _, id := range lateGuilds {
		if s := f.snapshot(id); !s.clean() {
			t.Fatalf("new policy in guild %s inherited detached overflow: %+v", id, s)
		}
	}
}

func TestInactiveActivityFenceStartupPreservesRefusalDuringPolicyIntent(t *testing.T) {
	f := newInactiveActivityFence(1, 1)
	at := time.Unix(100, 0).UTC()
	f.register("b", "unrelated")
	held := f.admit("b", "held", at, false)
	intent := f.beginInactivePolicyIntent("a", "new-policy", 0)
	if held == nil || intent == nil || f.admit("", "new-policy", at, true) != nil || f.admit("a", "uncovered", at, true) != nil {
		t.Fatal("failed to refuse receipts after policy registration and before its baseline")
	}
	f.finishRegistration()
	if !f.finishInactivePolicyIntent(intent, inactiveActivityPolicyCommitted, true) || !f.settle(held) {
		t.Fatal("could not commit the in-flight policy and release held credit")
	}
	s, credit, _ := f.claimDirty(at)
	if credit == nil || s.cell.channelID != "new-policy" || !s.exact.humanAt.Equal(at) || !s.exact.repair ||
		!s.overflow.humanAt.Equal(at) || !s.overflow.repair || !f.settle(credit) {
		t.Fatalf("committing the new policy lost exact or same-guild receipts: %+v", s)
	}
	if s := f.snapshot("unrelated"); !s.clean() {
		t.Fatalf("in-flight policy refusal fenced another guild: %+v", s)
	}
}

func TestInactiveActivityFenceAdoptsProvisionalWithoutDetachedOverflow(t *testing.T) {
	f := newInactiveActivityFence(2, 1)
	now := time.Unix(100, 0).UTC()
	credit := f.admit("", "adopted", now, false)
	if credit == nil || f.admit("", "adopted", now.Add(time.Second), false) != nil || f.admit("", "overflow", now, true) != nil {
		t.Fatal("provisional admission did not obey empty-guild quota")
	}
	provisional := f.snapshot("adopted")
	if !f.register("guild", "adopted") || !f.register("guild", "sibling") || f.recheck(provisional) {
		t.Fatal("provisional adoption did not invalidate its original witness")
	}
	adopted := f.snapshot("adopted")
	if adopted.cell != provisional.cell || adopted.guildID != "guild" || adopted.pending != 1 ||
		!adopted.exact.humanAt.Equal(now.Add(time.Second)) || adopted.clean() {
		t.Fatalf("adoption lost pending work: %+v", adopted)
	}
	f.finishRegistration()
	sibling := f.snapshot("sibling")
	if !sibling.clean() {
		t.Fatalf("provisional refusal without known scope fenced a sibling: %+v", sibling)
	}
	f.finishRegistration()
	if !f.recheck(sibling) || !f.settle(credit) || f.guilds[""] != nil || f.snapshot("adopted").pending != 0 {
		t.Fatal("initial registration repeated or provisional credit was not reclaimed")
	}
}

func TestInactiveActivityFenceDefaultCredits(t *testing.T) {
	var f inactiveActivityFence
	f.finishRegistration()
	now := time.Unix(100, 0).UTC()
	var credits []*inactiveActivityCredit
	for guild := 0; guild < 8; guild++ {
		var guildID string // Include the provisional bucket in the global limit.
		if guild != 0 {
			guildID = strconv.Itoa(guild)
		}
		for range 16 {
			credit := f.admit(guildID, strconv.Itoa(len(credits)+1), now, false)
			if credit == nil {
				t.Fatalf("default quota refused guild %q at total %d", guildID, len(credits))
			}
			credits = append(credits, credit)
		}
		if f.admit(guildID, "excess", now, false) != nil {
			t.Fatalf("default per-guild quota exceeded for %q", guildID)
		}
	}
	if f.admit("new", "excess", now, false) != nil {
		t.Fatal("default global quota exceeded")
	}
	for _, credit := range credits {
		if !f.settle(credit) {
			t.Fatal("credit not returned")
		}
	}
	if f.used != 0 || len(f.channels) != 0 || len(f.guilds) != 0 {
		t.Fatalf("settlement leaked quota or provisional state: %d credits, %d channels, %d guilds", f.used, len(f.channels), len(f.guilds))
	}
}
