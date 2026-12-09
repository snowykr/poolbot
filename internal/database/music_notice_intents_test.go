package database

import (
	"context"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestPostgresMusicNoticeIntentClaimAndLeaseFencing(t *testing.T) {
	db := newMusicNoticeIntentTestDatabase(t)
	ctx := t.Context()
	generation := setMusicNoticeTestChannel(t, db, "guild", "original")
	beforeArm := queryDatabaseClock(t, db.DB())
	armMusicNoticeTestIntent(t, db, "guild", "original", "marker", generation, true)
	afterArm := queryDatabaseClock(t, db.DB())
	armMusicNoticeTestIntent(t, db, "guild", "original", "marker", generation, false)
	claimMusicNoticeTestIntent(t, db, "guild", "") // Not ready just after arming.
	var armedAt, availableAt time.Time
	if err := db.DB().QueryRow(`SELECT armed_at, available_at FROM music_notice_intents WHERE marker = 'marker'`).Scan(&armedAt, &availableAt); err != nil {
		t.Fatal(err)
	}
	if !availableAt.Equal(armedAt.Add(musicNoticeIntentInitialDelay)) {
		t.Fatalf("arm schedule = %v; want %v", availableAt, armedAt.Add(musicNoticeIntentInitialDelay))
	}
	if got := queryMessageExpiryByMessageID(t, db.DB(), "discord-message"); got != nil {
		t.Fatalf("arm unexpectedly queued an expiry: %+v", got)
	}

	setMusicNoticeTestDue(t, db, "marker")
	beforeClaim := queryDatabaseClock(t, db.DB())
	first := claimMusicNoticeTestIntent(t, db, "guild", "marker")
	afterClaim := queryDatabaseClock(t, db.DB())
	if first.GuildID != "guild" || first.ChannelID != "original" || first.BotUserID != "bot" ||
		first.ConfigGeneration != generation || first.Attempts != 1 || first.BeforeMessageID != "" || first.LeaseToken == "" {
		t.Fatalf("unexpected first claim: %+v", first)
	}
	assertTimeBetween(t, first.ArmedAt, beforeArm, afterArm)
	// The stored lease outlasts the bot's 10-second musicNoticeRecoveryBudget by 5 seconds.
	const wantLease = 15 * time.Second
	assertTimeBetween(t, first.LeaseUntil, beforeClaim.Add(wantLease), afterClaim.Add(wantLease))
	claimMusicNoticeTestIntent(t, db, "guild", "") // A live lease is not claimable.

	if ok, err := db.AbandonMusicNoticeIntent(ctx, first.Marker); err != nil || ok {
		t.Fatalf("abandon while leased = %v, %v; want false, nil", ok, err)
	}
	created := first.ArmedAt.Truncate(time.Millisecond)
	promoteMusicNoticeTestIntent(t, db, first.Marker, "", "discord-message", created, false)
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, first.Marker, first.LeaseToken, "page-tail", time.Hour, func() bool { return true }); err != nil || !ok {
		t.Fatalf("reschedule = %v, %v; want true, nil", ok, err)
	}
	claimMusicNoticeTestIntent(t, db, "guild", "") // Delayed, despite release of the lease.
	setMusicNoticeTestDue(t, db, first.Marker)
	second := claimMusicNoticeTestIntent(t, db, "guild", first.Marker)
	if second.Attempts != 2 || second.BeforeMessageID != "page-tail" || second.LeaseToken == first.LeaseToken {
		t.Fatalf("reclaimed intent lost scan progress or reused token: %+v", second)
	}

	claimMusicNoticeTestIntent(t, db, "guild", "") // Still unavailable until the persisted lease expires.
	if _, err := db.DB().Exec(`UPDATE music_notice_intents SET lease_until = clock_timestamp() WHERE marker = $1`, second.Marker); err != nil {
		t.Fatal(err)
	}
	// Expired ownership is fenced even before another worker replaces the token.
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, second.Marker, second.LeaseToken, "stale", 0, func() bool { return true }); err != nil || ok {
		t.Fatalf("expired reschedule = %v, %v; want false, nil", ok, err)
	}
	promoteMusicNoticeTestIntent(t, db, second.Marker, second.LeaseToken, "discord-message", created, false)
	third := claimMusicNoticeTestIntent(t, db, "guild", first.Marker)
	if third.Attempts != 3 || third.BeforeMessageID != "page-tail" || third.LeaseToken == second.LeaseToken {
		t.Fatalf("expired lease takeover lost scan progress or reused token: %+v", third)
	}
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, second.Marker, second.LeaseToken, "stale", 0, func() bool { return true }); err != nil || ok {
		t.Fatalf("superseded reschedule = %v, %v; want false, nil", ok, err)
	}
	promoteMusicNoticeTestIntent(t, db, second.Marker, second.LeaseToken, "discord-message", created, false)
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, third.Marker, third.LeaseToken, "", 0, func() bool { return true }); err != nil || !ok {
		t.Fatalf("reset cursor = %v, %v; want true, nil", ok, err)
	}
	fourth := claimMusicNoticeTestIntent(t, db, "guild", first.Marker)
	if fourth.BeforeMessageID != "" || fourth.Attempts != 4 || !fourth.ArmedAt.Equal(first.ArmedAt) {
		t.Fatalf("reset did not start a new pass on the original obligation: %+v", fourth)
	}
	promoteMusicNoticeTestIntent(t, db, fourth.Marker, fourth.LeaseToken, "discord-message", created, true)
	assertMusicNoticeTestExpiry(t, db, "discord-message", "guild", "original", generation, created)
	claimMusicNoticeTestIntent(t, db, "guild", "")
}

func TestPostgresMusicNoticeIntentRetirementFencesLeaseAndMatchesExactMarker(t *testing.T) {
	db := newMusicNoticeIntentTestDatabase(t)
	ctx := t.Context()
	generation := setMusicNoticeTestChannel(t, db, "guild", "channel")
	for _, marker := range []string{"target", "leased-sibling", "unleased-sibling", "promoted-sibling"} {
		armMusicNoticeTestIntent(t, db, "guild", "channel", marker, generation, true)
	}
	createdAt := queryDatabaseClock(t, db.DB()).Truncate(time.Millisecond)
	promoteMusicNoticeTestIntent(t, db, "promoted-sibling", "", "existing-notice", createdAt, true)
	existing := assertMusicNoticeTestExpiry(t, db, "existing-notice", "guild", "channel", generation, createdAt)

	setMusicNoticeTestDue(t, db, "target")
	first := claimMusicNoticeTestIntent(t, db, "guild", "target")
	setMusicNoticeTestDue(t, db, "leased-sibling")
	sibling := claimMusicNoticeTestIntent(t, db, "guild", "leased-sibling")
	retire := func(marker, token string, want bool) {
		t.Helper()
		if got, err := db.RetireClaimedMusicNoticeIntent(ctx, marker, token, func() bool { return true }); err != nil || got != want {
			t.Fatalf("retire %q = %v, %v; want %v, nil", marker, got, err, want)
		}
	}
	retire(sibling.Marker, first.LeaseToken, false)
	retire(first.Marker, sibling.LeaseToken, false)
	retire("unleased-sibling", first.LeaseToken, false)
	if ok, err := db.RetireClaimedMusicNoticeIntent(ctx, "unleased-sibling", "", func() bool { return true }); err == nil || ok {
		t.Fatalf("retire without a token = %v, %v; want false and an error", ok, err)
	}

	if _, err := db.DB().ExecContext(ctx, `UPDATE music_notice_intents SET lease_until = clock_timestamp() WHERE marker = $1`, first.Marker); err != nil {
		t.Fatal(err)
	}
	retire(first.Marker, first.LeaseToken, false) // The expired token still matches the row.
	current := claimMusicNoticeTestIntent(t, db, "guild", first.Marker)
	retire(current.Marker, first.LeaseToken, false) // The old worker cannot settle after takeover.
	retire(current.Marker, current.LeaseToken, true)
	retire(current.Marker, current.LeaseToken, false) // A replay changes nothing.

	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents`, 2)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents WHERE marker IN ('leased-sibling', 'unleased-sibling')`, 2)
	if got := queryMessageExpiryByMessageID(t, db.DB(), "existing-notice"); !reflect.DeepEqual(got, existing) {
		t.Fatalf("retiring the intent changed an existing expiry: got %+v, want %+v", got, existing)
	}
}

func TestPostgresMusicNoticeIntentLeaseSettlementQueuedBehindGuildSweep(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	worker, retirementDB, rescheduler, terminal, raw := target.connect(t), target.connect(t), target.connect(t), target.connect(t), target.open(t)
	seedCleanupTopologyScope(t, worker, "guild", "target", true)
	seedCleanupTopologyScope(t, worker, "guild", "sibling", true)
	rescheduleClaim := claimMusicNoticeTestIntent(t, worker, "guild", "guild:target:unleased")
	terminalClaim := claimMusicNoticeTestIntent(t, worker, "guild", "guild:sibling:unleased")
	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	retirementPID := singleSessionPID(ctx, t, retirementDB)
	reschedulerPID := singleSessionPID(ctx, t, rescheduler)
	terminalPID := singleSessionPID(ctx, t, terminal)
	holder, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	holderPID := backendPID(ctx, t, holder)
	var locked int
	// The guild sweep clears the tokens before reaching this expiry row.
	if err := holder.QueryRowContext(ctx, `
		SELECT 1 FROM message_expiries WHERE message_id = 'guild:target:music_url_notice:pending' FOR UPDATE
	`).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	var applied, rescheduled, terminallyRetired bool
	retirement := make(chan error, 1)
	go func() {
		var err error
		applied, _, err = retirementDB.RetireCleanupTopology(ctx, "guild", "", CleanupTopologyVersion{}, func() bool { return true })
		retirement <- err
	}()
	waitForPostgresBlock(ctx, t, raw, retirement, retirementPID, holderPID)
	rescheduleResult, terminalResult := make(chan error, 1), make(chan error, 1)
	go func() {
		var err error
		rescheduled, err = rescheduler.RescheduleMusicNoticeIntent(ctx, rescheduleClaim.Marker, rescheduleClaim.LeaseToken, "stale-cursor", time.Hour, func() bool { return true })
		rescheduleResult <- err
	}()
	go func() {
		var err error
		terminallyRetired, err = terminal.RetireClaimedMusicNoticeIntent(ctx, terminalClaim.Marker, terminalClaim.LeaseToken, func() bool { return true })
		terminalResult <- err
	}()
	waitForPostgresBlock(ctx, t, raw, rescheduleResult, reschedulerPID, retirementPID)
	waitForPostgresBlock(ctx, t, raw, terminalResult, terminalPID, retirementPID)
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := awaitPostgresResult(ctx, t, retirement); err != nil || !applied {
		t.Fatalf("guild sweep = %t, %v; want true, nil", applied, err)
	}
	if err := awaitPostgresResult(ctx, t, rescheduleResult); err != nil || rescheduled {
		t.Fatalf("late reschedule = %t, %v; want false, nil", rescheduled, err)
	}
	if err := awaitPostgresResult(ctx, t, terminalResult); err != nil || terminallyRetired {
		t.Fatalf("late terminal retirement = %t, %v; want false, nil", terminallyRetired, err)
	}
	assertExactRowCount(t, raw, `
		SELECT count(*) FROM music_notice_intents WHERE guild_id = 'guild'
		AND lease_token IS NULL AND lease_until IS NULL AND before_message_id IS NULL
	`, 4)
}

func TestPostgresMusicNoticeIntentLeaseSettlementRechecksLocalLifetime(t *testing.T) {
	t.Parallel()
	const marker, token = "guild:target:leased", "notice-lease"
	for _, tc := range []struct {
		name   string
		settle func(context.Context, *Database, func() bool) (bool, error)
	}{
		{"reschedule", func(ctx context.Context, db *Database, current func() bool) (bool, error) {
			return db.RescheduleMusicNoticeIntent(ctx, marker, token, "stale-page-tail", time.Hour, current)
		}},
		{"retire", func(ctx context.Context, db *Database, current func() bool) (bool, error) {
			return db.RetireClaimedMusicNoticeIntent(ctx, marker, token, current)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := newMigratedTestDatabase(t)
			worker, raw := target.connect(t), target.open(t)
			seedCleanupTopologyScope(t, worker, "guild", "target", false)
			before := readMusicNoticeTestIntentRow(t, worker, marker)
			ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
			defer cancel()
			workerPID := singleSessionPID(ctx, t, worker)
			holder, err := raw.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = holder.Rollback() }()
			holderPID := backendPID(ctx, t, holder)
			var locked int
			if err := holder.QueryRowContext(ctx, `SELECT 1 FROM music_notice_intents WHERE marker = $1 FOR UPDATE`, marker).Scan(&locked); err != nil {
				t.Fatal(err)
			}

			var current atomic.Bool
			current.Store(true)
			var settled bool
			settlement := make(chan error, 1)
			go func() {
				var err error
				settled, err = tc.settle(ctx, worker, current.Load)
				settlement <- err
			}()
			waitForPostgresBlock(ctx, t, raw, settlement, workerPID, holderPID)
			// Only the local lifetime changes; the exact lease remains live in SQL.
			current.Store(false)
			if err := holder.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := awaitPostgresResult(ctx, t, settlement); err != nil || settled {
				t.Fatalf("stale %s = %t, %v; want false, nil", tc.name, settled, err)
			}
			if got := readMusicNoticeTestIntentRow(t, worker, marker); got != before {
				t.Fatalf("stale %s changed the exact intent: got %s, want %s", tc.name, got, before)
			}
		})
	}
}

func TestPostgresMusicNoticeIntentClaimSkipsLockedRows(t *testing.T) {
	db := newMusicNoticeIntentTestDatabase(t)
	ctx := t.Context()
	generation := setMusicNoticeTestChannel(t, db, "guild", "channel")
	armMusicNoticeTestIntent(t, db, "guild", "channel", "oldest", generation, true)
	armMusicNoticeTestIntent(t, db, "guild", "channel", "next", generation, true)
	setMusicNoticeTestDue(t, db, "oldest")
	setMusicNoticeTestDue(t, db, "next")

	tx, err := db.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var lockedMarker string
	if err := tx.QueryRowContext(ctx, `SELECT marker FROM music_notice_intents WHERE marker = 'oldest' FOR UPDATE`).Scan(&lockedMarker); err != nil {
		t.Fatal(err)
	}
	claimMusicNoticeTestIntent(t, db, "guild", "next")
	claimMusicNoticeTestIntent(t, db, "guild", "")
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	claimMusicNoticeTestIntent(t, db, "guild", "oldest")
}

func TestPostgresMusicNoticeIntentClaimSkipsUnconfirmedAndRetiringGuilds(t *testing.T) {
	for _, materialized := range []bool{false, true} {
		name := "first guild materialization"
		if materialized {
			name = "existing guild fence"
		}
		t.Run(name, func(t *testing.T) {
			target := newMigratedTestDatabase(t)
			worker, retirementDB, raw := target.connect(t), target.connect(t), target.open(t)
			seedCleanupTopologyScope(t, worker, "unconfirmed", "target", true)
			seedCleanupTopologyScope(t, worker, "retiring", "target", true)
			seedCleanupTopologyScope(t, worker, "other", "target", true)
			if _, err := raw.Exec(`
				UPDATE music_notice_intents SET available_at = statement_timestamp() - interval '1 hour'
				WHERE marker = 'unconfirmed:target:unleased';
				UPDATE music_notice_intents SET available_at = statement_timestamp() - interval '1 minute'
				WHERE marker = 'retiring:target:unleased';
			`); err != nil {
				t.Fatal(err)
			}
			if materialized {
				if _, err := raw.Exec(`INSERT INTO cleanup_topology_guilds (guild_id) VALUES ('retiring')`); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
			defer cancel()
			retirementPID := singleSessionPID(ctx, t, retirementDB)
			holder, err := raw.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = holder.Rollback() }()
			holderPID := backendPID(ctx, t, holder)
			var locked int
			if err := holder.QueryRowContext(ctx, `
				SELECT 1 FROM channels WHERE guild_id = 'retiring' AND channel_id = 'target' FOR UPDATE
			`).Scan(&locked); err != nil {
				t.Fatal(err)
			}
			retirement := make(chan error, 1)
			var retired bool
			go func() {
				var err error
				retired, _, err = retirementDB.RetireCleanupTopology(ctx, "retiring", "", CleanupTopologyVersion{}, func() bool { return true })
				retirement <- err
			}()
			waitForPostgresBlock(ctx, t, raw, retirement, retirementPID, holderPID)

			confirmed := []string{"retiring", "other"}
			claim, topology, err := worker.ClaimDueMusicNoticeIntent(ctx, confirmed)
			if err != nil || claim == nil || claim.Marker != "other:target:unleased" || topology != (CleanupTopologyVersion{}) {
				t.Fatalf("claim during retirement = %+v, %+v, %v; want other guild before releasing the barrier", claim, topology, err)
			}
			if err := holder.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := awaitPostgresResult(ctx, t, retirement); err != nil || !retired {
				t.Fatalf("retirement = %t, %v; want true, nil", retired, err)
			}
			if claim, topology, err := worker.ClaimDueMusicNoticeIntent(ctx, confirmed); err != nil || claim != nil || topology != (CleanupTopologyVersion{}) {
				t.Fatalf("claim with retired and unconfirmed due work = %+v, %+v, %v; want no claim", claim, topology, err)
			}
			assertExactRowCount(t, raw, `
				SELECT count(*) FROM music_notice_intents WHERE marker IN ('unconfirmed:target:unleased', 'retiring:target:unleased')
				AND attempts = 0 AND lease_token IS NULL
			`, 2)
			claimMusicNoticeTestIntent(t, worker, "unconfirmed", "unconfirmed:target:unleased")
		})
	}
}

func TestMusicNoticeIntentClaimWithoutConfirmedGuildsDoesNotUseDatabase(t *testing.T) {
	var db Database
	if claim, topology, err := db.ClaimDueMusicNoticeIntent(t.Context(), nil); err != nil || claim != nil || topology != (CleanupTopologyVersion{}) {
		t.Fatalf("claim without confirmed guilds = %+v, %+v, %v; want no claim", claim, topology, err)
	}
}

func TestMusicNoticeIntentSettlementRequiresLocalLifetimeCheck(t *testing.T) {
	var db Database
	ctx := t.Context()
	created := time.Unix(1, 0)
	if ok, err := db.PromoteMusicNoticeIntent(ctx, "marker", "", "message", created, created.Add(time.Minute), CleanupTopologyVersion{}, nil); ok || err == nil {
		t.Fatalf("promote without local lifetime check = %t, %v; want false and an error", ok, err)
	}
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, "marker", "token", "cursor", time.Minute, nil); ok || err == nil {
		t.Fatalf("reschedule without local lifetime check = %t, %v; want false and an error", ok, err)
	}
	if ok, err := db.RetireClaimedMusicNoticeIntent(ctx, "marker", "token", nil); ok || err == nil {
		t.Fatalf("retire without local lifetime check = %t, %v; want false and an error", ok, err)
	}
}

func TestPostgresMusicNoticeIntentRetainsOriginalScopeAfterConfigChanges(t *testing.T) {
	db := newMusicNoticeIntentTestDatabase(t)
	ctx := t.Context()
	armMusicNoticeTestIntent(t, db, "missing-guild", "original", "missing", 1, false)
	original := setMusicNoticeTestChannel(t, db, "guild", "original")
	armMusicNoticeTestIntent(t, db, "guild", "wrong", "wrong-channel", original, false)
	armMusicNoticeTestIntent(t, db, "guild", "original", "unknown-send-result", original, true)
	armMusicNoticeTestIntent(t, db, "guild", "original", "definitely-rejected", original, true)
	if ok, err := db.AbandonMusicNoticeIntent(ctx, "definitely-rejected"); err != nil || !ok {
		t.Fatalf("abandon definitive rejection = %v, %v; want true, nil", ok, err)
	}

	moved := setMusicNoticeTestChannel(t, db, "guild", "new")
	armMusicNoticeTestIntent(t, db, "guild", "original", "after-move", original, false)
	armMusicNoticeTestIntent(t, db, "guild", "new", "stale-generation", original, false)
	if _, err := db.DB().Exec(`UPDATE music_channels SET enabled = false WHERE guild_id = 'guild'`); err != nil {
		t.Fatal(err)
	}
	armMusicNoticeTestIntent(t, db, "guild", "new", "disabled", moved, false)
	if _, err := db.DB().Exec(`DELETE FROM music_channels WHERE guild_id = 'guild'`); err != nil {
		t.Fatal(err)
	}

	// Discord may have accepted the original send without reporting a message ID.
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM message_expiries`, 0)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents`, 1)
	setMusicNoticeTestDue(t, db, "unknown-send-result")
	claim := claimMusicNoticeTestIntent(t, db, "guild", "unknown-send-result")
	if claim.GuildID != "guild" || claim.ChannelID != "original" || claim.ConfigGeneration != original {
		t.Fatalf("recovery lost original scope after config changes: %+v", claim)
	}
	created := claim.ArmedAt.Truncate(time.Millisecond)
	promoteMusicNoticeTestIntent(t, db, claim.Marker, claim.LeaseToken, "found-message", created, true)
	assertMusicNoticeTestExpiry(t, db, "found-message", "guild", "original", original, created)
}

func TestPostgresMusicNoticeIntentPromotionConflictsAndReplay(t *testing.T) {
	db := newMusicNoticeIntentTestDatabase(t)
	ctx := t.Context()
	generation := setMusicNoticeTestChannel(t, db, "guild", "channel")
	created := queryDatabaseClock(t, db.DB()).Truncate(time.Millisecond).Add(-5 * time.Minute)

	seed := func(channelID, messageID, source string) *models.MessageExpiry {
		t.Helper()
		leaseToken, workerID := "existing-lease", "existing-worker"
		leaseUntil := created.Add(time.Hour)
		insertMessageExpiryRow(t, db.DB(), &models.MessageExpiry{
			GuildID:          "guild",
			ChannelID:        channelID,
			MessageID:        messageID,
			Source:           source,
			CreatedAt:        created,
			ExpiresAt:        created.Add(5 * time.Minute),
			AvailableAt:      created.Add(5 * time.Minute),
			ConfigGeneration: 42,
			Attempts:         3,
			State:            models.MessageExpiryStateLeased,
			LeaseToken:       &leaseToken,
			LeaseUntil:       &leaseUntil,
			WorkerID:         &workerID,
		})
		return queryMessageExpiryByMessageID(t, db.DB(), messageID)
	}
	armMusicNoticeTestIntent(t, db, "guild", "channel", "live-arm", generation, true)
	armMusicNoticeTestIntent(t, db, "guild", "channel", "other-arm", generation, true)
	unrelated := seed("another-channel", "conflict", models.MessageExpirySourceMusicURLNotice)
	if ok, err := db.PromoteMusicNoticeIntent(ctx, "live-arm", "", "conflict", created, created.Add(time.Minute), CleanupTopologyVersion{}, func() bool { return true }); err == nil || ok {
		t.Fatalf("unrelated expiry conflict = %v, %v; want false and an error", ok, err)
	}
	if got := queryMessageExpiryByMessageID(t, db.DB(), "conflict"); !reflect.DeepEqual(got, unrelated) {
		t.Fatalf("conflicting row was changed: got %+v, want %+v", got, unrelated)
	}
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents`, 2)

	seed("channel", "timer-seeded", models.MessageExpirySourceUserMessage)
	promoteMusicNoticeTestIntent(t, db, "live-arm", "", "timer-seeded", created, true)
	promoted := assertMusicNoticeTestExpiry(t, db, "timer-seeded", "guild", "channel", generation, created)
	if promoted.State != models.MessageExpiryStatePending || promoted.LeaseToken != nil || promoted.Attempts != 0 {
		t.Fatalf("timer lease was not released by promotion: %+v", promoted)
	}
	leased := claimSingleMessageExpiry(t, db, "notice-worker")
	promoteMusicNoticeTestIntent(t, db, "live-arm", "", "timer-seeded", created.Add(time.Hour), false)
	promoteMusicNoticeTestIntent(t, db, "live-arm", "", "different-id", created, false)
	if got := queryMessageExpiryByMessageID(t, db.DB(), "different-id"); got != nil {
		t.Fatalf("replayed arm created an expiry for a new ID: %+v", got)
	}
	if got := queryMessageExpiryByMessageID(t, db.DB(), "timer-seeded"); !reflect.DeepEqual(got, leased) {
		t.Fatalf("replay changed the leased notice: got %+v, want %+v", got, leased)
	}

	// An exact notice already present may satisfy another obligation without
	// changing its lease, expiry, timestamps, or retry state.
	existing := seed("channel", "already-notice", models.MessageExpirySourceMusicURLNotice)
	promoteMusicNoticeTestIntent(t, db, "other-arm", "", "already-notice", created, true)
	if got := queryMessageExpiryByMessageID(t, db.DB(), "already-notice"); !reflect.DeepEqual(got, existing) {
		t.Fatalf("promotion changed the existing notice: got %+v, want %+v", got, existing)
	}
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents`, 0)
}

func TestPostgresMusicNoticeIntentPromotionRechecksLocalLifetime(t *testing.T) {
	t.Parallel()
	const guildID, channelID = "guild", "target"
	const messageID = "guild:target:user_message:leased"
	for _, proof := range []struct {
		name  string
		token string
	}{
		{"unleased", ""},
		{"leased", "notice-lease"},
	} {
		for _, barrier := range []struct {
			name        string
			lockSQL     string
			lockID      string
			priorChecks int32
		}{
			{"guild", `SELECT 1 FROM cleanup_topology_guilds WHERE guild_id = $1 FOR UPDATE`, guildID, 0},
			{"expiry", `SELECT 1 FROM message_expiries WHERE message_id = $1 FOR UPDATE`, messageID, 1},
		} {
			t.Run(proof.name+"/"+barrier.name, func(t *testing.T) {
				target := newMigratedTestDatabase(t)
				promoter, raw := target.connect(t), target.open(t)
				seedCleanupTopologyScope(t, promoter, guildID, channelID, false)
				if _, err := raw.Exec(`INSERT INTO cleanup_topology_guilds (guild_id) VALUES ($1)`, guildID); err != nil {
					t.Fatal(err)
				}
				marker := guildID + ":" + channelID + ":" + proof.name
				beforeIntent := readMusicNoticeTestIntentRow(t, promoter, marker)
				beforeExpiry := queryMessageExpiryByMessageID(t, raw, messageID)
				created := queryDatabaseClock(t, raw).Truncate(time.Millisecond)
				ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
				defer cancel()
				promoterPID := singleSessionPID(ctx, t, promoter)
				holder, err := raw.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = holder.Rollback() }()
				holderPID := backendPID(ctx, t, holder)
				var locked int
				if err := holder.QueryRowContext(ctx, barrier.lockSQL, barrier.lockID).Scan(&locked); err != nil {
					t.Fatal(err)
				}

				var current atomic.Bool
				var checks atomic.Int32
				current.Store(true)
				stillCurrent := func() bool {
					checks.Add(1)
					return current.Load()
				}
				var promoted bool
				promotion := make(chan error, 1)
				go func() {
					var err error
					promoted, err = promoter.PromoteMusicNoticeIntent(ctx, marker, proof.token, messageID, created, created.Add(time.Minute), CleanupTopologyVersion{}, stillCurrent)
					promotion <- err
				}()
				waitForPostgresBlock(ctx, t, raw, promotion, promoterPID, holderPID)
				if got := checks.Load(); got != barrier.priorChecks {
					t.Fatalf("local lifetime checks before releasing the lock = %d; want %d", got, barrier.priorChecks)
				}
				// Publish a local leave while durable topology is still active.
				current.Store(false)
				if err := holder.Commit(); err != nil {
					t.Fatal(err)
				}
				if err := awaitPostgresResult(ctx, t, promotion); err != nil || promoted {
					t.Fatalf("stale promotion = %t, %v; want false, nil", promoted, err)
				}
				if got := checks.Load(); got != barrier.priorChecks+1 {
					t.Fatalf("local lifetime checks after releasing the lock = %d; want %d", got, barrier.priorChecks+1)
				}
				assertCleanupTopology(t, promoter, guildID, channelID, CleanupTopologyVersion{}, true)
				if got := readMusicNoticeTestIntentRow(t, promoter, marker); got != beforeIntent {
					t.Fatalf("stale promotion changed the exact intent: got %s, want %s", got, beforeIntent)
				}
				if got := queryMessageExpiryByMessageID(t, raw, messageID); !reflect.DeepEqual(got, beforeExpiry) {
					t.Fatalf("stale promotion changed the existing expiry: got %+v, want %+v", got, beforeExpiry)
				}
			})
		}
	}
}

func TestPostgresMusicNoticeIntentPromotionWaitsForRetirement(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	promoter, retirementDB, raw := target.connect(t), target.connect(t), target.open(t)
	seedCleanupTopologyScope(t, promoter, "guild", "target", true)
	seedCleanupTopologyScope(t, promoter, "guild", "sibling", true)
	if _, err := raw.Exec(`INSERT INTO cleanup_topology_guilds (guild_id) VALUES ('guild')`); err != nil {
		t.Fatal(err)
	}
	created := queryDatabaseClock(t, raw).Truncate(time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	promotionPID := singleSessionPID(ctx, t, promoter)
	retirementPID := singleSessionPID(ctx, t, retirementDB)
	holder, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	holderPID := backendPID(ctx, t, holder)
	var locked int
	// Pause retirement after the guild fence but before the intent sweep.
	if err := holder.QueryRowContext(ctx, `
		SELECT 1 FROM channels WHERE guild_id = 'guild' AND channel_id = 'target' FOR UPDATE
	`).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	var retired bool
	retirement := make(chan error, 1)
	go func() {
		var err error
		retired, _, err = retirementDB.RetireCleanupTopology(ctx, "guild", "target", CleanupTopologyVersion{}, func() bool { return true })
		retirement <- err
	}()
	waitForPostgresBlock(ctx, t, raw, retirement, retirementPID, holderPID)

	var promoted bool
	promotion := make(chan error, 1)
	go func() {
		var err error
		promoted, err = promoter.PromoteMusicNoticeIntent(ctx, "guild:target:leased", "notice-lease", "new-notice", created, created.Add(time.Minute), CleanupTopologyVersion{}, func() bool { return true })
		promotion <- err
	}()
	waitForPostgresBlock(ctx, t, raw, promotion, promotionPID, retirementPID)
	// Promotion must be waiting on the guild without holding the intent lock.
	if err := holder.QueryRowContext(ctx, `
		SELECT 1 FROM music_notice_intents WHERE marker = 'guild:target:leased' FOR UPDATE NOWAIT
	`).Scan(&locked); err != nil {
		t.Fatalf("intent locked while promotion waits for guild fence: %v", err)
	}
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := awaitPostgresResult(ctx, t, retirement); err != nil || !retired {
		t.Fatalf("retire before promotion = %v, %v; want true, nil", retired, err)
	}
	if err := awaitPostgresResult(ctx, t, promotion); err != nil || promoted {
		t.Fatalf("promote after retirement = %v, %v; want false, nil", promoted, err)
	}
	assertCleanupTopology(t, promoter, "guild", "target", CleanupTopologyVersion{Channel: 1}, false)
	assertCleanupTopologyRows(t, promoter, "guild", "target", [3]int{})
	assertCleanupTopologyRows(t, promoter, "guild", "sibling", [3]int{1, 12, 2})
	if got := queryMessageExpiryByMessageID(t, raw, "new-notice"); got != nil {
		t.Fatalf("blocked promotion resurrected the notice expiry: %+v", got)
	}
}

func TestPostgresMusicNoticeIntentPromotionCommitsBeforeScopedRetirement(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	promoter, retirementDB, raw := target.connect(t), target.connect(t), target.open(t)
	seedCleanupTopologyScope(t, promoter, "guild", "target", true)
	seedCleanupTopologyScope(t, promoter, "guild", "sibling", true)
	const messageID = "guild:target:user_message:pending"
	created := queryDatabaseClock(t, raw).Truncate(time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	promotionPID := singleSessionPID(ctx, t, promoter)
	retirementPID := singleSessionPID(ctx, t, retirementDB)
	holder, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	holderPID := backendPID(ctx, t, holder)
	var locked int
	// Keep retirement paused at the policy row after releasing the expiry row,
	// so the committed transfer can be inspected before the sweep.
	if err := holder.QueryRowContext(ctx, `
		SELECT 1 FROM channels WHERE guild_id = 'guild' AND channel_id = 'target' FOR UPDATE
	`).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.ExecContext(ctx, `SAVEPOINT expiry_barrier`); err != nil {
		t.Fatal(err)
	}
	if err := holder.QueryRowContext(ctx, `
		SELECT 1 FROM message_expiries WHERE message_id = $1 FOR UPDATE
	`, messageID).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	var promoted bool
	promotion := make(chan error, 1)
	go func() {
		var err error
		promoted, err = promoter.PromoteMusicNoticeIntent(ctx, "guild:target:unleased", "", messageID, created, created.Add(time.Minute), CleanupTopologyVersion{}, func() bool { return true })
		promotion <- err
	}()
	waitForPostgresBlock(ctx, t, raw, promotion, promotionPID, holderPID)

	var retired bool
	retirement := make(chan error, 1)
	go func() {
		var err error
		retired, _, err = retirementDB.RetireCleanupTopology(ctx, "guild", "target", CleanupTopologyVersion{}, func() bool { return true })
		retirement <- err
	}()
	waitForPostgresBlock(ctx, t, raw, retirement, retirementPID, promotionPID)
	if _, err := holder.ExecContext(ctx, `ROLLBACK TO SAVEPOINT expiry_barrier`); err != nil {
		t.Fatal(err)
	}
	if err := awaitPostgresResult(ctx, t, promotion); err != nil || !promoted {
		t.Fatalf("promote before retirement = %v, %v; want true, nil", promoted, err)
	}
	waitForPostgresBlock(ctx, t, raw, retirement, retirementPID, holderPID)
	assertMusicNoticeTestExpiry(t, promoter, messageID, "guild", "target", 1, created)
	assertExactRowCount(t, raw, `SELECT count(*) FROM music_notice_intents WHERE marker = 'guild:target:unleased'`, 0)
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := awaitPostgresResult(ctx, t, retirement); err != nil || !retired {
		t.Fatalf("retire after promotion = %v, %v; want true, nil", retired, err)
	}
	assertCleanupTopology(t, promoter, "guild", "target", CleanupTopologyVersion{Channel: 1}, false)
	assertCleanupTopologyRows(t, promoter, "guild", "target", [3]int{})
	assertCleanupTopologyRows(t, promoter, "guild", "sibling", [3]int{1, 12, 2})
}

func TestPostgresMusicNoticeIntentArmRequiresOriginalTopologyLifetime(t *testing.T) {
	db := newMusicNoticeIntentTestDatabase(t)
	ctx := t.Context()
	generation := setMusicNoticeTestChannel(t, db, "guild", "channel")
	observed, active, err := db.ReadCleanupTopology(ctx, "guild", "channel")
	if err != nil || !active {
		t.Fatalf("observe initial scope = %+v, %v, %v", observed, active, err)
	}
	current := func() bool { return true }
	if applied, _, err := db.RetireCleanupTopology(ctx, "guild", "", observed, current); err != nil || !applied {
		t.Fatalf("retire = %v, %v", applied, err)
	}
	retired := CleanupTopologyVersion{Guild: 1}
	if armed, err := db.ArmMusicNoticeIntent(ctx, "guild", "channel", "bot", "retired", generation, retired); err != nil || armed {
		t.Fatalf("arm in retired scope = %v, %v; want false, nil", armed, err)
	}
	if applied, err := db.ActivateCleanupTopologyGuild(ctx, "guild", current); err != nil || !applied {
		t.Fatalf("activate = %v, %v", applied, err)
	}
	if armed, err := db.ArmMusicNoticeIntent(ctx, "guild", "channel", "bot", "stale", generation, observed); err != nil || armed {
		t.Fatalf("old lifetime arm = %v, %v; want false, nil despite the unchanged music config", armed, err)
	}
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents`, 0)
	if armed, err := db.ArmMusicNoticeIntent(ctx, "guild", "channel", "bot", "fresh", generation, CleanupTopologyVersion{Guild: 2}); err != nil || !armed {
		t.Fatalf("current lifetime arm = %v, %v; want true, nil", armed, err)
	}
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents WHERE marker = 'fresh'`, 1)
}

func TestPostgresMusicNoticeIntentAdmissionIsBoundedPerGuild(t *testing.T) {
	db := newMusicNoticeIntentTestDatabase(t)
	generation := setMusicNoticeTestChannel(t, db, "full-guild", "channel")
	for i := 0; i < musicNoticeIntentGuildLimit-1; i++ {
		armMusicNoticeTestIntent(t, db, "full-guild", "channel", fmt.Sprintf("marker-%d", i), generation, true)
	}

	start := make(chan struct{})
	type armResult struct {
		ok  bool
		err error
	}
	results := make(chan armResult, 2)
	for _, marker := range []string{"parallel-one", "parallel-two"} {
		go func() {
			<-start
			ok, err := db.ArmMusicNoticeIntent(t.Context(), "full-guild", "channel", "bot", marker, generation, CleanupTopologyVersion{})
			results <- armResult{ok, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.ok == second.ok {
		t.Fatalf("expected only one concurrent arm at the cap, got %+v and %+v", first, second)
	}
	moved := setMusicNoticeTestChannel(t, db, "full-guild", "different-channel")
	armMusicNoticeTestIntent(t, db, "full-guild", "different-channel", "at-cap-after-move", moved, false)
	other := setMusicNoticeTestChannel(t, db, "other-guild", "other-channel")
	armMusicNoticeTestIntent(t, db, "other-guild", "other-channel", "other-guild-marker", other, true)
	if ok, err := db.AbandonMusicNoticeIntent(t.Context(), "marker-0"); err != nil || !ok {
		t.Fatalf("free admission slot = %v, %v; want true, nil", ok, err)
	}
	armMusicNoticeTestIntent(t, db, "full-guild", "different-channel", "available-slot", moved, true)

	// Age just two arms past the one-minute window without settling them.
	if _, err := db.DB().Exec(`
		UPDATE music_notice_intents SET armed_at = clock_timestamp() - interval '61 seconds'
		WHERE guild_id = 'full-guild' AND marker IN ('marker-1', 'marker-2')
	`); err != nil {
		t.Fatal(err)
	}
	armMusicNoticeTestIntent(t, db, "full-guild", "different-channel", "aged-slot-one", moved, true)
	armMusicNoticeTestIntent(t, db, "full-guild", "different-channel", "aged-slot-two", moved, true)
	armMusicNoticeTestIntent(t, db, "full-guild", "different-channel", "at-cap-again", moved, false)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents WHERE guild_id = 'full-guild'`, musicNoticeIntentGuildLimit+2)

	setMusicNoticeTestDue(t, db, "marker-1")
	claim := claimMusicNoticeTestIntent(t, db, "full-guild", "marker-1")
	if claim.GuildID != "full-guild" || claim.ChannelID != "channel" || claim.ConfigGeneration != generation {
		t.Fatalf("aged intent lost its original scope: %+v", claim)
	}
}

func TestPostgresMusicNoticeIntentMigrationUpgrade(t *testing.T) {
	tc := newEmptyTestDatabase(t)
	legacy := tc.open(t)
	defer func() { _ = legacy.Close() }()
	createSchemaMigrationsTable(t, legacy)
	for _, migration := range embeddedMigrations {
		if migration.version >= 27 {
			break
		}
		applyEmbeddedMigration(t, legacy, migration.file)
		markMigrationAppliedForTest(t, legacy, migration.version)
	}

	created := queryDatabaseClock(t, legacy).Truncate(time.Millisecond)
	insertMessageExpiryRow(t, legacy, &models.MessageExpiry{
		GuildID:          "guild",
		ChannelID:        "channel",
		MessageID:        "existing-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        created,
		ExpiresAt:        created.Add(time.Minute),
		AvailableAt:      created.Add(time.Minute),
		ConfigGeneration: 42,
	})
	before := queryMessageExpiryByMessageID(t, legacy, "existing-notice")

	db, err := New(tc.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Migrate(); err != nil {
		t.Fatal(err)
	}
	assertMigrationApplied(t, db.DB(), 27)
	assertExactRowCount(t, db.DB(), `
		SELECT count(*) FROM pg_indexes
		WHERE schemaname = 'public' AND tablename = 'music_notice_intents'
		  AND indexname = 'idx_music_notice_intents_guild_armed_at' AND indexdef LIKE '%(guild_id, armed_at)'
	`, 1)
	if got := queryMessageExpiryByMessageID(t, db.DB(), "existing-notice"); !reflect.DeepEqual(got, before) {
		t.Fatalf("migration changed existing notice expiry: got %+v, want %+v", got, before)
	}
	generation := setMusicNoticeTestChannel(t, db, "guild", "channel")
	armMusicNoticeTestIntent(t, db, "guild", "channel", "new-intent", generation, true)
}

func TestPostgresMusicNoticeIntentLegacyEvidenceSurvivesGuildLeave(t *testing.T) {
	t.Parallel()
	db := newEmptyTestDatabase(t).connect(t)
	ctx := t.Context()
	applyEmbeddedMigrationsThrough(t, db.DB(), 27)
	armedAt := queryDatabaseClock(t, db.DB()).Truncate(time.Millisecond).Add(-5 * time.Minute)
	createdAt := armedAt.Add(time.Second)
	const oldLease = "legacy-live-token"
	if _, err := db.DB().Exec(`
		INSERT INTO music_notice_intents (marker, guild_id, channel_id, bot_user_id, config_generation,
		                                  armed_at, available_at, before_message_id, attempts, lease_token, lease_until)
		VALUES ('legacy-unleased', 'guild', 'channel', 'bot', 42, $1, $1::timestamptz + interval '1 second', NULL, 0, NULL, NULL),
		       ('legacy-leased', 'guild', 'channel', 'bot', 42, $1, $1, 'old-page-tail', 3, $2, now() + interval '1 hour')
	`, armedAt, oldLease); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(); err != nil {
		t.Fatal(err)
	}
	original := CleanupTopologyVersion{}
	current := func() bool { return true }
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "", original, current); err != nil || !applied || deleted != nil {
		t.Fatalf("retire configless legacy scope = %v, %+v, %v; want true, nil, nil", applied, deleted, err)
	}
	assertCleanupTopologyRows(t, db, "guild", "channel", [3]int{0, 0, 2})
	assertExactRowCount(t, db.DB(), `
		SELECT count(*) FROM music_notice_intents WHERE guild_id = 'guild'
		AND before_message_id IS NULL AND lease_token IS NULL AND lease_until IS NULL
	`, 2)
	confirmed := []string{"guild"}
	if claim, version, err := db.ClaimDueMusicNoticeIntent(ctx, confirmed); err != nil || claim != nil || version != original {
		t.Fatalf("claim dormant evidence = %+v, %+v, %v; want no claim", claim, version, err)
	}
	promote := func(marker, token string, topology CleanupTopologyVersion, want bool) {
		t.Helper()
		if got, err := db.PromoteMusicNoticeIntent(ctx, marker, token, "original-message", createdAt, createdAt.Add(time.Minute), topology, current); err != nil || got != want {
			t.Fatalf("promote %s in topology %+v = %t, %v; want %t, nil", marker, topology, got, err, want)
		}
	}
	assertOldLeaseFenced := func() {
		t.Helper()
		if got, err := db.RescheduleMusicNoticeIntent(ctx, "legacy-leased", oldLease, "stale-page-tail", time.Hour, current); err != nil || got {
			t.Fatalf("reschedule under pre-leave lease = %t, %v; want false, nil", got, err)
		}
		if got, err := db.RetireClaimedMusicNoticeIntent(ctx, "legacy-leased", oldLease, current); err != nil || got {
			t.Fatalf("retire under pre-leave lease = %t, %v; want false, nil", got, err)
		}
	}
	assertOldLeaseFenced()
	if activated, err := db.ActivateCleanupTopologyGuild(ctx, "guild", current); err != nil || !activated {
		t.Fatalf("acknowledge guild activation = %t, %v", activated, err)
	}
	rejoined := CleanupTopologyVersion{Guild: 2}
	// Both markers still exist, including the unleased one. Settlement needs
	// the correct lifetime AND the exact live token, not merely active scope.
	promote("legacy-unleased", "", original, false)
	promote("legacy-leased", oldLease, rejoined, false)
	assertOldLeaseFenced()
	assertCleanupTopologyRows(t, db, "guild", "channel", [3]int{0, 0, 2})

	claim, version, err := db.ClaimDueMusicNoticeIntent(ctx, confirmed)
	if err != nil || claim == nil || version != rejoined || claim.Marker != "legacy-leased" ||
		claim.GuildID != "guild" || claim.ChannelID != "channel" || claim.BotUserID != "bot" || claim.ConfigGeneration != 42 ||
		claim.BeforeMessageID != "" || claim.LeaseToken == "" || claim.LeaseToken == oldLease || !claim.ArmedAt.Equal(armedAt) {
		t.Fatalf("claim after rejoin = %+v, %+v, %v; want fresh lease and unchanged correlation identity", claim, version, err)
	}
	assertOldLeaseFenced()
	promote(claim.Marker, claim.LeaseToken, original, false)
	promote(claim.Marker, claim.LeaseToken, version, true)
	assertMusicNoticeTestExpiry(t, db, "original-message", "guild", "channel", 42, createdAt)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents WHERE marker = 'legacy-unleased'`, 1)
	assertCleanupTopologyRows(t, db, "guild", "channel", [3]int{0, 1, 1})
}

func TestPostgresMusicNoticeMigrationCoexistsWithCleanupPermissionHistory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		through    int
		noticeOnly bool
		pending    []int
	}{
		{name: "both_pending", through: 25, pending: []int{26, 27, 28, 29}},
		{name: "permission_already_applied", through: 26, pending: []int{27, 28, 29}},
		{name: "notice_already_applied", through: 25, noticeOnly: true, pending: []int{26, 28, 29}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newEmptyTestDatabase(t).connect(t)
			applyEmbeddedMigrationsThrough(t, db.DB(), tc.through)
			if tc.noticeOnly {
				applyEmbeddedMigration(t, db.DB(), "migrations/027_music_notice_intents.sql")
				markMigrationAppliedForTest(t, db.DB(), 27)
			}
			if _, err := db.DB().Exec(`
				ALTER TABLE schema_migrations ADD COLUMN checksum TEXT;
				CREATE TABLE observed_migrations (sequence BIGINT GENERATED ALWAYS AS IDENTITY, version INTEGER);
				CREATE FUNCTION record_test_migration() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					INSERT INTO observed_migrations (version) VALUES (NEW.version);
					RETURN NEW;
				END;
				$$;
				CREATE TRIGGER record_test_migration AFTER INSERT ON schema_migrations
				FOR EACH ROW EXECUTE FUNCTION record_test_migration();
			`); err != nil {
				t.Fatal(err)
			}
			migrations, err := loadEmbeddedMigrations()
			if err != nil {
				t.Fatal(err)
			}
			for _, migration := range migrations {
				if _, err := db.DB().Exec(`UPDATE schema_migrations SET checksum = $1 WHERE version = $2`, migration.checksum, migration.version); err != nil {
					t.Fatal(err)
				}
			}
			status, err := db.InspectMigrationHistory(t.Context())
			if err != nil || status.ChecksumMismatch != nil || !reflect.DeepEqual(status.PendingVersions, tc.pending) {
				t.Fatalf("inspect history = %+v, %v; want pending %v", status, err, tc.pending)
			}
			if err := db.Migrate(); err != nil {
				t.Fatal(err)
			}
			assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, db.DB())
			beforeRestart := recordedMigrationState(t, db.DB())
			if err := db.Migrate(); err != nil {
				t.Fatal(err)
			}
			assertMigrationStateUnchanged(t, db.DB(), beforeRestart)
			rows, err := db.DB().Query(`SELECT version FROM observed_migrations ORDER BY sequence`)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = rows.Close() }()
			var applied []int
			for rows.Next() {
				var version int
				if err := rows.Scan(&version); err != nil {
					t.Fatal(err)
				}
				applied = append(applied, version)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(applied, tc.pending) {
				t.Fatalf("migrations applied in order %v; want %v", applied, tc.pending)
			}
		})
	}
}

func newMusicNoticeIntentTestDatabase(t *testing.T) *Database {
	t.Helper()

	tc := newEmptyTestDatabase(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(); err != nil {
		t.Fatal(err)
	}
	return db
}

func setMusicNoticeTestChannel(t *testing.T, db *Database, guildID, channelID string) int64 {
	t.Helper()
	config, err := db.UpsertMusicChannelID(guildID, channelID)
	if err != nil {
		t.Fatal(err)
	}
	return config.ConfigGeneration
}

func armMusicNoticeTestIntent(t *testing.T, db *Database, guildID, channelID, marker string, generation int64, want bool) {
	t.Helper()
	if ok, err := db.ArmMusicNoticeIntent(t.Context(), guildID, channelID, "bot", marker, generation, CleanupTopologyVersion{}); err != nil || ok != want {
		t.Fatalf("arm %q = %v, %v; want %v, nil", marker, ok, err, want)
	}
}

func setMusicNoticeTestDue(t *testing.T, db *Database, marker string) {
	t.Helper()
	if _, err := db.DB().Exec(`UPDATE music_notice_intents SET available_at = clock_timestamp() - interval '1 second' WHERE marker = $1`, marker); err != nil {
		t.Fatal(err)
	}
}

func claimMusicNoticeTestIntent(t *testing.T, db *Database, guildID, wantMarker string) *models.MusicNoticeIntent {
	t.Helper()
	claim, topology, err := db.ClaimDueMusicNoticeIntent(t.Context(), []string{guildID})
	if err != nil || topology != (CleanupTopologyVersion{}) {
		t.Fatalf("claim = %+v, %+v, %v; want initial topology and no error", claim, topology, err)
	}
	if wantMarker == "" {
		if claim != nil {
			t.Fatalf("claimed %+v; want no due intent", claim)
		}
	} else if claim == nil || claim.Marker != wantMarker {
		t.Fatalf("claimed %+v; want marker %q", claim, wantMarker)
	}
	return claim
}

func readMusicNoticeTestIntentRow(t *testing.T, db *Database, marker string) string {
	t.Helper()
	var row string
	if err := db.DB().QueryRowContext(t.Context(), `SELECT to_jsonb(i)::text FROM music_notice_intents AS i WHERE marker = $1`, marker).Scan(&row); err != nil {
		t.Fatalf("read music notice intent %q: %v", marker, err)
	}
	return row
}

func promoteMusicNoticeTestIntent(t *testing.T, db *Database, marker, token, messageID string, createdAt time.Time, want bool) {
	t.Helper()
	if ok, err := db.PromoteMusicNoticeIntent(t.Context(), marker, token, messageID, createdAt, createdAt.Add(time.Minute), CleanupTopologyVersion{}, func() bool { return true }); err != nil || ok != want {
		t.Fatalf("promote %q -> %q = %v, %v; want %v, nil", marker, messageID, ok, err, want)
	}
}

func assertMusicNoticeTestExpiry(t *testing.T, db *Database, messageID, guildID, channelID string, generation int64, createdAt time.Time) *models.MessageExpiry {
	t.Helper()
	expiry := queryMessageExpiryByMessageID(t, db.DB(), messageID)
	if expiry == nil || expiry.Source != models.MessageExpirySourceMusicURLNotice ||
		expiry.GuildID != guildID || expiry.ChannelID != channelID || expiry.ConfigGeneration != generation ||
		!expiry.CreatedAt.Equal(createdAt) || !expiry.ExpiresAt.Equal(createdAt.Add(time.Minute)) || !expiry.AvailableAt.Equal(expiry.ExpiresAt) {
		t.Fatalf("unexpected promoted expiry: %+v", expiry)
	}
	return expiry
}
