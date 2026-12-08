package database

import (
	"fmt"
	"reflect"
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
	claimMusicNoticeTestIntent(t, db, "") // Not ready just after arming.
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
	first := claimMusicNoticeTestIntent(t, db, "marker")
	afterClaim := queryDatabaseClock(t, db.DB())
	if first.GuildID != "guild" || first.ChannelID != "original" || first.BotUserID != "bot" ||
		first.ConfigGeneration != generation || first.Attempts != 1 || first.BeforeMessageID != "" || first.LeaseToken == "" {
		t.Fatalf("unexpected first claim: %+v", first)
	}
	assertTimeBetween(t, first.ArmedAt, beforeArm, afterArm)
	// The stored lease outlasts the bot's 10-second musicNoticeRecoveryBudget by 5 seconds.
	const wantLease = 15 * time.Second
	assertTimeBetween(t, first.LeaseUntil, beforeClaim.Add(wantLease), afterClaim.Add(wantLease))
	claimMusicNoticeTestIntent(t, db, "") // A live lease is not claimable.

	if ok, err := db.AbandonMusicNoticeIntent(ctx, first.Marker); err != nil || ok {
		t.Fatalf("abandon while leased = %v, %v; want false, nil", ok, err)
	}
	created := first.ArmedAt.Truncate(time.Millisecond)
	promoteMusicNoticeTestIntent(t, db, first.Marker, "", "discord-message", created, false)
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, first.Marker, first.LeaseToken, "page-tail", time.Hour); err != nil || !ok {
		t.Fatalf("reschedule = %v, %v; want true, nil", ok, err)
	}
	claimMusicNoticeTestIntent(t, db, "") // Delayed, despite release of the lease.
	setMusicNoticeTestDue(t, db, first.Marker)
	second := claimMusicNoticeTestIntent(t, db, first.Marker)
	if second.Attempts != 2 || second.BeforeMessageID != "page-tail" || second.LeaseToken == first.LeaseToken {
		t.Fatalf("reclaimed intent lost scan progress or reused token: %+v", second)
	}

	claimMusicNoticeTestIntent(t, db, "") // Still unavailable until the persisted lease expires.
	if _, err := db.DB().Exec(`UPDATE music_notice_intents SET lease_until = clock_timestamp() WHERE marker = $1`, second.Marker); err != nil {
		t.Fatal(err)
	}
	// Expired ownership is fenced even before another worker replaces the token.
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, second.Marker, second.LeaseToken, "stale", 0); err != nil || ok {
		t.Fatalf("expired reschedule = %v, %v; want false, nil", ok, err)
	}
	promoteMusicNoticeTestIntent(t, db, second.Marker, second.LeaseToken, "discord-message", created, false)
	third := claimMusicNoticeTestIntent(t, db, first.Marker)
	if third.Attempts != 3 || third.BeforeMessageID != "page-tail" || third.LeaseToken == second.LeaseToken {
		t.Fatalf("expired lease takeover lost scan progress or reused token: %+v", third)
	}
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, second.Marker, second.LeaseToken, "stale", 0); err != nil || ok {
		t.Fatalf("superseded reschedule = %v, %v; want false, nil", ok, err)
	}
	promoteMusicNoticeTestIntent(t, db, second.Marker, second.LeaseToken, "discord-message", created, false)
	if ok, err := db.RescheduleMusicNoticeIntent(ctx, third.Marker, third.LeaseToken, "", 0); err != nil || !ok {
		t.Fatalf("reset cursor = %v, %v; want true, nil", ok, err)
	}
	fourth := claimMusicNoticeTestIntent(t, db, first.Marker)
	if fourth.BeforeMessageID != "" || fourth.Attempts != 4 || !fourth.ArmedAt.Equal(first.ArmedAt) {
		t.Fatalf("reset did not start a new pass on the original obligation: %+v", fourth)
	}
	promoteMusicNoticeTestIntent(t, db, fourth.Marker, fourth.LeaseToken, "discord-message", created, true)
	assertMusicNoticeTestExpiry(t, db, "discord-message", "guild", "original", generation, created)
	claimMusicNoticeTestIntent(t, db, "")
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
	first := claimMusicNoticeTestIntent(t, db, "target")
	setMusicNoticeTestDue(t, db, "leased-sibling")
	sibling := claimMusicNoticeTestIntent(t, db, "leased-sibling")
	retire := func(marker, token string, want bool) {
		t.Helper()
		if got, err := db.RetireClaimedMusicNoticeIntent(ctx, marker, token); err != nil || got != want {
			t.Fatalf("retire %q = %v, %v; want %v, nil", marker, got, err, want)
		}
	}
	retire(sibling.Marker, first.LeaseToken, false)
	retire(first.Marker, sibling.LeaseToken, false)
	retire("unleased-sibling", first.LeaseToken, false)
	if ok, err := db.RetireClaimedMusicNoticeIntent(ctx, "unleased-sibling", ""); err == nil || ok {
		t.Fatalf("retire without a token = %v, %v; want false and an error", ok, err)
	}

	if _, err := db.DB().ExecContext(ctx, `UPDATE music_notice_intents SET lease_until = clock_timestamp() WHERE marker = $1`, first.Marker); err != nil {
		t.Fatal(err)
	}
	retire(first.Marker, first.LeaseToken, false) // The expired token still matches the row.
	current := claimMusicNoticeTestIntent(t, db, first.Marker)
	retire(current.Marker, first.LeaseToken, false) // The old worker cannot settle after takeover.
	retire(current.Marker, current.LeaseToken, true)
	retire(current.Marker, current.LeaseToken, false) // A replay changes nothing.

	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents`, 2)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_notice_intents WHERE marker IN ('leased-sibling', 'unleased-sibling')`, 2)
	if got := queryMessageExpiryByMessageID(t, db.DB(), "existing-notice"); !reflect.DeepEqual(got, existing) {
		t.Fatalf("retiring the intent changed an existing expiry: got %+v, want %+v", got, existing)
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
	claimMusicNoticeTestIntent(t, db, "next")
	claimMusicNoticeTestIntent(t, db, "")
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	claimMusicNoticeTestIntent(t, db, "oldest")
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
	claim := claimMusicNoticeTestIntent(t, db, "unknown-send-result")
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
	if ok, err := db.PromoteMusicNoticeIntent(ctx, "live-arm", "", "conflict", created, created.Add(time.Minute)); err == nil || ok {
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
			ok, err := db.ArmMusicNoticeIntent(t.Context(), "full-guild", "channel", "bot", marker, generation)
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
	claim := claimMusicNoticeTestIntent(t, db, "marker-1")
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

func TestPostgresMusicNoticeMigrationCoexistsWithCleanupPermissionHistory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		through    int
		noticeOnly bool
		pending    []int
	}{
		{name: "both_pending", through: 25, pending: []int{26, 27}},
		{name: "permission_already_applied", through: 26, pending: []int{27}},
		{name: "notice_already_applied", through: 25, noticeOnly: true, pending: []int{26}},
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
	if ok, err := db.ArmMusicNoticeIntent(t.Context(), guildID, channelID, "bot", marker, generation); err != nil || ok != want {
		t.Fatalf("arm %q = %v, %v; want %v, nil", marker, ok, err, want)
	}
}

func setMusicNoticeTestDue(t *testing.T, db *Database, marker string) {
	t.Helper()
	if _, err := db.DB().Exec(`UPDATE music_notice_intents SET available_at = clock_timestamp() - interval '1 second' WHERE marker = $1`, marker); err != nil {
		t.Fatal(err)
	}
}

func claimMusicNoticeTestIntent(t *testing.T, db *Database, wantMarker string) *models.MusicNoticeIntent {
	t.Helper()
	claim, err := db.ClaimDueMusicNoticeIntent(t.Context())
	if err != nil {
		t.Fatal(err)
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

func promoteMusicNoticeTestIntent(t *testing.T, db *Database, marker, token, messageID string, createdAt time.Time, want bool) {
	t.Helper()
	if ok, err := db.PromoteMusicNoticeIntent(t.Context(), marker, token, messageID, createdAt, createdAt.Add(time.Minute)); err != nil || ok != want {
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
