package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestMigrateSerializesConcurrentRunsBehindAdvisoryLock(t *testing.T) {
	t.Parallel()
	target := newEmptyTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	observerDB := target.open(t)
	holder, err := observerDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to start advisory lock holder: %v", err)
	}
	// Release the blocker before fixture cleanup closes the migrators' pools.
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationAdvisoryLockKey); err != nil {
		t.Fatalf("failed to hold migration advisory lock: %v", err)
	}

	const migrators = 2
	results := make(chan error, migrators)
	for range migrators {
		db := target.connect(t)
		go func() {
			results <- db.Migrate()
		}()
	}

	awaitDatabaseCondition(ctx, t, observerDB, results, "both migrators to queue on the advisory lock", `
		SELECT COUNT(*) = $2
		FROM pg_locks
		WHERE locktype = 'advisory'
		  AND NOT granted
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND ((classid::bigint << 32) | objid::bigint) = $1
	`, migrationAdvisoryLockKey, migrators)

	var migrationsTable sql.NullString
	if err := observerDB.QueryRowContext(ctx, `SELECT to_regclass('public.schema_migrations')::text`).Scan(&migrationsTable); err != nil {
		t.Fatalf("failed to look up schema_migrations: %v", err)
	}
	if migrationsTable.Valid {
		t.Fatal("expected no migration work before the advisory lock is granted")
	}

	if err := holder.Rollback(); err != nil {
		t.Fatalf("failed to release migration advisory lock: %v", err)
	}

	for range migrators {
		if err := awaitPostgresResult(ctx, t, results); err != nil {
			t.Fatalf("concurrent Migrate returned error: %v", err)
		}
	}

	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, observerDB)
}

func TestMigrateRollsBackMigrationWhenVersionRowInsertFails(t *testing.T) {
	t.Parallel()
	target := newEmptyTestDatabase(t)
	rawDB := target.open(t)

	const rejectedVersion = 4
	createSchemaMigrationsTable(t, rawDB)
	if _, err := rawDB.Exec(fmt.Sprintf(`ALTER TABLE schema_migrations ADD CONSTRAINT reject_version CHECK (version <> %d)`, rejectedVersion)); err != nil {
		t.Fatalf("failed to install version-row rejection: %v", err)
	}

	db := target.connect(t)

	if err := db.Migrate(); err == nil {
		t.Fatal("expected Migrate to fail when the version row cannot be inserted")
	}

	for version := 1; version < rejectedVersion; version++ {
		assertMigrationApplied(t, rawDB, version)
	}
	assertExactRowCount(t, rawDB, fmt.Sprintf(`SELECT COUNT(*) FROM schema_migrations WHERE version >= %d`, rejectedVersion), 0)
	if _, ok := loadColumnMetadataByName(t, rawDB, "channels")["config_generation"]; ok {
		t.Fatalf("expected migration %d schema change to roll back with its version row", rejectedVersion)
	}

	if _, err := rawDB.Exec(`ALTER TABLE schema_migrations DROP CONSTRAINT reject_version`); err != nil {
		t.Fatalf("failed to remove version-row rejection: %v", err)
	}
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error after the version row became insertable: %v", err)
	}
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, rawDB)
}

func TestMigrateRejectsAppliedMigrationWithDifferentChecksum(t *testing.T) {
	t.Parallel()
	db := newEmptyTestDatabase(t).connect(t)

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}
	if _, err := db.DB().Exec(`UPDATE schema_migrations SET checksum = $1 WHERE version = 7`, hex.EncodeToString(make([]byte, sha256.Size))); err != nil {
		t.Fatalf("failed to record a different checksum: %v", err)
	}

	if err := db.Migrate(); !errors.Is(err, ErrMigrationChecksumMismatch) {
		t.Fatalf("expected ErrMigrationChecksumMismatch, got %v", err)
	}
}

func TestMigrateBackfillsChecksumsForHistoryRecordedWithoutThem(t *testing.T) {
	t.Parallel()
	target := newEmptyTestDatabase(t)
	legacyDB := target.open(t)
	applyEmbeddedMigrationsThrough(t, legacyDB, 23)

	db := target.connect(t)

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error for history without checksums: %v", err)
	}
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, legacyDB)
}

func TestPendingTTSChannelBackfillsStoreUTCUnderNonUTCSession(t *testing.T) {
	for _, env := range []string{"PGOPTIONS", "PGSERVICE", "PGTZ"} {
		t.Setenv(env, "")
	}
	target := newEmptyTestDatabase(t)
	legacy := target.connect(t, utcSessionTimeZone).DB()
	seedMigrationHistoryThrough(t, legacy, 9)
	// A legacy local database can still contain the column that 010 moves.
	if _, err := legacy.Exec(`
		ALTER TABLE tts_channels ADD COLUMN bot_role_id TEXT;
		INSERT INTO tts_channels (guild_id, channel_id, bot_role_id, chat_role_id, updated_at)
		VALUES ('guild-tts', 'channel-tts', 'shared-id', 'shared-id', TIMESTAMP '2001-01-01 00:00:00');
	`); err != nil {
		t.Fatalf("failed to seed legacy TTS channel: %v", err)
	}

	ctx := t.Context()
	db := target.connect(t, seoulSessionTimeZone)
	conn := mustConn(ctx, t, db.DB())
	session := &migrationSession{ctx: ctx, conn: conn}
	migrations, err := loadEmbeddedMigrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		if migration.version < 10 || migration.version > 14 {
			continue
		}
		var before time.Time
		if err := conn.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&before); err != nil {
			t.Fatal(err)
		}
		if err := session.apply(migration); err != nil {
			t.Fatal(err)
		}
		if migration.version == 12 || migration.version == 13 {
			continue
		}
		// Check each update before the next backfill can overwrite it. Compare the
		// interpreted value with independent samples of the PostgreSQL clock.
		var stored, after time.Time
		var zone string
		var externalID sql.NullString
		if err := conn.QueryRowContext(ctx, `
			SELECT updated_at AT TIME ZONE 'UTC', clock_timestamp(), current_setting('TimeZone'), external_tts_bot_user_id
			FROM tts_channels WHERE guild_id = 'guild-tts'
		`).Scan(&stored, &after, &zone, &externalID); err != nil {
			t.Fatal(err)
		}
		if stored.Before(before) || stored.After(after) {
			t.Errorf("migration %d channel updated_at %s outside server clock window [%s, %s]", migration.version, stored, before, after)
		}
		if zone != "Asia/Seoul" {
			t.Errorf("migration %d left session timezone %q, want Asia/Seoul", migration.version, zone)
		}
		wantID := sql.NullString{}
		if migration.version == 10 {
			wantID = sql.NullString{String: "shared-id", Valid: true}
		}
		if externalID != wantID {
			t.Errorf("migration %d external TTS bot ID = %+v, want %+v", migration.version, externalID, wantID)
		}
	}
}

func assertRecordedMigrationChecksumsMatchEmbeddedFiles(t *testing.T, db *sql.DB) {
	t.Helper()

	assertExactRowCount(t, db, `SELECT COUNT(*) FROM schema_migrations`, len(embeddedMigrations))
	for _, migration := range embeddedMigrations {
		contents, err := migrationsFS.ReadFile(migration.file)
		if err != nil {
			t.Fatalf("failed to read embedded migration %s: %v", migration.file, err)
		}
		sum := sha256.Sum256(contents)
		want := hex.EncodeToString(sum[:])

		var checksum sql.NullString
		if err := db.QueryRow(`SELECT checksum FROM schema_migrations WHERE version = $1`, migration.version).Scan(&checksum); err != nil {
			t.Fatalf("failed to read recorded checksum for migration %d: %v", migration.version, err)
		}
		if !checksum.Valid || checksum.String != want {
			t.Fatalf("expected migration %d checksum %s, got %+v", migration.version, want, checksum)
		}
	}
}
