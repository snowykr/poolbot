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
