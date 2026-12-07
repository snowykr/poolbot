package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"testing"
	"time"
)

func TestMigrateSerializesConcurrentRunsBehindAdvisoryLock(t *testing.T) {
	tc := newFreshPostgresTestDatabase(t)
	ctx := context.Background()

	observerDB := tc.open(t)
	defer func() {
		_ = observerDB.Close()
	}()
	holder := mustConn(ctx, t, observerDB)
	defer func() {
		_ = holder.Close()
	}()
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLockKey); err != nil {
		t.Fatalf("failed to hold migration advisory lock: %v", err)
	}

	const migrators = 2
	results := make(chan error, migrators)
	for range migrators {
		db, err := New(tc.dsn)
		if err != nil {
			t.Fatalf("failed to open database wrapper: %v", err)
		}
		defer func() {
			_ = db.Close()
		}()
		go func() {
			results <- db.Migrate()
		}()
	}

	waitForMigrationLockWaiters(ctx, t, observerDB, migrators)

	var migrationsTable sql.NullString
	if err := observerDB.QueryRowContext(ctx, `SELECT to_regclass('public.schema_migrations')::text`).Scan(&migrationsTable); err != nil {
		t.Fatalf("failed to look up schema_migrations: %v", err)
	}
	if migrationsTable.Valid {
		t.Fatal("expected no migration work before the advisory lock is granted")
	}

	var released bool
	if err := holder.QueryRowContext(ctx, `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLockKey).Scan(&released); err != nil || !released {
		t.Fatalf("failed to release migration advisory lock: released=%t err=%v", released, err)
	}

	for range migrators {
		if err := <-results; err != nil {
			t.Fatalf("concurrent Migrate returned error: %v", err)
		}
	}

	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, observerDB)
}

func TestMigrateRollsBackMigrationWhenVersionRowInsertFails(t *testing.T) {
	tc := newFreshPostgresTestDatabase(t)
	rawDB := tc.open(t)
	defer func() {
		_ = rawDB.Close()
	}()

	const rejectedVersion = 4
	createSchemaMigrationsTable(t, rawDB)
	if _, err := rawDB.Exec(fmt.Sprintf(`ALTER TABLE schema_migrations ADD CONSTRAINT reject_version CHECK (version <> %d)`, rejectedVersion)); err != nil {
		t.Fatalf("failed to install version-row rejection: %v", err)
	}

	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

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
	tc := newFreshPostgresTestDatabase(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}
	if _, err := db.DB().Exec(`UPDATE schema_migrations SET checksum = $1 WHERE version = 7`, hex.EncodeToString(make([]byte, sha256.Size))); err != nil {
		t.Fatalf("failed to record a different checksum: %v", err)
	}

	err = db.Migrate()
	if !errors.Is(err, ErrMigrationChecksumMismatch) {
		t.Fatalf("expected ErrMigrationChecksumMismatch, got %v", err)
	}
}

func TestMigrateBackfillsChecksumsForHistoryRecordedWithoutThem(t *testing.T) {
	tc := newFreshPostgresTestDatabase(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	const legacyVersions = 23
	createSchemaMigrationsTable(t, legacyDB)
	for _, migration := range embeddedMigrations[:legacyVersions] {
		applyEmbeddedMigration(t, legacyDB, migration.file)
		markMigrationAppliedForTest(t, legacyDB, migration.version)
	}

	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error for history without checksums: %v", err)
	}
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, legacyDB)
}

func newFreshPostgresTestDatabase(t *testing.T) postgresTestContainer {
	t.Helper()

	shared, err := url.Parse(repositoryTestHarnessFor(t).dsn)
	if err != nil {
		t.Fatalf("failed to parse shared postgres test DSN: %v", err)
	}
	admin, err := sql.Open("pgx", shared.String())
	if err != nil {
		t.Fatalf("failed to open shared postgres test server: %v", err)
	}
	defer func() {
		_ = admin.Close()
	}()

	name := fmt.Sprintf("poolbot_fresh_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatalf("failed to create fresh postgres test database: %v", err)
	}

	shared.Path = "/" + name
	return postgresTestContainer{dsn: shared.String()}
}

func waitForMigrationLockWaiters(ctx context.Context, t *testing.T, observer *sql.DB, want int) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var waiting int
		if err := observer.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM pg_locks
			WHERE locktype = 'advisory'
			  AND NOT granted
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			  AND ((classid::bigint << 32) | objid::bigint) = $1
		`, migrationAdvisoryLockKey).Scan(&waiting); err != nil {
			t.Fatalf("failed to query advisory lock waiters: %v", err)
		}
		if waiting == want {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for %d sessions to queue on the migration advisory lock", want)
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
