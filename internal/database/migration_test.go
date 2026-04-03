package database

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestMigratePeriodicToInactive(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)

	if _, err := legacyDB.Exec(`
		INSERT INTO channels (guild_id, channel_id, option, interval)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "channel-1", "periodic", 600); err != nil {
		t.Fatalf("failed to insert legacy channel config: %v", err)
	}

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

	var option string
	if err := db.DB().QueryRow(`
		SELECT option FROM channels WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1").Scan(&option); err != nil {
		t.Fatalf("failed to read migrated channel config: %v", err)
	}

	if option != "inactive" {
		t.Fatalf("expected migrated option to be inactive, got %q", option)
	}

	assertMigrationApplied(t, db.DB(), 2)
	assertMigrationApplied(t, db.DB(), 3)
	assertMigrationApplied(t, db.DB(), 4)
	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMigratePeriodicToInactiveNormalizesCaseAndWhitespace(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)

	if _, err := legacyDB.Exec(`
		INSERT INTO channels (guild_id, channel_id, option, interval)
		VALUES ($1, $2, $3, $4)
	`, "guild-legacy", "channel-legacy", "  PeRiOdIc ", 600); err != nil {
		t.Fatalf("failed to insert legacy channel config: %v", err)
	}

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

	var option string
	if err := db.DB().QueryRow(`
		SELECT option FROM channels WHERE guild_id = $1 AND channel_id = $2
	`, "guild-legacy", "channel-legacy").Scan(&option); err != nil {
		t.Fatalf("failed to read migrated channel config: %v", err)
	}

	if option != "inactive" {
		t.Fatalf("expected migrated option to be inactive, got %q", option)
	}
}

func TestMigrationsApplyCanonicalCleanupDefault(t *testing.T) {
	tc := newPostgresTestContainer(t)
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

	if _, err := db.DB().Exec(`
		INSERT INTO channels (guild_id, channel_id)
		VALUES ($1, $2)
	`, "guild-2", "channel-2"); err != nil {
		t.Fatalf("failed to insert channel with defaults: %v", err)
	}

	var option string
	if err := db.DB().QueryRow(`
		SELECT option FROM channels WHERE guild_id = $1 AND channel_id = $2
	`, "guild-2", "channel-2").Scan(&option); err != nil {
		t.Fatalf("failed to read inserted channel config: %v", err)
	}

	if option != "inactive" {
		t.Fatalf("expected default option to be inactive, got %q", option)
	}

	assertMigrationApplied(t, db.DB(), 3)
	assertMigrationApplied(t, db.DB(), 4)
	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMigrateAddsAndBackfillsChannelConfigGeneration(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)
	markMigrationAppliedForTest(t, legacyDB, 2)
	markMigrationAppliedForTest(t, legacyDB, 3)

	if _, err := legacyDB.Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-legacy", "channel-legacy", true, "inactive", 600); err != nil {
		t.Fatalf("failed to insert pre-004 channel config: %v", err)
	}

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

	var configGeneration int64
	if err := db.DB().QueryRow(`
		SELECT config_generation
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-legacy", "channel-legacy").Scan(&configGeneration); err != nil {
		t.Fatalf("failed to read migrated config_generation: %v", err)
	}
	if configGeneration != 1 {
		t.Fatalf("expected migrated config_generation to backfill to 1, got %d", configGeneration)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-new", "channel-new", true, "inactive", 300); err != nil {
		t.Fatalf("failed to insert post-migration channel config: %v", err)
	}

	var defaultGeneration int64
	if err := db.DB().QueryRow(`
		SELECT config_generation
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-new", "channel-new").Scan(&defaultGeneration); err != nil {
		t.Fatalf("failed to read default config_generation: %v", err)
	}
	if defaultGeneration != 1 {
		t.Fatalf("expected default config_generation to be 1, got %d", defaultGeneration)
	}

	assertMigrationApplied(t, db.DB(), 4)
	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpiryMigrationCreatesSchema(t *testing.T) {
	tc := newPostgresTestContainer(t)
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

	rows, err := db.DB().Query(`
		SELECT column_name
		FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'message_expiries'
		ORDER BY ordinal_position
	`)
	if err != nil {
		t.Fatalf("failed to query message_expiries columns: %v", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			t.Fatalf("failed to scan message_expiries column: %v", err)
		}
		columns = append(columns, column)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed while reading message_expiries columns: %v", err)
	}

	wantColumns := []string{
		"id",
		"guild_id",
		"channel_id",
		"message_id",
		"source",
		"created_at",
		"expires_at",
		"available_at",
		"config_generation",
		"attempts",
		"state",
		"lease_token",
		"lease_until",
		"worker_id",
		"last_error",
		"inserted_at",
		"updated_at",
	}

	if len(columns) != len(wantColumns) {
		t.Fatalf("expected %d message_expiries columns, got %d: %v", len(wantColumns), len(columns), columns)
	}
	for i, want := range wantColumns {
		if columns[i] != want {
			t.Fatalf("expected message_expiries column %d to be %q, got %q", i, want, columns[i])
		}
	}

	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpiryIndexMigrationCreatesPlannedIndexes(t *testing.T) {
	tc := newPostgresTestContainer(t)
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

	indexDefs := map[string]string{}
	rows, err := db.DB().Query(`
		SELECT indexname, indexdef
		FROM pg_indexes
		WHERE schemaname = 'public' AND tablename = 'message_expiries'
	`)
	if err != nil {
		t.Fatalf("failed to query message_expiries indexes: %v", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	for rows.Next() {
		var name string
		var def string
		if err := rows.Scan(&name, &def); err != nil {
			t.Fatalf("failed to scan message_expiries index: %v", err)
		}
		indexDefs[name] = def
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed while reading message_expiries indexes: %v", err)
	}

	assertIndexDefinitionContains(t, indexDefs, "message_expiries_message_id_key", "UNIQUE")
	assertIndexDefinitionContains(t, indexDefs, "message_expiries_message_id_key", "(message_id)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_available_expires_id", "(available_at, expires_at, id)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_available_expires_id", "WHERE (state = 'pending'::text)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_due_at_id", "GREATEST(available_at, expires_at)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_due_at_id", "WHERE (state = 'pending'::text)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_active_lease_until", "(lease_until)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_active_lease_until", "WHERE (state = ANY (ARRAY['leased'::text, 'deleting'::text]))")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_channel_expires_at", "(channel_id, expires_at)")
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpiryDeletingStateMigrationAllowsAuthorizedDeleteState(t *testing.T) {
	tc := newPostgresTestContainer(t)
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

	createdAt := time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC)
	leaseUntil := createdAt.Add(2 * time.Minute)
	if _, err := db.DB().Exec(`
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, state, lease_token, lease_until, worker_id
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`, "guild-1", "channel-1", "message-deleting", "user_message", createdAt, createdAt.Add(time.Minute), createdAt.Add(time.Minute), 1, "deleting", "lease-token", leaseUntil, "worker-1"); err != nil {
		t.Fatalf("expected deleting state insert to succeed after migration, got %v", err)
	}

	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpiryUniqueMessageID(t *testing.T) {
	tc := newPostgresTestContainer(t)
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

	createdAt := time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC)
	if _, err := db.DB().Exec(`
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, "guild-1", "channel-1", "message-1", "user_message", createdAt, createdAt.Add(5*time.Minute), createdAt.Add(5*time.Minute), 1); err != nil {
		t.Fatalf("failed to insert first message expiry row: %v", err)
	}

	_, err = db.DB().Exec(`
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, "guild-1", "channel-2", "message-1", "bot_followup", createdAt, createdAt.Add(10*time.Minute), createdAt.Add(10*time.Minute), 2)
	if err == nil {
		t.Fatal("expected duplicate message_id insert to fail")
	}
	if !strings.Contains(err.Error(), "message_expiries_message_id_key") {
		t.Fatalf("expected duplicate message_id error to reference unique constraint, got %v", err)
	}
}

func assertIndexDefinitionContains(t *testing.T, indexDefs map[string]string, indexName string, want string) {
	t.Helper()

	indexDef, ok := indexDefs[indexName]
	if !ok {
		t.Fatalf("expected index %q to exist, found %v", indexName, indexDefs)
	}
	if !strings.Contains(indexDef, want) {
		t.Fatalf("expected index %q definition to contain %q, got %q", indexName, want, indexDef)
	}
}

type postgresTestContainer struct {
	dsn string
}

func requireDockerPostgres(t *testing.T) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping Docker-backed Postgres migration test in short mode")
	}

	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("skipping Docker-backed Postgres migration test: docker not found: %v", err)
	}

	cmd := exec.Command("docker", "info")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("skipping Docker-backed Postgres migration test: docker unavailable: %v\n%s", err, strings.TrimSpace(string(output)))
	}
}

func newPostgresTestContainer(t *testing.T) postgresTestContainer {
	t.Helper()
	requireDockerPostgres(t)

	name := fmt.Sprintf("poolbot-db-test-%d", time.Now().UnixNano())
	password := randomTestPassword(t)
	runDockerCommand(t, "run", "-d", "--rm", "--name", name, "-e", "POSTGRES_DB=poolbot_test", "-e", "POSTGRES_USER=poolbot", "-e", "POSTGRES_PASSWORD="+password, "-p", "127.0.0.1::5432", "postgres:16-alpine")
	t.Cleanup(func() {
		runDockerCommand(t, "rm", "-f", name)
	})

	hostPort := strings.TrimSpace(runDockerCommand(t, "inspect", "-f", `{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}`, name))
	if hostPort == "" {
		t.Fatal("failed to resolve mapped postgres port")
	}

	tc := postgresTestContainer{
		dsn: fmt.Sprintf("postgres://poolbot:%s@127.0.0.1:%s/poolbot_test?sslmode=disable", password, hostPort),
	}

	deadline := time.Now().Add(60 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		db, err := sql.Open("pgx", tc.dsn)
		if err == nil {
			lastErr = db.Ping()
			_ = db.Close()
			if lastErr == nil {
				return tc
			}
		} else {
			lastErr = err
		}

		time.Sleep(500 * time.Millisecond)
	}

	t.Fatalf("postgres test container did not become ready: %v", lastErr)
	return postgresTestContainer{}
}

func randomTestPassword(t *testing.T) string {
	t.Helper()

	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("failed to generate test database password: %v", err)
	}

	return hex.EncodeToString(buf)
}

func (tc postgresTestContainer) open(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("pgx", tc.dsn)
	if err != nil {
		t.Fatalf("failed to open postgres connection: %v", err)
	}

	return db
}

func applyEmbeddedMigration(t *testing.T, db *sql.DB, file string) {
	t.Helper()

	migrationSQL, err := migrationsFS.ReadFile(file)
	if err != nil {
		t.Fatalf("failed to read embedded migration %s: %v", file, err)
	}

	if _, err := db.Exec(string(migrationSQL)); err != nil {
		t.Fatalf("failed to execute embedded migration %s: %v", file, err)
	}
}

func createSchemaMigrationsTable(t *testing.T, db *sql.DB) {
	t.Helper()

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version INTEGER PRIMARY KEY,
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
	`); err != nil {
		t.Fatalf("failed to create schema_migrations table: %v", err)
	}
}

func markMigrationAppliedForTest(t *testing.T, db *sql.DB, version int) {
	t.Helper()

	if _, err := db.Exec(`INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
		t.Fatalf("failed to mark migration %d as applied: %v", version, err)
	}
}

func assertMigrationApplied(t *testing.T, db *sql.DB, version int) {
	t.Helper()

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM schema_migrations WHERE version = $1`, version).Scan(&count); err != nil {
		t.Fatalf("failed to query schema_migrations for version %d: %v", version, err)
	}

	if count != 1 {
		t.Fatalf("expected migration %d to be marked applied once, got %d", version, count)
	}
}

func runDockerCommand(t *testing.T, args ...string) string {
	t.Helper()

	cmd := exec.Command("docker", args...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s failed: %v\n%s", strings.Join(args, " "), err, output)
	}

	return string(output)
}
