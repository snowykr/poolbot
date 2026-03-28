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
