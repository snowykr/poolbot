package database

import (
	"context"
	"database/sql"
	"testing"
)

func TestPendingMigrationVersionsReportsUnappliedMigrationsWithoutTouchingTheDatabase(t *testing.T) {
	fresh := newFreshPostgresTestDatabase(t)
	db, err := New(fresh.dsn)
	if err != nil {
		t.Fatalf("failed to open fresh database: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()
	ctx := context.Background()

	status, err := db.InspectMigrationHistory(ctx)
	if err != nil {
		t.Fatalf("InspectMigrationHistory on a fresh database returned error: %v", err)
	}
	pending := status.PendingVersions
	if len(pending) != len(embeddedMigrations) {
		t.Fatalf("fresh database pending = %v, want all %d embedded migrations", pending, len(embeddedMigrations))
	}
	var history sql.NullString
	if err := db.DB().QueryRowContext(ctx, `SELECT to_regclass('public.schema_migrations')::text`).Scan(&history); err != nil {
		t.Fatalf("failed to look up schema_migrations: %v", err)
	}
	if history.Valid {
		t.Fatalf("InspectMigrationHistory created %s on a fresh database", history.String)
	}

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = $1`, embeddedMigrations[len(embeddedMigrations)-1].version); err != nil {
		t.Fatalf("failed to forget the newest migration: %v", err)
	}
	status, err = db.InspectMigrationHistory(ctx)
	if err != nil {
		t.Fatalf("InspectMigrationHistory returned error: %v", err)
	}
	pending = status.PendingVersions
	newest := embeddedMigrations[len(embeddedMigrations)-1].version
	if len(pending) != 1 || pending[0] != newest {
		t.Fatalf("pending = %v, want only version %d", pending, newest)
	}
}
