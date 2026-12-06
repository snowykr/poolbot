package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"slices"
	"testing"
)

func TestPendingMigrationInspectionComparesRecordedChecksumsWithoutChangingHistory(t *testing.T) {
	tests := []struct {
		name         string
		alterHistory string
		alterArgs    []any
		wantMismatch bool
	}{
		{
			name:         "recorded checksum differs from the embedded file",
			alterHistory: `UPDATE schema_migrations SET checksum = $1 WHERE version = 7`,
			alterArgs:    []any{hex.EncodeToString(make([]byte, sha256.Size))},
			wantMismatch: true,
		},
		{
			name:         "checksum was never recorded",
			alterHistory: `UPDATE schema_migrations SET checksum = NULL WHERE version = 7`,
		},
		{
			name:         "history predates the checksum column",
			alterHistory: `ALTER TABLE schema_migrations DROP COLUMN checksum`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fresh := newFreshPostgresTestDatabase(t)
			db, err := New(fresh.dsn)
			if err != nil {
				t.Fatalf("failed to open fresh database: %v", err)
			}
			defer func() {
				_ = db.Close()
			}()
			ctx := context.Background()

			if err := db.Migrate(); err != nil {
				t.Fatalf("Migrate returned error: %v", err)
			}
			if _, err := db.DB().ExecContext(ctx, test.alterHistory, test.alterArgs...); err != nil {
				t.Fatalf("failed to alter migration history: %v", err)
			}
			before := migrationHistoryRows(ctx, t, db.DB())

			status, err := db.InspectMigrationHistory(ctx)
			if err != nil {
				t.Fatalf("InspectMigrationHistory returned error: %v", err)
			}
			if len(status.PendingVersions) != 0 {
				t.Fatalf("pending = %v, want none", status.PendingVersions)
			}
			if test.wantMismatch && !errors.Is(status.ChecksumMismatch, ErrMigrationChecksumMismatch) {
				t.Fatalf("checksum mismatch = %v, want ErrMigrationChecksumMismatch", status.ChecksumMismatch)
			}
			if !test.wantMismatch && status.ChecksumMismatch != nil {
				t.Fatalf("checksum mismatch = %v, want none", status.ChecksumMismatch)
			}
			if after := migrationHistoryRows(ctx, t, db.DB()); !slices.Equal(before, after) {
				t.Fatalf("InspectMigrationHistory changed the migration history:\nbefore %v\nafter  %v", before, after)
			}
		})
	}
}

func migrationHistoryRows(ctx context.Context, t *testing.T, db *sql.DB) []string {
	t.Helper()

	rows, err := db.QueryContext(ctx, `SELECT to_jsonb(m)::text FROM schema_migrations m ORDER BY version`)
	if err != nil {
		t.Fatalf("failed to read migration history: %v", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var history []string
	for rows.Next() {
		var row string
		if err := rows.Scan(&row); err != nil {
			t.Fatalf("failed to scan migration history: %v", err)
		}
		history = append(history, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed to iterate migration history: %v", err)
	}
	return history
}
