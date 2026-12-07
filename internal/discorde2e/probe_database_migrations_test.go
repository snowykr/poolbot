package discorde2e

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"poolbot/internal/database"
)

type migrationHistoryInspectorFunc func(ctx context.Context) (database.MigrationHistoryStatus, error)

func (f migrationHistoryInspectorFunc) InspectMigrationHistory(ctx context.Context) (database.MigrationHistoryStatus, error) {
	return f(ctx)
}

func TestProbeRefusesDatabaseWithPendingMigrations(t *testing.T) {
	errHistoryUnreadable := errors.New("history unreadable")
	checksumMismatch := fmt.Errorf("%w: version 7", database.ErrMigrationChecksumMismatch)

	tests := []struct {
		name    string
		history database.MigrationHistoryStatus
		readErr error
		wantErr error
	}{
		{name: "fully migrated database is accepted"},
		{name: "pending migrations are refused", history: database.MigrationHistoryStatus{PendingVersions: []int{24}}, wantErr: errProbeDatabaseHasPendingMigrations},
		{name: "applied migration differing from its embedded file is refused", history: database.MigrationHistoryStatus{ChecksumMismatch: checksumMismatch}, wantErr: database.ErrMigrationChecksumMismatch},
		{name: "unreadable history is refused", readErr: errHistoryUnreadable, wantErr: errHistoryUnreadable},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := requireMigratedProbeDatabase(context.Background(), migrationHistoryInspectorFunc(func(context.Context) (database.MigrationHistoryStatus, error) {
				return test.history, test.readErr
			}))
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("requireMigratedProbeDatabase error = %v, want %v", err, test.wantErr)
			}
		})
	}
}
