package discorde2e

import (
	"context"
	"errors"
	"testing"
)

type pendingMigrationReaderFunc func(ctx context.Context) ([]int, error)

func (f pendingMigrationReaderFunc) PendingMigrationVersions(ctx context.Context) ([]int, error) {
	return f(ctx)
}

func TestProbeRefusesDatabaseWithPendingMigrations(t *testing.T) {
	errHistoryUnreadable := errors.New("history unreadable")

	tests := []struct {
		name    string
		pending []int
		readErr error
		wantErr error
	}{
		{name: "fully migrated database is accepted"},
		{name: "pending migrations are refused", pending: []int{24}, wantErr: errProbeDatabaseHasPendingMigrations},
		{name: "unreadable history is refused", readErr: errHistoryUnreadable, wantErr: errHistoryUnreadable},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := requireMigratedProbeDatabase(context.Background(), pendingMigrationReaderFunc(func(context.Context) ([]int, error) {
				return test.pending, test.readErr
			}))
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("requireMigratedProbeDatabase error = %v, want %v", err, test.wantErr)
			}
		})
	}
}
