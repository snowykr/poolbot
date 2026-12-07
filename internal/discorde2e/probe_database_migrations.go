package discorde2e

import (
	"context"
	"errors"
	"fmt"

	"poolbot/internal/database"
)

var (
	errProbeDatabaseHasPendingMigrations    = errors.New("the probe does not migrate the database it borrows; start the current PoolBot build so it applies the pending migrations, then run the probe again")
	errProbeDatabaseHistoryDiffersFromBuild = errors.New("the probe does not borrow a database whose applied migrations differ from this build; the PoolBot it starts would reject the same history")
)

type migrationHistoryInspector interface {
	InspectMigrationHistory(ctx context.Context) (database.MigrationHistoryStatus, error)
}

func requireMigratedProbeDatabase(ctx context.Context, db migrationHistoryInspector) error {
	history, err := db.InspectMigrationHistory(ctx)
	if err != nil {
		return fmt.Errorf("check PoolBot migrations: %w", err)
	}
	if history.ChecksumMismatch != nil {
		return fmt.Errorf("%w: %w", errProbeDatabaseHistoryDiffersFromBuild, history.ChecksumMismatch)
	}
	if len(history.PendingVersions) > 0 {
		return fmt.Errorf("%w: pending versions %v", errProbeDatabaseHasPendingMigrations, history.PendingVersions)
	}
	return nil
}
