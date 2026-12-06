package discorde2e

import (
	"context"
	"errors"
	"fmt"
)

var errProbeDatabaseHasPendingMigrations = errors.New("the probe does not migrate the database it borrows; start the current PoolBot build so it applies the pending migrations, then run the probe again")

type pendingMigrationReader interface {
	PendingMigrationVersions(ctx context.Context) ([]int, error)
}

func requireMigratedProbeDatabase(ctx context.Context, db pendingMigrationReader) error {
	pending, err := db.PendingMigrationVersions(ctx)
	if err != nil {
		return fmt.Errorf("check PoolBot migrations: %w", err)
	}
	if len(pending) > 0 {
		return fmt.Errorf("%w: pending versions %v", errProbeDatabaseHasPendingMigrations, pending)
	}
	return nil
}
