package database

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestNewAppliesSessionTimeoutsToEveryPooledConnection(t *testing.T) {
	tc := newFreshPostgresTestDatabase(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	ctx := context.Background()
	const pooledConnections = 3
	for range pooledConnections {
		conn := mustConn(ctx, t, db.DB())
		defer func() {
			_ = conn.Close()
		}()

		for setting, want := range map[string]time.Duration{
			"statement_timeout":                   statementTimeout,
			"lock_timeout":                        lockTimeout,
			"idle_in_transaction_session_timeout": idleInTransactionSessionTimeout,
		} {
			var milliseconds int64
			if err := conn.QueryRowContext(ctx, `SELECT setting::bigint FROM pg_settings WHERE name = $1`, setting).Scan(&milliseconds); err != nil {
				t.Fatalf("failed to read %s: %v", setting, err)
			}
			if milliseconds != want.Milliseconds() {
				t.Fatalf("expected %s of %s on every pooled connection, got %dms", setting, want, milliseconds)
			}
		}
	}
}

func TestRepositoryCallBlockedOnRowLockTimesOutAndLeavesPoolUsable(t *testing.T) {
	tc := newFreshPostgresTestDatabase(t)
	db, err := New(tc.dsn + "&lock_timeout=250")
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}
	db.DB().SetMaxOpenConns(1)

	stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	insertPostgresChannel(t, db.DB(), true, "inactive", 600, &stored)

	ctx := context.Background()
	holderDB := tc.open(t)
	defer func() {
		_ = holderDB.Close()
	}()
	holder, err := holderDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin row-lock holder transaction: %v", err)
	}
	defer func() {
		_ = holder.Rollback()
	}()
	if _, err := holder.ExecContext(ctx, `SELECT id FROM channels WHERE guild_id = $1 AND channel_id = $2 FOR UPDATE`, "guild-1", "channel-1"); err != nil {
		t.Fatalf("failed to hold channel row lock: %v", err)
	}

	later := stored.Add(time.Hour)
	_, err = db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &later)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != postgresLockNotAvailable {
		t.Fatalf("expected blocked repository call to fail with lock timeout, got %v", err)
	}

	if err := holder.Rollback(); err != nil {
		t.Fatalf("failed to release channel row lock: %v", err)
	}
	decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &later)
	if err != nil {
		t.Fatalf("expected pooled connection to stay usable after the timeout, got %v", err)
	}
	if decision == nil {
		t.Fatal("expected repository call to update the row once the lock was released")
	}
}

func TestMigrateOutlivesPooledTimeoutsWhileBlocked(t *testing.T) {
	for _, tc := range []struct {
		name            string
		pooledSetting   string
		pooledTimeout   time.Duration
		appliedVersions int
		blockMigration  string
		blockArgs       []any
	}{
		{
			name:           "waiting for the migration lock longer than lock_timeout",
			pooledSetting:  "lock_timeout",
			pooledTimeout:  100 * time.Millisecond,
			blockMigration: `SELECT pg_advisory_xact_lock($1)`,
			blockArgs:      []any{migrationAdvisoryLockKey},
		},
		{
			name:            "migration statement running longer than statement_timeout",
			pooledSetting:   "statement_timeout",
			pooledTimeout:   300 * time.Millisecond,
			appliedVersions: 3,
			blockMigration:  `LOCK TABLE channels IN ACCESS EXCLUSIVE MODE`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			container := newFreshPostgresTestDatabase(t)
			ctx := context.Background()
			rawDB := container.open(t)
			defer func() {
				_ = rawDB.Close()
			}()

			createSchemaMigrationsTable(t, rawDB)
			for _, migration := range embeddedMigrations[:tc.appliedVersions] {
				applyEmbeddedMigration(t, rawDB, migration.file)
				markMigrationAppliedForTest(t, rawDB, migration.version)
			}

			holderConn := mustConn(ctx, t, rawDB)
			defer func() {
				_ = holderConn.Close()
			}()
			holderPID := backendPID(ctx, t, holderConn)
			holder, err := holderConn.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("failed to begin blocking transaction: %v", err)
			}
			defer func() {
				_ = holder.Rollback()
			}()
			if _, err := holder.ExecContext(ctx, tc.blockMigration, tc.blockArgs...); err != nil {
				t.Fatalf("failed to take blocking lock: %v", err)
			}

			db, err := New(container.dsn + "&" + tc.pooledSetting + "=" + tc.pooledTimeout.String())
			if err != nil {
				t.Fatalf("failed to open database wrapper: %v", err)
			}
			defer func() {
				_ = db.Close()
			}()

			migrated := make(chan error, 1)
			go func() {
				migrated <- db.Migrate()
			}()

			waitForSessionBlockedLongerThan(ctx, t, rawDB, holderPID, 3*tc.pooledTimeout, migrated)

			if err := holder.Rollback(); err != nil {
				t.Fatalf("failed to release blocking lock: %v", err)
			}
			if err := <-migrated; err != nil {
				t.Fatalf("Migrate returned error after the blocking lock was released: %v", err)
			}
			assertMigrationApplied(t, rawDB, len(embeddedMigrations))
		})
	}
}

func waitForSessionBlockedLongerThan(ctx context.Context, t *testing.T, observer *sql.DB, blockerPID int, blockedFor time.Duration, finished <-chan error) {
	t.Helper()

	deadline := time.Now().Add(blockedFor + 10*time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-finished:
			t.Fatalf("expected Migrate to keep waiting behind pid %d, but it returned: %v", blockerPID, err)
		default:
		}

		var blocked bool
		if err := observer.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_locks
				WHERE NOT granted
				  AND $1 = ANY(pg_blocking_pids(pid))
				  AND clock_timestamp() - waitstart > $2 * interval '1 microsecond'
			)
		`, blockerPID, blockedFor.Microseconds()).Scan(&blocked); err != nil {
			t.Fatalf("failed to query blocked sessions: %v", err)
		}
		if blocked {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for a session to stay blocked by pid %d for %s", blockerPID, blockedFor)
}
