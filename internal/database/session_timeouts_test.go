package database

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
	"time"
)

func TestNewAppliesSessionTimeoutsToEveryPooledConnection(t *testing.T) {
	t.Parallel()
	db := newEmptyTestDatabase(t).connect(t)
	ctx := t.Context()
	const pooledConnections = 3
	for range pooledConnections {
		conn := mustConn(ctx, t, db.DB())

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
	t.Parallel()
	target := newEmptyTestDatabase(t)
	db := target.connect(t, "lock_timeout=250")
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}
	db.DB().SetMaxOpenConns(1)

	stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	insertPostgresChannel(t, db.DB(), true, "inactive", 600, &stored)
	expected := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")

	ctx := t.Context()
	holder, err := target.open(t).BeginTx(ctx, nil)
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
	advanced, err := db.AdvanceInactiveActivity(ctx, *expected, later, false)
	if advanced != nil || !isPostgresError(err, postgresLockNotAvailable) {
		t.Fatalf("expected blocked advance to fail with lock timeout, got %+v: %v", advanced, err)
	}

	if err := holder.Rollback(); err != nil {
		t.Fatalf("failed to release channel row lock: %v", err)
	}
	if persisted := mustReadCleanupPolicy(t, db, expected.GuildID, expected.ChannelID); !reflect.DeepEqual(persisted, expected) {
		t.Fatalf("timed-out advance changed row: before %+v, after %+v", expected, persisted)
	}
	advanced, err = db.AdvanceInactiveActivity(ctx, *expected, later, false)
	if err != nil || advanced == nil {
		t.Fatalf("expected pooled connection to advance after the lock was released, got %+v: %v", advanced, err)
	}
	want := *expected
	want.LastActivity = &later
	want.ConfigGeneration++
	want.UpdatedAt = advanced.UpdatedAt
	if !reflect.DeepEqual(advanced, &want) {
		t.Fatalf("advance returned %+v, want the original policy with arm %v at generation %d", advanced, later, want.ConfigGeneration)
	}
	if persisted := mustReadCleanupPolicy(t, db, expected.GuildID, expected.ChannelID); !reflect.DeepEqual(persisted, advanced) {
		t.Fatalf("advance returned %+v, but persisted %+v", advanced, persisted)
	}
}

func TestMigrateOutlivesPooledTimeoutsWhileBlocked(t *testing.T) {
	t.Parallel()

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
			t.Parallel()
			target := newEmptyTestDatabase(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			rawDB := target.open(t)
			applyEmbeddedMigrationsThrough(t, rawDB, tc.appliedVersions)

			holderConn := mustConn(ctx, t, rawDB)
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

			db := target.connect(t, tc.pooledSetting+"="+tc.pooledTimeout.String())

			migrated := make(chan error, 1)
			go func() {
				migrated <- db.Migrate()
			}()

			waitForSessionBlockedLongerThan(ctx, t, rawDB, holderPID, 3*tc.pooledTimeout, migrated)

			if err := holder.Rollback(); err != nil {
				t.Fatalf("failed to release blocking lock: %v", err)
			}
			if err := awaitPostgresResult(ctx, t, migrated); err != nil {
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
