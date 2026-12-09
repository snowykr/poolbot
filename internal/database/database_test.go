package database

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNewReturnsPingErrorForUnreachableDatabase(t *testing.T) {
	t.Parallel()
	_, err := New("postgres://poolbot@127.0.0.1:1/poolbot?sslmode=disable&connect_timeout=1")
	if err == nil {
		t.Fatal("expected unreachable database error")
	}
	if !strings.Contains(err.Error(), "failed to ping database") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCloseHandlesNilDB(t *testing.T) {
	t.Parallel()
	db := &Database{}
	if err := db.Close(); err != nil {
		t.Fatalf("expected nil database close to succeed, got %v", err)
	}
}

func TestPostgresContainerOwner(t *testing.T) {
	for _, tc := range []struct {
		name          string
		closeEarly    bool
		launchFailure bool
		removeFailure bool
	}{
		{name: "EOF while launch is blocked", closeEarly: true},
		{name: "normal shutdown"},
		{name: "failed launch after registration", launchFailure: true},
		{name: "failed removal is reported", removeFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			const name = "poolbot-db-test-fake"
			docker := filepath.Join(dir, "docker")
			const fakeDocker = `#!/bin/sh
set -eu
dir=${0%/*}
case "$1" in
run)
    case $2 in success|fail-launch|fail-remove) ;; *) exit 2 ;; esac
    printf '%s\n' "$$" > "$dir/launch-pid"
    while [ ! -f "$dir/release-launch" ]; do sleep 0.01; done
    printf '%s\n' "$2" > "$dir/registered"
    if [ "$2" = fail-launch ]; then
        echo 'fake launch failed after registration' >&2
        exit 7
    fi
    ;;
rm)
    [ "$#" = 3 ] && [ "$2" = -f ] && [ "$3" = poolbot-db-test-fake ] || exit 2
    if [ ! -f "$dir/registered" ] || kill -0 "$(cat "$dir/launch-pid")" 2>/dev/null; then
        echo 'removal raced with launch' >&2
        exit 8
    fi
    if [ "$(cat "$dir/registered")" = fail-remove ]; then
        echo 'fake cleanup refused' >&2
        exit 9
    fi
    mv "$dir/registered" "$dir/removed"
    ;;
*) exit 2 ;;
esac
`
			if err := os.WriteFile(docker, []byte(fakeDocker), 0700); err != nil {
				t.Fatal(err)
			}
			mode := "success"
			if tc.launchFailure {
				mode = "fail-launch"
			}
			if tc.removeFailure {
				mode = "fail-remove"
			}
			owner, err := startPostgresContainerOwner(docker, name, "", "run", mode)
			if err != nil {
				t.Fatal(err)
			}
			releasePath := filepath.Join(dir, "release-launch")
			t.Cleanup(func() {
				// Release even on assertion failure; otherwise the fake CLI cannot exit.
				_ = os.WriteFile(releasePath, nil, 0600)
				_ = owner.stop()
			})

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			waitForFakeDockerLaunch(ctx, t, filepath.Join(dir, "launch-pid"))
			if tc.closeEarly {
				// Model a parent giving up before the CLI finishes, then allow the
				// fake daemon to register. Its rm rejects any attempt before run exits.
				gaveUp, cancelWait := context.WithCancel(ctx)
				cancelWait()
				if err := owner.awaitLaunch(gaveUp); !errors.Is(err, context.Canceled) {
					t.Fatalf("expected the parent to stop waiting without canceling launch, got %v", err)
				}
				if err := owner.input.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(releasePath, nil, 0600); err != nil {
				t.Fatal(err)
			}
			launchErr := owner.awaitLaunch(ctx)
			if tc.launchFailure {
				if launchErr == nil || !strings.Contains(launchErr.Error(), "fake launch failed after registration") {
					t.Fatalf("expected fake launch diagnostics, got %v", launchErr)
				}
				// A failed launch must trigger cleanup even while the parent pipe stays open.
				select {
				case <-owner.done:
				case <-ctx.Done():
					t.Fatal("failed launch did not trigger cleanup")
				}
			} else if launchErr != nil {
				t.Fatal(launchErr)
			}
			if !tc.closeEarly && !tc.launchFailure {
				if _, err := os.Stat(filepath.Join(dir, "registered")); err != nil {
					t.Fatalf("container should still be registered after successful launch: %v", err)
				}
			}
			if err := owner.stop(); tc.removeFailure {
				if err == nil || !strings.Contains(err.Error(), "fake cleanup refused") {
					t.Fatalf("expected fake removal diagnostics, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if _, err := os.Stat(filepath.Join(dir, "removed")); err != nil {
				t.Fatalf("named cleanup did not remove the registered container: %v", err)
			}
		})
	}
}

func waitForFakeDockerLaunch(ctx context.Context, t *testing.T, path string) {
	t.Helper()

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := os.Stat(path)
		if err == nil {
			return
		}
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("fake Docker launch did not reach its gate: %v", ctx.Err())
		}
	}
}

func TestPostgresTemplateMigratorStopsWhenCanceled(t *testing.T) {
	t.Parallel()
	target := newEmptyTestDatabase(t)
	raw := target.open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	holder, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin template migrator lock holder: %v", err)
	}
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationAdvisoryLockKey); err != nil {
		t.Fatalf("failed to hold the migration advisory lock: %v", err)
	}

	migrateCtx, cancelMigrate := context.WithCancel(ctx)
	defer cancelMigrate()
	finished := make(chan error, 1)
	go func() { finished <- runPostgresTemplateMigration(migrateCtx, target.dsn) }()
	awaitDatabaseCondition(ctx, t, raw, finished, "template migrator to queue for the advisory lock", `
		SELECT EXISTS (
			SELECT FROM pg_locks
			WHERE locktype = 'advisory'
			  AND NOT granted
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			  AND ((classid::bigint << 32) | objid::bigint) = $1
		)
	`, migrationAdvisoryLockKey)

	cancelMigrate()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation while advisory lock is still held, got %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("template migrator did not stop after cancellation: %v", ctx.Err())
	}
	var hasHistory bool
	if err := raw.QueryRowContext(ctx, `SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&hasHistory); err != nil || hasHistory {
		t.Fatalf("expected no migration history after cancellation, got exists=%t: %v", hasHistory, err)
	}
}

func TestPostgresFixturesIsolateAndDropDatabases(t *testing.T) {
	t.Parallel()
	migrated := newTestDatabase(t)
	insertPostgresChannel(t, migrated.DB(), true, "inactive", 600, nil)

	var databases []string
	recordDatabase := func(t *testing.T, db *sql.DB) {
		t.Helper()
		var name string
		if err := db.QueryRowContext(t.Context(), `SELECT current_database()`).Scan(&name); err != nil {
			t.Fatalf("failed to identify fixture database: %v", err)
		}
		databases = append(databases, name)
	}
	t.Run("empty fixture has no application schema", func(t *testing.T) {
		db := newEmptyTestDatabase(t).open(t)
		recordDatabase(t, db)
		var hasSchema bool
		if err := db.QueryRowContext(t.Context(), `SELECT to_regclass('public.schema_migrations') IS NOT NULL OR to_regclass('public.channels') IS NOT NULL`).Scan(&hasSchema); err != nil || hasSchema {
			t.Fatalf("expected an empty database, found schema=%t: %v", hasSchema, err)
		}
	})
	t.Run("migrated fixture clones schema but not another fixture's data", func(t *testing.T) {
		db := newTestDatabase(t).DB()
		recordDatabase(t, db)
		assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, db)
		assertExactRowCount(t, db, `SELECT COUNT(*) FROM channels`, 0)
	})
	assertExactRowCount(t, migrated.DB(), `SELECT COUNT(*) FROM channels`, 1)

	// Each child fixture has already been closed and dropped; the outer fixture is still usable.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, name := range databases {
		var exists bool
		if err := testServer.admin.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, name).Scan(&exists); err != nil || exists {
			t.Fatalf("expected child fixture %q to be dropped, found exists=%t: %v", name, exists, err)
		}
	}
}
