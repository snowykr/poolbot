package database

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestMigrateTTSConfigTimestampsChecksForLegacyWritesAfterLockWait(t *testing.T) {
	t.Setenv("PGOPTIONS", "")
	for _, tc := range []struct {
		table  string
		insert string
	}{
		{"tts_channels", `INSERT INTO tts_channels (guild_id, channel_id) VALUES ('guild', 'channel')`},
		{"tts_user_voices", `INSERT INTO tts_user_voices (guild_id, user_id) VALUES ('guild', 'user')`},
	} {
		t.Run(tc.table, func(t *testing.T) {
			target, raw := newPre029TTSConfigFixture(t)
			before := recordedMigrationState(t, raw)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			migrator := target.connect(t, "default_transaction_isolation=repeatable%20read")
			migrationPID := singleSessionPID(ctx, t, migrator)
			writer := mustConn(ctx, t, raw)
			writerPID := backendPID(ctx, t, writer)
			tx, err := writer.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			if _, err := tx.ExecContext(ctx, `SET LOCAL TIME ZONE 'Asia/Seoul'`); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, tc.insert); err != nil {
				t.Fatal(err)
			}

			finished := make(chan error, 1)
			go func() { finished <- migrator.Migrate() }()
			waitForPostgresBlock(ctx, t, raw, finished, migrationPID, writerPID)
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := awaitPostgresResult(ctx, t, finished); err == nil || !strings.Contains(err.Error(), "migration 029 requires verified UTC provenance") {
				t.Fatalf("expected 029 to reject legacy value committed while waiting on %s, got %v", tc.table, err)
			}
			assertMigrationStateUnchanged(t, raw, before)
			assertExactRowCount(t, raw, `SELECT count(*) FROM `+tc.table+` WHERE created_at IS NOT NULL AND updated_at IS NOT NULL`, 1)
		})
	}
}
