package database

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
)

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type ttsChannelRow struct {
	guildID           string
	channelID         *string
	externalBotUserID *string
	chatRoleID        *string
	configGeneration  *int64
	enabled           bool
}

const (
	postgresChannelsUpdateBarrierLockID    = 2955616683
	postgresTTSChannelsUpdateBarrierLockID = 2955616684
)

func TestPostgresLastActivityLockProof(t *testing.T) {
	tc := newPostgresTestContainer(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}

	stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	insertPostgresChannel(t, db.DB(), true, "inactive", 600, &stored)

	ctx := context.Background()
	updaterDB := tc.open(t)
	defer func() {
		_ = updaterDB.Close()
	}()
	writerDB := tc.open(t)
	defer func() {
		_ = writerDB.Close()
	}()
	observerDB := tc.open(t)
	defer func() {
		_ = observerDB.Close()
	}()

	updaterConn := mustConn(ctx, t, updaterDB)
	defer func() {
		_ = updaterConn.Close()
	}()
	writerConn := mustConn(ctx, t, writerDB)
	defer func() {
		_ = writerConn.Close()
	}()

	updaterPID := backendPID(ctx, t, updaterConn)
	writerPID := backendPID(ctx, t, writerConn)
	if updaterPID == writerPID {
		t.Fatalf("expected distinct postgres sessions, got shared pid %d", updaterPID)
	}

	txA, err := updaterConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin updater transaction: %v", err)
	}
	defer func() {
		_ = txA.Rollback()
	}()

	updatedAt := time.Date(2026, time.March, 11, 18, 0, 0, 123456000, time.UTC)
	result, err := txA.ExecContext(ctx, `
		UPDATE channels
		SET last_activity = $1, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $2
		  AND channel_id = $3
		  AND enabled = true
		  AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND (last_activity IS NULL OR last_activity < $1)
	`, updatedAt, "guild-1", "channel-1")
	if err != nil {
		t.Fatalf("failed to run conditional updater statement: %v", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		t.Fatalf("failed to get updater rows affected: %v", err)
	}
	if rowsAffected != 1 {
		t.Fatalf("expected updater to affect 1 row, got %d", rowsAffected)
	}

	writerErrCh := make(chan error, 1)
	go func() {
		txB, err := writerConn.BeginTx(ctx, nil)
		if err != nil {
			writerErrCh <- fmt.Errorf("failed to begin writer transaction: %w", err)
			return
		}
		defer func() {
			_ = txB.Rollback()
		}()

		if _, err := txB.ExecContext(ctx, "SET LOCAL lock_timeout = '750ms'"); err != nil {
			writerErrCh <- fmt.Errorf("failed to set writer lock_timeout: %w", err)
			return
		}

		if _, err := txB.ExecContext(ctx, `
			UPDATE channels
			SET option = 'timer', interval = 300, updated_at = CURRENT_TIMESTAMP
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1"); err != nil {
			writerErrCh <- err
			return
		}

		writerErrCh <- txB.Commit()
	}()

	waitForBlockingPID(ctx, t, observerDB, writerPID, updaterPID)

	writerErr := <-writerErrCh
	if writerErr == nil {
		t.Fatal("expected conflicting writer to fail with lock timeout while updater transaction remained open")
	}
	if !strings.Contains(writerErr.Error(), "lock timeout") {
		t.Fatalf("expected lock timeout error from conflicting writer, got %v", writerErr)
	}
}

func TestPostgresInactiveRearmDecisionDirectMethodPath(t *testing.T) {
	t.Run("same-row writer cannot interleave before method select", func(t *testing.T) {
		tc := newPostgresTestContainer(t)
		db, err := New(tc.dsn)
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
		db.DB().SetMaxIdleConns(1)

		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		insertPostgresChannel(t, db.DB(), true, "inactive", 600, &stored)

		ctx := context.Background()
		methodPID := backendPID(ctx, t, db.DB())

		holderDB := tc.open(t)
		defer func() {
			_ = holderDB.Close()
		}()
		writerDB := tc.open(t)
		defer func() {
			_ = writerDB.Close()
		}()
		observerDB := tc.open(t)
		defer func() {
			_ = observerDB.Close()
		}()

		holderConn := mustConn(ctx, t, holderDB)
		defer func() {
			_ = holderConn.Close()
		}()
		writerConn := mustConn(ctx, t, writerDB)
		defer func() {
			_ = writerConn.Close()
		}()

		if _, err := holderConn.ExecContext(ctx, fmt.Sprintf(`SELECT pg_advisory_lock(%d)`, postgresChannelsUpdateBarrierLockID)); err != nil {
			t.Fatalf("failed to acquire advisory barrier lock: %v", err)
		}
		lockHeld := true
		defer func() {
			if lockHeld {
				releasePostgresAdvisoryLock(context.Background(), t, holderConn, postgresChannelsUpdateBarrierLockID)
			}
		}()

		installPostgresUpdateBarrier(t, db.DB())

		updatedAt := time.Date(2026, time.March, 11, 18, 30, 0, 654321000, time.UTC)
		decisionCh := make(chan *inactiveDecisionResult, 1)
		go func() {
			decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &updatedAt)
			decisionCh <- &inactiveDecisionResult{decision: decision, err: err}
		}()

		waitForSessionWaitOnUpdate(ctx, t, observerDB, methodPID)

		writerPID := backendPID(ctx, t, writerConn)
		if writerPID == methodPID {
			t.Fatalf("expected distinct postgres sessions, got shared pid %d", writerPID)
		}

		writerErrCh := make(chan error, 1)
		go func() {
			txB, err := writerConn.BeginTx(ctx, nil)
			if err != nil {
				writerErrCh <- fmt.Errorf("failed to begin writer transaction: %w", err)
				return
			}
			defer func() {
				_ = txB.Rollback()
			}()

			if _, err := txB.ExecContext(ctx, "SET LOCAL lock_timeout = '750ms'"); err != nil {
				writerErrCh <- fmt.Errorf("failed to set writer lock_timeout: %w", err)
				return
			}

			if _, err := txB.ExecContext(ctx, `
				UPDATE channels
				SET option = 'timer', interval = 300, updated_at = CURRENT_TIMESTAMP
				WHERE guild_id = $1 AND channel_id = $2
			`, "guild-1", "channel-1"); err != nil {
				writerErrCh <- err
				return
			}

			writerErrCh <- txB.Commit()
		}()

		waitForBlockingPID(ctx, t, observerDB, writerPID, methodPID)

		writerErr := <-writerErrCh
		if writerErr == nil {
			t.Fatal("expected conflicting writer to fail with lock timeout while method transaction was paused before select")
		}
		if !strings.Contains(writerErr.Error(), "lock timeout") {
			t.Fatalf("expected lock timeout error from conflicting writer, got %v", writerErr)
		}

		releasePostgresAdvisoryLock(ctx, t, holderConn, postgresChannelsUpdateBarrierLockID)
		lockHeld = false

		result := <-decisionCh
		if result.err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", result.err)
		}
		if result.decision == nil {
			t.Fatal("expected direct method-path call to return a rearm decision")
		}
		if result.decision.Option != "inactive" || result.decision.Interval != 600 {
			t.Fatalf("expected inactive rearm decision with interval 600, got %+v", result.decision)
		}

		expectedLastActivity := updatedAt.UTC().Truncate(time.Microsecond)
		assertPostgresChannelRow(t, db.DB(), &postgresChannelRow{
			enabled:      true,
			option:       "inactive",
			interval:     600,
			lastActivity: &expectedLastActivity,
		})
	})

	t.Run("non-applicable timer row remains a no-op", func(t *testing.T) {
		tc := newPostgresTestContainer(t)
		db, err := New(tc.dsn)
		if err != nil {
			t.Fatalf("failed to open database wrapper: %v", err)
		}
		defer func() {
			_ = db.Close()
		}()

		if err := db.Migrate(); err != nil {
			t.Fatalf("Migrate returned error: %v", err)
		}

		insertPostgresChannel(t, db.DB(), true, "timer", 600, nil)
		now := time.Date(2026, time.March, 11, 19, 0, 0, 0, time.UTC)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision != nil {
			t.Fatal("expected timer row to remain a no-op in Postgres as well")
		}

		assertPostgresChannelRow(t, db.DB(), &postgresChannelRow{
			enabled:      true,
			option:       "timer",
			interval:     600,
			lastActivity: nil,
		})
	})
}

func TestPostgresConcurrentTTSExternalBotUserAndChatRoleUpsertsBothPersist(t *testing.T) {
	tc := newPostgresTestContainer(t)
	botDB, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open bot database wrapper: %v", err)
	}
	defer func() {
		_ = botDB.Close()
	}()
	chatDB, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open chat database wrapper: %v", err)
	}
	defer func() {
		_ = chatDB.Close()
	}()

	if err := botDB.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}
	botDB.DB().SetMaxOpenConns(1)
	botDB.DB().SetMaxIdleConns(1)
	chatDB.DB().SetMaxOpenConns(1)
	chatDB.DB().SetMaxIdleConns(1)

	insertPostgresTTSChannelConfig(t, botDB.DB(), &ttsChannelRow{
		guildID:   "guild-1",
		channelID: stringPtr("tts-text"),
		enabled:   true,
	})

	ctx := context.Background()
	holderDB := tc.open(t)
	defer func() {
		_ = holderDB.Close()
	}()
	observerDB := tc.open(t)
	defer func() {
		_ = observerDB.Close()
	}()

	holderConn := mustConn(ctx, t, holderDB)
	defer func() {
		_ = holderConn.Close()
	}()

	if _, err := holderConn.ExecContext(ctx, fmt.Sprintf(`SELECT pg_advisory_lock(%d)`, postgresTTSChannelsUpdateBarrierLockID)); err != nil {
		t.Fatalf("failed to acquire TTS advisory barrier lock: %v", err)
	}
	lockHeld := true
	defer func() {
		if lockHeld {
			releasePostgresAdvisoryLock(context.Background(), t, holderConn, postgresTTSChannelsUpdateBarrierLockID)
		}
	}()

	installPostgresTTSChannelsUpdateBarrier(t, botDB.DB())

	botPID := backendPID(ctx, t, botDB.DB())
	chatPID := backendPID(ctx, t, chatDB.DB())
	if botPID == chatPID {
		t.Fatalf("expected distinct postgres sessions for concurrent TTS upserts, got shared pid %d", botPID)
	}

	botErrCh := make(chan error, 1)
	go func() {
		_, err := botDB.UpsertTTSExternalBotUserID("guild-1", "external-bot-user")
		botErrCh <- err
	}()

	waitForSessionWaitOnQuery(ctx, t, observerDB, botPID, "INSERT INTO tts_channels")

	chatErrCh := make(chan error, 1)
	go func() {
		_, err := chatDB.UpsertTTSChatRoleID("guild-1", "shared-role")
		chatErrCh <- err
	}()

	waitForBlockingPID(ctx, t, observerDB, chatPID, botPID)

	releasePostgresAdvisoryLock(ctx, t, holderConn, postgresTTSChannelsUpdateBarrierLockID)
	lockHeld = false

	if err := <-botErrCh; err != nil {
		t.Fatalf("expected first concurrent external-bot-user upsert to succeed, got %v", err)
	}
	if err := <-chatErrCh; err != nil {
		t.Fatalf("expected concurrent chat-role upsert to succeed, got %v", err)
	}

	config, err := botDB.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("failed to load final TTS config after concurrent upserts: %v", err)
	}
	assertTTSChannelConfig(t, config, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("tts-text"),
		externalBotUserID: stringPtr("external-bot-user"),
		chatRoleID:        stringPtr("shared-role"),
		enabled:           true,
	})
}

type inactiveDecisionResult struct {
	decision *models.InactiveRearmDecision
	err      error
}

type postgresChannelRow struct {
	enabled      bool
	option       string
	interval     int
	lastActivity *time.Time
}

func mustConn(ctx context.Context, t *testing.T, db *sql.DB) *sql.Conn {
	t.Helper()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to pin postgres connection: %v", err)
	}

	return conn
}

func backendPID(ctx context.Context, t *testing.T, q queryRower) int {
	t.Helper()

	var pid int
	if err := q.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatalf("failed to query pg_backend_pid: %v", err)
	}

	return pid
}

func releasePostgresAdvisoryLock(ctx context.Context, t *testing.T, q queryRower, lockID int) {
	t.Helper()

	var released bool
	if err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT pg_advisory_unlock(%d)`, lockID)).Scan(&released); err != nil {
		t.Fatalf("failed to release advisory lock %d: %v", lockID, err)
	}
	if !released {
		t.Fatalf("expected advisory lock %d to be held before release", lockID)
	}
}

func waitForBlockingPID(ctx context.Context, t *testing.T, observer *sql.DB, blockedPID, blockerPID int) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var blocked bool
		if err := observer.QueryRowContext(ctx, `
			SELECT $2 = ANY(pg_blocking_pids($1))
		`, blockedPID, blockerPID).Scan(&blocked); err != nil {
			t.Fatalf("failed to query pg_blocking_pids: %v", err)
		}

		if blocked {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for pid %d to be blocked by pid %d", blockedPID, blockerPID)
}

func waitForSessionWaitOnUpdate(ctx context.Context, t *testing.T, observer *sql.DB, pid int) {
	t.Helper()
	waitForSessionWaitOnQuery(ctx, t, observer, pid, "UPDATE channels")
}

func waitForSessionWaitOnQuery(ctx context.Context, t *testing.T, observer *sql.DB, pid int, queryFragment string) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var waitType string
		var waitEvent string
		var state string
		var query string
		if err := observer.QueryRowContext(ctx, `
			SELECT COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), COALESCE(state, ''), COALESCE(query, '')
			FROM pg_stat_activity
			WHERE pid = $1
		`, pid).Scan(&waitType, &waitEvent, &state, &query); err != nil {
			t.Fatalf("failed to query pg_stat_activity: %v", err)
		}

		if waitType == "Lock" && strings.Contains(query, queryFragment) {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for pid %d to block while running query containing %q", pid, queryFragment)
}

func insertPostgresChannel(t *testing.T, db *sql.DB, enabled bool, option string, interval int, lastActivity *time.Time) {
	t.Helper()

	if _, err := db.Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, "guild-1", "channel-1", enabled, option, interval, lastActivity); err != nil {
		t.Fatalf("failed to insert postgres channel row: %v", err)
	}
}

func insertPostgresTTSChannelConfig(t *testing.T, db *sql.DB, row *ttsChannelRow) {
	t.Helper()

	if row == nil {
		t.Fatal("expected TTS channel row input")
	}

	if _, err := db.Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, external_tts_bot_user_id, chat_role_id, enabled)
		VALUES ($1, $2, $3, $4, $5)
	`, row.guildID, row.channelID, row.externalBotUserID, row.chatRoleID, row.enabled); err != nil {
		t.Fatalf("failed to insert postgres TTS channel row for guild %s: %v", row.guildID, err)
	}
}

func assertTTSChannelConfig(t *testing.T, got *models.TTSChannel, want *ttsChannelRow) {
	t.Helper()

	if want == nil {
		if got != nil {
			t.Fatalf("expected nil TTS channel config, got %+v", got)
		}
		return
	}
	if got == nil {
		t.Fatal("expected non-nil TTS channel config")
	}

	if got.GuildID != want.guildID {
		t.Fatalf("expected guild_id=%q, got %q", want.guildID, got.GuildID)
	}
	if !stringPtrsEqual(got.ChannelID, want.channelID) {
		t.Fatalf("expected channel_id=%v, got %v", want.channelID, got.ChannelID)
	}
	if !stringPtrsEqual(got.ExternalBotUserID, want.externalBotUserID) {
		t.Fatalf("expected external_tts_bot_user_id=%v, got %v", want.externalBotUserID, got.ExternalBotUserID)
	}
	if !stringPtrsEqual(got.ChatRoleID, want.chatRoleID) {
		t.Fatalf("expected chat_role_id=%v, got %v", want.chatRoleID, got.ChatRoleID)
	}
	if want.configGeneration != nil && got.ConfigGeneration != *want.configGeneration {
		t.Fatalf("expected config_generation=%d, got %d", *want.configGeneration, got.ConfigGeneration)
	}
	if got.Enabled != want.enabled {
		t.Fatalf("expected enabled=%t, got %t", want.enabled, got.Enabled)
	}
	if got.ID == 0 {
		t.Fatal("expected persisted TTS channel config to have non-zero ID")
	}
	if got.CreatedAt.IsZero() {
		t.Fatal("expected persisted TTS channel config to have created_at")
	}
	if got.UpdatedAt.IsZero() {
		t.Fatal("expected persisted TTS channel config to have updated_at")
	}
}

func insertPostgresTTSRoleGrant(t *testing.T, db *sql.DB, grant *models.TTSRoleGrant) {
	t.Helper()

	if grant == nil {
		t.Fatal("expected TTS role grant input")
	}
	state := strings.TrimSpace(grant.State)
	if state == "" {
		state = models.TTSRoleGrantStateTracked
	}

	if _, err := db.Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, grant.GuildID, grant.UserID, grant.RoleID, state); err != nil {
		t.Fatalf("failed to insert postgres TTS role grant for guild %s user %s role %s: %v", grant.GuildID, grant.UserID, grant.RoleID, err)
	}
}

func assertExactTTSChannelRowCount(t *testing.T, db *sql.DB, query string, want int) {
	t.Helper()
	assertExactRowCount(t, db, query, want)
}

func assertExactTTSRoleGrantRowCount(t *testing.T, db *sql.DB, query string, want int) {
	t.Helper()
	assertExactRowCount(t, db, query, want)
}

func assertPostgresChannelRow(t *testing.T, db *sql.DB, expected *postgresChannelRow) {
	t.Helper()

	var (
		enabled      bool
		option       string
		interval     int
		lastActivity sql.NullTime
	)

	err := db.QueryRow(`
		SELECT enabled, option, interval, last_activity
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1").Scan(&enabled, &option, &interval, &lastActivity)
	if err != nil {
		t.Fatalf("failed to query postgres channel row: %v", err)
	}

	if enabled != expected.enabled {
		t.Fatalf("expected enabled=%t, got %t", expected.enabled, enabled)
	}
	if option != expected.option {
		t.Fatalf("expected option=%q, got %q", expected.option, option)
	}
	if interval != expected.interval {
		t.Fatalf("expected interval=%d, got %d", expected.interval, interval)
	}

	if expected.lastActivity == nil {
		if lastActivity.Valid {
			t.Fatalf("expected nil last_activity, got %v", lastActivity.Time.UTC())
		}
		return
	}
	if !lastActivity.Valid {
		t.Fatal("expected non-nil last_activity, got nil")
	}
	if !lastActivity.Time.UTC().Equal(expected.lastActivity.UTC()) {
		t.Fatalf("expected last_activity %v, got %v", expected.lastActivity.UTC(), lastActivity.Time.UTC())
	}
}

func installPostgresUpdateBarrier(t *testing.T, db *sql.DB) {
	t.Helper()

	if _, err := db.Exec(fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION poolbot_test_block_after_channels_update()
		RETURNS TRIGGER AS $$
		BEGIN
			PERFORM pg_advisory_lock(%d);
			PERFORM pg_advisory_unlock(%d);
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;

		DROP TRIGGER IF EXISTS poolbot_test_block_after_channels_update ON channels;
		CREATE TRIGGER poolbot_test_block_after_channels_update
		AFTER UPDATE ON channels
		FOR EACH ROW
		WHEN (NEW.guild_id = 'guild-1' AND NEW.channel_id = 'channel-1')
		EXECUTE FUNCTION poolbot_test_block_after_channels_update();
	`, postgresChannelsUpdateBarrierLockID, postgresChannelsUpdateBarrierLockID)); err != nil {
		t.Fatalf("failed to install postgres update barrier trigger: %v", err)
	}

	t.Cleanup(func() {
		if _, err := db.Exec(`
			DROP TRIGGER IF EXISTS poolbot_test_block_after_channels_update ON channels;
			DROP FUNCTION IF EXISTS poolbot_test_block_after_channels_update();
		`); err != nil {
			if strings.Contains(err.Error(), "database is closed") {
				return
			}
			t.Fatalf("failed to remove postgres update barrier trigger: %v", err)
		}
	})
}

func installPostgresTTSChannelsUpdateBarrier(t *testing.T, db *sql.DB) {
	t.Helper()

	if _, err := db.Exec(fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION poolbot_test_block_after_tts_channels_update()
		RETURNS TRIGGER AS $$
		BEGIN
			PERFORM pg_advisory_lock(%d);
			PERFORM pg_advisory_unlock(%d);
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;

		DROP TRIGGER IF EXISTS poolbot_test_block_after_tts_channels_update ON tts_channels;
		CREATE TRIGGER poolbot_test_block_after_tts_channels_update
		AFTER UPDATE ON tts_channels
		FOR EACH ROW
		WHEN (NEW.guild_id = 'guild-1')
		EXECUTE FUNCTION poolbot_test_block_after_tts_channels_update();
	`, postgresTTSChannelsUpdateBarrierLockID, postgresTTSChannelsUpdateBarrierLockID)); err != nil {
		t.Fatalf("failed to install postgres TTS update barrier trigger: %v", err)
	}

	t.Cleanup(func() {
		if _, err := db.Exec(`
			DROP TRIGGER IF EXISTS poolbot_test_block_after_tts_channels_update ON tts_channels;
			DROP FUNCTION IF EXISTS poolbot_test_block_after_tts_channels_update();
		`); err != nil {
			if strings.Contains(err.Error(), "database is closed") {
				return
			}
			t.Fatalf("failed to remove postgres TTS update barrier trigger: %v", err)
		}
	})
}
