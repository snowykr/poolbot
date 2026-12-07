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

type ttsChannelRow struct {
	guildID           string
	channelID         *string
	externalBotUserID *string
	chatRoleID        *string
	configGeneration  *int64
	enabled           bool
}

const (
	postgresRowUpdateBarrierLockID int64 = 2955616683
	postgresProofTimeout                 = 25 * time.Second
	postgresModeSwitchSQL                = `
		UPDATE channels
		SET option = 'timer', interval = 300, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = 'guild-1' AND channel_id = 'channel-1'
	`
)

func TestPostgresLastActivityLockProof(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	raw := target.open(t)
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	insertPostgresChannel(t, raw, true, "inactive", 600, &stored)

	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	updater := mustConn(ctx, t, raw)
	updaterPID := backendPID(ctx, t, updater)
	tx, err := updater.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin updater transaction: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	result, err := tx.ExecContext(ctx, `
		UPDATE channels
		SET last_activity = $1, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $2
		  AND channel_id = $3
		  AND enabled = true
		  AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND (last_activity IS NULL OR last_activity < $1)
	`, stored.Add(time.Hour), "guild-1", "channel-1")
	if err != nil {
		t.Fatalf("failed to run conditional updater statement: %v", err)
	}
	if affected, err := result.RowsAffected(); err != nil || affected != 1 {
		t.Fatalf("expected updater to affect 1 row, got %d: %v", affected, err)
	}

	assertModeSwitchTimesOut(ctx, t, raw, updaterPID)
}

func TestPostgresInactiveRearmDecisionDirectMethodPath(t *testing.T) {
	t.Parallel()
	t.Run("same-row writer cannot interleave before method returns its decision", func(t *testing.T) {
		t.Parallel()
		target := newMigratedTestDatabase(t)
		db := target.connect(t)
		raw := target.open(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		insertPostgresChannel(t, raw, true, "inactive", 600, &stored)

		ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
		defer cancel()
		methodPID := singleSessionPID(ctx, t, db)
		holder := holdPostgresRowUpdate(ctx, t, raw, methodPID, "channels")
		holderPID := backendPID(ctx, t, holder)

		updatedAt := time.Date(2026, time.March, 11, 18, 30, 0, 654321000, time.UTC)
		finished := make(chan error, 1)
		var decision *models.InactiveRearmDecision
		go func() {
			var err error
			decision, err = db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &updatedAt)
			finished <- err
		}()
		waitForPostgresBlock(ctx, t, raw, finished, methodPID, holderPID)
		assertModeSwitchTimesOut(ctx, t, raw, methodPID)
		unlockPostgresRowUpdate(ctx, t, holder)

		if err := awaitPostgresResult(ctx, t, finished); err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision == nil || decision.Option != "inactive" || decision.Interval != 600 || decision.ConfigGeneration != 2 {
			t.Fatalf("expected inactive rearm for interval 600 at generation 2, got %+v", decision)
		}
		assertPostgresChannelRow(t, raw, &postgresChannelRow{
			enabled:      true,
			option:       "inactive",
			interval:     600,
			lastActivity: &updatedAt,
		})
		if config, err := db.GetChannelConfig("guild-1", "channel-1"); err != nil || config == nil || config.ConfigGeneration != decision.ConfigGeneration {
			t.Fatalf("expected the decision's generation to be persisted, got %+v: %v", config, err)
		}
	})

	t.Run("non-applicable timer row remains a no-op", func(t *testing.T) {
		t.Parallel()
		db := newTestDatabase(t)
		insertPostgresChannel(t, db.DB(), true, "timer", 600, nil)
		now := time.Date(2026, time.March, 11, 19, 0, 0, 0, time.UTC)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil || decision != nil {
			t.Fatalf("expected timer row to remain a no-op, got %+v: %v", decision, err)
		}
		assertPostgresChannelRow(t, db.DB(), &postgresChannelRow{enabled: true, option: "timer", interval: 600})
	})
}

func TestUpdateLastActivityIfInactiveAndEnabledHonoursConcurrentModeSwitch(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	db := target.connect(t)
	raw := target.open(t)
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	insertPostgresChannel(t, raw, true, "inactive", 600, &stored)

	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	methodPID := singleSessionPID(ctx, t, db)
	switcher := mustConn(ctx, t, raw)
	switcherPID := backendPID(ctx, t, switcher)
	tx, err := switcher.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin mode switch transaction: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, postgresModeSwitchSQL); err != nil {
		t.Fatalf("failed to stage mode switch: %v", err)
	}

	later := stored.Add(time.Hour)
	finished := make(chan error, 1)
	var decision *models.InactiveRearmDecision
	go func() {
		var err error
		decision, err = db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &later)
		finished <- err
	}()
	// Wait for the repository UPDATE to contend for the row, not merely start.
	waitForPostgresBlock(ctx, t, raw, finished, methodPID, switcherPID)
	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit mode switch: %v", err)
	}
	if err := awaitPostgresResult(ctx, t, finished); err != nil || decision != nil {
		t.Fatalf("expected no rearm after the winning mode switch, got %+v: %v", decision, err)
	}
	assertPostgresChannelRow(t, raw, &postgresChannelRow{enabled: true, option: "timer", interval: 300, lastActivity: &stored})
}

func TestPostgresConcurrentTTSExternalBotUserAndChatRoleUpsertsBothPersist(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	botDB := target.connect(t)
	chatDB := target.connect(t)
	raw := target.open(t)
	insertPostgresTTSChannelConfig(t, raw, &ttsChannelRow{guildID: "guild-1", channelID: stringPtr("tts-text"), enabled: true})

	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	botPID := singleSessionPID(ctx, t, botDB)
	chatPID := singleSessionPID(ctx, t, chatDB)
	holder := holdPostgresRowUpdate(ctx, t, raw, botPID, "tts_channels")
	holderPID := backendPID(ctx, t, holder)

	botFinished := make(chan error, 1)
	go func() {
		_, err := botDB.UpsertTTSExternalBotUserID("guild-1", "external-bot-user")
		botFinished <- err
	}()
	waitForPostgresBlock(ctx, t, raw, botFinished, botPID, holderPID)

	chatFinished := make(chan error, 1)
	go func() {
		_, err := chatDB.UpsertTTSChatRoleID("guild-1", "shared-role")
		chatFinished <- err
	}()
	waitForPostgresBlock(ctx, t, raw, chatFinished, chatPID, botPID)
	unlockPostgresRowUpdate(ctx, t, holder)

	if err := awaitPostgresResult(ctx, t, botFinished); err != nil {
		t.Fatalf("expected concurrent external-bot-user upsert to succeed, got %v", err)
	}
	if err := awaitPostgresResult(ctx, t, chatFinished); err != nil {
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

type postgresChannelRow struct {
	enabled      bool
	option       string
	interval     int
	lastActivity *time.Time
}

func singleSessionPID(ctx context.Context, t *testing.T, db *Database) int {
	t.Helper()
	db.DB().SetMaxOpenConns(1)
	db.DB().SetMaxIdleConns(1)
	return backendPID(ctx, t, db.DB())
}

func holdPostgresRowUpdate(ctx context.Context, t *testing.T, raw *sql.DB, pid int, table string) *sql.Conn {
	t.Helper()

	holder := mustConn(ctx, t, raw)
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, postgresRowUpdateBarrierLockID); err != nil {
		t.Fatalf("failed to hold advisory barrier: %v", err)
	}
	// Only the repository session pauses, after obtaining the row lock. The
	// trigger's transaction-scoped advisory lock releases automatically.
	if _, err := raw.ExecContext(ctx, fmt.Sprintf(`
		CREATE FUNCTION poolbot_test_row_update_barrier() RETURNS TRIGGER AS $$
		BEGIN
			IF pg_backend_pid() = %d THEN
				PERFORM pg_advisory_xact_lock(%d);
			END IF;
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER poolbot_test_row_update_barrier AFTER UPDATE ON %s
		FOR EACH ROW EXECUTE FUNCTION poolbot_test_row_update_barrier();
	`, pid, postgresRowUpdateBarrierLockID, table)); err != nil {
		t.Fatalf("failed to install row update barrier on %s: %v", table, err)
	}
	return holder
}

func unlockPostgresRowUpdate(ctx context.Context, t *testing.T, holder *sql.Conn) {
	t.Helper()

	var released bool
	if err := holder.QueryRowContext(ctx, `SELECT pg_advisory_unlock($1)`, postgresRowUpdateBarrierLockID).Scan(&released); err != nil || !released {
		t.Fatalf("failed to release row update barrier: released=%t err=%v", released, err)
	}
}

func waitForPostgresBlock(ctx context.Context, t *testing.T, raw *sql.DB, finished <-chan error, blockedPID, blockerPID int) {
	t.Helper()

	if blockedPID == blockerPID {
		t.Fatalf("expected distinct postgres sessions, got shared pid %d", blockedPID)
	}
	awaitDatabaseCondition(ctx, t, raw, finished, fmt.Sprintf("pid %d to be blocked by pid %d", blockedPID, blockerPID), `
		SELECT $2 = ANY(pg_blocking_pids($1))
	`, blockedPID, blockerPID)
}

func assertModeSwitchTimesOut(ctx context.Context, t *testing.T, raw *sql.DB, blockerPID int) {
	t.Helper()

	writer := mustConn(ctx, t, raw)
	writerPID := backendPID(ctx, t, writer)
	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin competing mode switch: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		t.Fatalf("failed to bound competing writer's lock wait: %v", err)
	}

	finished := make(chan error, 1)
	go func() {
		_, err := tx.ExecContext(ctx, postgresModeSwitchSQL)
		finished <- err
	}()
	waitForPostgresBlock(ctx, t, raw, finished, writerPID, blockerPID)
	if err := awaitPostgresResult(ctx, t, finished); !isPostgresError(err, postgresLockNotAvailable) {
		t.Fatalf("expected lock timeout from the competing mode switch, got %v", err)
	}
}

func awaitPostgresResult(ctx context.Context, t *testing.T, finished <-chan error) error {
	t.Helper()

	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
		t.Fatalf("timed out waiting for PostgreSQL operation: %v", ctx.Err())
		return ctx.Err()
	}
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
