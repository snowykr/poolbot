package database

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"poolbot/internal/models"
)

func TestMigratePeriodicToInactive(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)

	if _, err := legacyDB.Exec(`
		INSERT INTO channels (guild_id, channel_id, option, interval)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "channel-1", "periodic", 600); err != nil {
		t.Fatalf("failed to insert legacy channel config: %v", err)
	}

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

	var option string
	if err := db.DB().QueryRow(`
		SELECT option FROM channels WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1").Scan(&option); err != nil {
		t.Fatalf("failed to read migrated channel config: %v", err)
	}

	if option != "inactive" {
		t.Fatalf("expected migrated option to be inactive, got %q", option)
	}

	assertMigrationApplied(t, db.DB(), 2)
	assertMigrationApplied(t, db.DB(), 3)
	assertMigrationApplied(t, db.DB(), 4)
	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMigratePeriodicToInactiveNormalizesCaseAndWhitespace(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)

	if _, err := legacyDB.Exec(`
		INSERT INTO channels (guild_id, channel_id, option, interval)
		VALUES ($1, $2, $3, $4)
	`, "guild-legacy", "channel-legacy", "  PeRiOdIc ", 600); err != nil {
		t.Fatalf("failed to insert legacy channel config: %v", err)
	}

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

	var option string
	if err := db.DB().QueryRow(`
		SELECT option FROM channels WHERE guild_id = $1 AND channel_id = $2
	`, "guild-legacy", "channel-legacy").Scan(&option); err != nil {
		t.Fatalf("failed to read migrated channel config: %v", err)
	}

	if option != "inactive" {
		t.Fatalf("expected migrated option to be inactive, got %q", option)
	}
}

func TestMigrationsApplyCanonicalCleanupDefault(t *testing.T) {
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

	if _, err := db.DB().Exec(`
		INSERT INTO channels (guild_id, channel_id)
		VALUES ($1, $2)
	`, "guild-2", "channel-2"); err != nil {
		t.Fatalf("failed to insert channel with defaults: %v", err)
	}

	var option string
	if err := db.DB().QueryRow(`
		SELECT option FROM channels WHERE guild_id = $1 AND channel_id = $2
	`, "guild-2", "channel-2").Scan(&option); err != nil {
		t.Fatalf("failed to read inserted channel config: %v", err)
	}

	if option != "inactive" {
		t.Fatalf("expected default option to be inactive, got %q", option)
	}

	assertMigrationApplied(t, db.DB(), 3)
	assertMigrationApplied(t, db.DB(), 4)
	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMigrateAddsAndBackfillsChannelConfigGeneration(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)
	markMigrationAppliedForTest(t, legacyDB, 2)
	markMigrationAppliedForTest(t, legacyDB, 3)

	if _, err := legacyDB.Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-legacy", "channel-legacy", true, "inactive", 600); err != nil {
		t.Fatalf("failed to insert pre-004 channel config: %v", err)
	}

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

	var configGeneration int64
	if err := db.DB().QueryRow(`
		SELECT config_generation
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-legacy", "channel-legacy").Scan(&configGeneration); err != nil {
		t.Fatalf("failed to read migrated config_generation: %v", err)
	}
	if configGeneration != 1 {
		t.Fatalf("expected migrated config_generation to backfill to 1, got %d", configGeneration)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-new", "channel-new", true, "inactive", 300); err != nil {
		t.Fatalf("failed to insert post-migration channel config: %v", err)
	}

	var defaultGeneration int64
	if err := db.DB().QueryRow(`
		SELECT config_generation
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-new", "channel-new").Scan(&defaultGeneration); err != nil {
		t.Fatalf("failed to read default config_generation: %v", err)
	}
	if defaultGeneration != 1 {
		t.Fatalf("expected default config_generation to be 1, got %d", defaultGeneration)
	}

	assertMigrationApplied(t, db.DB(), 4)
	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpiryMigrationCreatesSchema(t *testing.T) {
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

	rows, err := db.DB().Query(`
		SELECT column_name
		FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'message_expiries'
		ORDER BY ordinal_position
	`)
	if err != nil {
		t.Fatalf("failed to query message_expiries columns: %v", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			t.Fatalf("failed to scan message_expiries column: %v", err)
		}
		columns = append(columns, column)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed while reading message_expiries columns: %v", err)
	}

	wantColumns := []string{
		"id",
		"guild_id",
		"channel_id",
		"message_id",
		"source",
		"created_at",
		"expires_at",
		"available_at",
		"config_generation",
		"attempts",
		"state",
		"lease_token",
		"lease_until",
		"worker_id",
		"last_error",
		"inserted_at",
		"updated_at",
	}

	if len(columns) != len(wantColumns) {
		t.Fatalf("expected %d message_expiries columns, got %d: %v", len(wantColumns), len(columns), columns)
	}
	for i, want := range wantColumns {
		if columns[i] != want {
			t.Fatalf("expected message_expiries column %d to be %q, got %q", i, want, columns[i])
		}
	}

	assertMigrationApplied(t, db.DB(), 5)
	assertMigrationApplied(t, db.DB(), 6)
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpiryIndexMigrationCreatesPlannedIndexes(t *testing.T) {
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

	indexDefs := map[string]string{}
	rows, err := db.DB().Query(`
		SELECT indexname, indexdef
		FROM pg_indexes
		WHERE schemaname = 'public' AND tablename = 'message_expiries'
	`)
	if err != nil {
		t.Fatalf("failed to query message_expiries indexes: %v", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	for rows.Next() {
		var name string
		var def string
		if err := rows.Scan(&name, &def); err != nil {
			t.Fatalf("failed to scan message_expiries index: %v", err)
		}
		indexDefs[name] = def
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed while reading message_expiries indexes: %v", err)
	}

	assertIndexDefinitionContains(t, indexDefs, "message_expiries_message_id_key", "UNIQUE")
	assertIndexDefinitionContains(t, indexDefs, "message_expiries_message_id_key", "(message_id)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_available_expires_id", "(available_at, expires_at, id)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_available_expires_id", "WHERE (state = 'pending'::text)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_due_at_id", "GREATEST(available_at, expires_at)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_pending_due_at_id", "WHERE (state = 'pending'::text)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_active_lease_until", "(lease_until)")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_active_lease_until", "WHERE (state = ANY (ARRAY['leased'::text, 'deleting'::text]))")
	assertIndexDefinitionContains(t, indexDefs, "idx_message_expiries_channel_expires_at", "(channel_id, expires_at)")
	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpiryDeletingStateMigrationAllowsAuthorizedDeleteState(t *testing.T) {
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

	createdAt := time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC)
	leaseUntil := createdAt.Add(2 * time.Minute)
	if _, err := db.DB().Exec(`
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, state, lease_token, lease_until, worker_id
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`, "guild-1", "channel-1", "message-deleting", "user_message", createdAt, createdAt.Add(time.Minute), createdAt.Add(time.Minute), 1, "deleting", "lease-token", leaseUntil, "worker-1"); err != nil {
		t.Fatalf("expected deleting state insert to succeed after migration, got %v", err)
	}

	assertMigrationApplied(t, db.DB(), 7)
}

func TestMessageExpirySourceMigrationAllowsMusicURLNotice(t *testing.T) {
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

	createdAt := time.Date(2026, time.July, 7, 9, 45, 0, 0, time.UTC)
	if _, err := db.DB().Exec(`
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, "guild-1", "music-text", "music-url-notice", models.MessageExpirySourceMusicURLNotice, createdAt, createdAt.Add(time.Minute), createdAt.Add(time.Minute), 0); err != nil {
		t.Fatalf("expected music URL notice source insert to succeed after migration, got %v", err)
	}

	assertMigrationApplied(t, db.DB(), 23)
}

func TestMessageExpiryUniqueMessageID(t *testing.T) {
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

	createdAt := time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC)
	if _, err := db.DB().Exec(`
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, "guild-1", "channel-1", "message-1", "user_message", createdAt, createdAt.Add(5*time.Minute), createdAt.Add(5*time.Minute), 1); err != nil {
		t.Fatalf("failed to insert first message expiry row: %v", err)
	}

	_, err = db.DB().Exec(`
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, "guild-1", "channel-2", "message-1", "bot_followup", createdAt, createdAt.Add(10*time.Minute), createdAt.Add(10*time.Minute), 2)
	if err == nil {
		t.Fatal("expected duplicate message_id insert to fail")
	}
	if !strings.Contains(err.Error(), "message_expiries_message_id_key") {
		t.Fatalf("expected duplicate message_id error to reference unique constraint, got %v", err)
	}
}

func TestMigrateApplies008TTSAccessConfig(t *testing.T) {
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

	applyEmbeddedMigration(t, db.DB(), "migrations/008_add_tts_access_config_and_role_grants.sql")

	columns := loadColumnMetadataByName(t, db.DB(), "tts_channels")
	assertColumnNullable(t, columns, "channel_id", true)
	assertColumnNullable(t, columns, "external_tts_bot_user_id", true)
	assertColumnNullable(t, columns, "chat_role_id", true)

	assertExactRowCount(t, db.DB(), `
		SELECT COUNT(*)
		FROM pg_indexes
		WHERE schemaname = 'public'
		  AND tablename = 'tts_channels'
		  AND indexname = 'idx_tts_channels_guild_id_unique'
	`, 1)
	assertExactRowCount(t, db.DB(), `
		SELECT COUNT(*)
		FROM pg_indexes
		WHERE schemaname = 'public'
		  AND tablename = 'tts_channels'
		  AND indexname = 'idx_tts_channels_guild_channel'
	`, 0)
	assertExactRowCount(t, db.DB(), `
		SELECT COUNT(*)
		FROM pg_constraint
		WHERE conrelid = 'tts_channels'::regclass
		  AND conname = 'tts_channels_guild_id_channel_id_key'
	`, 0)

	grantColumns := loadColumnMetadataByName(t, db.DB(), "tts_role_grants")
	assertColumnNullable(t, grantColumns, "guild_id", false)
	assertColumnNullable(t, grantColumns, "user_id", false)
	assertColumnNullable(t, grantColumns, "role_id", false)
	assertColumnNullable(t, grantColumns, "created_at", true)
	assertColumnNullable(t, grantColumns, "updated_at", true)

	assertExactRowCount(t, db.DB(), `
		SELECT COUNT(*)
		FROM pg_constraint
		WHERE conrelid = 'tts_role_grants'::regclass
		  AND contype = 'p'
	`, 1)
	assertExactRowCount(t, db.DB(), `
		SELECT COUNT(*)
		FROM pg_trigger
		WHERE tgrelid = 'tts_role_grants'::regclass
		  AND tgname = 'update_tts_role_grants_timestamp'
		  AND NOT tgisinternal
	`, 1)

	assertMigrationApplied(t, db.DB(), 8)
}

func TestMigratePreservesLatestLegacyTTSChannelPerGuild(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)
	markMigrationAppliedForTest(t, legacyDB, 2)

	baseTime := time.Date(2026, time.April, 4, 10, 0, 0, 0, time.UTC)
	insertLegacyTTSChannel(t, legacyDB, "guild-a", "channel-old", baseTime.Add(-2*time.Hour), baseTime.Add(-2*time.Hour))
	insertLegacyTTSChannel(t, legacyDB, "guild-a", "channel-new", baseTime.Add(-time.Hour), baseTime.Add(-time.Hour))
	insertLegacyTTSChannel(t, legacyDB, "guild-b", "channel-first", baseTime.Add(-30*time.Minute), baseTime)
	winningID := insertLegacyTTSChannel(t, legacyDB, "guild-b", "channel-winning", baseTime.Add(-15*time.Minute), baseTime)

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

	assertExactRowCount(t, db.DB(), `SELECT COUNT(*) FROM tts_channels WHERE guild_id = 'guild-a'`, 1)
	assertExactRowCount(t, db.DB(), `SELECT COUNT(*) FROM tts_channels WHERE guild_id = 'guild-b'`, 1)

	var guildAChannelID string
	var guildAExternalBotUserID sql.NullString
	var guildAChatRoleID sql.NullString
	if err := db.DB().QueryRow(`
		SELECT channel_id, external_tts_bot_user_id, chat_role_id
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-a").Scan(&guildAChannelID, &guildAExternalBotUserID, &guildAChatRoleID); err != nil {
		t.Fatalf("failed to read migrated guild-a row: %v", err)
	}
	if guildAChannelID != "channel-new" {
		t.Fatalf("expected guild-a to keep latest updated row channel-new, got %q", guildAChannelID)
	}
	if guildAExternalBotUserID.Valid {
		t.Fatalf("expected guild-a external_tts_bot_user_id to be NULL after migration, got %q", guildAExternalBotUserID.String)
	}
	if guildAChatRoleID.Valid {
		t.Fatalf("expected guild-a chat_role_id to be NULL after migration, got %q", guildAChatRoleID.String)
	}

	var guildBID int64
	var guildBChannelID string
	if err := db.DB().QueryRow(`
		SELECT id, channel_id
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-b").Scan(&guildBID, &guildBChannelID); err != nil {
		t.Fatalf("failed to read migrated guild-b row: %v", err)
	}
	if guildBID != winningID {
		t.Fatalf("expected guild-b to keep highest id %d when updated_at ties, got %d", winningID, guildBID)
	}
	if guildBChannelID != "channel-winning" {
		t.Fatalf("expected guild-b to keep tie-break winner channel-winning, got %q", guildBChannelID)
	}

	assertExactRowCount(t, db.DB(), `SELECT COUNT(*) FROM tts_role_grants`, 0)
	assertMigrationApplied(t, db.DB(), 8)
}

func TestMigrateAddsTTSRoleGrantStateWithTrackedDefault(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)
	markMigrationAppliedForTest(t, legacyDB, 2)
	markMigrationAppliedForTest(t, legacyDB, 3)
	markMigrationAppliedForTest(t, legacyDB, 4)
	markMigrationAppliedForTest(t, legacyDB, 5)
	markMigrationAppliedForTest(t, legacyDB, 6)
	markMigrationAppliedForTest(t, legacyDB, 7)
	markMigrationAppliedForTest(t, legacyDB, 8)

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id)
		VALUES ($1, $2, $3)
	`, "guild-1", "user-1", "role-1"); err != nil {
		t.Fatalf("failed to insert pre-009 tts_role_grants row: %v", err)
	}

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

	grantColumns := loadColumnMetadataByName(t, db.DB(), "tts_role_grants")
	assertColumnNullable(t, grantColumns, "state", false)

	var state string
	if err := db.DB().QueryRow(`
		SELECT state
		FROM tts_role_grants
		WHERE guild_id = $1 AND user_id = $2 AND role_id = $3
	`, "guild-1", "user-1", "role-1").Scan(&state); err != nil {
		t.Fatalf("failed to read migrated tts_role_grants state: %v", err)
	}
	if state != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected migrated tracked-grant state to default to %q, got %q", models.TTSRoleGrantStateTracked, state)
	}

	assertExactRowCount(t, db.DB(), `
		SELECT COUNT(*)
		FROM pg_constraint
		WHERE conrelid = 'tts_role_grants'::regclass
		  AND conname = 'tts_role_grants_state_check'
	`, 1)

	assertMigrationApplied(t, db.DB(), 9)
}

func TestMigrateMovesLegacyBotRoleIDToExternalBotUserID(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	if _, err := legacyDB.Exec(`ALTER TABLE tts_channels ADD COLUMN bot_role_id TEXT`); err != nil {
		t.Fatalf("failed to restore legacy bot_role_id column for pre-010 fixture: %v", err)
	}
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)
	markMigrationAppliedForTest(t, legacyDB, 2)
	markMigrationAppliedForTest(t, legacyDB, 3)
	markMigrationAppliedForTest(t, legacyDB, 4)
	markMigrationAppliedForTest(t, legacyDB, 5)
	markMigrationAppliedForTest(t, legacyDB, 6)
	markMigrationAppliedForTest(t, legacyDB, 7)
	markMigrationAppliedForTest(t, legacyDB, 8)
	markMigrationAppliedForTest(t, legacyDB, 9)

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, bot_role_id, chat_role_id, enabled)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-1", "tts-text", "legacy-bot-user", "shared-role", true); err != nil {
		t.Fatalf("failed to insert pre-010 legacy TTS row: %v", err)
	}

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

	var externalBotUserID sql.NullString
	var chatRoleID sql.NullString
	if err := db.DB().QueryRow(`
		SELECT external_tts_bot_user_id, chat_role_id
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-1").Scan(&externalBotUserID, &chatRoleID); err != nil {
		t.Fatalf("failed to read migrated external-bot row: %v", err)
	}
	if !externalBotUserID.Valid || externalBotUserID.String != "legacy-bot-user" {
		t.Fatalf("expected migration to preserve legacy bot_role_id as external_tts_bot_user_id, got valid=%t value=%q", externalBotUserID.Valid, externalBotUserID.String)
	}
	if !chatRoleID.Valid || chatRoleID.String != "shared-role" {
		t.Fatalf("expected migration to preserve chat_role_id, got valid=%t value=%q", chatRoleID.Valid, chatRoleID.String)
	}

	assertExactRowCount(t, db.DB(), `
		SELECT COUNT(*)
		FROM information_schema.columns
		WHERE table_schema = 'public'
		  AND table_name = 'tts_channels'
		  AND column_name = 'bot_role_id'
	`, 0)

	if _, err := db.DB().Exec(`
		UPDATE tts_channels
		SET external_tts_bot_user_id = $2
		WHERE guild_id = $1
	`, "guild-1", "new-external-bot"); err != nil {
		t.Fatalf("expected migrated external bot user ID column to remain writable, got %v", err)
	}

	assertMigrationApplied(t, db.DB(), 10)
	assertMigrationApplied(t, db.DB(), 11)
}

func TestMigrateEnforcesDistinctExternalBotUserAndChatRoleIDs(t *testing.T) {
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

	if _, err := db.DB().Exec(`
		INSERT INTO tts_channels (guild_id, external_tts_bot_user_id, chat_role_id, enabled)
		VALUES ($1, $2, $3, TRUE)
	`, "guild-1", " \tshared-id\n", "shared-id"); err == nil {
		t.Fatal("expected migrate to enforce distinct normalized external bot user and chat role IDs")
	}
}

func TestMigrateAllowsUnconfirmedTTSRoleGrantState(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 11 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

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

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "user-1", "role-1", models.TTSRoleGrantStateUnconfirmed); err != nil {
		t.Fatalf("expected migrated constraint to allow unconfirmed TTS role grant state: %v", err)
	}

	assertMigrationApplied(t, db.DB(), 12)
}

func TestMigrateAllowsAppliedUnconfirmedTTSRoleGrantState(t *testing.T) {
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

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "user-1", "role-1", models.TTSRoleGrantStateAppliedUnconfirmed); err != nil {
		t.Fatalf("expected migrated constraint to allow applied_unconfirmed TTS role grant state: %v", err)
	}

	assertMigrationApplied(t, db.DB(), 16)
}

func TestMigrateAllowsIntentOnlyTTSRoleGrantState(t *testing.T) {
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

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "user-1", "role-1", models.TTSRoleGrantStateIntentOnly); err != nil {
		t.Fatalf("expected migrated constraint to allow intent_only TTS role grant state: %v", err)
	}

	assertMigrationApplied(t, db.DB(), 17)
}

func TestMigrateCreatesTTSRoleGrantRecoveriesTable(t *testing.T) {
	tc := newPostgresTestContainer(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grant_recoveries (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "user-1", "role-1", models.TTSRoleGrantStatePending); err != nil {
		t.Fatalf("expected migrated schema to allow tts_role_grant_recoveries inserts: %v", err)
	}

	assertMigrationApplied(t, db.DB(), 18)
}

func TestMigrateCreatesTTSRoleGrantReceiptsTable(t *testing.T) {
	tc := newPostgresTestContainer(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grant_receipts (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "user-1", "role-1", models.TTSRoleGrantStatePending); err != nil {
		t.Fatalf("expected migrated schema to allow tts_role_grant_receipts inserts: %v", err)
	}

	assertMigrationApplied(t, db.DB(), 19)
}

func TestMigrateAllowsUnconfirmedTTSRoleGrantFallbackStates(t *testing.T) {
	tc := newPostgresTestContainer(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grant_recoveries (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "user-1", "role-1", models.TTSRoleGrantStateUnconfirmed); err != nil {
		t.Fatalf("expected migrated schema to allow unconfirmed tts_role_grant_recoveries inserts: %v", err)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grant_receipts (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-2", "user-2", "role-2", models.TTSRoleGrantStateUnconfirmed); err != nil {
		t.Fatalf("expected migrated schema to allow unconfirmed tts_role_grant_receipts inserts: %v", err)
	}

	assertMigrationApplied(t, db.DB(), 20)
}

func TestMigrateRewritesLegacyPendingTTSRoleGrantStateToUnconfirmed(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 12 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)
	`, "guild-1", "pending-user", "role-chat", models.TTSRoleGrantStatePending, "guild-1", "tracked-user", "role-chat", models.TTSRoleGrantStateTracked); err != nil {
		t.Fatalf("failed to seed legacy tts_role_grants rows before migration 013: %v", err)
	}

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

	rows, err := db.DB().Query(`
		SELECT user_id, state
		FROM tts_role_grants
		WHERE guild_id = $1 AND role_id = $2
		ORDER BY user_id
	`, "guild-1", "role-chat")
	if err != nil {
		t.Fatalf("failed to query migrated tts_role_grants rows: %v", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	states := make(map[string]string)
	for rows.Next() {
		var userID string
		var state string
		if err := rows.Scan(&userID, &state); err != nil {
			t.Fatalf("failed to scan migrated tts_role_grants row: %v", err)
		}
		states[userID] = state
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed while reading migrated tts_role_grants rows: %v", err)
	}

	if states["pending-user"] != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected legacy pending row to migrate to %q, got %q", models.TTSRoleGrantStateUnconfirmed, states["pending-user"])
	}
	if states["tracked-user"] != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected tracked row to remain %q, got %q", models.TTSRoleGrantStateTracked, states["tracked-user"])
	}

	assertMigrationApplied(t, db.DB(), 13)
}

func TestMigrateClearsConflictingLegacyBotRoleIDBeforeDistinctConstraint(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	if _, err := legacyDB.Exec(`ALTER TABLE tts_channels ADD COLUMN bot_role_id TEXT`); err != nil {
		t.Fatalf("failed to restore legacy bot_role_id column for conflict fixture: %v", err)
	}
	createSchemaMigrationsTable(t, legacyDB)
	markMigrationAppliedForTest(t, legacyDB, 1)
	markMigrationAppliedForTest(t, legacyDB, 2)
	markMigrationAppliedForTest(t, legacyDB, 3)
	markMigrationAppliedForTest(t, legacyDB, 4)
	markMigrationAppliedForTest(t, legacyDB, 5)
	markMigrationAppliedForTest(t, legacyDB, 6)
	markMigrationAppliedForTest(t, legacyDB, 7)
	markMigrationAppliedForTest(t, legacyDB, 8)
	markMigrationAppliedForTest(t, legacyDB, 9)

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, bot_role_id, chat_role_id, enabled)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-1", "tts-text", "shared-role", "shared-role", true); err != nil {
		t.Fatalf("failed to insert conflicting pre-010 legacy TTS row: %v", err)
	}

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

	var externalBotUserID sql.NullString
	var chatRoleID sql.NullString
	if err := db.DB().QueryRow(`
		SELECT external_tts_bot_user_id, chat_role_id
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-1").Scan(&externalBotUserID, &chatRoleID); err != nil {
		t.Fatalf("failed to read migrated conflicting external-bot row: %v", err)
	}
	if externalBotUserID.Valid {
		t.Fatalf("expected conflicting migrated external_tts_bot_user_id to be cleared, got %q", externalBotUserID.String)
	}
	if !chatRoleID.Valid || chatRoleID.String != "shared-role" {
		t.Fatalf("expected conflicting migrated chat_role_id to be preserved, got valid=%t value=%q", chatRoleID.Valid, chatRoleID.String)
	}

	assertMigrationApplied(t, db.DB(), 10)
	assertMigrationApplied(t, db.DB(), 11)
}

func TestMigrateAddsTTSChannelConfigGenerationForPlaybackSafety(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/013_backfill_legacy_pending_tts_role_grants.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 13 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, external_tts_bot_user_id, chat_role_id, enabled)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-legacy", "tts-text", "tts-bot-user", "tts-chat-role", true); err != nil {
		t.Fatalf("failed to seed pre-014 tts_channels row: %v", err)
	}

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

	columns := loadColumnMetadataByName(t, db.DB(), "tts_channels")
	assertColumnNullable(t, columns, "config_generation", false)

	var channelID sql.NullString
	var externalBotUserID sql.NullString
	var chatRoleID sql.NullString
	var configGeneration int64
	if err := db.DB().QueryRow(`
		SELECT channel_id, external_tts_bot_user_id, chat_role_id, config_generation
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-legacy").Scan(&channelID, &externalBotUserID, &chatRoleID, &configGeneration); err != nil {
		t.Fatalf("failed to read migrated tts_channels row: %v", err)
	}
	if !channelID.Valid || channelID.String != "tts-text" {
		t.Fatalf("expected migrated channel_id to remain %q, got valid=%t value=%q", "tts-text", channelID.Valid, channelID.String)
	}
	if !externalBotUserID.Valid || externalBotUserID.String != "tts-bot-user" {
		t.Fatalf("expected migrated external_tts_bot_user_id to remain %q, got valid=%t value=%q", "tts-bot-user", externalBotUserID.Valid, externalBotUserID.String)
	}
	if !chatRoleID.Valid || chatRoleID.String != "tts-chat-role" {
		t.Fatalf("expected migrated chat_role_id to remain %q, got valid=%t value=%q", "tts-chat-role", chatRoleID.Valid, chatRoleID.String)
	}
	if configGeneration != 1 {
		t.Fatalf("expected migrated config_generation to backfill to 1, got %d", configGeneration)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, enabled)
		VALUES ($1, $2, $3)
	`, "guild-new", "tts-fresh", true); err != nil {
		t.Fatalf("failed to insert post-014 tts_channels row: %v", err)
	}

	var defaultGeneration int64
	if err := db.DB().QueryRow(`
		SELECT config_generation
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-new").Scan(&defaultGeneration); err != nil {
		t.Fatalf("failed to read default tts_channels config_generation: %v", err)
	}
	if defaultGeneration != 1 {
		t.Fatalf("expected default config_generation to be 1, got %d", defaultGeneration)
	}

	assertMigrationApplied(t, db.DB(), 14)
	assertMigrationApplied(t, db.DB(), 15)
}

func TestMigrateReplacesLegacyTTSUserVoiceWithVoiceKey(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/013_backfill_legacy_pending_tts_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/014_add_tts_channel_config_generation.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 14 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_user_voices (user_id, guild_id, voice)
		VALUES ($1, $2, $3), ($4, $5, $6), ($7, $8, $9), ($10, $11, $12)
	`,
		"user-1", "guild-1", "male1",
		"user-2", "guild-1", "female2",
		"user-3", "guild-1", "male2",
		"user-4", "guild-1", "female1",
	); err != nil {
		t.Fatalf("failed to seed pre-015 tts_user_voices rows: %v", err)
	}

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

	columns := loadColumnMetadataByName(t, db.DB(), "tts_user_voices")
	assertColumnNullable(t, columns, "voice_key", false)
	if _, ok := columns["voice"]; ok {
		t.Fatalf("expected legacy voice column to be removed after migration 015, found columns %v", mapsKeys(columns))
	}

	rows, err := db.DB().Query(`
		SELECT user_id, voice_key
		FROM tts_user_voices
		WHERE guild_id = $1
		ORDER BY user_id
	`, "guild-1")
	if err != nil {
		t.Fatalf("failed to query migrated tts_user_voices rows: %v", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	voiceKeys := make(map[string]string)
	for rows.Next() {
		var userID string
		var voiceKey string
		if err := rows.Scan(&userID, &voiceKey); err != nil {
			t.Fatalf("failed to scan migrated tts_user_voices row: %v", err)
		}
		voiceKeys[userID] = voiceKey
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed while reading migrated tts_user_voices rows: %v", err)
	}

	if voiceKeys["user-1"] != "edge-male" {
		t.Fatalf("expected user-1 legacy male voice_key to migrate to %q, got %q", "edge-male", voiceKeys["user-1"])
	}
	if voiceKeys["user-2"] != "edge-female" {
		t.Fatalf("expected user-2 legacy female voice_key to migrate to %q, got %q", "edge-female", voiceKeys["user-2"])
	}
	if voiceKeys["user-3"] != "edge-male" {
		t.Fatalf("expected user-3 legacy male voice_key to migrate to %q, got %q", "edge-male", voiceKeys["user-3"])
	}
	if voiceKeys["user-4"] != "edge-female" {
		t.Fatalf("expected user-4 legacy female voice_key to migrate to %q, got %q", "edge-female", voiceKeys["user-4"])
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_user_voices (user_id, guild_id)
		VALUES ($1, $2)
	`, "user-5", "guild-1"); err != nil {
		t.Fatalf("expected voice_key default insert to succeed after migration 015: %v", err)
	}

	var defaultVoiceKey string
	if err := db.DB().QueryRow(`
		SELECT voice_key
		FROM tts_user_voices
		WHERE user_id = $1 AND guild_id = $2
	`, "user-5", "guild-1").Scan(&defaultVoiceKey); err != nil {
		t.Fatalf("failed to read default voice_key row: %v", err)
	}
	if defaultVoiceKey != "edge-female" {
		t.Fatalf("expected default voice_key to be %q, got %q", "edge-female", defaultVoiceKey)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_user_voices (user_id, guild_id, voice_key)
		VALUES ($1, $2, $3)
	`, "user-6", "guild-1", "kr-custom"); err != nil {
		t.Fatalf("expected arbitrary voice_key insert to succeed after fixed-choice voice removal: %v", err)
	}

	if _, err := db.DB().Exec(`
		INSERT INTO tts_user_voices (user_id, guild_id, voice_key)
		VALUES ($1, $2, $3)
	`, "user-6", "guild-1", "kr-other"); err == nil {
		t.Fatal("expected unique (user_id, guild_id) constraint to remain in place after migration 015")
	}

	assertMigrationApplied(t, db.DB(), 15)
}

func TestMigrateAllowsCurrentMigration23HistoryOnRestart(t *testing.T) {
	tc := newPostgresTestContainer(t)
	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	if err := db.Migrate(); err != nil {
		t.Fatalf("initial Migrate returned error: %v", err)
	}
	assertMigrationApplied(t, db.DB(), 21)
	assertMigrationApplied(t, db.DB(), 22)
	assertMigrationApplied(t, db.DB(), 23)

	if err := db.Migrate(); err != nil {
		t.Fatalf("second Migrate after current migration 23 returned error: %v", err)
	}
	channelColumns := loadColumnMetadataByName(t, db.DB(), "music_channels")
	for _, column := range []string{"channel_id", "panel_message_id", "panel_repost_after"} {
		if _, ok := channelColumns[column]; !ok {
			t.Fatalf("expected music_channels.%s after migration 22, got columns %+v", column, channelColumns)
		}
	}
}

func TestMigrateAppliesCurrentMigrationsToVersion21History(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	migrationFiles := []string{
		"migrations/001_initial_schema.sql",
		"migrations/002_add_tts_tables.sql",
		"migrations/003_cleanup_mode_canonicalization.sql",
		"migrations/004_add_channel_config_generation.sql",
		"migrations/005_create_message_expiries.sql",
		"migrations/006_add_message_expiries_pending_due_index.sql",
		"migrations/007_add_message_expiries_deleting_state.sql",
		"migrations/008_add_tts_access_config_and_role_grants.sql",
		"migrations/009_add_tts_role_grant_state.sql",
		"migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql",
		"migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql",
		"migrations/012_add_tts_role_grant_unconfirmed_state.sql",
		"migrations/013_backfill_legacy_pending_tts_role_grants.sql",
		"migrations/014_add_tts_channel_config_generation.sql",
		"migrations/015_migrate_tts_user_voice_to_voice_key.sql",
		"migrations/016_add_tts_role_grant_applied_unconfirmed_state.sql",
		"migrations/017_add_tts_role_grant_intent_only_state.sql",
		"migrations/018_add_tts_role_grant_recoveries.sql",
		"migrations/019_add_tts_role_grant_receipts.sql",
		"migrations/020_allow_unconfirmed_tts_fallback_markers.sql",
		"migrations/021_add_music_channels.sql",
	}
	for _, file := range migrationFiles {
		applyEmbeddedMigration(t, legacyDB, file)
	}
	createSchemaMigrationsTable(t, legacyDB)
	for version := 1; version <= 21; version++ {
		markMigrationAppliedForTest(t, legacyDB, version)
	}
	if _, err := legacyDB.Exec(`INSERT INTO music_channels (guild_id, channel_id) VALUES ($1, $2)`, "guild-1", "music-channel-1"); err != nil {
		t.Fatalf("failed to insert migration 21 music channel row: %v", err)
	}

	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error for version 21 history: %v", err)
	}
	assertMigrationApplied(t, db.DB(), 22)
	assertMigrationApplied(t, db.DB(), 23)

	channelColumns := loadColumnMetadataByName(t, db.DB(), "music_channels")
	for _, column := range []string{"panel_message_id", "panel_repost_after"} {
		if _, ok := channelColumns[column]; !ok {
			t.Fatalf("expected migration 22 to add music_channels.%s, got columns %+v", column, channelColumns)
		}
	}
	loaded, err := db.GetMusicChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetMusicChannelConfig returned error after migration 22: %v", err)
	}
	if loaded == nil || loaded.ChannelID == nil || *loaded.ChannelID != "music-channel-1" {
		t.Fatalf("unexpected loaded music channel after migration 22: %+v", loaded)
	}
}

func TestMigrateRejectsVersion21HistoryWithoutCurrentMusicChannelsSchema(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *sql.DB)
	}{
		{
			name: "missing table",
			setup: func(t *testing.T, db *sql.DB) {
				t.Helper()
			},
		},
		{
			name: "missing current columns",
			setup: func(t *testing.T, db *sql.DB) {
				t.Helper()
				if _, err := db.Exec(`
					CREATE TABLE music_channels (
						guild_id TEXT NOT NULL UNIQUE
					)
				`); err != nil {
					t.Fatalf("failed to create incomplete music_channels table: %v", err)
				}
			},
		},
		{
			name: "missing repository-selected columns",
			setup: func(t *testing.T, db *sql.DB) {
				t.Helper()
				if _, err := db.Exec(`
					CREATE TABLE music_channels (
						guild_id TEXT NOT NULL UNIQUE,
						channel_id TEXT,
						config_generation BIGINT NOT NULL DEFAULT 1,
						enabled BOOLEAN NOT NULL DEFAULT TRUE
					)
				`); err != nil {
					t.Fatalf("failed to create partial music_channels table: %v", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			container := newPostgresTestContainer(t)
			legacyDB := container.open(t)
			defer func() {
				_ = legacyDB.Close()
			}()

			createSchemaMigrationsTable(t, legacyDB)
			markMigrationAppliedForTest(t, legacyDB, 21)
			tc.setup(t, legacyDB)

			db, err := New(container.dsn)
			if err != nil {
				t.Fatalf("failed to open database wrapper: %v", err)
			}
			defer func() {
				_ = db.Close()
			}()

			err = db.Migrate()
			if err == nil {
				t.Fatal("expected Migrate to reject unsupported migration 21 history")
			}
			if !strings.Contains(err.Error(), "unsupported local schema_migrations history") {
				t.Fatalf("expected unsupported migration history error, got %v", err)
			}
			if !strings.Contains(err.Error(), incompatibleLocalMigrationHistoryResetGuidance) {
				t.Fatalf("expected reset guidance in error, got %v", err)
			}
		})
	}
}

func TestMigrateRejectsLegacyVersion16HistoryWithoutCurrentMigration16Schema(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/013_backfill_legacy_pending_tts_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/014_add_tts_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/015_migrate_tts_user_voice_to_voice_key.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 16 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	err = db.Migrate()
	if err == nil {
		t.Fatal("expected Migrate to reject legacy version 16 history without the current migration 16 schema")
	}
	if !strings.Contains(err.Error(), "unsupported local schema_migrations history") {
		t.Fatalf("expected generic local-history rejection error, got %v", err)
	}
	if !strings.Contains(err.Error(), incompatibleLocalMigrationHistoryResetGuidance) {
		t.Fatalf("expected reset guidance in rejection error, got %v", err)
	}
}

func TestMigrateAllowsCurrentMigration16SchemaHistory(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/013_backfill_legacy_pending_tts_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/014_add_tts_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/015_migrate_tts_user_voice_to_voice_key.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/016_add_tts_role_grant_applied_unconfirmed_state.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 16 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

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

	if _, err := db.DB().Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, "guild-1", "user-1", "role-1", models.TTSRoleGrantStateIntentOnly); err != nil {
		t.Fatalf("expected resume from current migration 16 schema to apply remaining migrations cleanly: %v", err)
	}

	assertMigrationApplied(t, db.DB(), 20)
}

func TestMigrateRejectsIncompatibleLocalTTSVoiceSchemaWhenMigration15AlreadyMarkedApplied(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/013_backfill_legacy_pending_tts_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/014_add_tts_channel_config_generation.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 15 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	err = db.Migrate()
	if err == nil {
		t.Fatal("expected Migrate to reject incompatible local tts_user_voices schema when migration 15 is already marked applied")
	}
	if !strings.Contains(err.Error(), "incompatible local tts_user_voices schema") {
		t.Fatalf("expected generic schema rejection error, got %v", err)
	}
	if !strings.Contains(err.Error(), incompatibleLocalMigrationHistoryResetGuidance) {
		t.Fatalf("expected reset guidance in rejection error, got %v", err)
	}
}

func TestMigration015IsSafeWhenLegacyVoiceColumnIsAlreadyAbsent(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/013_backfill_legacy_pending_tts_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/014_add_tts_channel_config_generation.sql")

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_user_voices (user_id, guild_id, voice)
		VALUES ($1, $2, $3)
	`, "user-1", "guild-1", "male1"); err != nil {
		t.Fatalf("failed to seed pre-015 tts_user_voices row: %v", err)
	}

	if _, err := legacyDB.Exec(`ALTER TABLE tts_user_voices ADD COLUMN IF NOT EXISTS voice_key TEXT`); err != nil {
		t.Fatalf("failed to add voice_key column before replaying migration 015: %v", err)
	}
	if _, err := legacyDB.Exec(`UPDATE tts_user_voices SET voice_key = 'edge-male' WHERE guild_id = $1 AND user_id = $2`, "guild-1", "user-1"); err != nil {
		t.Fatalf("failed to seed post-015 voice_key before replaying migration 015: %v", err)
	}
	if _, err := legacyDB.Exec(`ALTER TABLE tts_user_voices DROP COLUMN voice`); err != nil {
		t.Fatalf("failed to remove legacy voice column before replaying migration 015: %v", err)
	}

	applyEmbeddedMigration(t, legacyDB, "migrations/015_migrate_tts_user_voice_to_voice_key.sql")

	columns := loadColumnMetadataByName(t, legacyDB, "tts_user_voices")
	assertColumnNullable(t, columns, "voice_key", false)
	if _, ok := columns["voice"]; ok {
		t.Fatalf("expected replayed migration 015 to keep legacy voice column absent, found columns %v", mapsKeys(columns))
	}

	var voiceKey string
	if err := legacyDB.QueryRow(`
		SELECT voice_key
		FROM tts_user_voices
		WHERE guild_id = $1 AND user_id = $2
	`, "guild-1", "user-1").Scan(&voiceKey); err != nil {
		t.Fatalf("failed to read replayed migration 015 voice_key: %v", err)
	}
	if voiceKey != "edge-male" {
		t.Fatalf("expected replayed migration 015 to preserve existing voice_key %q, got %q", "edge-male", voiceKey)
	}
}

func TestMigrateRejectsPost015SchemaWhenMigration15IsNotMarkedApplied(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/004_add_channel_config_generation.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/005_create_message_expiries.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/006_add_message_expiries_pending_due_index.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/007_add_message_expiries_deleting_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/008_add_tts_access_config_and_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/009_add_tts_role_grant_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/012_add_tts_role_grant_unconfirmed_state.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/013_backfill_legacy_pending_tts_role_grants.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/014_add_tts_channel_config_generation.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := range 14 {
		markMigrationAppliedForTest(t, legacyDB, version+1)
	}

	if _, err := legacyDB.Exec(`ALTER TABLE tts_user_voices ADD COLUMN IF NOT EXISTS voice_key TEXT`); err != nil {
		t.Fatalf("failed to add voice_key column while preparing post-015 schema fixture: %v", err)
	}
	if _, err := legacyDB.Exec(`ALTER TABLE tts_user_voices ALTER COLUMN voice_key SET DEFAULT 'edge-female'`); err != nil {
		t.Fatalf("failed to set voice_key default while preparing post-015 schema fixture: %v", err)
	}
	if _, err := legacyDB.Exec(`UPDATE tts_user_voices SET voice_key = 'edge-female' WHERE voice_key IS NULL`); err != nil {
		t.Fatalf("failed to backfill voice_key while preparing post-015 schema fixture: %v", err)
	}
	if _, err := legacyDB.Exec(`ALTER TABLE tts_user_voices ALTER COLUMN voice_key SET NOT NULL`); err != nil {
		t.Fatalf("failed to enforce voice_key NOT NULL while preparing post-015 schema fixture: %v", err)
	}
	if _, err := legacyDB.Exec(`ALTER TABLE tts_user_voices DROP CONSTRAINT IF EXISTS tts_user_voices_voice_check`); err != nil {
		t.Fatalf("failed to drop legacy voice check constraint while preparing post-015 schema fixture: %v", err)
	}
	if _, err := legacyDB.Exec(`ALTER TABLE tts_user_voices DROP COLUMN voice`); err != nil {
		t.Fatalf("failed to drop legacy voice column while preparing post-015 schema fixture: %v", err)
	}

	db, err := New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open database wrapper: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	err = db.Migrate()
	if err == nil {
		t.Fatal("expected Migrate to reject post-015 tts_user_voices schema when migration 15 is not marked applied")
	}
	if !strings.Contains(err.Error(), "incompatible local tts_user_voices schema") {
		t.Fatalf("expected generic schema rejection error, got %v", err)
	}
	if !strings.Contains(err.Error(), incompatibleLocalMigrationHistoryResetGuidance) {
		t.Fatalf("expected reset guidance in rejection error, got %v", err)
	}
}

func assertIndexDefinitionContains(t *testing.T, indexDefs map[string]string, indexName string, want string) {
	t.Helper()

	indexDef, ok := indexDefs[indexName]
	if !ok {
		t.Fatalf("expected index %q to exist, found %v", indexName, indexDefs)
	}
	if !strings.Contains(indexDef, want) {
		t.Fatalf("expected index %q definition to contain %q, got %q", indexName, want, indexDef)
	}
}

type columnMetadata struct {
	IsNullable bool
}

func loadColumnMetadataByName(t *testing.T, db *sql.DB, tableName string) map[string]columnMetadata {
	t.Helper()

	rows, err := db.Query(`
		SELECT column_name, is_nullable
		FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = $1
	`, tableName)
	if err != nil {
		t.Fatalf("failed to query %s column metadata: %v", tableName, err)
	}
	defer func() {
		_ = rows.Close()
	}()

	columns := make(map[string]columnMetadata)
	for rows.Next() {
		var columnName string
		var isNullable string
		if err := rows.Scan(&columnName, &isNullable); err != nil {
			t.Fatalf("failed to scan %s column metadata: %v", tableName, err)
		}
		columns[columnName] = columnMetadata{IsNullable: isNullable == "YES"}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed while reading %s column metadata: %v", tableName, err)
	}
	if len(columns) == 0 {
		t.Fatalf("expected table %s to have columns, found none", tableName)
	}

	return columns
}

func assertColumnNullable(t *testing.T, columns map[string]columnMetadata, columnName string, wantNullable bool) {
	t.Helper()

	metadata, ok := columns[columnName]
	if !ok {
		t.Fatalf("expected column %q to exist, found %v", columnName, mapsKeys(columns))
	}
	if metadata.IsNullable != wantNullable {
		t.Fatalf("expected column %q nullable=%t, got %t", columnName, wantNullable, metadata.IsNullable)
	}
}

func assertExactRowCount(t *testing.T, db *sql.DB, query string, want int) {
	t.Helper()

	var got int
	if err := db.QueryRow(query).Scan(&got); err != nil {
		t.Fatalf("failed to execute row count query %q: %v", strings.TrimSpace(query), err)
	}
	if got != want {
		t.Fatalf("expected row count %d for query %q, got %d", want, strings.TrimSpace(query), got)
	}
}

func insertLegacyTTSChannel(t *testing.T, db *sql.DB, guildID string, channelID string, createdAt time.Time, updatedAt time.Time) int64 {
	t.Helper()

	var id int64
	if err := db.QueryRow(`
		INSERT INTO tts_channels (guild_id, channel_id, enabled, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id
	`, guildID, channelID, true, createdAt, updatedAt).Scan(&id); err != nil {
		t.Fatalf("failed to insert legacy tts_channels row for guild %s channel %s: %v", guildID, channelID, err)
	}

	return id
}

func mapsKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}

	return keys
}

type postgresTestContainer struct {
	dsn string
}

func requireDockerPostgres(t *testing.T) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping Docker-backed Postgres migration test in short mode")
	}

	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("skipping Docker-backed Postgres migration test: docker not found: %v", err)
	}

	cmd := exec.Command("docker", "info")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("skipping Docker-backed Postgres migration test: docker unavailable: %v\n%s", err, strings.TrimSpace(string(output)))
	}
}

func newPostgresTestContainer(t *testing.T) postgresTestContainer {
	t.Helper()
	requireDockerPostgres(t)

	name := fmt.Sprintf("poolbot-db-test-%d", time.Now().UnixNano())
	password := randomTestPassword(t)
	runDockerCommand(t, "run", "-d", "--rm", "--name", name, "-e", "POSTGRES_DB=poolbot_test", "-e", "POSTGRES_USER=poolbot", "-e", "POSTGRES_PASSWORD="+password, "-p", "127.0.0.1::5432", "postgres:16-alpine")
	t.Cleanup(func() {
		runDockerCommand(t, "rm", "-f", name)
	})

	hostPort := strings.TrimSpace(runDockerCommand(t, "inspect", "-f", `{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}`, name))
	if hostPort == "" {
		t.Fatal("failed to resolve mapped postgres port")
	}

	tc := postgresTestContainer{
		dsn: fmt.Sprintf("postgres://poolbot:%s@127.0.0.1:%s/poolbot_test?sslmode=disable", password, hostPort),
	}

	deadline := time.Now().Add(60 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		db, err := sql.Open("pgx", tc.dsn)
		if err == nil {
			lastErr = db.Ping()
			_ = db.Close()
			if lastErr == nil {
				return tc
			}
		} else {
			lastErr = err
		}

		time.Sleep(500 * time.Millisecond)
	}

	t.Fatalf("postgres test container did not become ready: %v", lastErr)
	return postgresTestContainer{}
}

func randomTestPassword(t *testing.T) string {
	t.Helper()

	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("failed to generate test database password: %v", err)
	}

	return hex.EncodeToString(buf)
}

func (tc postgresTestContainer) open(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("pgx", tc.dsn)
	if err != nil {
		t.Fatalf("failed to open postgres connection: %v", err)
	}

	return db
}

func applyEmbeddedMigration(t *testing.T, db *sql.DB, file string) {
	t.Helper()

	migrationSQL, err := migrationsFS.ReadFile(file)
	if err != nil {
		t.Fatalf("failed to read embedded migration %s: %v", file, err)
	}

	if _, err := db.Exec(string(migrationSQL)); err != nil {
		t.Fatalf("failed to execute embedded migration %s: %v", file, err)
	}
}

func createSchemaMigrationsTable(t *testing.T, db *sql.DB) {
	t.Helper()

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version INTEGER PRIMARY KEY,
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
	`); err != nil {
		t.Fatalf("failed to create schema_migrations table: %v", err)
	}
}

func markMigrationAppliedForTest(t *testing.T, db *sql.DB, version int) {
	t.Helper()

	if _, err := db.Exec(`INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
		t.Fatalf("failed to mark migration %d as applied: %v", version, err)
	}
}

func assertMigrationApplied(t *testing.T, db *sql.DB, version int) {
	t.Helper()

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM schema_migrations WHERE version = $1`, version).Scan(&count); err != nil {
		t.Fatalf("failed to query schema_migrations for version %d: %v", version, err)
	}

	if count != 1 {
		t.Fatalf("expected migration %d to be marked applied once, got %d", version, count)
	}
}

func runDockerCommand(t *testing.T, args ...string) string {
	t.Helper()

	cmd := exec.Command("docker", args...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s failed: %v\n%s", strings.Join(args, " "), err, output)
	}

	return string(output)
}
