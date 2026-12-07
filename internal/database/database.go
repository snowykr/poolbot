package database

import (
	"database/sql"
	"embed"
	"fmt"
	"strings"

	// Register the pgx driver for database/sql connections.
	_ "github.com/jackc/pgx/v5/stdlib"
	"poolbot/internal/logger"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Database wraps a PostgreSQL database connection with application-specific methods.
type Database struct {
	db *sql.DB
}

// New creates a new Database instance and opens a connection to the PostgreSQL database.
// It configures connection pooling and verifies connectivity.
func New(dsn string) (*Database, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	// Set reasonable connection pool limits
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)

	logger.Info("Database connection established to PostgreSQL")

	return &Database{db: db}, nil
}

// Close closes the database connection and releases associated resources.
func (d *Database) Close() error {
	if d.db != nil {
		return d.db.Close()
	}
	return nil
}

// Migrate applies all pending database migrations.
// It tracks applied migrations in the schema_migrations table.
func (d *Database) Migrate() error {
	if err := d.createMigrationsTable(); err != nil {
		return err
	}

	if err := d.ensureCompatibleLocalMigrationHistory(); err != nil {
		return err
	}

	migrations := []struct {
		version int
		file    string
	}{
		{1, "migrations/001_initial_schema.sql"},
		{2, "migrations/002_add_tts_tables.sql"},
		{3, "migrations/003_cleanup_mode_canonicalization.sql"},
		{4, "migrations/004_add_channel_config_generation.sql"},
		{5, "migrations/005_create_message_expiries.sql"},
		{6, "migrations/006_add_message_expiries_pending_due_index.sql"},
		{7, "migrations/007_add_message_expiries_deleting_state.sql"},
		{8, "migrations/008_add_tts_access_config_and_role_grants.sql"},
		{9, "migrations/009_add_tts_role_grant_state.sql"},
		{10, "migrations/010_move_legacy_bot_role_to_external_tts_bot_user_id.sql"},
		{11, "migrations/011_add_tts_external_bot_user_chat_role_distinct_check.sql"},
		{12, "migrations/012_add_tts_role_grant_unconfirmed_state.sql"},
		{13, "migrations/013_backfill_legacy_pending_tts_role_grants.sql"},
		{14, "migrations/014_add_tts_channel_config_generation.sql"},
		{15, "migrations/015_migrate_tts_user_voice_to_voice_key.sql"},
		{16, "migrations/016_add_tts_role_grant_applied_unconfirmed_state.sql"},
		{17, "migrations/017_add_tts_role_grant_intent_only_state.sql"},
		{18, "migrations/018_add_tts_role_grant_recoveries.sql"},
		{19, "migrations/019_add_tts_role_grant_receipts.sql"},
		{20, "migrations/020_allow_unconfirmed_tts_fallback_markers.sql"},
		{21, "migrations/021_add_music_channels.sql"},
		{22, "migrations/022_add_music_panel_message_id.sql"},
		{23, "migrations/023_allow_music_url_notice_message_expiry_source.sql"},
		{25, "migrations/025_add_channel_policy_revision.sql"},
	}

	appliedCount := 0
	for _, migration := range migrations {
		applied, err := d.isMigrationApplied(migration.version)
		if err != nil {
			return err
		}

		if applied {
			continue
		}

		migrationSQL, err := migrationsFS.ReadFile(migration.file)
		if err != nil {
			return fmt.Errorf("failed to read migration file %s: %w", migration.file, err)
		}

		if _, err := d.db.Exec(string(migrationSQL)); err != nil {
			return fmt.Errorf("failed to execute migration %d: %w", migration.version, err)
		}

		if err := d.markMigrationApplied(migration.version); err != nil {
			return err
		}

		logger.Info("Applied migration %d: %s", migration.version, migration.file)
		appliedCount++
	}

	if appliedCount == 0 {
		logger.Debug("No new migrations to apply")
	} else {
		logger.Info("Database migrations completed: %d applied", appliedCount)
	}

	return nil
}

const incompatibleLocalMigrationHistoryResetGuidance = "reset/recreate the local database so it can be rebuilt from the current migration chain"

func (d *Database) ensureCompatibleLocalMigrationHistory() error {
	hasMigration22, err := d.isMigrationApplied(22)
	if err != nil {
		return err
	}
	hasMigration21, err := d.isMigrationApplied(21)
	if err != nil {
		return err
	}
	if hasMigration22 {
		hasCurrentMusicChannelsSchema, err := d.hasMusicChannelsSchema()
		if err != nil {
			return err
		}
		if !hasCurrentMusicChannelsSchema {
			return fmt.Errorf("detected unsupported local schema_migrations history for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
		}
	} else if hasMigration21 {
		hasMigration21MusicChannelsSchema, err := d.hasMigration21MusicChannelsSchema()
		if err != nil {
			return err
		}
		if !hasMigration21MusicChannelsSchema {
			return fmt.Errorf("detected unsupported local schema_migrations history for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
		}
	}

	hasMigration16, err := d.isMigrationApplied(16)
	if err != nil {
		return err
	}
	if hasMigration16 {
		hasCurrentMigration16Schema, err := d.checkConstraintDefinitionContains("tts_role_grants", "tts_role_grants_state_check", "applied_unconfirmed")
		if err != nil {
			return err
		}
		if !hasCurrentMigration16Schema {
			return fmt.Errorf("detected unsupported local schema_migrations history for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
		}
	}

	hasMigration15, err := d.isMigrationApplied(15)
	if err != nil {
		return err
	}

	hasTTSUserVoicesTable, err := d.tableExists("tts_user_voices")
	if err != nil {
		return err
	}
	if !hasTTSUserVoicesTable {
		return nil
	}

	hasVoiceColumn, err := d.columnExists("tts_user_voices", "voice")
	if err != nil {
		return err
	}
	hasVoiceKeyColumn, err := d.columnExists("tts_user_voices", "voice_key")
	if err != nil {
		return err
	}

	if !hasMigration15 {
		if !hasVoiceColumn && hasVoiceKeyColumn {
			return fmt.Errorf("detected incompatible local tts_user_voices schema for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
		}
		return nil
	}

	if hasVoiceColumn || !hasVoiceKeyColumn {
		return fmt.Errorf("detected incompatible local tts_user_voices schema for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
	}

	return nil
}

func (d *Database) hasMusicChannelsSchema() (bool, error) {
	hasTable, err := d.tableExists("music_channels")
	if err != nil {
		return false, err
	}
	if !hasTable {
		return false, nil
	}

	requiredColumns := []string{"id", "guild_id", "channel_id", "config_generation", "enabled", "panel_message_id", "panel_repost_after", "created_at", "updated_at"}
	for _, column := range requiredColumns {
		hasColumn, err := d.columnExists("music_channels", column)
		if err != nil {
			return false, err
		}
		if !hasColumn {
			return false, nil
		}
	}

	return true, nil
}

func (d *Database) hasMigration21MusicChannelsSchema() (bool, error) {
	hasTable, err := d.tableExists("music_channels")
	if err != nil {
		return false, err
	}
	if !hasTable {
		return false, nil
	}

	requiredColumns := []string{"id", "guild_id", "channel_id", "config_generation", "enabled", "created_at", "updated_at"}
	for _, column := range requiredColumns {
		hasColumn, err := d.columnExists("music_channels", column)
		if err != nil {
			return false, err
		}
		if !hasColumn {
			return false, nil
		}
	}

	return true, nil
}

func (d *Database) checkConstraintDefinitionContains(tableName, constraintName, want string) (bool, error) {
	var definition string
	err := d.db.QueryRow(`
		SELECT pg_get_constraintdef(oid)
		FROM pg_constraint
		WHERE conrelid = to_regclass($1)
		  AND conname = $2
	`, fmt.Sprintf("public.%s", tableName), constraintName).Scan(&definition)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return strings.Contains(definition, want), nil
}

func (d *Database) createMigrationsTable() error {
	query := `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version INTEGER PRIMARY KEY,
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
	`
	_, err := d.db.Exec(query)
	if err != nil {
		return fmt.Errorf("failed to create migrations table: %w", err)
	}
	return nil
}

func (d *Database) isMigrationApplied(version int) (bool, error) {
	var count int
	err := d.db.QueryRow("SELECT COUNT(*) FROM schema_migrations WHERE version = $1", version).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("failed to check migration status: %w", err)
	}
	return count > 0, nil
}

func (d *Database) markMigrationApplied(version int) error {
	_, err := d.db.Exec("INSERT INTO schema_migrations (version) VALUES ($1)", version)
	if err != nil {
		return fmt.Errorf("failed to mark migration as applied: %w", err)
	}
	return nil
}

func (d *Database) tableExists(tableName string) (bool, error) {
	var exists bool
	err := d.db.QueryRow(`
		SELECT EXISTS (
			SELECT 1
			FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name = $1
		)
	`, tableName).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check table existence for %s: %w", tableName, err)
	}
	return exists, nil
}

func (d *Database) columnExists(tableName string, columnName string) (bool, error) {
	var exists bool
	err := d.db.QueryRow(`
		SELECT EXISTS (
			SELECT 1
			FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2
		)
	`, tableName, columnName).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check column existence for %s.%s: %w", tableName, columnName, err)
	}
	return exists, nil
}

// DB returns the underlying *sql.DB for advanced operations.
func (d *Database) DB() *sql.DB {
	return d.db
}
