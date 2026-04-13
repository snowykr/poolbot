package database

import (
	"database/sql"
	"embed"
	"fmt"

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
		{16, "migrations/016_set_tts_user_voice_default_to_melo.sql"},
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

// DB returns the underlying *sql.DB for advanced operations.
func (d *Database) DB() *sql.DB {
	return d.db
}
