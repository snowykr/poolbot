package database

import (
	"database/sql"
	"embed"
	"fmt"
	"os"
	"path/filepath"

	_ "github.com/mattn/go-sqlite3"
	"poolbot/internal/logger"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Database wraps a SQLite database connection with application-specific methods.
type Database struct {
	db *sql.DB
}

// New creates a new Database instance and opens a connection to the SQLite database.
// It configures SQLite with WAL mode, busy timeout, and foreign keys enabled.
func New(dbPath string) (*Database, error) {
	dbDir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dbDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create database directory: %w", err)
	}

	// Add SQLite pragmas for stability and performance
	dsn := fmt.Sprintf("%s?_busy_timeout=5000&_journal_mode=WAL&_foreign_keys=on", dbPath)
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	db.SetMaxOpenConns(1)

	logger.Info("Database connection established: %s", dbPath)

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
		{2, "migrations/002_add_cleanup_mode.sql"},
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
			applied_at DATETIME DEFAULT CURRENT_TIMESTAMP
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
	err := d.db.QueryRow("SELECT COUNT(*) FROM schema_migrations WHERE version = ?", version).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("failed to check migration status: %w", err)
	}
	return count > 0, nil
}

func (d *Database) markMigrationApplied(version int) error {
	_, err := d.db.Exec("INSERT INTO schema_migrations (version) VALUES (?)", version)
	if err != nil {
		return fmt.Errorf("failed to mark migration as applied: %w", err)
	}
	return nil
}

// DB returns the underlying *sql.DB for advanced operations.
func (d *Database) DB() *sql.DB {
	return d.db
}
