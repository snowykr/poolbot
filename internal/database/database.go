package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"poolbot/internal/logger"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Database wraps a PostgreSQL database connection with application-specific methods.
type Database struct {
	db *sql.DB
}

const (
	connectTimeout                  = 10 * time.Second
	startupPingTimeout              = 15 * time.Second
	statementTimeout                = 30 * time.Second
	lockTimeout                     = 10 * time.Second
	idleInTransactionSessionTimeout = 60 * time.Second
)

// New creates a new Database instance and opens a connection to the PostgreSQL database.
// It configures connection pooling and verifies connectivity.
func New(dsn string) (*Database, error) {
	connConfig, err := connConfigFromDSN(dsn)
	if err != nil {
		return nil, err
	}
	db := stdlib.OpenDB(*connConfig)

	pingCtx, cancelPing := context.WithTimeout(context.Background(), startupPingTimeout)
	defer cancelPing()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)

	logger.Info("Database connection established to PostgreSQL")

	return &Database{db: db}, nil
}

func connConfigFromDSN(dsn string) (*pgx.ConnConfig, error) {
	connConfig, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}
	if connConfig.ConnectTimeout == 0 {
		connConfig.ConnectTimeout = connectTimeout
	}
	for setting, timeout := range map[string]time.Duration{
		"statement_timeout":                   statementTimeout,
		"lock_timeout":                        lockTimeout,
		"idle_in_transaction_session_timeout": idleInTransactionSessionTimeout,
	} {
		if _, configured := connConfig.RuntimeParams[setting]; !configured {
			connConfig.RuntimeParams[setting] = strconv.FormatInt(timeout.Milliseconds(), 10)
		}
	}
	return connConfig, nil
}

// Close closes the database connection and releases associated resources.
func (d *Database) Close() error {
	if d.db != nil {
		return d.db.Close()
	}
	return nil
}

// ErrMigrationChecksumMismatch reports that an applied migration differs from its embedded file.
var ErrMigrationChecksumMismatch = errors.New("applied migration does not match its embedded file")

const (
	migrationAdvisoryLockKey int64 = 0x706f6f6c626f7401
	migrationLockWaitTimeout       = 2 * time.Minute
	postgresLockNotAvailable       = "55P03"
)

type embeddedMigration struct {
	version int
	file    string
}

var embeddedMigrations = []embeddedMigration{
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
	{24, "migrations/024_drop_redundant_updated_at_triggers_and_use_timestamptz.sql"},
	{25, "migrations/025_add_channel_policy_revision.sql"},
	{26, "migrations/026_cleanup_permission_suspension.sql"},
	{27, "migrations/027_music_notice_intents.sql"},
	{28, "migrations/028_cleanup_topology_fences.sql"},
	{29, "migrations/029_tts_config_timestamptz.sql"},
}

type loadedMigration struct {
	embeddedMigration
	sql      string
	checksum string
}

func loadEmbeddedMigrations() ([]loadedMigration, error) {
	loaded := make([]loadedMigration, 0, len(embeddedMigrations))
	for _, migration := range embeddedMigrations {
		migrationSQL, err := migrationsFS.ReadFile(migration.file)
		if err != nil {
			return nil, fmt.Errorf("failed to read migration file %s: %w", migration.file, err)
		}
		sum := sha256.Sum256(migrationSQL)
		loaded = append(loaded, loadedMigration{
			embeddedMigration: migration,
			sql:               string(migrationSQL),
			checksum:          hex.EncodeToString(sum[:]),
		})
	}
	return loaded, nil
}

type migrationSession struct {
	ctx  context.Context
	conn *sql.Conn
}

// Migrate applies all pending database migrations.
// It tracks applied migrations in the schema_migrations table.
func (d *Database) Migrate() error {
	migrations, err := loadEmbeddedMigrations()
	if err != nil {
		return err
	}

	ctx := context.Background()
	conn, err := d.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("failed to acquire migration connection: %w", err)
	}
	session := &migrationSession{ctx: ctx, conn: conn}
	defer session.end()

	if err := session.acquireAdvisoryLock(); err != nil {
		return err
	}

	if err := session.createMigrationsTable(); err != nil {
		return err
	}

	if err := session.ensureCompatibleLocalMigrationHistory(); err != nil {
		return err
	}

	recorded, err := recordedMigrationChecksums(session.ctx, session.conn)
	if err != nil {
		return err
	}
	if err := firstMigrationChecksumMismatch(migrations, recorded); err != nil {
		return err
	}

	appliedCount := 0
	for _, migration := range migrations {
		stored, applied := recorded[migration.version]
		if applied {
			if !stored.Valid {
				if err := session.backfillChecksum(migration); err != nil {
					return err
				}
			}
			continue
		}

		if err := session.apply(migration); err != nil {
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

// MigrationHistoryStatus describes how the recorded migration history compares with the embedded files.
type MigrationHistoryStatus struct {
	PendingVersions  []int
	ChecksumMismatch error
}

// InspectMigrationHistory compares the recorded migration history with the embedded files, without changing the database.
func (d *Database) InspectMigrationHistory(ctx context.Context) (MigrationHistoryStatus, error) {
	migrations, err := loadEmbeddedMigrations()
	if err != nil {
		return MigrationHistoryStatus{}, err
	}

	var historyExists bool
	if err := d.db.QueryRowContext(ctx, `SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&historyExists); err != nil {
		return MigrationHistoryStatus{}, fmt.Errorf("failed to check migration history existence: %w", err)
	}

	recorded := map[int]sql.NullString{}
	if historyExists {
		recorded, err = recordedMigrationChecksums(ctx, d.db)
		if err != nil {
			return MigrationHistoryStatus{}, err
		}
	}

	status := MigrationHistoryStatus{ChecksumMismatch: firstMigrationChecksumMismatch(migrations, recorded)}
	for _, migration := range migrations {
		if _, applied := recorded[migration.version]; !applied {
			status.PendingVersions = append(status.PendingVersions, migration.version)
		}
	}
	return status, nil
}

func firstMigrationChecksumMismatch(migrations []loadedMigration, recorded map[int]sql.NullString) error {
	for _, migration := range migrations {
		stored, applied := recorded[migration.version]
		if applied && stored.Valid && stored.String != migration.checksum {
			return fmt.Errorf("%w: version %d (%s) is recorded with checksum %s but the embedded file has %s", ErrMigrationChecksumMismatch, migration.version, migration.file, stored.String, migration.checksum)
		}
	}
	return nil
}

func (s *migrationSession) acquireAdvisoryLock() error {
	tx, err := s.conn.BeginTx(s.ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin migration lock acquisition: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if _, err := tx.ExecContext(s.ctx, fmt.Sprintf(
		`SET LOCAL statement_timeout = 0; SET LOCAL lock_timeout = %d`,
		migrationLockWaitTimeout.Milliseconds(),
	)); err != nil {
		return fmt.Errorf("failed to configure migration lock wait: %w", err)
	}
	if _, err := tx.ExecContext(s.ctx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLockKey); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == postgresLockNotAvailable {
			return fmt.Errorf("another migration run still held the migration lock after %s: %w", migrationLockWaitTimeout, err)
		}
		return fmt.Errorf("failed to acquire migration lock: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit migration lock acquisition: %w", err)
	}
	return nil
}

func (s *migrationSession) end() {
	var released bool
	err := s.conn.QueryRowContext(s.ctx, `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLockKey).Scan(&released)
	if err != nil || !released {
		_ = s.conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	_ = s.conn.Close()
}

type migrationHistoryQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func recordedMigrationChecksums(ctx context.Context, history migrationHistoryQuerier) (map[int]sql.NullString, error) {
	rows, err := history.QueryContext(ctx, `SELECT version, to_jsonb(recorded)->>'checksum' FROM schema_migrations AS recorded`)
	if err != nil {
		return nil, fmt.Errorf("failed to load migration history: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	recorded := make(map[int]sql.NullString)
	for rows.Next() {
		var version int
		var checksum sql.NullString
		if err := rows.Scan(&version, &checksum); err != nil {
			return nil, fmt.Errorf("failed to scan migration history: %w", err)
		}
		recorded[version] = checksum
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate migration history: %w", err)
	}
	return recorded, nil
}

func (s *migrationSession) backfillChecksum(migration loadedMigration) error {
	if _, err := s.conn.ExecContext(s.ctx, `
		UPDATE schema_migrations
		SET checksum = $1
		WHERE version = $2 AND checksum IS NULL
	`, migration.checksum, migration.version); err != nil {
		return fmt.Errorf("failed to record checksum for migration %d: %w", migration.version, err)
	}
	return nil
}

func (s *migrationSession) apply(migration loadedMigration) error {
	tx, err := s.conn.BeginTx(s.ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin migration %d: %w", migration.version, err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if _, err := tx.ExecContext(s.ctx, `SET LOCAL statement_timeout = 0`); err != nil {
		return fmt.Errorf("failed to lift statement timeout for migration %d: %w", migration.version, err)
	}

	// These TTS config backfills assign CURRENT_TIMESTAMP to naive updated_at
	// columns, directly or through a legacy trigger. Store UTC wall time for
	// migration 029 without changing their SQL/checksums or the session timezone.
	switch migration.version {
	case 10, 11, 14, 15:
		if _, err := tx.ExecContext(s.ctx, `SET LOCAL TIME ZONE 'UTC'`); err != nil {
			return fmt.Errorf("failed to set UTC for migration %d: %w", migration.version, err)
		}
	}

	if _, err := tx.ExecContext(s.ctx, migration.sql); err != nil {
		return fmt.Errorf("failed to execute migration %d: %w", migration.version, err)
	}

	if _, err := tx.ExecContext(s.ctx, `
		INSERT INTO schema_migrations (version, checksum) VALUES ($1, $2)
	`, migration.version, migration.checksum); err != nil {
		return fmt.Errorf("failed to mark migration as applied: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit migration %d: %w", migration.version, err)
	}
	return nil
}

const incompatibleLocalMigrationHistoryResetGuidance = "reset/recreate the local database so it can be rebuilt from the current migration chain"

func (s *migrationSession) ensureCompatibleLocalMigrationHistory() error {
	hasMigration22, err := s.isMigrationApplied(22)
	if err != nil {
		return err
	}
	hasMigration21, err := s.isMigrationApplied(21)
	if err != nil {
		return err
	}
	if hasMigration22 {
		hasCurrentMusicChannelsSchema, err := s.hasMusicChannelsSchema()
		if err != nil {
			return err
		}
		if !hasCurrentMusicChannelsSchema {
			return fmt.Errorf("detected unsupported local schema_migrations history for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
		}
	} else if hasMigration21 {
		hasMigration21MusicChannelsSchema, err := s.hasMigration21MusicChannelsSchema()
		if err != nil {
			return err
		}
		if !hasMigration21MusicChannelsSchema {
			return fmt.Errorf("detected unsupported local schema_migrations history for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
		}
	}

	hasMigration16, err := s.isMigrationApplied(16)
	if err != nil {
		return err
	}
	if hasMigration16 {
		hasCurrentMigration16Schema, err := s.checkConstraintDefinitionContains("tts_role_grants", "tts_role_grants_state_check", "applied_unconfirmed")
		if err != nil {
			return err
		}
		if !hasCurrentMigration16Schema {
			return fmt.Errorf("detected unsupported local schema_migrations history for the current migration chain; %s", incompatibleLocalMigrationHistoryResetGuidance)
		}
	}

	hasMigration15, err := s.isMigrationApplied(15)
	if err != nil {
		return err
	}

	hasTTSUserVoicesTable, err := s.tableExists("tts_user_voices")
	if err != nil {
		return err
	}
	if !hasTTSUserVoicesTable {
		return nil
	}

	hasVoiceColumn, err := s.columnExists("tts_user_voices", "voice")
	if err != nil {
		return err
	}
	hasVoiceKeyColumn, err := s.columnExists("tts_user_voices", "voice_key")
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

func (s *migrationSession) hasMusicChannelsSchema() (bool, error) {
	hasTable, err := s.tableExists("music_channels")
	if err != nil {
		return false, err
	}
	if !hasTable {
		return false, nil
	}

	requiredColumns := []string{"id", "guild_id", "channel_id", "config_generation", "enabled", "panel_message_id", "panel_repost_after", "created_at", "updated_at"}
	for _, column := range requiredColumns {
		hasColumn, err := s.columnExists("music_channels", column)
		if err != nil {
			return false, err
		}
		if !hasColumn {
			return false, nil
		}
	}

	return true, nil
}

func (s *migrationSession) hasMigration21MusicChannelsSchema() (bool, error) {
	hasTable, err := s.tableExists("music_channels")
	if err != nil {
		return false, err
	}
	if !hasTable {
		return false, nil
	}

	requiredColumns := []string{"id", "guild_id", "channel_id", "config_generation", "enabled", "created_at", "updated_at"}
	for _, column := range requiredColumns {
		hasColumn, err := s.columnExists("music_channels", column)
		if err != nil {
			return false, err
		}
		if !hasColumn {
			return false, nil
		}
	}

	return true, nil
}

func (s *migrationSession) checkConstraintDefinitionContains(tableName, constraintName, want string) (bool, error) {
	var definition string
	err := s.conn.QueryRowContext(s.ctx, `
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

func (s *migrationSession) createMigrationsTable() error {
	query := `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version INTEGER PRIMARY KEY,
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		);
		ALTER TABLE schema_migrations ADD COLUMN IF NOT EXISTS checksum TEXT
	`
	_, err := s.conn.ExecContext(s.ctx, query)
	if err != nil {
		return fmt.Errorf("failed to create migrations table: %w", err)
	}
	return nil
}

func (s *migrationSession) isMigrationApplied(version int) (bool, error) {
	var count int
	err := s.conn.QueryRowContext(s.ctx, "SELECT COUNT(*) FROM schema_migrations WHERE version = $1", version).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("failed to check migration status: %w", err)
	}
	return count > 0, nil
}

func (s *migrationSession) tableExists(tableName string) (bool, error) {
	var exists bool
	err := s.conn.QueryRowContext(s.ctx, `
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

func (s *migrationSession) columnExists(tableName string, columnName string) (bool, error) {
	var exists bool
	err := s.conn.QueryRowContext(s.ctx, `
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
