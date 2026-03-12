// Package main migrates legacy SQLite data into PostgreSQL.
package main

import (
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/joho/godotenv"
	_ "modernc.org/sqlite"
	pooldatabase "poolbot/internal/database"
	"poolbot/internal/models"
)

type options struct {
	sqlitePath  string
	postgresDSN string
	dryRun      bool
}

type summary struct {
	channels      int
	ttsChannels   int
	ttsUserVoices int
	skippedTables []string
}

type channelRecord struct {
	GuildID      string
	ChannelID    string
	Enabled      bool
	Option       string
	Interval     int
	LastActivity *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type ttsChannelRecord struct {
	GuildID   string
	ChannelID string
	Enabled   bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

type ttsUserVoiceRecord struct {
	UserID    string
	GuildID   string
	Voice     string
	CreatedAt time.Time
	UpdatedAt time.Time
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "migration failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	loadEnvFile()

	opts, err := parseOptions()
	if err != nil {
		return err
	}

	sourceDB, err := openSQLite(opts.sqlitePath)
	if err != nil {
		return err
	}
	defer func() {
		_ = sourceDB.Close()
	}()

	channels, err := loadChannels(sourceDB)
	if err != nil {
		return err
	}

	ttsChannels, ttsChannelsPresent, err := loadTTSChannels(sourceDB)
	if err != nil {
		return err
	}

	ttsUserVoices, ttsUserVoicesPresent, err := loadTTSUserVoices(sourceDB)
	if err != nil {
		return err
	}

	result := summary{
		channels:      len(channels),
		ttsChannels:   len(ttsChannels),
		ttsUserVoices: len(ttsUserVoices),
	}

	if !ttsChannelsPresent {
		result.skippedTables = append(result.skippedTables, "tts_channels")
	}
	if !ttsUserVoicesPresent {
		result.skippedTables = append(result.skippedTables, "tts_user_voices")
	}

	if opts.dryRun {
		printSummary(opts, result)
		return nil
	}

	targetDB, err := pooldatabase.New(opts.postgresDSN)
	if err != nil {
		return err
	}
	defer func() {
		_ = targetDB.Close()
	}()

	if err := targetDB.Migrate(); err != nil {
		return err
	}

	tx, err := targetDB.DB().Begin()
	if err != nil {
		return fmt.Errorf("failed to begin PostgreSQL transaction: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := importRecords(tx, channels, ttsChannels, ttsUserVoices); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit PostgreSQL transaction: %w", err)
	}
	committed = true

	printSummary(opts, result)
	return nil
}

func parseOptions() (options, error) {
	defaultSQLitePath := firstNonEmpty(os.Getenv("SQLITE_PATH"), os.Getenv("DATABASE_PATH"), "./data/poolbot.db")
	defaultPostgresDSN := firstNonEmpty(os.Getenv("POSTGRES_DSN"), buildPostgresDSNFromEnv())

	var opts options
	flag.StringVar(&opts.sqlitePath, "sqlite-path", defaultSQLitePath, "path to the source SQLite database")
	flag.StringVar(&opts.postgresDSN, "postgres-dsn", defaultPostgresDSN, "PostgreSQL DSN (overrides DATABASE_* env vars)")
	flag.BoolVar(&opts.dryRun, "dry-run", false, "read SQLite data and print what would be migrated without writing to PostgreSQL")
	flag.Parse()

	if strings.TrimSpace(opts.sqlitePath) == "" {
		return options{}, errors.New("sqlite-path is required")
	}
	if !opts.dryRun && strings.TrimSpace(opts.postgresDSN) == "" {
		return options{}, errors.New("postgres-dsn or DATABASE_* environment variables are required")
	}

	return opts, nil
}

func loadEnvFile() {
	_ = godotenv.Load(".env")
}

func buildPostgresDSNFromEnv() string {
	host := firstNonEmpty(os.Getenv("DATABASE_HOST"), "localhost")
	port := firstNonEmpty(os.Getenv("DATABASE_PORT"), "5432")
	user := firstNonEmpty(os.Getenv("DATABASE_USER"), "poolbot")
	password := strings.TrimSpace(os.Getenv("DATABASE_PASSWORD"))
	name := firstNonEmpty(os.Getenv("DATABASE_NAME"), "poolbot")
	sslmode := firstNonEmpty(os.Getenv("DATABASE_SSLMODE"), "disable")

	if password == "" {
		return ""
	}

	return fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		host,
		port,
		user,
		password,
		name,
		sslmode,
	)
}

func openSQLite(path string) (*sql.DB, error) {
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("SQLite database not found: %s", path)
		}
		return nil, fmt.Errorf("failed to access SQLite database %s: %w", path, err)
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("failed to open SQLite database: %w", err)
	}

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to ping SQLite database: %w", err)
	}

	return db, nil
}

func loadChannels(db *sql.DB) ([]channelRecord, error) {
	present, err := tableExists(db, "channels")
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, errors.New("source SQLite database does not contain a channels table")
	}

	rows, err := db.Query(`
		SELECT
			guild_id,
			channel_id,
			COALESCE(enabled, 1) AS enabled,
			option,
			COALESCE(CAST(interval AS INTEGER), 3600) AS interval,
			last_activity,
			COALESCE(created_at, CURRENT_TIMESTAMP) AS created_at,
			COALESCE(updated_at, COALESCE(created_at, CURRENT_TIMESTAMP)) AS updated_at
		FROM channels
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to read channels from SQLite: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var records []channelRecord
	for rows.Next() {
		var record channelRecord
		var enabledValue any
		var optionValue any
		var intervalValue any
		var lastActivityValue any
		var createdAtValue any
		var updatedAtValue any

		if err := rows.Scan(
			&record.GuildID,
			&record.ChannelID,
			&enabledValue,
			&optionValue,
			&intervalValue,
			&lastActivityValue,
			&createdAtValue,
			&updatedAtValue,
		); err != nil {
			return nil, fmt.Errorf("failed to scan channel row: %w", err)
		}

		record.Enabled, err = normalizeBool(enabledValue)
		if err != nil {
			return nil, fmt.Errorf("failed to normalize channels.enabled: %w", err)
		}

		record.Option, err = normalizeChannelOption(optionValue)
		if err != nil {
			return nil, fmt.Errorf("failed to normalize channels.option: %w", err)
		}

		record.Interval, err = normalizeInt(intervalValue)
		if err != nil {
			return nil, fmt.Errorf("failed to normalize channels.interval: %w", err)
		}
		if err := validateChannelInterval(record.Option, record.Interval); err != nil {
			return nil, fmt.Errorf("failed to validate channels.interval: %w", err)
		}

		record.LastActivity, err = normalizeNullableTime(lastActivityValue)
		if err != nil {
			return nil, fmt.Errorf("failed to normalize channels.last_activity: %w", err)
		}

		record.CreatedAt, err = normalizeRequiredTime(createdAtValue)
		if err != nil {
			return nil, fmt.Errorf("failed to normalize channels.created_at: %w", err)
		}

		record.UpdatedAt, err = normalizeRequiredTime(updatedAtValue)
		if err != nil {
			return nil, fmt.Errorf("failed to normalize channels.updated_at: %w", err)
		}

		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed while iterating channels: %w", err)
	}

	return records, nil
}

func loadTTSChannels(db *sql.DB) ([]ttsChannelRecord, bool, error) {
	present, err := tableExists(db, "tts_channels")
	if err != nil {
		return nil, false, err
	}
	if !present {
		return nil, false, nil
	}

	rows, err := db.Query(`
		SELECT
			guild_id,
			channel_id,
			COALESCE(enabled, 1) AS enabled,
			COALESCE(created_at, CURRENT_TIMESTAMP) AS created_at,
			COALESCE(updated_at, COALESCE(created_at, CURRENT_TIMESTAMP)) AS updated_at
		FROM tts_channels
	`)
	if err != nil {
		return nil, false, fmt.Errorf("failed to read tts_channels from SQLite: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var records []ttsChannelRecord
	for rows.Next() {
		var record ttsChannelRecord
		var enabledValue any
		var createdAtValue any
		var updatedAtValue any

		if err := rows.Scan(
			&record.GuildID,
			&record.ChannelID,
			&enabledValue,
			&createdAtValue,
			&updatedAtValue,
		); err != nil {
			return nil, false, fmt.Errorf("failed to scan tts_channels row: %w", err)
		}

		record.Enabled, err = normalizeBool(enabledValue)
		if err != nil {
			return nil, false, fmt.Errorf("failed to normalize tts_channels.enabled: %w", err)
		}

		record.CreatedAt, err = normalizeRequiredTime(createdAtValue)
		if err != nil {
			return nil, false, fmt.Errorf("failed to normalize tts_channels.created_at: %w", err)
		}

		record.UpdatedAt, err = normalizeRequiredTime(updatedAtValue)
		if err != nil {
			return nil, false, fmt.Errorf("failed to normalize tts_channels.updated_at: %w", err)
		}

		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("failed while iterating tts_channels: %w", err)
	}

	return records, true, nil
}

func loadTTSUserVoices(db *sql.DB) ([]ttsUserVoiceRecord, bool, error) {
	present, err := tableExists(db, "tts_user_voices")
	if err != nil {
		return nil, false, err
	}
	if !present {
		return nil, false, nil
	}

	rows, err := db.Query(`
		SELECT
			user_id,
			guild_id,
			voice,
			COALESCE(created_at, CURRENT_TIMESTAMP) AS created_at,
			COALESCE(updated_at, COALESCE(created_at, CURRENT_TIMESTAMP)) AS updated_at
		FROM tts_user_voices
	`)
	if err != nil {
		return nil, false, fmt.Errorf("failed to read tts_user_voices from SQLite: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var records []ttsUserVoiceRecord
	for rows.Next() {
		var record ttsUserVoiceRecord
		var createdAtValue any
		var updatedAtValue any

		if err := rows.Scan(
			&record.UserID,
			&record.GuildID,
			&record.Voice,
			&createdAtValue,
			&updatedAtValue,
		); err != nil {
			return nil, false, fmt.Errorf("failed to scan tts_user_voices row: %w", err)
		}

		record.CreatedAt, err = normalizeRequiredTime(createdAtValue)
		if err != nil {
			return nil, false, fmt.Errorf("failed to normalize tts_user_voices.created_at: %w", err)
		}

		record.UpdatedAt, err = normalizeRequiredTime(updatedAtValue)
		if err != nil {
			return nil, false, fmt.Errorf("failed to normalize tts_user_voices.updated_at: %w", err)
		}

		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("failed while iterating tts_user_voices: %w", err)
	}

	return records, true, nil
}

const channelsUpsertQuery = `
		INSERT INTO channels (
			guild_id,
			channel_id,
			enabled,
			option,
			interval,
			last_activity,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (guild_id, channel_id) DO UPDATE SET
			enabled = EXCLUDED.enabled,
			option = EXCLUDED.option,
			interval = EXCLUDED.interval,
			last_activity = EXCLUDED.last_activity,
			created_at = CASE
				WHEN channels.created_at < EXCLUDED.created_at THEN channels.created_at
				ELSE EXCLUDED.created_at
			END,
			updated_at = EXCLUDED.updated_at
		WHERE EXCLUDED.updated_at > channels.updated_at
	`

func upsertChannels(tx *sql.Tx, records []channelRecord) error {
	if len(records) == 0 {
		return nil
	}

	stmt, err := tx.Prepare(channelsUpsertQuery)
	if err != nil {
		return fmt.Errorf("failed to prepare channels upsert: %w", err)
	}
	defer func() {
		_ = stmt.Close()
	}()

	for _, record := range records {
		if _, err := stmt.Exec(
			record.GuildID,
			record.ChannelID,
			record.Enabled,
			record.Option,
			record.Interval,
			record.LastActivity,
			record.CreatedAt,
			record.UpdatedAt,
		); err != nil {
			return fmt.Errorf("failed to upsert channel %s/%s: %w", record.GuildID, record.ChannelID, err)
		}
	}

	return nil
}

func importRecords(tx *sql.Tx, channels []channelRecord, ttsChannels []ttsChannelRecord, ttsUserVoices []ttsUserVoiceRecord) (err error) {
	if err = setMigrationTimestampTriggers(tx, false); err != nil {
		return err
	}
	defer func() {
		restoreErr := setMigrationTimestampTriggers(tx, true)
		if err == nil && restoreErr != nil {
			err = restoreErr
		}
	}()

	if err = upsertChannels(tx, channels); err != nil {
		return err
	}
	if err = upsertTTSChannels(tx, ttsChannels); err != nil {
		return err
	}
	return upsertTTSUserVoices(tx, ttsUserVoices)
}

func setMigrationTimestampTriggers(tx *sql.Tx, enabled bool) error {
	action := "DISABLE"
	if enabled {
		action = "ENABLE"
	}

	statements := []string{
		fmt.Sprintf("ALTER TABLE channels %s TRIGGER update_channels_timestamp", action),
		fmt.Sprintf("ALTER TABLE tts_channels %s TRIGGER update_tts_channels_timestamp", action),
		fmt.Sprintf("ALTER TABLE tts_user_voices %s TRIGGER update_tts_user_voices_timestamp", action),
	}

	for _, statement := range statements {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("failed to %s migration timestamp trigger: %w", strings.ToLower(action), err)
		}
	}

	return nil
}

func upsertTTSChannels(tx *sql.Tx, records []ttsChannelRecord) error {
	if len(records) == 0 {
		return nil
	}

	stmt, err := tx.Prepare(`
		INSERT INTO tts_channels (
			guild_id,
			channel_id,
			enabled,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (guild_id, channel_id) DO UPDATE SET
			enabled = EXCLUDED.enabled,
			created_at = CASE
				WHEN tts_channels.created_at < EXCLUDED.created_at THEN tts_channels.created_at
				ELSE EXCLUDED.created_at
			END,
			updated_at = EXCLUDED.updated_at
		WHERE EXCLUDED.updated_at > tts_channels.updated_at
	`)
	if err != nil {
		return fmt.Errorf("failed to prepare tts_channels upsert: %w", err)
	}
	defer func() {
		_ = stmt.Close()
	}()

	for _, record := range records {
		if _, err := stmt.Exec(
			record.GuildID,
			record.ChannelID,
			record.Enabled,
			record.CreatedAt,
			record.UpdatedAt,
		); err != nil {
			return fmt.Errorf("failed to upsert tts channel %s/%s: %w", record.GuildID, record.ChannelID, err)
		}
	}

	return nil
}

func upsertTTSUserVoices(tx *sql.Tx, records []ttsUserVoiceRecord) error {
	if len(records) == 0 {
		return nil
	}

	stmt, err := tx.Prepare(`
		INSERT INTO tts_user_voices (
			user_id,
			guild_id,
			voice,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (user_id, guild_id) DO UPDATE SET
			voice = EXCLUDED.voice,
			created_at = CASE
				WHEN tts_user_voices.created_at < EXCLUDED.created_at THEN tts_user_voices.created_at
				ELSE EXCLUDED.created_at
			END,
			updated_at = EXCLUDED.updated_at
		WHERE EXCLUDED.updated_at > tts_user_voices.updated_at
	`)
	if err != nil {
		return fmt.Errorf("failed to prepare tts_user_voices upsert: %w", err)
	}
	defer func() {
		_ = stmt.Close()
	}()

	for _, record := range records {
		if _, err := stmt.Exec(
			record.UserID,
			record.GuildID,
			record.Voice,
			record.CreatedAt,
			record.UpdatedAt,
		); err != nil {
			return fmt.Errorf("failed to upsert tts voice %s/%s: %w", record.UserID, record.GuildID, err)
		}
	}

	return nil
}

func tableExists(db *sql.DB, tableName string) (bool, error) {
	var count int
	err := db.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`,
		tableName,
	).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("failed to inspect SQLite schema for %s: %w", tableName, err)
	}

	return count > 0, nil
}

func normalizeBool(value any) (bool, error) {
	switch v := value.(type) {
	case bool:
		return v, nil
	case int64:
		return v != 0, nil
	case float64:
		return v != 0, nil
	case []byte:
		return normalizeBool(string(v))
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "1", "true", "t", "yes", "y", "on":
			return true, nil
		case "0", "false", "f", "no", "n", "off", "":
			return false, nil
		default:
			return false, fmt.Errorf("unsupported boolean value %q", v)
		}
	default:
		return false, fmt.Errorf("unsupported boolean type %T", value)
	}
}

func normalizeChannelOption(value any) (string, error) {
	if value == nil {
		return "inactive", nil
	}

	switch v := value.(type) {
	case string:
		return normalizeChannelOptionString(v)
	case []byte:
		return normalizeChannelOptionString(string(v))
	default:
		return "", fmt.Errorf("unsupported channels.option type %T", value)
	}
}

func normalizeChannelOptionString(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("channels.option is empty")
	}

	normalized := strings.ToLower(trimmed)
	switch normalized {
	case "periodic":
		return "inactive", nil
	case "inactive", "timer":
		return normalized, nil
	default:
		return "", fmt.Errorf("unsupported channels.option value %q", raw)
	}
}

func validateChannelInterval(option string, interval int) error {
	switch option {
	case "inactive":
		if interval <= 0 {
			return fmt.Errorf("inactive cleanup interval must be greater than 0: %d", interval)
		}
	case "timer":
		if interval < models.TimerCleanupMinimumIntervalSeconds {
			return fmt.Errorf("timer cleanup interval must be at least %d seconds: %d", models.TimerCleanupMinimumIntervalSeconds, interval)
		}
	}

	return nil
}

func normalizeInt(value any) (int, error) {
	switch v := value.(type) {
	case int64:
		return int(v), nil
	case int:
		return v, nil
	case float64:
		return int(v), nil
	case []byte:
		return normalizeInt(string(v))
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return 0, fmt.Errorf("unsupported integer value %q", v)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("unsupported integer type %T", value)
	}
}

func normalizeNullableTime(value any) (*time.Time, error) {
	if value == nil {
		return nil, nil
	}

	switch v := value.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return nil, nil
		}
	case []byte:
		if strings.TrimSpace(string(v)) == "" {
			return nil, nil
		}
	}

	t, err := normalizeRequiredTime(value)
	if err != nil {
		return nil, err
	}

	return &t, nil
}

func normalizeRequiredTime(value any) (time.Time, error) {
	switch v := value.(type) {
	case time.Time:
		return v.UTC(), nil
	case []byte:
		return parseSQLiteTime(string(v))
	case string:
		return parseSQLiteTime(v)
	case int64:
		return unixTime(v), nil
	case float64:
		return unixTime(int64(v)), nil
	default:
		return time.Time{}, fmt.Errorf("unsupported timestamp type %T", value)
	}
}

func parseSQLiteTime(value string) (time.Time, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return time.Time{}, errors.New("empty timestamp value")
	}

	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
	}

	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, trimmed); err == nil {
			return parsed.UTC(), nil
		}
	}

	return time.Time{}, fmt.Errorf("unsupported timestamp value %q", trimmed)
}

func unixTime(value int64) time.Time {
	if value > 1_000_000_000_000 {
		return time.UnixMilli(value).UTC()
	}
	return time.Unix(value, 0).UTC()
}

func printSummary(opts options, result summary) {
	mode := "apply"
	if opts.dryRun {
		mode = "dry-run"
	}

	fmt.Printf("SQLite path: %s\n", opts.sqlitePath)
	fmt.Printf("Mode: %s\n", mode)
	fmt.Printf("channels: %d\n", result.channels)
	fmt.Printf("tts_channels: %d\n", result.ttsChannels)
	fmt.Printf("tts_user_voices: %d\n", result.ttsUserVoices)

	if len(result.skippedTables) > 0 {
		fmt.Printf("Skipped missing SQLite tables: %s\n", strings.Join(result.skippedTables, ", "))
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
