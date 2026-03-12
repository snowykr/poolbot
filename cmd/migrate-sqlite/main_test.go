package main

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestLoadChannelsDefaultsToInactive(t *testing.T) {
	db := setupSQLiteChannelsDB(t)
	insertChannel(t, db, nil)

	records, err := loadChannels(db)
	if err != nil {
		t.Fatalf("loadChannels returned error: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
	if records[0].Option != "inactive" {
		t.Fatalf("expected option inactive, got %q", records[0].Option)
	}
}

func TestLoadChannelsNormalizesPeriodic(t *testing.T) {
	db := setupSQLiteChannelsDB(t)
	insertChannel(t, db, "periodic")

	records, err := loadChannels(db)
	if err != nil {
		t.Fatalf("loadChannels returned error: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
	if records[0].Option != "inactive" {
		t.Fatalf("expected option inactive, got %q", records[0].Option)
	}
}

func TestLoadChannelsNormalizesCaseAndWhitespace(t *testing.T) {
	db := setupSQLiteChannelsDB(t)
	insertChannel(t, db, "  TiMeR  ")

	records, err := loadChannels(db)
	if err != nil {
		t.Fatalf("loadChannels returned error: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
	if records[0].Option != "timer" {
		t.Fatalf("expected option timer, got %q", records[0].Option)
	}
}

func TestLoadChannelsRejectsUnknownOption(t *testing.T) {
	db := setupSQLiteChannelsDB(t)
	insertChannel(t, db, "mystery")

	_, err := loadChannels(db)
	if err == nil {
		t.Fatal("expected loadChannels to error on unknown option")
	}
}

func TestNormalizeChannelOptionRejectsUnknown(t *testing.T) {
	if _, err := normalizeChannelOption("mystery"); err == nil {
		t.Fatal("expected normalizeChannelOption to error on unknown value")
	}
}

func TestLoadChannelsRejectsInvalidTimerInterval(t *testing.T) {
	db := setupSQLiteChannelsDB(t)
	insertChannelWithInterval(t, db, "timer", 59)

	_, err := loadChannels(db)
	if err == nil {
		t.Fatal("expected loadChannels to error on sub-minute timer interval")
	}
}

func TestLoadChannelsRejectsInvalidInactiveInterval(t *testing.T) {
	db := setupSQLiteChannelsDB(t)
	insertChannelWithInterval(t, db, "inactive", 0)

	_, err := loadChannels(db)
	if err == nil {
		t.Fatal("expected loadChannels to error on non-positive inactive interval")
	}
}

func TestValidateChannelIntervalRejectsSubMinuteTimerTTL(t *testing.T) {
	err := validateChannelInterval("timer", models.TimerCleanupMinimumIntervalSeconds-1)
	if err == nil {
		t.Fatal("expected validateChannelInterval to reject sub-minute timer interval")
	}

	want := fmt.Sprintf("timer cleanup interval must be at least %d seconds", models.TimerCleanupMinimumIntervalSeconds)
	if err.Error() != fmt.Sprintf("%s: %d", want, models.TimerCleanupMinimumIntervalSeconds-1) {
		t.Fatalf("expected error %q, got %q", fmt.Sprintf("%s: %d", want, models.TimerCleanupMinimumIntervalSeconds-1), err.Error())
	}
}

func TestUpsertChannelsOverwritesWinningRow(t *testing.T) {
	db := setupSQLiteUpsertDB(t)

	createdAt := time.Date(2024, 2, 1, 10, 0, 0, 0, time.UTC)
	oldUpdated := time.Date(2024, 2, 2, 10, 0, 0, 0, time.UTC)
	oldLast := time.Date(2024, 2, 2, 9, 0, 0, 0, time.UTC)
	insertRawChannel(t, db, "guild-1", "channel-1", true, "inactive", 3600, &oldLast, createdAt, oldUpdated)

	newUpdated := time.Date(2024, 2, 3, 10, 0, 0, 0, time.UTC)
	records := []channelRecord{
		{
			GuildID:      "guild-1",
			ChannelID:    "channel-1",
			Enabled:      true,
			Option:       "timer",
			Interval:     1800,
			LastActivity: nil,
			CreatedAt:    createdAt,
			UpdatedAt:    newUpdated,
		},
	}

	upsertChannelsInTx(t, db, records)

	option, updatedAt, lastActivity := fetchChannelFields(t, db, "guild-1", "channel-1")
	if option != "timer" {
		t.Fatalf("expected option timer, got %q", option)
	}
	if !updatedAt.Equal(newUpdated) {
		t.Fatalf("expected updated_at %s, got %s", newUpdated.Format(time.RFC3339Nano), updatedAt.Format(time.RFC3339Nano))
	}
	if lastActivity != nil {
		t.Fatalf("expected last_activity to be nil, got %s", lastActivity.Format(time.RFC3339Nano))
	}
}

func TestUpsertChannelsSkipsOlderSnapshot(t *testing.T) {
	db := setupSQLiteUpsertDB(t)

	createdAt := time.Date(2024, 3, 1, 10, 0, 0, 0, time.UTC)
	newUpdated := time.Date(2024, 3, 3, 10, 0, 0, 0, time.UTC)
	insertRawChannel(t, db, "guild-2", "channel-2", true, "timer", 900, nil, createdAt, newUpdated)

	oldUpdated := time.Date(2024, 3, 2, 10, 0, 0, 0, time.UTC)
	oldLast := time.Date(2024, 3, 2, 9, 0, 0, 0, time.UTC)
	records := []channelRecord{
		{
			GuildID:      "guild-2",
			ChannelID:    "channel-2",
			Enabled:      false,
			Option:       "inactive",
			Interval:     3600,
			LastActivity: &oldLast,
			CreatedAt:    createdAt,
			UpdatedAt:    oldUpdated,
		},
	}

	upsertChannelsInTx(t, db, records)

	option, updatedAt, lastActivity := fetchChannelFields(t, db, "guild-2", "channel-2")
	if option != "timer" {
		t.Fatalf("expected option timer to remain, got %q", option)
	}
	if !updatedAt.Equal(newUpdated) {
		t.Fatalf("expected updated_at %s, got %s", newUpdated.Format(time.RFC3339Nano), updatedAt.Format(time.RFC3339Nano))
	}
	if lastActivity != nil {
		t.Fatalf("expected last_activity to remain nil, got %s", lastActivity.Format(time.RFC3339Nano))
	}
}

func TestUpsertTTSChannelsSkipsOlderSnapshotAfterNewerImport(t *testing.T) {
	db := setupSQLiteTTSUpsertDB(t)

	createdAt := time.Date(2024, 4, 1, 10, 0, 0, 0, time.UTC)
	oldUpdated := time.Date(2024, 4, 2, 10, 0, 0, 0, time.UTC)
	insertRawTTSChannel(t, db, "guild-1", "channel-1", false, createdAt, oldUpdated)

	newUpdated := time.Date(2024, 4, 3, 10, 0, 0, 0, time.UTC)
	upsertTTSChannelsInTx(t, db, []ttsChannelRecord{{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		CreatedAt: createdAt,
		UpdatedAt: newUpdated,
	}})

	olderUpdated := time.Date(2024, 4, 2, 12, 0, 0, 0, time.UTC)
	upsertTTSChannelsInTx(t, db, []ttsChannelRecord{{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   false,
		CreatedAt: createdAt,
		UpdatedAt: olderUpdated,
	}})

	enabled, updatedAt := fetchTTSChannelFields(t, db, "guild-1", "channel-1")
	if !enabled {
		t.Fatal("expected newer enabled value to remain after older import")
	}
	if !updatedAt.Equal(newUpdated) {
		t.Fatalf("expected updated_at %s, got %s", newUpdated.Format(time.RFC3339Nano), updatedAt.Format(time.RFC3339Nano))
	}
}

func TestUpsertTTSUserVoicesSkipsOlderSnapshotAfterNewerImport(t *testing.T) {
	db := setupSQLiteTTSUpsertDB(t)

	createdAt := time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC)
	oldUpdated := time.Date(2024, 5, 2, 10, 0, 0, 0, time.UTC)
	insertRawTTSUserVoice(t, db, "user-1", "guild-1", "male1", createdAt, oldUpdated)

	newUpdated := time.Date(2024, 5, 3, 10, 0, 0, 0, time.UTC)
	upsertTTSUserVoicesInTx(t, db, []ttsUserVoiceRecord{{
		UserID:    "user-1",
		GuildID:   "guild-1",
		Voice:     "female2",
		CreatedAt: createdAt,
		UpdatedAt: newUpdated,
	}})

	olderUpdated := time.Date(2024, 5, 2, 12, 0, 0, 0, time.UTC)
	upsertTTSUserVoicesInTx(t, db, []ttsUserVoiceRecord{{
		UserID:    "user-1",
		GuildID:   "guild-1",
		Voice:     "male2",
		CreatedAt: createdAt,
		UpdatedAt: olderUpdated,
	}})

	voice, updatedAt := fetchTTSUserVoiceFields(t, db, "user-1", "guild-1")
	if voice != "female2" {
		t.Fatalf("expected newer voice to remain, got %q", voice)
	}
	if !updatedAt.Equal(newUpdated) {
		t.Fatalf("expected updated_at %s, got %s", newUpdated.Format(time.RFC3339Nano), updatedAt.Format(time.RFC3339Nano))
	}
}

func setupSQLiteChannelsDB(t *testing.T) *sql.DB {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	_, err = db.Exec(`
        CREATE TABLE channels (
            guild_id TEXT NOT NULL,
            channel_id TEXT NOT NULL,
            enabled INTEGER,
            option TEXT,
            interval INTEGER,
            last_activity TEXT,
            created_at TEXT,
            updated_at TEXT
        )
    `)
	if err != nil {
		t.Fatalf("failed to create channels table: %v", err)
	}

	return db
}

func setupSQLiteUpsertDB(t *testing.T) *sql.DB {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "upsert.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	_, err = db.Exec(`
		CREATE TABLE channels (
			guild_id TEXT NOT NULL,
			channel_id TEXT NOT NULL,
			enabled INTEGER,
			option TEXT,
			interval INTEGER,
			last_activity TEXT,
			created_at TEXT,
			updated_at TEXT,
			PRIMARY KEY (guild_id, channel_id)
		)
	`)
	if err != nil {
		t.Fatalf("failed to create channels table: %v", err)
	}

	return db
}

func setupSQLiteTTSUpsertDB(t *testing.T) *sql.DB {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "tts-upsert.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	_, err = db.Exec(`
		CREATE TABLE tts_channels (
			guild_id TEXT NOT NULL,
			channel_id TEXT NOT NULL,
			enabled INTEGER,
			created_at TEXT,
			updated_at TEXT,
			PRIMARY KEY (guild_id, channel_id)
		);
		CREATE TABLE tts_user_voices (
			user_id TEXT NOT NULL,
			guild_id TEXT NOT NULL,
			voice TEXT,
			created_at TEXT,
			updated_at TEXT,
			PRIMARY KEY (user_id, guild_id)
		)
	`)
	if err != nil {
		t.Fatalf("failed to create tts tables: %v", err)
	}

	return db
}

func insertChannel(t *testing.T, db *sql.DB, option any) {
	t.Helper()

	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := db.Exec(
		`
        INSERT INTO channels (
            guild_id,
            channel_id,
            enabled,
            option,
            interval,
            last_activity,
            created_at,
            updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        `,
		"guild-1",
		"channel-1",
		1,
		option,
		3600,
		nil,
		now,
		now,
	)
	if err != nil {
		t.Fatalf("failed to insert channel: %v", err)
	}
}

func insertChannelWithInterval(t *testing.T, db *sql.DB, option any, interval int) {
	t.Helper()

	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := db.Exec(
		`
        INSERT INTO channels (
            guild_id,
            channel_id,
            enabled,
            option,
            interval,
            last_activity,
            created_at,
            updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        `,
		"guild-1",
		"channel-1",
		1,
		option,
		interval,
		nil,
		now,
		now,
	)
	if err != nil {
		t.Fatalf("failed to insert channel with interval: %v", err)
	}
}

func insertRawChannel(
	t *testing.T,
	db *sql.DB,
	guildID string,
	channelID string,
	enabled bool,
	option string,
	interval int,
	lastActivity *time.Time,
	createdAt time.Time,
	updatedAt time.Time,
) {
	t.Helper()

	_, err := db.Exec(
		`
		INSERT INTO channels (
			guild_id,
			channel_id,
			enabled,
			option,
			interval,
			last_activity,
			created_at,
			updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`,
		guildID,
		channelID,
		boolToInt(enabled),
		option,
		interval,
		formatNullableTime(lastActivity),
		createdAt.Format(time.RFC3339Nano),
		updatedAt.Format(time.RFC3339Nano),
	)
	if err != nil {
		t.Fatalf("failed to insert raw channel: %v", err)
	}
}

func upsertChannelsInTx(t *testing.T, db *sql.DB, records []channelRecord) {
	t.Helper()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if err := upsertChannels(tx, records); err != nil {
		t.Fatalf("upsertChannels returned error: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit transaction: %v", err)
	}
}

func upsertTTSChannelsInTx(t *testing.T, db *sql.DB, records []ttsChannelRecord) {
	t.Helper()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if err := upsertTTSChannels(tx, records); err != nil {
		t.Fatalf("upsertTTSChannels returned error: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit transaction: %v", err)
	}
}

func upsertTTSUserVoicesInTx(t *testing.T, db *sql.DB, records []ttsUserVoiceRecord) {
	t.Helper()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if err := upsertTTSUserVoices(tx, records); err != nil {
		t.Fatalf("upsertTTSUserVoices returned error: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit transaction: %v", err)
	}
}

func insertRawTTSChannel(t *testing.T, db *sql.DB, guildID string, channelID string, enabled bool, createdAt time.Time, updatedAt time.Time) {
	t.Helper()

	_, err := db.Exec(
		`INSERT INTO tts_channels (guild_id, channel_id, enabled, created_at, updated_at) VALUES (?, ?, ?, ?, ?)`,
		guildID,
		channelID,
		boolToInt(enabled),
		createdAt.Format(time.RFC3339Nano),
		updatedAt.Format(time.RFC3339Nano),
	)
	if err != nil {
		t.Fatalf("failed to insert raw tts channel: %v", err)
	}
}

func insertRawTTSUserVoice(t *testing.T, db *sql.DB, userID string, guildID string, voice string, createdAt time.Time, updatedAt time.Time) {
	t.Helper()

	_, err := db.Exec(
		`INSERT INTO tts_user_voices (user_id, guild_id, voice, created_at, updated_at) VALUES (?, ?, ?, ?, ?)`,
		userID,
		guildID,
		voice,
		createdAt.Format(time.RFC3339Nano),
		updatedAt.Format(time.RFC3339Nano),
	)
	if err != nil {
		t.Fatalf("failed to insert raw tts voice: %v", err)
	}
}

func fetchChannelFields(t *testing.T, db *sql.DB, guildID string, channelID string) (string, time.Time, *time.Time) {
	t.Helper()

	var option string
	var updatedAtRaw string
	var lastActivityRaw sql.NullString
	row := db.QueryRow(
		`SELECT option, updated_at, last_activity FROM channels WHERE guild_id = ? AND channel_id = ?`,
		guildID,
		channelID,
	)
	if err := row.Scan(&option, &updatedAtRaw, &lastActivityRaw); err != nil {
		t.Fatalf("failed to fetch channel fields: %v", err)
	}

	updatedAt, err := parseTimeValueForTest(updatedAtRaw)
	if err != nil {
		t.Fatalf("failed to parse updated_at: %v", err)
	}

	if !lastActivityRaw.Valid {
		return option, updatedAt, nil
	}

	lastActivity, err := parseTimeValueForTest(lastActivityRaw.String)
	if err != nil {
		t.Fatalf("failed to parse last_activity: %v", err)
	}
	return option, updatedAt, &lastActivity
}

func fetchTTSChannelFields(t *testing.T, db *sql.DB, guildID string, channelID string) (bool, time.Time) {
	t.Helper()

	var enabled int
	var updatedAtRaw string
	row := db.QueryRow(
		`SELECT enabled, updated_at FROM tts_channels WHERE guild_id = ? AND channel_id = ?`,
		guildID,
		channelID,
	)
	if err := row.Scan(&enabled, &updatedAtRaw); err != nil {
		t.Fatalf("failed to fetch tts channel fields: %v", err)
	}

	updatedAt, err := parseTimeValueForTest(updatedAtRaw)
	if err != nil {
		t.Fatalf("failed to parse tts channel updated_at: %v", err)
	}

	return enabled != 0, updatedAt
}

func fetchTTSUserVoiceFields(t *testing.T, db *sql.DB, userID string, guildID string) (string, time.Time) {
	t.Helper()

	var voice string
	var updatedAtRaw string
	row := db.QueryRow(
		`SELECT voice, updated_at FROM tts_user_voices WHERE user_id = ? AND guild_id = ?`,
		userID,
		guildID,
	)
	if err := row.Scan(&voice, &updatedAtRaw); err != nil {
		t.Fatalf("failed to fetch tts voice fields: %v", err)
	}

	updatedAt, err := parseTimeValueForTest(updatedAtRaw)
	if err != nil {
		t.Fatalf("failed to parse tts voice updated_at: %v", err)
	}

	return voice, updatedAt
}

func parseTimeValueForTest(value string) (time.Time, error) {
	parsed, err := parseSQLiteTime(value)
	if err == nil {
		return parsed, nil
	}
	return time.Parse("2006-01-02 15:04:05 -0700 MST", value)
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func formatNullableTime(value *time.Time) any {
	if value == nil {
		return nil
	}
	return value.Format(time.RFC3339Nano)
}
