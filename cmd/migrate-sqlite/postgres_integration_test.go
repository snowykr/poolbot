package main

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
	pooldatabase "poolbot/internal/database"
)

func TestImportRecordsPreservesSourceTimestampsOnPostgres(t *testing.T) {
	tc := newPostgresTestContainer(t)

	db, err := pooldatabase.New(tc.dsn)
	if err != nil {
		t.Fatalf("failed to open postgres database: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	if err := db.Migrate(); err != nil {
		t.Fatalf("failed to migrate postgres database: %v", err)
	}

	createdAt := time.Date(2024, 2, 1, 10, 0, 0, 0, time.UTC)
	oldUpdated := time.Date(2024, 2, 2, 10, 0, 0, 0, time.UTC)
	newUpdated := time.Date(2024, 2, 3, 10, 0, 0, 0, time.UTC)

	if _, err := db.DB().Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, "guild-1", "channel-1", true, "inactive", 3600, createdAt, oldUpdated); err != nil {
		t.Fatalf("failed to insert baseline channel row: %v", err)
	}
	if _, err := db.DB().Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, enabled, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5)
	`, "guild-1", "channel-1", false, createdAt, oldUpdated); err != nil {
		t.Fatalf("failed to insert baseline tts channel row: %v", err)
	}
	if _, err := db.DB().Exec(`
		INSERT INTO tts_user_voices (user_id, guild_id, voice, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5)
	`, "user-1", "guild-1", "male1", createdAt, oldUpdated); err != nil {
		t.Fatalf("failed to insert baseline tts voice row: %v", err)
	}

	tx, err := db.DB().Begin()
	if err != nil {
		t.Fatalf("failed to begin import transaction: %v", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if err := importRecords(
		tx,
		[]channelRecord{{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "timer",
			Interval:  1800,
			CreatedAt: createdAt,
			UpdatedAt: newUpdated,
		}},
		[]ttsChannelRecord{{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			CreatedAt: createdAt,
			UpdatedAt: newUpdated,
		}},
		[]ttsUserVoiceRecord{{
			UserID:    "user-1",
			GuildID:   "guild-1",
			Voice:     "female2",
			CreatedAt: createdAt,
			UpdatedAt: newUpdated,
		}},
	); err != nil {
		t.Fatalf("importRecords returned error: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit import transaction: %v", err)
	}

	channelCreatedAt, channelUpdatedAt := fetchPostgresChannelTimestamps(t, db.DB(), "guild-1", "channel-1")
	if !channelCreatedAt.Equal(createdAt) {
		t.Fatalf("expected channel created_at %s, got %s", createdAt.Format(time.RFC3339Nano), channelCreatedAt.Format(time.RFC3339Nano))
	}
	if !channelUpdatedAt.Equal(newUpdated) {
		t.Fatalf("expected channel updated_at %s, got %s", newUpdated.Format(time.RFC3339Nano), channelUpdatedAt.Format(time.RFC3339Nano))
	}

	ttsChannelCreatedAt, ttsChannelUpdatedAt := fetchPostgresTTSChannelTimestamps(t, db.DB(), "guild-1", "channel-1")
	if !ttsChannelCreatedAt.Equal(createdAt) {
		t.Fatalf("expected tts channel created_at %s, got %s", createdAt.Format(time.RFC3339Nano), ttsChannelCreatedAt.Format(time.RFC3339Nano))
	}
	if !ttsChannelUpdatedAt.Equal(newUpdated) {
		t.Fatalf("expected tts channel updated_at %s, got %s", newUpdated.Format(time.RFC3339Nano), ttsChannelUpdatedAt.Format(time.RFC3339Nano))
	}

	ttsVoiceCreatedAt, ttsVoiceUpdatedAt := fetchPostgresTTSVoiceTimestamps(t, db.DB(), "user-1", "guild-1")
	if !ttsVoiceCreatedAt.Equal(createdAt) {
		t.Fatalf("expected tts voice created_at %s, got %s", createdAt.Format(time.RFC3339Nano), ttsVoiceCreatedAt.Format(time.RFC3339Nano))
	}
	if !ttsVoiceUpdatedAt.Equal(newUpdated) {
		t.Fatalf("expected tts voice updated_at %s, got %s", newUpdated.Format(time.RFC3339Nano), ttsVoiceUpdatedAt.Format(time.RFC3339Nano))
	}

	if _, err := db.DB().Exec(`
		UPDATE tts_channels SET enabled = $1 WHERE guild_id = $2 AND channel_id = $3
	`, false, "guild-1", "channel-1"); err != nil {
		t.Fatalf("failed to verify trigger re-enable on tts_channels: %v", err)
	}

	_, postUpdateTimestamp := fetchPostgresTTSChannelTimestamps(t, db.DB(), "guild-1", "channel-1")
	if !postUpdateTimestamp.After(newUpdated) {
		t.Fatalf("expected re-enabled trigger to advance updated_at beyond %s, got %s", newUpdated.Format(time.RFC3339Nano), postUpdateTimestamp.Format(time.RFC3339Nano))
	}
}

type postgresTestContainer struct {
	dsn string
}

func requireDockerPostgres(t *testing.T) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping Docker-backed Postgres integration test in short mode")
	}

	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("skipping Docker-backed Postgres integration test: docker not found: %v", err)
	}

	cmd := exec.Command("docker", "info")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("skipping Docker-backed Postgres integration test: docker unavailable: %v\n%s", err, strings.TrimSpace(string(output)))
	}
}

func newPostgresTestContainer(t *testing.T) postgresTestContainer {
	t.Helper()
	requireDockerPostgres(t)

	name := fmt.Sprintf("poolbot-migrator-test-%d", time.Now().UnixNano())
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

func runDockerCommand(t *testing.T, args ...string) string {
	t.Helper()

	cmd := exec.Command("docker", args...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s failed: %v\n%s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}

	return string(output)
}

func fetchPostgresChannelTimestamps(t *testing.T, db *sql.DB, guildID string, channelID string) (time.Time, time.Time) {
	t.Helper()

	var createdAt time.Time
	var updatedAt time.Time
	if err := db.QueryRow(`
		SELECT created_at, updated_at FROM channels WHERE guild_id = $1 AND channel_id = $2
	`, guildID, channelID).Scan(&createdAt, &updatedAt); err != nil {
		t.Fatalf("failed to fetch postgres channel timestamps: %v", err)
	}

	return createdAt.UTC(), updatedAt.UTC()
}

func fetchPostgresTTSChannelTimestamps(t *testing.T, db *sql.DB, guildID string, channelID string) (time.Time, time.Time) {
	t.Helper()

	var createdAt time.Time
	var updatedAt time.Time
	if err := db.QueryRow(`
		SELECT created_at, updated_at FROM tts_channels WHERE guild_id = $1 AND channel_id = $2
	`, guildID, channelID).Scan(&createdAt, &updatedAt); err != nil {
		t.Fatalf("failed to fetch postgres tts channel timestamps: %v", err)
	}

	return createdAt.UTC(), updatedAt.UTC()
}

func fetchPostgresTTSVoiceTimestamps(t *testing.T, db *sql.DB, userID string, guildID string) (time.Time, time.Time) {
	t.Helper()

	var createdAt time.Time
	var updatedAt time.Time
	if err := db.QueryRow(`
		SELECT created_at, updated_at FROM tts_user_voices WHERE user_id = $1 AND guild_id = $2
	`, userID, guildID).Scan(&createdAt, &updatedAt); err != nil {
		t.Fatalf("failed to fetch postgres tts voice timestamps: %v", err)
	}

	return createdAt.UTC(), updatedAt.UTC()
}
