package database

import (
	"database/sql"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func TestClearLastActivityIfMatches(t *testing.T) {
	t.Run("matching timestamp clears value", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
		expected := time.Date(2026, time.March, 11, 16, 0, 0, 123456789, time.UTC)
		insertChannel(t, db.db, &stored)

		cleared, err := db.ClearLastActivityIfMatches("guild-1", "channel-1", &expected)
		if err != nil {
			t.Fatalf("ClearLastActivityIfMatches returned error: %v", err)
		}
		if !cleared {
			t.Fatal("expected clear to succeed")
		}

		assertLastActivity(t, db.db, nil)
	})

	t.Run("mismatched timestamp leaves value intact", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		expected := stored.Add(-time.Minute)
		insertChannel(t, db.db, &stored)

		cleared, err := db.ClearLastActivityIfMatches("guild-1", "channel-1", &expected)
		if err != nil {
			t.Fatalf("ClearLastActivityIfMatches returned error: %v", err)
		}
		if cleared {
			t.Fatal("expected clear to fail for mismatched timestamp")
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("nil snapshot matches nil value", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, nil)

		cleared, err := db.ClearLastActivityIfMatches("guild-1", "channel-1", nil)
		if err != nil {
			t.Fatalf("ClearLastActivityIfMatches returned error: %v", err)
		}
		if !cleared {
			t.Fatal("expected nil last_activity to match nil snapshot")
		}

		assertLastActivity(t, db.db, nil)
	})
}

func newTestDatabase(t *testing.T) *Database {
	t.Helper()

	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("failed to open sqlite database: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	if _, err := db.Exec(`
		CREATE TABLE channels (
			guild_id TEXT NOT NULL,
			channel_id TEXT NOT NULL,
			enabled BOOLEAN NOT NULL,
			option TEXT NOT NULL,
			interval INTEGER NOT NULL,
			last_activity TIMESTAMP NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (guild_id, channel_id)
		)
	`); err != nil {
		t.Fatalf("failed to create channels table: %v", err)
	}

	return &Database{db: db}
}

func insertChannel(t *testing.T, db *sql.DB, lastActivity *time.Time) {
	t.Helper()

	if _, err := db.Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES (?, ?, ?, ?, ?, ?)
	`, "guild-1", "channel-1", true, "periodic", 600, lastActivity); err != nil {
		t.Fatalf("failed to insert channel: %v", err)
	}
}

func assertLastActivity(t *testing.T, db *sql.DB, expected *time.Time) {
	t.Helper()

	var lastActivity sql.NullTime
	if err := db.QueryRow(`SELECT last_activity FROM channels WHERE guild_id = ? AND channel_id = ?`, "guild-1", "channel-1").Scan(&lastActivity); err != nil {
		t.Fatalf("failed to query last_activity: %v", err)
	}

	if expected == nil {
		if lastActivity.Valid {
			t.Fatalf("expected nil last_activity, got %v", lastActivity.Time)
		}
		return
	}

	if !lastActivity.Valid {
		t.Fatal("expected non-nil last_activity, got nil")
	}
	if !lastActivity.Time.UTC().Equal(expected.UTC()) {
		t.Fatalf("expected last_activity %v, got %v", expected.UTC(), lastActivity.Time.UTC())
	}
}
