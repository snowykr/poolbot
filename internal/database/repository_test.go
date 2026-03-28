package database

import (
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
)

var (
	repositoryHarnessOnce    sync.Once
	repositoryHarness        *repositoryTestHarness
	repositoryHarnessErr     error
	repositoryHarnessCleanup func()
)

type repositoryTestHarness struct {
	dsn string
}

func TestMain(m *testing.M) {
	code := m.Run()
	if repositoryHarnessCleanup != nil {
		repositoryHarnessCleanup()
	}
	os.Exit(code)
}

func TestRepositoryHarnessResetPreservesMigrations(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "inactive", 600, nil)
	assertChannelRow(t, db.db, &channelRow{Enabled: true, Option: "inactive", Interval: 600, LastActivity: nil})

	versionsBefore := countAppliedMigrations(t, db.db)
	if versionsBefore == 0 {
		t.Fatal("expected shared repository harness to have applied migrations")
	}

	resetRepositoryTestDatabase(t, db.db)

	assertChannelRow(t, db.db, nil)
	if versionsAfter := countAppliedMigrations(t, db.db); versionsAfter != versionsBefore {
		t.Fatalf("expected reset to preserve applied migrations count %d, got %d", versionsBefore, versionsAfter)
	}
}

func TestRepositoryHarnessSharesLifecycle(t *testing.T) {
	first := repositoryTestHarnessFor(t)
	second := repositoryTestHarnessFor(t)

	if first != second {
		t.Fatal("expected repository harness to reuse one shared lifecycle owner")
	}
	if first.dsn != second.dsn {
		t.Fatalf("expected shared repository harness DSN %q, got %q", first.dsn, second.dsn)
	}
}

func TestClearLastActivityIfMatches(t *testing.T) {
	t.Run("matching timestamp clears value", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
		expected := time.Date(2026, time.March, 11, 16, 0, 0, 123456789, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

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
		insertChannel(t, db.db, "inactive", 600, &stored)

		cleared, err := db.ClearLastActivityIfMatches("guild-1", "channel-1", &expected)
		if err != nil {
			t.Fatalf("ClearLastActivityIfMatches returned error: %v", err)
		}
		if cleared {
			t.Fatal("expected clear to fail for mismatched timestamp")
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("matching timestamp clears regardless of config generation", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 654321000, time.UTC)
		expected := time.Date(2026, time.March, 11, 16, 0, 0, 654321999, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

		const advancedGeneration int64 = 9
		if _, err := db.db.Exec(`
				UPDATE channels
				SET config_generation = $3
				WHERE guild_id = $1 AND channel_id = $2
			`, "guild-1", "channel-1", advancedGeneration); err != nil {
			t.Fatalf("failed to seed inactive config_generation: %v", err)
		}

		cleared, err := db.ClearLastActivityIfMatches("guild-1", "channel-1", &expected)
		if err != nil {
			t.Fatalf("ClearLastActivityIfMatches returned error: %v", err)
		}
		if !cleared {
			t.Fatal("expected clear to keep matching only the original last_activity snapshot")
		}

		assertLastActivity(t, db.db, nil)
		assertChannelRow(t, db.db, &channelRow{
			Enabled:          true,
			Option:           "inactive",
			Interval:         600,
			LastActivity:     nil,
			ConfigGeneration: int64Ptr(advancedGeneration),
		})
	})

	t.Run("nil snapshot matches nil value", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)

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

func TestReplaceChannelConfigClearsLastActivity(t *testing.T) {
	t.Run("inactive to timer clears stale timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 123000000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "timer",
			Interval:  300,
		}, time.Date(2026, time.March, 11, 17, 30, 0, 456789123, time.UTC))
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "timer",
			Interval:     300,
			LastActivity: nil,
		})
	})

	t.Run("off removes inactive row", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   false,
			Option:    "off",
		}, time.Now())
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, nil)
	})

	t.Run("off removes timer row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 300, nil)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "off",
		}, time.Now())
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, nil)
	})
}

func TestTimerModeClearsLastActivity(t *testing.T) {
	db := newTestDatabase(t)

	err := db.ReplaceChannelConfig(&models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  900,
	}, time.Date(2026, time.March, 11, 18, 0, 0, 987654321, time.UTC))
	if err != nil {
		t.Fatalf("ReplaceChannelConfig returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:      true,
		Option:       "timer",
		Interval:     900,
		LastActivity: nil,
	})
}

func TestTimerTTLChangeKeepsLastActivityNil(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)

	err := db.ReplaceChannelConfig(&models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  1200,
	}, time.Date(2026, time.March, 11, 18, 15, 0, 321654987, time.UTC))
	if err != nil {
		t.Fatalf("ReplaceChannelConfig returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:      true,
		Option:       "timer",
		Interval:     1200,
		LastActivity: nil,
	})
}

func TestReplaceChannelConfigRejectsInvalidIntervals(t *testing.T) {
	tests := []struct {
		name        string
		option      string
		interval    int
		wantMessage string
	}{
		{name: "inactive requires positive interval", option: "inactive", interval: 0, wantMessage: "inactive cleanup interval must be greater than 0"},
		{name: "timer requires minimum ttl", option: "timer", interval: models.TimerCleanupMinimumIntervalSeconds - 1, wantMessage: fmt.Sprintf("timer cleanup interval must be at least %d seconds", models.TimerCleanupMinimumIntervalSeconds)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db := newTestDatabase(t)

			err := db.ReplaceChannelConfig(&models.ChannelConfig{
				GuildID:   "guild-1",
				ChannelID: "channel-1",
				Enabled:   true,
				Option:    test.option,
				Interval:  test.interval,
			}, time.Now())
			if err == nil {
				t.Fatal("expected ReplaceChannelConfig to reject invalid interval")
			}
			if !strings.Contains(err.Error(), test.wantMessage) {
				t.Fatalf("expected error containing %q, got %v", test.wantMessage, err)
			}

			assertChannelRow(t, db.db, nil)
		})
	}
}

func TestUpsertChannelConfigPreservesLastActivity(t *testing.T) {
	db := newTestDatabase(t)
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
	insertChannel(t, db.db, "inactive", 600, &stored)

	err := db.UpsertChannelConfig(&models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "inactive",
		Interval:  900,
	})
	if err != nil {
		t.Fatalf("UpsertChannelConfig returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:      true,
		Option:       "inactive",
		Interval:     900,
		LastActivity: &stored,
	})
}

func TestInactiveEnableSetsCurrentLastActivity(t *testing.T) {
	t.Run("fresh inactive enable writes normalized current timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 30, 0, 987654321, time.FixedZone("KST", 9*60*60))
		expected := now.UTC().Truncate(time.Microsecond)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  600,
		}, now)
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "inactive",
			Interval:     600,
			LastActivity: &expected,
		})
	})

	t.Run("inactive interval change refreshes timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)
		now := time.Date(2026, time.March, 11, 19, 0, 0, 111222333, time.UTC)
		expected := now.UTC().Truncate(time.Microsecond)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  1200,
		}, now)
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "inactive",
			Interval:     1200,
			LastActivity: &expected,
		})
	})

	t.Run("timer to inactive sets current timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		now := time.Date(2026, time.March, 11, 20, 0, 0, 444555666, time.UTC)
		expected := now.UTC().Truncate(time.Microsecond)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  300,
		}, now)
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "inactive",
			Interval:     300,
			LastActivity: &expected,
		})
	})

	t.Run("replace-path timestamp clears with normalized snapshot", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 30, 0, 987654321, time.UTC)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  600,
		}, now)
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		expected := time.Date(2026, time.March, 12, 3, 30, 0, 987654999, time.FixedZone("KST", 9*60*60))
		cleared, err := db.ClearLastActivityIfMatches("guild-1", "channel-1", &expected)
		if err != nil {
			t.Fatalf("ClearLastActivityIfMatches returned error: %v", err)
		}
		if !cleared {
			t.Fatal("expected replace-path timestamp to clear with normalized snapshot")
		}

		assertLastActivity(t, db.db, nil)
	})

	t.Run("replace-path timestamp advances with newer normalized activity", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 30, 0, 987654321, time.UTC)

		err := db.ReplaceChannelConfig(&models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  600,
		}, now)
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		updatedAt := time.Date(2026, time.March, 11, 18, 31, 0, 123456789, time.UTC)
		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &updatedAt)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision == nil {
			t.Fatal("expected replace-path timestamp to advance with newer activity")
		}
		if decision.Option != "inactive" {
			t.Fatalf("expected normalized inactive rearm decision, got %+v", decision)
		}
		if decision.ConfigGeneration != 2 {
			t.Fatalf("expected replace-path timestamp to advance generation to 2, got %+v", decision)
		}

		expected := updatedAt.UTC().Truncate(time.Microsecond)
		assertLastActivity(t, db.db, &expected)
	})
}

func TestUpdateLastActivityIfInactiveAndEnabled(t *testing.T) {
	t.Run("updates nil last activity", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, nil)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision == nil {
			t.Fatal("expected nil last_activity to be updated")
		}
		if decision.Option != "inactive" || decision.Interval != 600 {
			t.Fatalf("expected inactive rearm decision with interval 600, got %+v", decision)
		}
		if decision.ConfigGeneration != 2 {
			t.Fatalf("expected inactive rearm decision generation 2, got %+v", decision)
		}

		assertLastActivity(t, db.db, &now)
	})

	t.Run("updates active inactive row and returns advanced generation", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		updatedAt := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)
		const startingGeneration int64 = 7
		if _, err := db.db.Exec(`
				UPDATE channels
				SET config_generation = $3
				WHERE guild_id = $1 AND channel_id = $2
			`, "guild-1", "channel-1", startingGeneration); err != nil {
			t.Fatalf("failed to seed inactive config_generation: %v", err)
		}

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &updatedAt)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision == nil {
			t.Fatal("expected conditional inactive update to succeed")
		}
		if decision.Option != "inactive" || decision.Interval != 600 {
			t.Fatalf("expected inactive rearm decision with interval 600, got %+v", decision)
		}
		if decision.ConfigGeneration != startingGeneration+1 {
			t.Fatalf("expected inactive rearm decision generation %d, got %+v", startingGeneration+1, decision)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:          true,
			Option:           "inactive",
			Interval:         600,
			LastActivity:     &updatedAt,
			ConfigGeneration: int64Ptr(startingGeneration + 1),
		})
	})

	t.Run("skips equal timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &stored)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision != nil {
			t.Fatal("expected equal timestamp not to update")
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("skips older timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		older := stored.Add(-time.Minute)
		insertChannel(t, db.db, "inactive", 600, &stored)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &older)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision != nil {
			t.Fatal("expected older timestamp not to update")
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("skips same effective timestamp after normalization", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		incoming := time.Date(2026, time.March, 12, 2, 0, 0, 123456789, time.FixedZone("KST", 9*60*60))
		insertChannel(t, db.db, "inactive", 600, &stored)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &incoming)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision != nil {
			t.Fatal("expected normalized equal timestamp not to update")
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("skips timer row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision != nil {
			t.Fatal("expected timer row not to be updated")
		}

		assertLastActivity(t, db.db, nil)
	})

	t.Run("supports legacy periodic rows", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)
		insertChannel(t, db.db, "periodic", 600, &stored)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision == nil {
			t.Fatal("expected legacy periodic row to be updated")
		}
		if decision.Option != "inactive" || decision.Interval != 600 {
			t.Fatalf("expected normalized inactive rearm decision with interval 600, got %+v", decision)
		}
		if decision.ConfigGeneration != 2 {
			t.Fatalf("expected normalized inactive rearm decision generation 2, got %+v", decision)
		}

		assertLastActivity(t, db.db, &now)
	})

	t.Run("skips disabled row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertPostgresChannel(t, db.db, false, "inactive", 600, nil)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision != nil {
			t.Fatal("expected disabled row not to be updated")
		}

		assertLastActivity(t, db.db, nil)
	})

	t.Run("skips missing row", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision != nil {
			t.Fatal("expected missing row not to be updated")
		}
	})
}

func TestRemoveChannelConfig(t *testing.T) {
	t.Run("removes existing row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "inactive", 600, nil)

		if err := db.RemoveChannelConfig("guild-1", "channel-1"); err != nil {
			t.Fatalf("RemoveChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, nil)
	})

	t.Run("missing row is idempotent", func(t *testing.T) {
		db := newTestDatabase(t)

		if err := db.RemoveChannelConfig("guild-1", "channel-1"); err != nil {
			t.Fatalf("RemoveChannelConfig returned error: %v", err)
		}
	})
}

func TestRemoveChannelConfigIfMatches(t *testing.T) {
	t.Run("removes matching inactive row", func(t *testing.T) {
		db := newTestDatabase(t)
		armedAt := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &armedAt)

		removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "inactive", 600, &armedAt)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
		}
		if !removed {
			t.Fatal("expected matching inactive row to be removed")
		}

		assertChannelRow(t, db.db, nil)
	})

	t.Run("removes matching legacy periodic row", func(t *testing.T) {
		db := newTestDatabase(t)
		armedAt := time.Date(2026, time.March, 11, 16, 5, 0, 0, time.UTC)
		insertChannel(t, db.db, "periodic", 600, &armedAt)

		removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "inactive", 600, &armedAt)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
		}
		if !removed {
			t.Fatal("expected matching legacy periodic row to be removed")
		}

		assertChannelRow(t, db.db, nil)
	})

	t.Run("removes matching timer row without last activity snapshot", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 900, nil)

		removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "timer", 900, nil)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
		}
		if !removed {
			t.Fatal("expected matching timer row to be removed")
		}

		assertChannelRow(t, db.db, nil)
	})

	t.Run("skips changed inactive snapshot", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 10, 0, 123456000, time.UTC)
		updated := stored.Add(time.Minute)
		insertChannel(t, db.db, "inactive", 600, &updated)

		removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "inactive", 600, &stored)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
		}
		if removed {
			t.Fatal("expected changed inactive snapshot not to be removed")
		}

		assertChannelRow(t, db.db, &channelRow{Enabled: true, Option: "inactive", Interval: 600, LastActivity: &updated})
	})

	t.Run("inactive generation mismatch keeps row", func(t *testing.T) {
		db := newTestDatabase(t)
		armedAt := time.Date(2026, time.March, 11, 16, 10, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &armedAt)

		const storedGeneration int64 = 7
		const staleGeneration int64 = 6
		if _, err := db.db.Exec(`
				UPDATE channels
				SET config_generation = $3
				WHERE guild_id = $1 AND channel_id = $2
			`, "guild-1", "channel-1", storedGeneration); err != nil {
			t.Fatalf("failed to seed inactive config_generation: %v", err)
		}

		removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "inactive", 600, &armedAt, staleGeneration)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
		}
		if removed {
			t.Fatal("expected stale inactive generation not to remove row")
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:          true,
			Option:           "inactive",
			Interval:         600,
			LastActivity:     &armedAt,
			ConfigGeneration: int64Ptr(storedGeneration),
		})
	})

	t.Run("skips changed timer interval", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)

		removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "timer", 300, nil)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
		}
		if removed {
			t.Fatal("expected changed timer interval not to be removed")
		}

		assertChannelRow(t, db.db, &channelRow{Enabled: true, Option: "timer", Interval: 600, LastActivity: nil})
	})

	t.Run("skips disabled row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertPostgresChannel(t, db.db, false, "inactive", 600, nil)

		removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "inactive", 600, nil)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
		}
		if removed {
			t.Fatal("expected disabled row not to be removed")
		}

		assertChannelRow(t, db.db, &channelRow{Enabled: false, Option: "inactive", Interval: 600, LastActivity: nil})
	})
}

func TestRemoveChannelConfigIfMatchesTimerRequiresGenerationMatch(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 900, nil)

	const storedGeneration int64 = 7
	const staleGeneration int64 = 6
	if _, err := db.db.Exec(`
		UPDATE channels
		SET config_generation = $3
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1", storedGeneration); err != nil {
		t.Fatalf("failed to seed timer config_generation: %v", err)
	}

	removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "timer", 900, nil, staleGeneration)
	if err != nil {
		t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
	}
	if removed {
		t.Fatal("expected stale timer generation not to remove row")
	}

	assertChannelRow(t, db.db, &channelRow{Enabled: true, Option: "timer", Interval: 900, LastActivity: nil})
}

func TestRemoveChannelConfigIfMatchesTimerDeletesOnMatchingGeneration(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 900, nil)

	const storedGeneration int64 = 7
	if _, err := db.db.Exec(`
		UPDATE channels
		SET config_generation = $3
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1", storedGeneration); err != nil {
		t.Fatalf("failed to seed timer config_generation: %v", err)
	}

	removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "timer", 900, nil, storedGeneration)
	if err != nil {
		t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
	}
	if !removed {
		t.Fatal("expected matching timer generation to remove row")
	}

	assertChannelRow(t, db.db, nil)
}

func TestRemoveChannelConfigIfMatchesInactiveRequiresGenerationMatch(t *testing.T) {
	db := newTestDatabase(t)
	armedAt := time.Date(2026, time.March, 11, 16, 10, 0, 123456000, time.UTC)
	insertChannel(t, db.db, "inactive", 600, &armedAt)

	const storedGeneration int64 = 7
	const staleGeneration int64 = 6
	if _, err := db.db.Exec(`
		UPDATE channels
		SET config_generation = $3
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1", storedGeneration); err != nil {
		t.Fatalf("failed to seed inactive config_generation: %v", err)
	}

	removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "inactive", 600, &armedAt, staleGeneration)
	if err != nil {
		t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
	}
	if removed {
		t.Fatal("expected stale inactive generation not to remove row")
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:          true,
		Option:           "inactive",
		Interval:         600,
		LastActivity:     &armedAt,
		ConfigGeneration: int64Ptr(storedGeneration),
	})
}

func TestRemoveChannelConfigIfMatchesInactiveDeletesOnMatchingGeneration(t *testing.T) {
	db := newTestDatabase(t)
	armedAt := time.Date(2026, time.March, 11, 16, 10, 0, 123456000, time.UTC)
	insertChannel(t, db.db, "inactive", 600, &armedAt)

	const storedGeneration int64 = 7
	if _, err := db.db.Exec(`
		UPDATE channels
		SET config_generation = $3
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1", storedGeneration); err != nil {
		t.Fatalf("failed to seed inactive config_generation: %v", err)
	}

	removed, err := db.RemoveChannelConfigIfMatches("guild-1", "channel-1", "inactive", 600, &armedAt, storedGeneration)
	if err != nil {
		t.Fatalf("RemoveChannelConfigIfMatches returned error: %v", err)
	}
	if !removed {
		t.Fatal("expected matching inactive generation to remove row")
	}

	assertChannelRow(t, db.db, nil)
}

func TestRemoveChannelConfigIfGenerationMatches(t *testing.T) {
	t.Run("removes matching enabled generation", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 900, nil)

		const storedGeneration int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", storedGeneration); err != nil {
			t.Fatalf("failed to seed config_generation: %v", err)
		}

		removed, err := db.RemoveChannelConfigIfGenerationMatches("guild-1", "channel-1", storedGeneration)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfGenerationMatches returned error: %v", err)
		}
		if !removed {
			t.Fatal("expected matching generation to remove row")
		}

		assertChannelRow(t, db.db, nil)
	})

	t.Run("skips stale generation", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 900, nil)

		const storedGeneration int64 = 7
		const staleGeneration int64 = 6
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", storedGeneration); err != nil {
			t.Fatalf("failed to seed config_generation: %v", err)
		}

		removed, err := db.RemoveChannelConfigIfGenerationMatches("guild-1", "channel-1", staleGeneration)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfGenerationMatches returned error: %v", err)
		}
		if removed {
			t.Fatal("expected stale generation not to remove row")
		}

		assertChannelRow(t, db.db, &channelRow{Enabled: true, Option: "timer", Interval: 900, LastActivity: nil, ConfigGeneration: int64Ptr(storedGeneration)})
	})

	t.Run("skips disabled row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertPostgresChannel(t, db.db, false, "timer", 900, nil)

		removed, err := db.RemoveChannelConfigIfGenerationMatches("guild-1", "channel-1", 1)
		if err != nil {
			t.Fatalf("RemoveChannelConfigIfGenerationMatches returned error: %v", err)
		}
		if removed {
			t.Fatal("expected disabled row not to be removed")
		}

		assertChannelRow(t, db.db, &channelRow{Enabled: false, Option: "timer", Interval: 900, LastActivity: nil, ConfigGeneration: int64Ptr(1)})
	})
}

type channelRow struct {
	Enabled          bool
	Option           string
	Interval         int
	LastActivity     *time.Time
	ConfigGeneration *int64
}

func newTestDatabase(t *testing.T) *Database {
	t.Helper()

	harness := repositoryTestHarnessFor(t)
	db, err := New(harness.dsn)
	if err != nil {
		t.Fatalf("failed to open postgres test database: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	resetRepositoryTestDatabase(t, db.db)

	return db
}

func repositoryTestHarnessFor(t *testing.T) *repositoryTestHarness {
	t.Helper()
	requireDockerPostgres(t)

	repositoryHarnessOnce.Do(func() {
		tc, cleanup := newSharedRepositoryTestContainer(t)
		repositoryHarnessCleanup = cleanup

		db, err := New(tc.dsn)
		if err != nil {
			repositoryHarnessErr = fmt.Errorf("failed to open shared repository test database: %w", err)
			return
		}
		defer func() {
			_ = db.Close()
		}()

		if err := db.Migrate(); err != nil {
			repositoryHarnessErr = fmt.Errorf("failed to migrate shared repository test database: %w", err)
			return
		}

		repositoryHarness = &repositoryTestHarness{dsn: tc.dsn}
	})

	if repositoryHarnessErr != nil {
		t.Fatal(repositoryHarnessErr)
	}
	if repositoryHarness == nil {
		t.Fatal("expected shared repository test harness to be initialized")
	}

	return repositoryHarness
}

func newSharedRepositoryTestContainer(t *testing.T) (postgresTestContainer, func()) {
	t.Helper()

	name := fmt.Sprintf("poolbot-db-test-shared-%d", time.Now().UnixNano())
	password := randomTestPassword(t)
	runDockerCommand(t, "run", "-d", "--rm", "--name", name, "-e", "POSTGRES_DB=poolbot_test", "-e", "POSTGRES_USER=poolbot", "-e", "POSTGRES_PASSWORD="+password, "-p", "127.0.0.1::5432", "postgres:16-alpine")

	hostPort := strings.TrimSpace(runDockerCommand(t, "inspect", "-f", `{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}`, name))
	if hostPort == "" {
		t.Fatal("failed to resolve mapped postgres port for shared repository test container")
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
				cleanup := func() {
					cmd := exec.Command("docker", "rm", "-f", name)
					_, _ = cmd.CombinedOutput()
				}
				return tc, cleanup
			}
		} else {
			lastErr = err
		}

		time.Sleep(500 * time.Millisecond)
	}

	t.Fatalf("shared repository test container did not become ready: %v", lastErr)
	return postgresTestContainer{}, nil
}

func resetRepositoryTestDatabase(t *testing.T, db *sql.DB) {
	t.Helper()

	if _, err := db.Exec(`TRUNCATE TABLE channels, tts_channels, tts_user_voices RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("failed to reset shared repository test database: %v", err)
	}
}

func countAppliedMigrations(t *testing.T, db *sql.DB) int {
	t.Helper()

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("failed to query applied migrations count: %v", err)
	}

	return count
}

func insertChannel(t *testing.T, db *sql.DB, option string, interval int, lastActivity *time.Time) {
	t.Helper()

	insertPostgresChannel(t, db, true, option, interval, lastActivity)
}

func assertChannelRow(t *testing.T, db *sql.DB, expected *channelRow) {
	t.Helper()

	var (
		enabled          bool
		option           string
		interval         int
		configGeneration int64
		lastActivity     sql.NullTime
	)

	err := db.QueryRow(`
		SELECT enabled, option, interval, config_generation, last_activity
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1").Scan(&enabled, &option, &interval, &configGeneration, &lastActivity)
	if expected == nil {
		if err == sql.ErrNoRows {
			return
		}
		if err != nil {
			t.Fatalf("failed to query channel row: %v", err)
		}
		t.Fatal("expected channel row to be removed")
	}
	if err != nil {
		t.Fatalf("failed to query channel row: %v", err)
	}

	if enabled != expected.Enabled {
		t.Fatalf("expected enabled=%t, got %t", expected.Enabled, enabled)
	}
	if option != expected.Option {
		t.Fatalf("expected option=%q, got %q", expected.Option, option)
	}
	if interval != expected.Interval {
		t.Fatalf("expected interval=%d, got %d", expected.Interval, interval)
	}
	if expected.ConfigGeneration != nil && configGeneration != *expected.ConfigGeneration {
		t.Fatalf("expected config_generation=%d, got %d", *expected.ConfigGeneration, configGeneration)
	}

	if expected.LastActivity == nil {
		if lastActivity.Valid {
			t.Fatalf("expected nil last_activity, got %v", lastActivity.Time.UTC())
		}
		return
	}
	if !lastActivity.Valid {
		t.Fatal("expected non-nil last_activity, got nil")
	}
	if !lastActivity.Time.UTC().Equal(expected.LastActivity.UTC()) {
		t.Fatalf("expected last_activity %v, got %v", expected.LastActivity.UTC(), lastActivity.Time.UTC())
	}
}

func assertLastActivity(t *testing.T, db *sql.DB, expected *time.Time) {
	t.Helper()

	var lastActivity sql.NullTime
	if err := db.QueryRow(`SELECT last_activity FROM channels WHERE guild_id = $1 AND channel_id = $2`, "guild-1", "channel-1").Scan(&lastActivity); err != nil {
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
