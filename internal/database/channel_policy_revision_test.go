package database

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestCanceledCleanupConfigWriteDoesNotReplaceLockedPolicy(t *testing.T) {
	for _, mode := range []string{"inactive", "timer"} {
		t.Run(mode, func(t *testing.T) {
			db := newTestDatabase(t)
			const guildID, channelID = "guild-1", "channel-1"
			original := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "inactive", Interval: 600}
			if err := db.ReplaceChannelConfig(t.Context(), original, time.Now()); err != nil {
				t.Fatal(err)
			}
			before, err := db.GetChannelConfig(guildID, channelID)
			if err != nil || before == nil {
				t.Fatalf("read original policy: %+v, %v", before, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			holder, err := db.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = holder.Rollback() }()
			if _, err := holder.ExecContext(ctx, `SELECT 1 FROM channels WHERE guild_id = $1 AND channel_id = $2 FOR UPDATE`, guildID, channelID); err != nil {
				t.Fatal(err)
			}
			var holderPID int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
				t.Fatal(err)
			}
			writeCtx, cancelWrite := context.WithCancel(ctx)
			defer cancelWrite()
			done := make(chan error, 1)
			go func() {
				config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: mode, Interval: 300}
				if mode == "timer" {
					done <- db.ReplaceTimerConfigAndRequeueMessageExpiries(writeCtx, config)
					return
				}
				done <- db.ReplaceChannelConfig(writeCtx, config, time.Now())
			}()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				var blocked bool
				if err := db.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%INSERT INTO channels%' AND $1 = ANY(pg_blocking_pids(pid)))`, holderPID).Scan(&blocked); err != nil {
					t.Fatal(err)
				}
				if blocked {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("write returned before waiting on the held row: %v", err)
				case <-ctx.Done():
					t.Fatal("write never waited on the held row")
				case <-ticker.C:
				}
			}
			cancelWrite()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("blocked write returned %v, want context cancellation", err)
				}
			case <-ctx.Done():
				t.Fatal("canceled write did not return while the row remained locked")
			}
			if err := holder.Rollback(); err != nil {
				t.Fatal(err)
			}
			after, err := db.GetChannelConfig(guildID, channelID)
			if err != nil || after == nil || after.PolicyRevision != before.PolicyRevision || after.ConfigGeneration != before.ConfigGeneration || after.Option != before.Option || after.Interval != before.Interval {
				t.Fatalf("canceled write changed policy: before=%+v after=%+v err=%v", before, after, err)
			}
		})
	}
}

func TestChannelPolicyRevisionChangesOnlyOnReconfiguration(t *testing.T) {
	const guildID, channelID = "guild-1", "channel-1"
	db := newTestDatabase(t)
	configuredAt := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	activityAt := configuredAt.Add(time.Minute)

	current := func() *models.Channel {
		t.Helper()

		config, err := db.GetChannelConfig(guildID, channelID)
		if err != nil || config == nil {
			t.Fatalf("GetChannelConfig returned %+v, %v", config, err)
		}
		return config
	}
	replaceInactive := func(interval int) {
		t.Helper()

		config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "inactive", Interval: interval}
		if err := db.ReplaceChannelConfig(t.Context(), config, configuredAt); err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}
	}

	replaceInactive(300)
	configured := current()
	if configured.PolicyRevision == 0 {
		t.Fatal("expected a configured channel to carry a policy revision")
	}
	seenRevisions := []int64{configured.PolicyRevision}

	if decision, err := db.UpdateLastActivityIfInactiveAndEnabled(guildID, channelID, &activityAt); err != nil || decision == nil {
		t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned %+v, %v", decision, err)
	}
	afterActivity := current()
	if afterActivity.ConfigGeneration == configured.ConfigGeneration {
		t.Fatal("expected the activity update to advance config_generation")
	}
	if afterActivity.PolicyRevision != configured.PolicyRevision {
		t.Fatalf("policy revision after an activity update = %d, want it kept at %d", afterActivity.PolicyRevision, configured.PolicyRevision)
	}

	if cleared, err := db.ClearLastActivityIfMatches(guildID, channelID, &activityAt); err != nil || !cleared {
		t.Fatalf("ClearLastActivityIfMatches returned %v, %v", cleared, err)
	}
	if afterPurge := current(); afterPurge.PolicyRevision != configured.PolicyRevision {
		t.Fatalf("policy revision after clearing last activity = %d, want it kept at %d", afterPurge.PolicyRevision, configured.PolicyRevision)
	}

	reconfigurations := []struct {
		name        string
		reconfigure func()
	}{
		{name: "the same inactive interval is configured again", reconfigure: func() { replaceInactive(300) }},
		{name: "the inactive interval changes", reconfigure: func() { replaceInactive(600) }},
		{name: "a timer config replaces it", reconfigure: func() {
			config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "timer", Interval: 300}
			if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), config); err != nil {
				t.Fatalf("ReplaceTimerConfigAndRequeueMessageExpiries returned error: %v", err)
			}
		}},
		{name: "it is removed and configured again", reconfigure: func() {
			if err := db.RemoveChannelConfig(guildID, channelID); err != nil {
				t.Fatalf("RemoveChannelConfig returned error: %v", err)
			}
			replaceInactive(300)
		}},
	}
	for _, reconfiguration := range reconfigurations {
		reconfiguration.reconfigure()

		revision := current().PolicyRevision
		if slices.Contains(seenRevisions, revision) {
			t.Fatalf("policy revision after %s = %d, want one not used before (%v)", reconfiguration.name, revision, seenRevisions)
		}
		seenRevisions = append(seenRevisions, revision)
	}

	enabled, err := db.GetAllEnabledChannels()
	if err != nil || len(enabled) != 1 {
		t.Fatalf("GetAllEnabledChannels returned %+v, %v", enabled, err)
	}
	if want := seenRevisions[len(seenRevisions)-1]; enabled[0].PolicyRevision != want {
		t.Fatalf("policy revision from GetAllEnabledChannels = %d, want %d", enabled[0].PolicyRevision, want)
	}
}

func TestMigrateGivesExistingChannelsDistinctPolicyRevisions(t *testing.T) {
	tc := newPostgresTestContainer(t)
	legacyDB := tc.open(t)
	defer func() {
		_ = legacyDB.Close()
	}()

	applyEmbeddedMigration(t, legacyDB, "migrations/001_initial_schema.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/002_add_tts_tables.sql")
	applyEmbeddedMigration(t, legacyDB, "migrations/003_cleanup_mode_canonicalization.sql")
	createSchemaMigrationsTable(t, legacyDB)
	for version := 1; version <= 3; version++ {
		markMigrationAppliedForTest(t, legacyDB, version)
	}
	insertChannel := func(channelID string) {
		t.Helper()

		if _, err := legacyDB.Exec(`
			INSERT INTO channels (guild_id, channel_id, enabled, option, interval)
			VALUES ($1, $2, $3, $4, $5)
		`, "guild-1", channelID, true, "inactive", 600); err != nil {
			t.Fatalf("failed to insert channel %s: %v", channelID, err)
		}
	}
	insertChannel("channel-before-1")
	insertChannel("channel-before-2")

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
	assertMigrationApplied(t, db.DB(), 25)
	insertChannel("channel-after")

	var revisions []int64
	for _, channelID := range []string{"channel-before-1", "channel-before-2", "channel-after"} {
		config, err := db.GetChannelConfig("guild-1", channelID)
		if err != nil || config == nil {
			t.Fatalf("GetChannelConfig(%s) returned %+v, %v", channelID, config, err)
		}
		if config.PolicyRevision == 0 || slices.Contains(revisions, config.PolicyRevision) {
			t.Fatalf("policy revision for %s = %d, want a distinct non-zero value (others %v)", channelID, config.PolicyRevision, revisions)
		}
		revisions = append(revisions, config.PolicyRevision)
	}
}
