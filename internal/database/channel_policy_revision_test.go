package database

import (
	"slices"
	"testing"
	"time"

	"poolbot/internal/models"
)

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
		if err := db.ReplaceChannelConfig(config, configuredAt); err != nil {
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
			if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(config); err != nil {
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
