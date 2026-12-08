package database

import (
	"testing"
	"time"

	"poolbot/internal/models"
)

const seoulSessionTimeZone = "timezone=Asia/Seoul"

func TestActivityAndRepostInstantsRoundTripUnderNonUTCSession(t *testing.T) {
	db := newMigratedTestDatabase(t).connect(t, seoulSessionTimeZone)

	instant := time.Date(2026, time.March, 12, 1, 0, 0, 123456000, time.FixedZone("KST", 9*60*60))
	assertStoredInstant := func(t *testing.T, column string, stored *time.Time) {
		t.Helper()
		if stored == nil || !stored.Equal(instant) {
			t.Fatalf("expected %s to read back as %s, got %v", column, instant, stored)
		}
		if stored.Location() != time.UTC {
			t.Fatalf("expected %s to be read in UTC, got %s", column, stored.Location())
		}
	}

	t.Run("channels.last_activity", func(t *testing.T) {
		if err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  600,
		}, instant, CleanupTopologyVersion{}); err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		channel, err := db.GetChannelConfig("guild-1", "channel-1")
		if err != nil || channel == nil {
			t.Fatalf("GetChannelConfig returned channel=%+v err=%v", channel, err)
		}
		assertStoredInstant(t, "last_activity", channel.LastActivity)

		enabled, err := db.GetAllEnabledChannels(t.Context())
		if err != nil || len(enabled) != 1 {
			t.Fatalf("GetAllEnabledChannels returned channels=%+v err=%v", enabled, err)
		}
		assertStoredInstant(t, "last_activity", enabled[0].LastActivity)

		channel.LastActivity = &instant
		cleared, err := db.ClearInactiveActivityIfCurrent(t.Context(), *channel)
		if err != nil {
			t.Fatalf("ClearInactiveActivityIfCurrent returned error: %v", err)
		}
		if !cleared {
			t.Fatal("expected the stored last_activity to match the instant that was written")
		}
		assertLastActivity(t, db.db, nil)
	})

	t.Run("music_channels.panel_repost_after", func(t *testing.T) {
		config, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
		if err != nil {
			t.Fatalf("UpsertMusicChannelID returned error: %v", err)
		}
		stored, err := db.CompareAndSwapMusicPanelMessageID("guild-1", "music-channel-1", config.ConfigGeneration, nil, stringPtr("panel-1"), &instant)
		if err != nil || !stored {
			t.Fatalf("CompareAndSwapMusicPanelMessageID returned stored=%t err=%v", stored, err)
		}

		channel, err := db.GetMusicChannelConfig("guild-1")
		if err != nil || channel == nil {
			t.Fatalf("GetMusicChannelConfig returned channel=%+v err=%v", channel, err)
		}
		assertStoredInstant(t, "panel_repost_after", channel.PanelRepostAfter)

		listed, err := db.ListAllMusicChannelConfigs()
		if err != nil || len(listed) != 1 {
			t.Fatalf("ListAllMusicChannelConfigs returned channels=%+v err=%v", listed, err)
		}
		assertStoredInstant(t, "panel_repost_after", listed[0].PanelRepostAfter)
	})
}

func TestMigrateConvertsNaiveUTCTimestampsWithoutShiftingThem(t *testing.T) {
	tc := newEmptyTestDatabase(t)
	legacyDB := tc.open(t)

	const naiveColumnVersions = 23
	createSchemaMigrationsTable(t, legacyDB)
	for _, migration := range embeddedMigrations[:naiveColumnVersions] {
		applyEmbeddedMigration(t, legacyDB, migration.file)
		markMigrationAppliedForTest(t, legacyDB, migration.version)
	}
	if _, err := legacyDB.Exec(`
		INSERT INTO channels (guild_id, channel_id, option, interval, last_activity)
		VALUES ('guild-1', 'channel-1', 'inactive', 600, TIMESTAMP '2026-03-11 16:00:00.123456');
		INSERT INTO music_channels (guild_id, channel_id, panel_message_id, panel_repost_after)
		VALUES ('guild-1', 'music-channel-1', 'panel-1', TIMESTAMP '2026-03-11 16:00:00.123456');
	`); err != nil {
		t.Fatalf("failed to seed naive UTC timestamps: %v", err)
	}
	storedInstant := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)

	db := tc.connect(t, seoulSessionTimeZone)
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}

	channel, err := db.GetChannelConfig("guild-1", "channel-1")
	if err != nil || channel == nil {
		t.Fatalf("GetChannelConfig returned channel=%+v err=%v", channel, err)
	}
	if channel.LastActivity == nil || !channel.LastActivity.Equal(storedInstant) {
		t.Fatalf("expected converted last_activity %s, got %v", storedInstant, channel.LastActivity)
	}
	music, err := db.GetMusicChannelConfig("guild-1")
	if err != nil || music == nil {
		t.Fatalf("GetMusicChannelConfig returned channel=%+v err=%v", music, err)
	}
	if music.PanelRepostAfter == nil || !music.PanelRepostAfter.Equal(storedInstant) {
		t.Fatalf("expected converted panel_repost_after %s, got %v", storedInstant, music.PanelRepostAfter)
	}

	assertExactRowCount(t, legacyDB, `
		SELECT COUNT(*)
		FROM pg_trigger
		WHERE NOT tgisinternal
		  AND tgrelid IN ('tts_channels'::regclass, 'music_channels'::regclass)
	`, 0)
	assertExactRowCount(t, legacyDB, `
		SELECT COUNT(*)
		FROM pg_proc
		WHERE proname IN ('update_tts_channels_timestamp', 'update_music_channels_timestamp')
	`, 0)
	assertExactRowCount(t, legacyDB, `
		SELECT COUNT(*)
		FROM pg_trigger
		WHERE NOT tgisinternal
		  AND tgrelid = 'channels'::regclass
		  AND tgname = 'update_channels_timestamp'
	`, 1)
}
