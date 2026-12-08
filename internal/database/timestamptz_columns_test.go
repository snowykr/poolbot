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

func TestMigrateTTSConfigTimestampsPreservesUTCInstants(t *testing.T) {
	target := newEmptyTestDatabase(t)
	legacyDB := target.open(t)
	applyEmbeddedMigrationsThrough(t, legacyDB, 28)
	assertExactRowCount(t, legacyDB, `SELECT COUNT(*) FROM schema_migrations`, 28)

	if _, err := legacyDB.Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, created_at, updated_at)
		VALUES ('guild-tts', 'channel-tts', TIMESTAMP '2026-03-11 16:00:00.123456', TIMESTAMP '2026-03-12 17:01:02.234567');
		INSERT INTO tts_user_voices (guild_id, user_id, created_at, updated_at)
		VALUES ('guild-tts', 'user-tts', TIMESTAMP '2026-07-05 00:15:12.345678', TIMESTAMP '2026-07-06 01:16:13.456789');
	`); err != nil {
		t.Fatalf("failed to seed pre-029 TTS timestamps: %v", err)
	}
	channelCreatedAt := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
	channelUpdatedAt := time.Date(2026, time.March, 12, 17, 1, 2, 234567000, time.UTC)
	voiceCreatedAt := time.Date(2026, time.July, 5, 0, 15, 12, 345678000, time.UTC)
	voiceUpdatedAt := time.Date(2026, time.July, 6, 1, 16, 13, 456789000, time.UTC)

	// Startup parameters apply to each pool connection, including the one acquired by Migrate.
	db := target.connect(t, seoulSessionTimeZone)
	var zone string
	if err := db.DB().QueryRow(`SHOW TimeZone`).Scan(&zone); err != nil {
		t.Fatalf("failed to read migration session time zone: %v", err)
	}
	if zone != "Asia/Seoul" {
		t.Fatalf("expected migration session time zone Asia/Seoul, got %q", zone)
	}
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}

	assertMigrationApplied(t, legacyDB, 29)
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, legacyDB)
	assertStoredInstants := func() {
		t.Helper()
		// Compare server-side epoch microseconds independently of Go's timestamp decoding.
		var got [4]int64
		if err := db.DB().QueryRow(`
			SELECT (EXTRACT(EPOCH FROM c.created_at) * 1000000)::bigint,
			       (EXTRACT(EPOCH FROM c.updated_at) * 1000000)::bigint,
			       (EXTRACT(EPOCH FROM v.created_at) * 1000000)::bigint,
			       (EXTRACT(EPOCH FROM v.updated_at) * 1000000)::bigint
			FROM tts_channels c JOIN tts_user_voices v USING (guild_id)
			WHERE c.guild_id = 'guild-tts' AND v.user_id = 'user-tts'
		`).Scan(&got[0], &got[1], &got[2], &got[3]); err != nil {
			t.Fatalf("failed to read migrated TTS timestamp epochs: %v", err)
		}
		want := [...]time.Time{channelCreatedAt, channelUpdatedAt, voiceCreatedAt, voiceUpdatedAt}
		for i, column := range [...]string{"tts_channels.created_at", "tts_channels.updated_at", "tts_user_voices.created_at", "tts_user_voices.updated_at"} {
			if got[i] != want[i].UnixMicro() {
				t.Errorf("%s: expected instant %s, got %s", column, want[i], time.UnixMicro(got[i]).UTC())
			}
		}
	}
	assertStoredInstants()

	for _, table := range []string{"tts_channels", "tts_user_voices"} {
		for _, column := range []string{"created_at", "updated_at"} {
			var dataType, columnDefault, nullable string
			if err := db.DB().QueryRow(`
				SELECT data_type, COALESCE(column_default, ''), is_nullable
				FROM information_schema.columns
				WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2
			`, table, column).Scan(&dataType, &columnDefault, &nullable); err != nil {
				t.Fatalf("failed to read column metadata for %s.%s: %v", table, column, err)
			}
			if dataType != "timestamp with time zone" || columnDefault != "CURRENT_TIMESTAMP" || nullable != "YES" {
				t.Errorf("%s.%s: expected nullable timestamptz with CURRENT_TIMESTAMP default, got type=%q default=%q is_nullable=%q", table, column, dataType, columnDefault, nullable)
			}
		}
	}
	assertExactRowCount(t, legacyDB, `
		SELECT COUNT(*) FROM pg_trigger WHERE tgrelid = 'tts_channels'::regclass AND NOT tgisinternal
	`, 0)
	assertExactRowCount(t, legacyDB, `
		SELECT COUNT(*) FROM pg_trigger
		WHERE tgrelid = 'tts_user_voices'::regclass AND NOT tgisinternal
		  AND tgname = 'update_tts_user_voices_timestamp' AND tgenabled = 'O'
		  AND tgfoid = 'update_tts_user_voices_timestamp()'::regprocedure
	`, 1)

	assertUTCRead := func(column string, got, want time.Time) {
		t.Helper()
		if !got.Equal(want) || got.Location() != time.UTC {
			t.Errorf("%s: got %s (location %s), want %s in UTC", column, got, got.Location(), want)
		}
	}
	channel, err := db.GetTTSChannelConfig("guild-tts")
	if err != nil || channel == nil {
		t.Fatalf("GetTTSChannelConfig returned channel=%+v err=%v", channel, err)
	}
	assertUTCRead("GetTTSChannelConfig.created_at", channel.CreatedAt, channelCreatedAt)
	assertUTCRead("GetTTSChannelConfig.updated_at", channel.UpdatedAt, channelUpdatedAt)
	voice, err := db.GetTTSUserVoice("guild-tts", "user-tts")
	if err != nil || voice == nil {
		t.Fatalf("GetTTSUserVoice returned voice=%+v err=%v", voice, err)
	}
	assertUTCRead("GetTTSUserVoice.created_at", voice.CreatedAt, voiceCreatedAt)
	assertUTCRead("GetTTSUserVoice.updated_at", voice.UpdatedAt, voiceUpdatedAt)

	history := recordedMigrationState(t, legacyDB)
	if err := db.Migrate(); err != nil {
		t.Fatalf("second Migrate returned error: %v", err)
	}
	assertMigrationStateUnchanged(t, legacyDB, history)
	assertStoredInstants()
}
