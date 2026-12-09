package database

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"poolbot/internal/models"
)

const (
	seoulSessionTimeZone            = "timezone=Asia/Seoul"
	utcSessionTimeZone              = "timezone=UTC"
	migration029ProvenanceParameter = "poolbot.migration_029_provenance="
	migration029VerifiedUTC         = migration029ProvenanceParameter + "verified-utc"
)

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
	t.Setenv("PGOPTIONS", "")
	target := newEmptyTestDatabase(t)
	legacyDB := target.open(t)
	applyEmbeddedMigrationsThrough(t, legacyDB, 28)
	assertExactRowCount(t, legacyDB, `SELECT count(*) FROM schema_migrations WHERE to_jsonb(schema_migrations)->>'checksum' IS NULL`, 28)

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

	want := [4]int64{channelCreatedAt.UnixMicro(), channelUpdatedAt.UnixMicro(), voiceCreatedAt.UnixMicro(), voiceUpdatedAt.UnixMicro()}
	// Startup parameters apply to each pool connection, including the one acquired by Migrate.
	db := target.connect(t, seoulSessionTimeZone, migration029VerifiedUTC)
	assertSessionTimeZone(t, db.DB(), "Asia/Seoul")
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}

	assertMigrationApplied(t, legacyDB, 29)
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, legacyDB)
	assertTTSConfigTimestampEpochs(t, db.DB(), want)
	assertTTSConfigTimestampColumns(t, db.DB(), "timestamp with time zone")
	assertExactRowCount(t, legacyDB, `
		SELECT COUNT(*) FROM pg_trigger WHERE tgrelid = 'tts_channels'::regclass AND NOT tgisinternal
	`, 0)
	assertTTSUserVoiceTimestampTrigger(t, legacyDB)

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
	if err := target.connect(t, seoulSessionTimeZone).Migrate(); err != nil {
		t.Fatalf("second Migrate without attestation returned error: %v", err)
	}
	assertMigrationStateUnchanged(t, legacyDB, history)
	assertTTSConfigTimestampEpochs(t, db.DB(), want)
}

func TestMigrateTTSConfigTimestampsWithPendingVoiceBackfill(t *testing.T) {
	for _, env := range []string{"PGOPTIONS", "PGSERVICE", "PGTZ"} {
		t.Setenv(env, "")
	}
	migrations, err := loadEmbeddedMigrations()
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name        string
		rejectFirst bool
	}{
		{name: "attested"},
		{name: "attested_retry_after_refusal", rejectFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := newEmptyTestDatabase(t)
			legacyDB := target.connect(t, utcSessionTimeZone).DB()
			seedMigrationHistoryThrough(t, legacyDB, 14)

			assertHistoryThrough := func(version int) {
				t.Helper()
				recorded, err := recordedMigrationChecksums(t.Context(), legacyDB)
				if err != nil {
					t.Fatal(err)
				}
				if len(recorded) != version {
					t.Fatalf("expected exactly %d applied migrations, got %d", version, len(recorded))
				}
				for _, migration := range migrations[:version] {
					if got := recorded[migration.version]; !got.Valid || got.String != migration.checksum {
						t.Fatalf("migration %03d checksum = %v, want %s", migration.version, got, migration.checksum)
					}
				}
			}
			assertHistoryThrough(14)

			channelCreatedAt := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
			channelUpdatedAt := time.Date(2026, time.March, 12, 17, 1, 2, 234567000, time.UTC)
			voiceCreatedAt := time.Date(2026, time.July, 5, 0, 15, 12, 345678000, time.UTC)
			voiceUpdatedAt := time.Date(2026, time.July, 6, 1, 16, 13, 456789000, time.UTC)
			insertLegacyTTSChannel(t, legacyDB, "guild-tts", "channel-tts", channelCreatedAt, channelUpdatedAt)
			if _, err := legacyDB.Exec(`
				INSERT INTO tts_user_voices (guild_id, user_id, voice, created_at, updated_at)
				VALUES ('guild-tts', 'user-tts', 'male2', $1, $2)
			`, voiceCreatedAt, voiceUpdatedAt); err != nil {
				t.Fatalf("failed to seed pre-015 voice: %v", err)
			}
			want := [4]int64{channelCreatedAt.UnixMicro(), channelUpdatedAt.UnixMicro(), voiceCreatedAt.UnixMicro(), voiceUpdatedAt.UnixMicro()}
			assertTTSConfigTimestampEpochs(t, legacyDB, want)

			serverClockEpoch := func() int64 {
				t.Helper()
				var epoch int64
				if err := legacyDB.QueryRow(`SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint`).Scan(&epoch); err != nil {
					t.Fatalf("failed to read PostgreSQL clock epoch: %v", err)
				}
				return epoch
			}
			voiceBackfillEpoch := func() int64 {
				t.Helper()
				var key string
				var epoch int64
				if err := legacyDB.QueryRow(`
					SELECT voice_key, (EXTRACT(EPOCH FROM updated_at) * 1000000)::bigint
					FROM tts_user_voices
					WHERE guild_id = 'guild-tts' AND user_id = 'user-tts'
				`).Scan(&key, &epoch); err != nil {
					t.Fatalf("failed to read backfilled voice: %v", err)
				}
				if key != "edge-male" {
					t.Fatalf("backfilled voice key = %q, want edge-male", key)
				}
				return epoch
			}

			provenance := migration029VerifiedUTC
			if tc.rejectFirst {
				provenance = migration029ProvenanceParameter // Explicitly supply no attestation.
			}
			migrator := target.connect(t, seoulSessionTimeZone, provenance)
			assertSessionTimeZone(t, migrator.DB(), "Asia/Seoul")
			before := serverClockEpoch()
			if tc.rejectFirst {
				assertTTSConfigTimestampProvenanceRequired(t, migrator)
			} else if err := migrator.Migrate(); err != nil {
				t.Fatalf("Migrate returned error: %v", err)
			}
			after := serverClockEpoch()
			assertSessionTimeZone(t, migrator.DB(), "Asia/Seoul")

			// Bound the instant generated by 015's trigger with the server clock, not the legacy wall time.
			backfilled := voiceBackfillEpoch()
			if backfilled < before || backfilled > after {
				t.Fatalf("015 voice updated_at epoch %dµs is outside PostgreSQL clock window [%d, %d]µs", backfilled, before, after)
			}
			want[3] = backfilled
			if tc.rejectFirst {
				assertHistoryThrough(28)
				assertTTSConfigTimestampColumns(t, legacyDB, "timestamp without time zone")
				assertTTSConfigTimestampEpochs(t, legacyDB, want)

				retry := target.connect(t, seoulSessionTimeZone, migration029VerifiedUTC)
				assertSessionTimeZone(t, retry.DB(), "Asia/Seoul")
				if err := retry.Migrate(); err != nil {
					t.Fatalf("attested Migrate retry returned error: %v", err)
				}
				if got := voiceBackfillEpoch(); got != backfilled {
					t.Fatalf("attested retry changed 015 voice updated_at epoch from %dµs to %dµs", backfilled, got)
				}
			}
			assertHistoryThrough(29)
			assertTTSConfigTimestampColumns(t, legacyDB, "timestamp with time zone")
			assertTTSConfigTimestampEpochs(t, legacyDB, want)
		})
	}
}

func TestMigrateTTSConfigTimestampProvenanceChecksAllFourColumns(t *testing.T) {
	t.Setenv("PGOPTIONS", "")
	target, legacyDB := newPre029TTSConfigFixture(t)
	migrator := target.connect(t)
	wrongAttestation := target.connect(t, migration029ProvenanceParameter+"verified-UTC")
	history := recordedMigrationState(t, legacyDB)
	seed := func(t *testing.T, timestamps [4]any) {
		t.Helper()
		if _, err := legacyDB.Exec(`TRUNCATE tts_channels, tts_user_voices`); err != nil {
			t.Fatalf("failed to clear pre-029 fixture rows: %v", err)
		}
		if _, err := legacyDB.Exec(`
			WITH channel AS (
				INSERT INTO tts_channels (guild_id, channel_id, created_at, updated_at)
				VALUES ('guild-tts', 'channel-tts', $1, $2)
			)
			INSERT INTO tts_user_voices (guild_id, user_id, created_at, updated_at)
			VALUES ('guild-tts', 'user-tts', $3, $4)
		`, timestamps[:]...); err != nil {
			t.Fatalf("failed to seed pre-029 fixture rows: %v", err)
		}
	}

	for i, column := range [...]string{"tts_channels.created_at", "tts_channels.updated_at", "tts_user_voices.created_at", "tts_user_voices.updated_at"} {
		t.Run(column, func(t *testing.T) {
			var timestamps [4]any
			timestamps[i] = time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
			seed(t, timestamps)
			assertTTSConfigTimestampProvenanceRequired(t, migrator)
			assertTTSConfigTimestampProvenanceRequired(t, wrongAttestation)
			assertMigrationStateUnchanged(t, legacyDB, history)
		})
	}

	t.Run("all null", func(t *testing.T) {
		seed(t, [4]any{})
		if err := migrator.Migrate(); err != nil {
			t.Fatalf("Migrate rejected rows with no timestamps: %v", err)
		}
		assertMigrationApplied(t, legacyDB, 29)
		assertTTSConfigTimestampColumns(t, legacyDB, "timestamp with time zone")
		assertExactRowCount(t, legacyDB, `
			SELECT COUNT(*) FROM tts_channels
			WHERE guild_id = 'guild-tts' AND channel_id = 'channel-tts' AND created_at IS NULL AND updated_at IS NULL
		`, 1)
		assertExactRowCount(t, legacyDB, `
			SELECT COUNT(*) FROM tts_user_voices
			WHERE guild_id = 'guild-tts' AND user_id = 'user-tts' AND created_at IS NULL AND updated_at IS NULL
		`, 1)
	})
}

func TestMigrateTTSConfigTimestampsRequiresNormalizationOfKnownSeoulWrites(t *testing.T) {
	t.Setenv("PGOPTIONS", "")
	target, legacyDB := newPre029TTSConfigFixture(t)
	ctx := t.Context()
	writer := mustConn(ctx, t, target.connect(t, seoulSessionTimeZone).DB())
	write := func(query string) int64 {
		t.Helper()
		tx, err := writer.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("failed to begin legacy write transaction: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		// Capture the transaction's absolute instant before writing, independently of the legacy values.
		var zone string
		var epoch int64
		if err := tx.QueryRowContext(ctx, `
			SELECT current_setting('TimeZone'), (EXTRACT(EPOCH FROM transaction_timestamp()) * 1000000)::bigint
		`).Scan(&zone, &epoch); err != nil {
			t.Fatalf("failed to read legacy write transaction timestamp: %v", err)
		}
		if zone != "Asia/Seoul" {
			t.Fatalf("expected legacy writer time zone Asia/Seoul, got %q", zone)
		}
		if _, err := tx.ExecContext(ctx, query); err != nil {
			t.Fatalf("failed to write the legacy TTS fixture: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("failed to commit legacy write transaction: %v", err)
		}
		return epoch
	}

	insertedAt := write(`
		INSERT INTO tts_channels (guild_id, channel_id) VALUES ('guild-tts', 'channel-tts');
		INSERT INTO tts_user_voices (guild_id, user_id) VALUES ('guild-tts', 'user-tts');
	`)
	seoulOffset := (9 * time.Hour).Microseconds()
	insertedWallTime := insertedAt + seoulOffset
	assertTTSConfigTimestampEpochs(t, legacyDB, [4]int64{insertedWallTime, insertedWallTime, insertedWallTime, insertedWallTime})

	// After the inserts committed and were observed, change a business field to fire the real voice trigger.
	updatedAt := write(`UPDATE tts_user_voices SET voice_key = 'edge-male' WHERE guild_id = 'guild-tts' AND user_id = 'user-tts'`)
	if updatedAt <= insertedAt {
		t.Fatalf("expected a later voice update at PostgreSQL microsecond resolution; inserted at %d, updated at %d", insertedAt, updatedAt)
	}
	assertTTSConfigTimestampEpochs(t, legacyDB, [4]int64{insertedWallTime, insertedWallTime, insertedWallTime, updatedAt + seoulOffset})

	snapshot := func() [2]string {
		t.Helper()
		var rows [2]string
		if err := legacyDB.QueryRow(`
			SELECT (SELECT to_jsonb(c)::text FROM tts_channels c),
			       (SELECT to_jsonb(v)::text FROM tts_user_voices v)
		`).Scan(&rows[0], &rows[1]); err != nil {
			t.Fatalf("failed to snapshot pre-029 TTS rows: %v", err)
		}
		return rows
	}
	history := recordedMigrationState(t, legacyDB)
	before := snapshot()
	assertTTSConfigTimestampProvenanceRequired(t, target.connect(t))
	assertMigrationStateUnchanged(t, legacyDB, history)
	assertTTSConfigTimestampColumns(t, legacyDB, "timestamp without time zone")
	if after := snapshot(); after != before {
		t.Fatalf("rejected Migrate changed TTS rows: before %v, after %v", before, after)
	}

	// Normalize only this synthetic cohort, conditional on its keys and independently known wall times.
	// The real voice trigger must not replace the verified updated_at during this one transaction.
	normalize, err := legacyDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin fixture normalization: %v", err)
	}
	defer func() { _ = normalize.Rollback() }()
	if _, err := normalize.ExecContext(ctx, `
		LOCK TABLE tts_channels, tts_user_voices IN ACCESS EXCLUSIVE MODE;
		ALTER TABLE tts_user_voices DISABLE TRIGGER update_tts_user_voices_timestamp;
	`); err != nil {
		t.Fatalf("failed to prepare locked fixture normalization: %v", err)
	}
	var channels, voices int
	if err := normalize.QueryRowContext(ctx, `
		WITH channels AS (
			UPDATE tts_channels
			SET created_at = (created_at AT TIME ZONE 'Asia/Seoul') AT TIME ZONE 'UTC',
			    updated_at = (updated_at AT TIME ZONE 'Asia/Seoul') AT TIME ZONE 'UTC'
			WHERE guild_id = 'guild-tts' AND channel_id = 'channel-tts'
			  AND created_at = ($1::timestamptz AT TIME ZONE 'Asia/Seoul')
			  AND updated_at = ($1::timestamptz AT TIME ZONE 'Asia/Seoul')
			RETURNING 1
		), voices AS (
			UPDATE tts_user_voices
			SET created_at = (created_at AT TIME ZONE 'Asia/Seoul') AT TIME ZONE 'UTC',
			    updated_at = (updated_at AT TIME ZONE 'Asia/Seoul') AT TIME ZONE 'UTC'
			WHERE guild_id = 'guild-tts' AND user_id = 'user-tts' AND voice_key = 'edge-male'
			  AND created_at = ($1::timestamptz AT TIME ZONE 'Asia/Seoul')
			  AND updated_at = ($2::timestamptz AT TIME ZONE 'Asia/Seoul')
			RETURNING 1
		)
		SELECT (SELECT COUNT(*) FROM channels), (SELECT COUNT(*) FROM voices)
	`, time.UnixMicro(insertedAt), time.UnixMicro(updatedAt)).Scan(&channels, &voices); err != nil {
		t.Fatalf("failed to normalize known Seoul timestamps: %v", err)
	}
	if channels != 1 || voices != 1 {
		t.Fatalf("expected to normalize exactly one known channel and voice row, got %d and %d", channels, voices)
	}
	if _, err := normalize.ExecContext(ctx, `ALTER TABLE tts_user_voices ENABLE TRIGGER update_tts_user_voices_timestamp`); err != nil {
		t.Fatalf("failed to restore the fixture's voice timestamp trigger: %v", err)
	}
	if err := normalize.Commit(); err != nil {
		t.Fatalf("failed to commit fixture normalization: %v", err)
	}

	const migratorTimeZone = "timezone=America/New_York"
	if !t.Run("one-shot PGOPTIONS", func(t *testing.T) {
		t.Setenv("PGOPTIONS", "-c "+migration029VerifiedUTC)
		migrator := target.connect(t, migratorTimeZone)
		assertSessionTimeZone(t, migrator.DB(), "America/New_York")
		if err := migrator.Migrate(); err != nil {
			t.Fatalf("Migrate rejected normalized TTS rows: %v", err)
		}
		assertTTSConfigTimestampEpochs(t, migrator.DB(), [4]int64{insertedAt, insertedAt, insertedAt, updatedAt})
	}) {
		return
	}
	assertMigrationApplied(t, legacyDB, 29)
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, legacyDB)
	assertTTSConfigTimestampColumns(t, legacyDB, "timestamp with time zone")
	assertTTSUserVoiceTimestampTrigger(t, legacyDB)

	history = recordedMigrationState(t, legacyDB)
	if err := target.connect(t, migratorTimeZone).Migrate(); err != nil {
		t.Fatalf("Migrate after removing one-shot PGOPTIONS returned error: %v", err)
	}
	assertMigrationStateUnchanged(t, legacyDB, history)
}

func TestMigrateTTSConfigTimestampsRefusesDifferentApplied029(t *testing.T) {
	t.Setenv("PGOPTIONS", "")
	target, db := newPre029TTSConfigFixture(t)
	// Exact original unguarded 029 from the rejected PR head, not an embedded migration.
	const oldSQL = `-- Interpret legacy timestamps as UTC regardless of the migration session's time zone.
ALTER TABLE tts_channels
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING created_at AT TIME ZONE 'UTC',
    ALTER COLUMN updated_at TYPE TIMESTAMPTZ USING updated_at AT TIME ZONE 'UTC';

ALTER TABLE tts_user_voices
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING created_at AT TIME ZONE 'UTC',
    ALTER COLUMN updated_at TYPE TIMESTAMPTZ USING updated_at AT TIME ZONE 'UTC';
`
	const oldChecksum = "dcf964a915bbd391087ac6d7fc5ebb13d37a413e883b9929bf0f5a173ce8f258"
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(oldSQL))); got != oldChecksum {
		t.Fatalf("original 029 fixture checksum = %s, want %s", got, oldChecksum)
	}
	if _, err := db.Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, created_at, updated_at)
		VALUES ('guild-tts', 'channel-tts', TIMESTAMP '2026-03-11 16:00:00.123456', TIMESTAMP '2026-03-11 16:00:00.123456');
		INSERT INTO tts_user_voices (guild_id, user_id, created_at, updated_at)
		VALUES ('guild-tts', 'user-tts', TIMESTAMP '2026-03-11 16:00:00.123456', TIMESTAMP '2026-03-11 16:00:00.123456');
	`); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	session := &migrationSession{ctx: ctx, conn: mustConn(ctx, t, db)}
	if err := session.apply(loadedMigration{
		embeddedMigration: embeddedMigration{29, "migrations/029_tts_config_timestamptz.sql"},
		sql:               oldSQL, checksum: oldChecksum,
	}); err != nil {
		t.Fatalf("apply original 029 in fixture: %v", err)
	}
	before := recordedMigrationState(t, db)
	instant := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC).UnixMicro()
	want := [4]int64{instant, instant, instant, instant}
	for _, tc := range []struct {
		name   string
		params []string
	}{
		{name: "unattested"},
		{name: "verified UTC", params: []string{migration029VerifiedUTC}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := target.connect(t, tc.params...).Migrate(); !errors.Is(err, ErrMigrationChecksumMismatch) {
				t.Fatalf("Migrate returned %v, want ErrMigrationChecksumMismatch", err)
			}
			assertMigrationStateUnchanged(t, db, before)
			assertTTSConfigTimestampColumns(t, db, "timestamp with time zone")
			assertTTSConfigTimestampEpochs(t, db, want)
		})
	}
}

func newPre029TTSConfigFixture(t *testing.T) (testDatabase, *sql.DB) {
	t.Helper()
	target := newEmptyTestDatabase(t)
	db := target.open(t)
	seedMigrationHistoryThrough(t, db, 28)
	return target, db
}

func seedMigrationHistoryThrough(t *testing.T, db *sql.DB, version int) {
	t.Helper()
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to connect to the migration fixture: %v", err)
	}
	defer func() { _ = conn.Close() }()
	session := &migrationSession{ctx: ctx, conn: conn}
	if err := session.createMigrationsTable(); err != nil {
		t.Fatal(err)
	}
	migrations, err := loadEmbeddedMigrations()
	if err != nil {
		t.Fatal(err)
	}
	// Seed both the historical schema and the corresponding recorded checksums.
	for _, migration := range migrations {
		if migration.version > version {
			break
		}
		if err := session.apply(migration); err != nil {
			t.Fatal(err)
		}
	}
	assertExactRowCount(t, db, `SELECT COUNT(*) FROM schema_migrations`, version)
}

func assertTTSConfigTimestampProvenanceRequired(t *testing.T, db *Database) {
	t.Helper()
	const want = "migration 029 requires verified UTC provenance for existing TTS timestamps"
	err := db.Migrate()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Message != want {
		t.Fatalf("Migrate returned %v, want PostgreSQL error %q", err, want)
	}
}

func assertSessionTimeZone(t *testing.T, db *sql.DB, want string) {
	t.Helper()
	var zone string
	if err := db.QueryRow(`SHOW TimeZone`).Scan(&zone); err != nil {
		t.Fatalf("failed to read session time zone: %v", err)
	}
	if zone != want {
		t.Fatalf("expected session time zone %q, got %q", want, zone)
	}
}

func assertTTSConfigTimestampEpochs(t *testing.T, db *sql.DB, want [4]int64) {
	t.Helper()
	// Compare server-side epoch microseconds independently of Go's timestamp decoding.
	var got [4]int64
	if err := db.QueryRow(`
		SELECT (EXTRACT(EPOCH FROM c.created_at) * 1000000)::bigint,
		       (EXTRACT(EPOCH FROM c.updated_at) * 1000000)::bigint,
		       (EXTRACT(EPOCH FROM v.created_at) * 1000000)::bigint,
		       (EXTRACT(EPOCH FROM v.updated_at) * 1000000)::bigint
		FROM tts_channels c JOIN tts_user_voices v USING (guild_id)
		WHERE c.guild_id = 'guild-tts' AND c.channel_id = 'channel-tts' AND v.user_id = 'user-tts'
	`).Scan(&got[0], &got[1], &got[2], &got[3]); err != nil {
		t.Fatalf("failed to read TTS timestamp epochs: %v", err)
	}
	for i, column := range [...]string{"tts_channels.created_at", "tts_channels.updated_at", "tts_user_voices.created_at", "tts_user_voices.updated_at"} {
		if got[i] != want[i] {
			t.Errorf("%s: expected epoch %dµs, got %dµs", column, want[i], got[i])
		}
	}
}

func assertTTSConfigTimestampColumns(t *testing.T, db *sql.DB, wantType string) {
	t.Helper()
	for _, table := range []string{"tts_channels", "tts_user_voices"} {
		for _, column := range []string{"created_at", "updated_at"} {
			var dataType, columnDefault, nullable string
			if err := db.QueryRow(`
				SELECT data_type, COALESCE(column_default, ''), is_nullable
				FROM information_schema.columns
				WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2
			`, table, column).Scan(&dataType, &columnDefault, &nullable); err != nil {
				t.Fatalf("failed to read column metadata for %s.%s: %v", table, column, err)
			}
			if dataType != wantType || nullable != "YES" {
				t.Errorf("%s.%s: expected nullable %s, got type=%q is_nullable=%q", table, column, wantType, dataType, nullable)
			}
			if wantType == "timestamp with time zone" && columnDefault != "CURRENT_TIMESTAMP" {
				t.Errorf("%s.%s: expected CURRENT_TIMESTAMP default, got %q", table, column, columnDefault)
			}
		}
	}
}

func assertTTSUserVoiceTimestampTrigger(t *testing.T, db *sql.DB) {
	t.Helper()
	assertExactRowCount(t, db, `
		SELECT COUNT(*) FROM pg_trigger
		WHERE tgrelid = 'tts_user_voices'::regclass AND NOT tgisinternal
		  AND tgname = 'update_tts_user_voices_timestamp' AND tgenabled = 'O'
		  AND tgfoid = 'update_tts_user_voices_timestamp()'::regprocedure
	`, 1)
}
