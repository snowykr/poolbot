package database

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestListAllTTSChannelConfigsIncludesDisabledConfigWithoutChannelID(t *testing.T) {
	db := newTestDatabase(t)
	row := &ttsChannelRow{
		guildID:           "guild-1",
		externalBotUserID: stringPtr("external-bot-user-2"),
		chatRoleID:        stringPtr("chat-role-2"),
	}
	insertPostgresTTSChannelConfig(t, db.db, row)

	configs, err := db.ListAllTTSChannelConfigs()
	if err != nil {
		t.Fatalf("ListAllTTSChannelConfigs returned error: %v", err)
	}
	if len(configs) != 1 {
		t.Fatalf("expected one TTS config row, got %d", len(configs))
	}
	assertTTSChannelConfig(t, configs[0], row)

	stored, err := db.GetTTSChannelConfig(row.guildID)
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, row)
}

func TestUpsertTTSConfigFieldsPreserveOtherValues(t *testing.T) {
	db := newTestDatabase(t)

	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})

	if _, err := db.UpsertTTSChannelID("guild-1", "channel-2"); err != nil {
		t.Fatalf("UpsertTTSChannelID returned error: %v", err)
	}
	if _, err := db.UpsertTTSExternalBotUserID("guild-1", "external-bot-user-2"); err != nil {
		t.Fatalf("UpsertTTSExternalBotUserID returned error: %v", err)
	}
	if _, err := db.UpsertTTSChatRoleID("guild-1", "chat-role-2"); err != nil {
		t.Fatalf("UpsertTTSChatRoleID returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-2"),
		externalBotUserID: stringPtr("external-bot-user-2"),
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           true,
	})
	assertExactTTSChannelRowCount(t, db.db, `SELECT COUNT(*) FROM tts_channels WHERE guild_id = 'guild-1'`, 1)
}

func TestUpsertTTSConfigFieldsCreateGuildScopedRow(t *testing.T) {
	db := newNonUTCTTSTestDatabase(t)

	beforeInsert := queryDatabaseClock(t, db.db)
	if _, err := db.UpsertTTSExternalBotUserID("guild-1", "external-bot-user-1"); err != nil {
		t.Fatalf("UpsertTTSExternalBotUserID returned error for empty guild row: %v", err)
	}
	afterInsert := queryDatabaseClock(t, db.db)
	inserted, err := db.GetTTSChannelConfig("guild-1")
	if err != nil || inserted == nil {
		t.Fatalf("expected inserted TTS channel, got channel=%+v err=%v", inserted, err)
	}
	assertTTSTimestampsUTC(t, inserted.CreatedAt, inserted.UpdatedAt)
	assertTimeBetween(t, inserted.CreatedAt, beforeInsert, afterInsert)
	assertTimeBetween(t, inserted.UpdatedAt, beforeInsert, afterInsert)

	// Make a stale updated_at distinguishable from a new write without waiting for the clock.
	if _, err := db.db.Exec(`UPDATE tts_channels SET updated_at = updated_at - interval '1 second' WHERE id = $1`, inserted.ID); err != nil {
		t.Fatalf("failed to age TTS channel updated_at: %v", err)
	}
	beforeUpdate := queryDatabaseClock(t, db.db)
	if _, err := db.UpsertTTSChatRoleID("guild-1", "chat-role-1"); err != nil {
		t.Fatalf("UpsertTTSChatRoleID returned error for existing guild row: %v", err)
	}
	afterUpdate := queryDatabaseClock(t, db.db)

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         nil,
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})
	assertTTSTimestampsUTC(t, stored.CreatedAt, stored.UpdatedAt)
	if stored.ID != inserted.ID || !stored.CreatedAt.Equal(inserted.CreatedAt) {
		t.Fatalf("upsert changed TTS channel identity or created_at: inserted=%+v stored=%+v", inserted, stored)
	}
	assertTimeBetween(t, stored.UpdatedAt, beforeUpdate, afterUpdate)
}

func TestUpsertTTSChannelIDNormalizesBlankChannelIDToNull(t *testing.T) {
	db := newTestDatabase(t)
	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})

	if _, err := db.UpsertTTSChannelID("guild-1", "  \n\t  "); err != nil {
		t.Fatalf("UpsertTTSChannelID returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         nil,
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})

	var rawChannelID sql.NullString
	if err := db.db.QueryRow(`
		SELECT channel_id
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-1").Scan(&rawChannelID); err != nil {
		t.Fatalf("failed to read raw TTS channel row: %v", err)
	}
	if rawChannelID.Valid {
		t.Fatalf("expected blank UpsertTTSChannelID channel_id to persist as NULL, got %q", rawChannelID.String)
	}
}

func TestUpsertTTSExternalBotUserIDTrimsStoredUserID(t *testing.T) {
	db := newTestDatabase(t)
	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:    "guild-1",
		channelID:  stringPtr("channel-1"),
		chatRoleID: stringPtr("chat-role-1"),
		enabled:    true,
	})

	if _, err := db.UpsertTTSExternalBotUserID("guild-1", "  external-bot-user-2  "); err != nil {
		t.Fatalf("UpsertTTSExternalBotUserID returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-2"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})
}

func TestUpsertTTSExternalBotUserIDNormalizesBlankUserIDToNull(t *testing.T) {
	db := newTestDatabase(t)
	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})

	if _, err := db.UpsertTTSExternalBotUserID("guild-1", "  \t  "); err != nil {
		t.Fatalf("UpsertTTSExternalBotUserID returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: nil,
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})

	var rawExternalBotUserID sql.NullString
	if err := db.db.QueryRow(`
		SELECT external_tts_bot_user_id
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-1").Scan(&rawExternalBotUserID); err != nil {
		t.Fatalf("failed to read raw TTS channel row: %v", err)
	}
	if rawExternalBotUserID.Valid {
		t.Fatalf("expected blank UpsertTTSExternalBotUserID external_tts_bot_user_id to persist as NULL, got %q", rawExternalBotUserID.String)
	}
}

func TestUpsertTTSUserVoiceCanonicalizesLegacyAliasOnWrite(t *testing.T) {
	db := newTestDatabase(t)

	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.LegacyVoiceKeyKRDefault); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error: %v", err)
	}

	stored, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error: %v", err)
	}
	if stored == nil {
		t.Fatal("expected stored user voice")
	}
	if stored.VoiceKey != tts.DefaultCanonicalVoiceKey {
		t.Fatalf("expected alias save to read back as %q, got %q", tts.DefaultCanonicalVoiceKey, stored.VoiceKey)
	}

	var rawVoiceKey string
	if err := db.db.QueryRow(`
		SELECT voice_key
		FROM tts_user_voices
		WHERE guild_id = $1 AND user_id = $2
	`, "guild-1", "user-1").Scan(&rawVoiceKey); err != nil {
		t.Fatalf("failed to read raw TTS user voice row: %v", err)
	}
	if rawVoiceKey != tts.DefaultCanonicalVoiceKey {
		t.Fatalf("expected alias save to persist canonical %q, got %q", tts.DefaultCanonicalVoiceKey, rawVoiceKey)
	}
}

func TestUpsertTTSUserVoiceCanonicalizesUnknownVoiceOnWrite(t *testing.T) {
	db := newTestDatabase(t)

	if err := db.UpsertTTSUserVoice("guild-1", "user-1", "kr-custom"); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error: %v", err)
	}

	var rawVoiceKey string
	if err := db.db.QueryRow(`
		SELECT voice_key
		FROM tts_user_voices
		WHERE guild_id = $1 AND user_id = $2
	`, "guild-1", "user-1").Scan(&rawVoiceKey); err != nil {
		t.Fatalf("failed to read raw TTS user voice row: %v", err)
	}
	if rawVoiceKey != tts.DefaultCanonicalVoiceKey {
		t.Fatalf("expected unknown save to persist canonical %q, got %q", tts.DefaultCanonicalVoiceKey, rawVoiceKey)
	}
}

func TestUpsertTTSUserVoiceKeepsSeparateVoicesPerUser(t *testing.T) {
	db := newTestDatabase(t)

	if err := db.UpsertTTSUserVoice("guild-1", "user-a", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for user-a: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-b", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for user-b: %v", err)
	}

	storedA, err := db.GetTTSUserVoice("guild-1", "user-a")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error for user-a: %v", err)
	}
	storedB, err := db.GetTTSUserVoice("guild-1", "user-b")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error for user-b: %v", err)
	}
	if storedA == nil || storedB == nil {
		t.Fatalf("expected both stored voices, got user-a=%+v user-b=%+v", storedA, storedB)
	}
	if storedA.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected user-a voice %q, got %q", tts.VoiceKeyEdgeFemale, storedA.VoiceKey)
	}
	if storedB.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected user-b voice %q, got %q", tts.VoiceKeyEdgeMale, storedB.VoiceKey)
	}
}

func TestUpsertTTSUserVoiceTimestampsUnderNonUTCSession(t *testing.T) {
	db := newNonUTCTTSTestDatabase(t)

	beforeInsert := queryDatabaseClock(t, db.db)
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for insert: %v", err)
	}
	afterInsert := queryDatabaseClock(t, db.db)
	inserted, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil || inserted == nil {
		t.Fatalf("expected inserted TTS user voice, got voice=%+v err=%v", inserted, err)
	}
	assertTTSTimestampsUTC(t, inserted.CreatedAt, inserted.UpdatedAt)
	assertTimeBetween(t, inserted.CreatedAt, beforeInsert, afterInsert)
	assertTimeBetween(t, inserted.UpdatedAt, beforeInsert, afterInsert)

	beforeUpdate := queryDatabaseClock(t, db.db)
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for existing voice: %v", err)
	}
	afterUpdate := queryDatabaseClock(t, db.db)
	stored, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil || stored == nil || stored.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected updated TTS user voice, got voice=%+v err=%v", stored, err)
	}
	assertTTSTimestampsUTC(t, stored.CreatedAt, stored.UpdatedAt)
	if stored.ID != inserted.ID || !stored.CreatedAt.Equal(inserted.CreatedAt) {
		t.Fatalf("upsert changed TTS user voice identity or created_at: inserted=%+v stored=%+v", inserted, stored)
	}
	assertTimeBetween(t, stored.UpdatedAt, beforeUpdate, afterUpdate)
}

func newNonUTCTTSTestDatabase(t *testing.T) *Database {
	t.Helper()
	db := newMigratedTestDatabase(t).connect(t, seoulSessionTimeZone)
	var timezone string
	if err := db.db.QueryRow(`SHOW TimeZone`).Scan(&timezone); err != nil || timezone != "Asia/Seoul" {
		t.Fatalf("expected Asia/Seoul PostgreSQL session, got %q err=%v", timezone, err)
	}
	return db
}

func assertTTSTimestampsUTC(t *testing.T, createdAt, updatedAt time.Time) {
	t.Helper()
	if createdAt.Location() != time.UTC || updatedAt.Location() != time.UTC {
		t.Fatalf("expected created_at and updated_at in UTC, got %s and %s", createdAt, updatedAt)
	}
}

func TestGetTTSUserVoiceNormalizesLegacyAndInvalidStoredValues(t *testing.T) {
	t.Run("legacy alias", func(t *testing.T) {
		db := newTestDatabase(t)
		if _, err := db.db.Exec(`
			INSERT INTO tts_user_voices (guild_id, user_id, voice_key)
			VALUES ($1, $2, $3)
		`, "guild-1", "user-1", tts.LegacyVoiceKeyKRDefault); err != nil {
			t.Fatalf("failed to seed legacy TTS user voice: %v", err)
		}

		stored, err := db.GetTTSUserVoice("guild-1", "user-1")
		if err != nil {
			t.Fatalf("GetTTSUserVoice returned error: %v", err)
		}
		if stored == nil {
			t.Fatal("expected stored user voice")
		}
		if stored.VoiceKey != tts.DefaultCanonicalVoiceKey {
			t.Fatalf("expected legacy stored voice to normalize to %q, got %q", tts.DefaultCanonicalVoiceKey, stored.VoiceKey)
		}
	})

	t.Run("invalid value", func(t *testing.T) {
		db := newTestDatabase(t)
		if _, err := db.db.Exec(`
			INSERT INTO tts_user_voices (guild_id, user_id, voice_key)
			VALUES ($1, $2, $3)
		`, "guild-1", "user-1", "kr-custom"); err != nil {
			t.Fatalf("failed to seed invalid TTS user voice: %v", err)
		}

		stored, err := db.GetTTSUserVoice("guild-1", "user-1")
		if err != nil {
			t.Fatalf("GetTTSUserVoice returned error: %v", err)
		}
		if stored == nil {
			t.Fatal("expected stored user voice")
		}
		if stored.VoiceKey != tts.DefaultCanonicalVoiceKey {
			t.Fatalf("expected invalid stored voice to normalize to %q, got %q", tts.DefaultCanonicalVoiceKey, stored.VoiceKey)
		}
	})
}

func TestUpsertTTSChatRoleIDTrimsStoredRoleID(t *testing.T) {
	db := newTestDatabase(t)
	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		enabled:           true,
	})

	if _, err := db.UpsertTTSChatRoleID("guild-1", "  chat-role-2  "); err != nil {
		t.Fatalf("UpsertTTSChatRoleID returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           true,
	})
}

func TestUpsertTTSChatRoleIDNormalizesBlankRoleIDToNull(t *testing.T) {
	db := newTestDatabase(t)
	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})

	if _, err := db.UpsertTTSChatRoleID("guild-1", "  \t  "); err != nil {
		t.Fatalf("UpsertTTSChatRoleID returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        nil,
		enabled:           true,
	})

	var rawChatRoleID sql.NullString
	if err := db.db.QueryRow(`
		SELECT chat_role_id
		FROM tts_channels
		WHERE guild_id = $1
	`, "guild-1").Scan(&rawChatRoleID); err != nil {
		t.Fatalf("failed to read raw TTS channel row: %v", err)
	}
	if rawChatRoleID.Valid {
		t.Fatalf("expected blank UpsertTTSChatRoleID chat_role_id to persist as NULL, got %q", rawChatRoleID.String)
	}
}

func TestGetTTSChannelConfigReturnsGuildScopedRow(t *testing.T) {
	db := newTestDatabase(t)

	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})
	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-2",
		channelID:         stringPtr("channel-2"),
		externalBotUserID: nil,
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           false,
	})

	stored, err := db.GetTTSChannelConfig("guild-2")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-2",
		channelID:         stringPtr("channel-2"),
		externalBotUserID: nil,
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           false,
	})

	missing, err := db.GetTTSChannelConfig("missing-guild")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error for missing guild: %v", err)
	}
	if missing != nil {
		t.Fatalf("expected missing guild to return nil config, got %+v", missing)
	}
}

func TestUpsertTTSRoleGrantUpdatesExistingGrantState(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}
	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error for initial grant: %v", err)
	}

	beforeUpdate, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error before existing-grant upsert: %v", err)
	}
	if len(beforeUpdate) != 1 {
		t.Fatalf("expected one TTS role grant before existing-grant upsert, got %d", len(beforeUpdate))
	}

	grant.State = models.TTSRoleGrantStateTracked
	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error while updating existing grant state: %v", err)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected exactly one TTS role grant after existing-grant upsert, got %d", len(grants))
	}
	if grants[0].GuildID != grant.GuildID || grants[0].UserID != grant.UserID || grants[0].RoleID != grant.RoleID {
		t.Fatalf("expected tracked grant %+v, got %+v", grant, grants[0])
	}
	if grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected existing-grant upsert to persist tracked state, got %+v", grants[0])
	}

	assertExactTTSRoleGrantRowCount(t, db.db, `SELECT COUNT(*) FROM tts_role_grants WHERE guild_id = 'guild-1'`, 1)
}

func TestListAllTTSRoleGrantGuildIDs(t *testing.T) {
	db := newTestDatabase(t)

	insertPostgresTTSRoleGrant(t, db.db, &models.TTSRoleGrant{GuildID: "guild-2", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStateTracked})
	insertPostgresTTSRoleGrant(t, db.db, &models.TTSRoleGrant{GuildID: "guild-1", UserID: "user-2", RoleID: "role-1", State: models.TTSRoleGrantStatePending})
	insertPostgresTTSRoleGrant(t, db.db, &models.TTSRoleGrant{GuildID: "guild-1", UserID: "user-3", RoleID: "role-2", State: models.TTSRoleGrantStateTracked})

	guildIDs, err := db.ListAllTTSRoleGrantGuildIDs()
	if err != nil {
		t.Fatalf("ListAllTTSRoleGrantGuildIDs returned error: %v", err)
	}
	if len(guildIDs) != 2 || guildIDs[0] != "guild-1" || guildIDs[1] != "guild-2" {
		t.Fatalf("expected sorted distinct grant guild IDs, got %v", guildIDs)
	}
}

func TestListAllTTSRoleGrantRecoveryGuildIDs(t *testing.T) {
	db := newTestDatabase(t)
	for _, recovery := range []*models.TTSRoleGrantRecovery{
		{GuildID: "guild-2", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending},
		{GuildID: "guild-1", UserID: "user-2", RoleID: "role-1", State: models.TTSRoleGrantStateAppliedUnconfirmed},
		{GuildID: "guild-2", UserID: "user-3", RoleID: "role-2", State: models.TTSRoleGrantStatePending},
	} {
		if err := db.UpsertTTSRoleGrantRecovery(recovery); err != nil {
			t.Fatalf("UpsertTTSRoleGrantRecovery returned error: %v", err)
		}
	}

	guildIDs, err := db.ListAllTTSRoleGrantRecoveryGuildIDs()
	if err != nil {
		t.Fatalf("ListAllTTSRoleGrantRecoveryGuildIDs returned error: %v", err)
	}
	if len(guildIDs) != 2 || guildIDs[0] != "guild-1" || guildIDs[1] != "guild-2" {
		t.Fatalf("expected sorted distinct recovery guild IDs, got %v", guildIDs)
	}
}

func TestListAllTTSRoleGrantReceiptGuildIDs(t *testing.T) {
	db := newTestDatabase(t)
	for _, receipt := range []*models.TTSRoleGrantReceipt{
		{GuildID: "guild-2", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending},
		{GuildID: "guild-1", UserID: "user-2", RoleID: "role-1", State: models.TTSRoleGrantStateAppliedUnconfirmed},
		{GuildID: "guild-2", UserID: "user-3", RoleID: "role-2", State: models.TTSRoleGrantStatePending},
	} {
		if err := db.UpsertTTSRoleGrantReceipt(receipt); err != nil {
			t.Fatalf("UpsertTTSRoleGrantReceipt returned error: %v", err)
		}
	}

	guildIDs, err := db.ListAllTTSRoleGrantReceiptGuildIDs()
	if err != nil {
		t.Fatalf("ListAllTTSRoleGrantReceiptGuildIDs returned error: %v", err)
	}
	if len(guildIDs) != 2 || guildIDs[0] != "guild-1" || guildIDs[1] != "guild-2" {
		t.Fatalf("expected sorted distinct receipt guild IDs, got %v", guildIDs)
	}
}

func TestDeleteTTSRoleGrant(t *testing.T) {
	db := newTestDatabase(t)

	insertPostgresTTSRoleGrant(t, db.db, &models.TTSRoleGrant{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1"})
	insertPostgresTTSRoleGrant(t, db.db, &models.TTSRoleGrant{GuildID: "guild-1", UserID: "user-1", RoleID: "role-2"})
	insertPostgresTTSRoleGrant(t, db.db, &models.TTSRoleGrant{GuildID: "guild-2", UserID: "user-1", RoleID: "role-1"})

	if err := db.DeleteTTSRoleGrant("guild-1", "user-1", "role-1"); err != nil {
		t.Fatalf("DeleteTTSRoleGrant returned error: %v", err)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected one remaining guild-1 tracked grant, got %d", len(grants))
	}
	if grants[0].RoleID != "role-2" {
		t.Fatalf("expected guild-1 role-2 grant to remain, got %+v", grants[0])
	}

	assertExactTTSRoleGrantRowCount(t, db.db, `SELECT COUNT(*) FROM tts_role_grants WHERE guild_id = 'guild-1' AND user_id = 'user-1' AND role_id = 'role-1'`, 0)
	assertExactTTSRoleGrantRowCount(t, db.db, `SELECT COUNT(*) FROM tts_role_grants WHERE guild_id = 'guild-1' AND user_id = 'user-1' AND role_id = 'role-2'`, 1)
	assertExactTTSRoleGrantRowCount(t, db.db, `SELECT COUNT(*) FROM tts_role_grants WHERE guild_id = 'guild-2' AND user_id = 'user-1' AND role_id = 'role-1'`, 1)
}

func TestUpsertTTSRoleGrantTrimsWhitespaceFromState(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{
		GuildID: "guild-1",
		UserID:  "user-1",
		RoleID:  "role-1",
		State:   "  tracked  ",
	}

	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error: %v", err)
	}

	if grant.State != "tracked" {
		t.Fatalf("expected grant.State to be 'tracked', got %q", grant.State)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected 1 grant, got %d", len(grants))
	}
	if grants[0].State != "tracked" {
		t.Fatalf("expected database state to be 'tracked', got %q", grants[0].State)
	}
}

func TestUpsertTTSRoleGrantNormalizesWhitespaceOnlyToDefault(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{
		GuildID: "guild-1",
		UserID:  "user-1",
		RoleID:  "role-1",
		State:   "   \t\n  ",
	}

	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error: %v", err)
	}

	if grant.State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected grant.State to be %q, got %q", models.TTSRoleGrantStateTracked, grant.State)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected 1 grant, got %d", len(grants))
	}
	if grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected database state to be %q, got %q", models.TTSRoleGrantStateTracked, grants[0].State)
	}
}

func TestUpsertTTSRoleGrantPreservesPendingStateWithWhitespace(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{
		GuildID: "guild-1",
		UserID:  "user-1",
		RoleID:  "role-1",
		State:   "  pending  ",
	}

	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error: %v", err)
	}

	if grant.State != "pending" {
		t.Fatalf("expected grant.State to be 'pending', got %q", grant.State)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected 1 grant, got %d", len(grants))
	}
	if grants[0].State != models.TTSRoleGrantStatePending {
		t.Fatalf("expected database state to be %q, got %q", models.TTSRoleGrantStatePending, grants[0].State)
	}
}

func TestUpsertTTSRoleGrantPreservesUnconfirmedStateWithWhitespace(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{
		GuildID: "guild-1",
		UserID:  "user-1",
		RoleID:  "role-1",
		State:   "  unconfirmed  ",
	}

	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error: %v", err)
	}

	if grant.State != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected grant.State to be %q, got %q", models.TTSRoleGrantStateUnconfirmed, grant.State)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected 1 grant, got %d", len(grants))
	}
	if grants[0].State != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected database state to be %q, got %q", models.TTSRoleGrantStateUnconfirmed, grants[0].State)
	}
}

func TestUpsertTTSRoleGrantAcceptsAppliedUnconfirmedState(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{
		GuildID: "guild-1",
		UserID:  "user-1",
		RoleID:  "role-1",
		State:   models.TTSRoleGrantStateAppliedUnconfirmed,
	}

	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error: %v", err)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected 1 grant, got %d", len(grants))
	}
	if grants[0].State != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected database state to be %q, got %q", models.TTSRoleGrantStateAppliedUnconfirmed, grants[0].State)
	}
}

func TestUpsertTTSRoleGrantAcceptsIntentOnlyState(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{
		GuildID: "guild-1",
		UserID:  "user-1",
		RoleID:  "role-1",
		State:   models.TTSRoleGrantStateIntentOnly,
	}

	if err := db.UpsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("UpsertTTSRoleGrant returned error: %v", err)
	}

	grants, err := db.ListTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", err)
	}
	if len(grants) != 1 {
		t.Fatalf("expected 1 grant, got %d", len(grants))
	}
	if grants[0].State != models.TTSRoleGrantStateIntentOnly {
		t.Fatalf("expected database state to be %q, got %q", models.TTSRoleGrantStateIntentOnly, grants[0].State)
	}
}

func TestUpsertTTSRoleGrantRecoveryAcceptsPendingState(t *testing.T) {
	db := newTestDatabase(t)
	recovery := &models.TTSRoleGrantRecovery{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}
	if err := db.UpsertTTSRoleGrantRecovery(recovery); err != nil {
		t.Fatalf("UpsertTTSRoleGrantRecovery returned error: %v", err)
	}
	recoveries, err := db.ListTTSRoleGrantRecoveries("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantRecoveries returned error: %v", err)
	}
	if len(recoveries) != 1 || recoveries[0].State != models.TTSRoleGrantStatePending {
		t.Fatalf("expected one pending recovery row, got %+v", recoveries)
	}
}

func TestUpsertTTSRoleGrantRecoveryAcceptsAppliedUnconfirmedState(t *testing.T) {
	db := newTestDatabase(t)
	recovery := &models.TTSRoleGrantRecovery{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStateAppliedUnconfirmed}
	if err := db.UpsertTTSRoleGrantRecovery(recovery); err != nil {
		t.Fatalf("UpsertTTSRoleGrantRecovery returned error: %v", err)
	}
	recoveries, err := db.ListTTSRoleGrantRecoveries("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantRecoveries returned error: %v", err)
	}
	if len(recoveries) != 1 || recoveries[0].State != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected one applied_unconfirmed recovery row, got %+v", recoveries)
	}
}

func TestUpsertTTSRoleGrantRecoveryUpdatesUpdatedAtOnConflict(t *testing.T) {
	db := newTestDatabase(t)
	recovery := &models.TTSRoleGrantRecovery{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}
	if err := db.UpsertTTSRoleGrantRecovery(recovery); err != nil {
		t.Fatalf("UpsertTTSRoleGrantRecovery returned error: %v", err)
	}
	recoveries, err := db.ListTTSRoleGrantRecoveries("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantRecoveries returned error: %v", err)
	}
	if len(recoveries) != 1 {
		t.Fatalf("expected one recovery row after first upsert, got %+v", recoveries)
	}
	createdAt := recoveries[0].CreatedAt
	updatedAt := recoveries[0].UpdatedAt

	time.Sleep(10 * time.Millisecond)
	if err := db.UpsertTTSRoleGrantRecovery(recovery); err != nil {
		t.Fatalf("second UpsertTTSRoleGrantRecovery returned error: %v", err)
	}
	recoveries, err = db.ListTTSRoleGrantRecoveries("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantRecoveries after second upsert returned error: %v", err)
	}
	if len(recoveries) != 1 {
		t.Fatalf("expected one recovery row after second upsert, got %+v", recoveries)
	}
	if !recoveries[0].CreatedAt.Equal(createdAt) {
		t.Fatalf("expected recovery created_at to remain %s, got %s", createdAt, recoveries[0].CreatedAt)
	}
	if !recoveries[0].UpdatedAt.After(updatedAt) {
		t.Fatalf("expected recovery updated_at to advance after conflict update, before=%s after=%s", updatedAt, recoveries[0].UpdatedAt)
	}
}

func TestUpsertTTSRoleGrantReceiptAcceptsPendingState(t *testing.T) {
	db := newTestDatabase(t)
	receipt := &models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}
	if err := db.UpsertTTSRoleGrantReceipt(receipt); err != nil {
		t.Fatalf("UpsertTTSRoleGrantReceipt returned error: %v", err)
	}
	receipts, err := db.ListTTSRoleGrantReceipts("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantReceipts returned error: %v", err)
	}
	if len(receipts) != 1 || receipts[0].State != models.TTSRoleGrantStatePending {
		t.Fatalf("expected one pending receipt row, got %+v", receipts)
	}
}

func TestUpsertTTSRoleGrantReceiptAcceptsAppliedUnconfirmedState(t *testing.T) {
	db := newTestDatabase(t)
	receipt := &models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStateAppliedUnconfirmed}
	if err := db.UpsertTTSRoleGrantReceipt(receipt); err != nil {
		t.Fatalf("UpsertTTSRoleGrantReceipt returned error: %v", err)
	}
	receipts, err := db.ListTTSRoleGrantReceipts("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantReceipts returned error: %v", err)
	}
	if len(receipts) != 1 || receipts[0].State != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected one applied_unconfirmed receipt row, got %+v", receipts)
	}
}

func TestUpsertTTSRoleGrantReceiptUpdatesUpdatedAtOnConflict(t *testing.T) {
	db := newTestDatabase(t)
	receipt := &models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}
	if err := db.UpsertTTSRoleGrantReceipt(receipt); err != nil {
		t.Fatalf("UpsertTTSRoleGrantReceipt returned error: %v", err)
	}
	receipts, err := db.ListTTSRoleGrantReceipts("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantReceipts returned error: %v", err)
	}
	if len(receipts) != 1 {
		t.Fatalf("expected one receipt row after first upsert, got %+v", receipts)
	}
	createdAt := receipts[0].CreatedAt
	updatedAt := receipts[0].UpdatedAt

	time.Sleep(10 * time.Millisecond)
	if err := db.UpsertTTSRoleGrantReceipt(receipt); err != nil {
		t.Fatalf("second UpsertTTSRoleGrantReceipt returned error: %v", err)
	}
	receipts, err = db.ListTTSRoleGrantReceipts("guild-1")
	if err != nil {
		t.Fatalf("ListTTSRoleGrantReceipts after second upsert returned error: %v", err)
	}
	if len(receipts) != 1 {
		t.Fatalf("expected one receipt row after second upsert, got %+v", receipts)
	}
	if !receipts[0].CreatedAt.Equal(createdAt) {
		t.Fatalf("expected receipt created_at to remain %s, got %s", createdAt, receipts[0].CreatedAt)
	}
	if !receipts[0].UpdatedAt.After(updatedAt) {
		t.Fatalf("expected receipt updated_at to advance after conflict update, before=%s after=%s", updatedAt, receipts[0].UpdatedAt)
	}
}

func TestUpsertTTSRoleGrantRejectsInvalidState(t *testing.T) {
	db := newTestDatabase(t)

	grant := &models.TTSRoleGrant{
		GuildID: "guild-1",
		UserID:  "user-1",
		RoleID:  "role-1",
		State:   "  invalid  ",
	}

	err := db.UpsertTTSRoleGrant(grant)
	if err == nil {
		t.Fatal("expected UpsertTTSRoleGrant to reject invalid state")
	}
	if !strings.Contains(err.Error(), `invalid tts role grant state "invalid"`) {
		t.Fatalf("expected clear invalid-state error, got %v", err)
	}

	grants, listErr := db.ListTTSRoleGrants("guild-1")
	if listErr != nil {
		t.Fatalf("ListTTSRoleGrants returned error: %v", listErr)
	}
	if len(grants) != 0 {
		t.Fatalf("expected invalid-state upsert to persist no rows, got %+v", grants)
	}
}
