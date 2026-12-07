package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestReplaceTTSChannelConfig(t *testing.T) {
	db := newTestDatabase(t)

	initial := &models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-1"),
		ExternalBotUserID: stringPtr("external-bot-user-1"),
		ChatRoleID:        nil,
		Enabled:           true,
	}
	if _, err := db.ReplaceTTSChannelConfig(initial); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for initial config: %v", err)
	}

	updated := &models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         nil,
		ExternalBotUserID: stringPtr("external-bot-user-2"),
		ChatRoleID:        stringPtr("chat-role-2"),
		Enabled:           false,
	}
	if _, err := db.ReplaceTTSChannelConfig(updated); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for updated config: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         nil,
		externalBotUserID: stringPtr("external-bot-user-2"),
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           false,
	})

	configs, err := db.ListAllTTSChannelConfigs()
	if err != nil {
		t.Fatalf("ListAllTTSChannelConfigs returned error: %v", err)
	}
	if len(configs) != 1 {
		t.Fatalf("expected one TTS config row after replace, got %d", len(configs))
	}
	assertTTSChannelConfig(t, configs[0], &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         nil,
		externalBotUserID: stringPtr("external-bot-user-2"),
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           false,
	})

	assertExactTTSChannelRowCount(t, db.db, `SELECT COUNT(*) FROM tts_channels`, 1)
}

func TestDeleteTTSChannelConfigRemovesOnlyGuildScopedRow(t *testing.T) {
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
		externalBotUserID: stringPtr("external-bot-user-2"),
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           false,
	})

	if err := db.DeleteTTSChannelConfig("guild-1"); err != nil {
		t.Fatalf("DeleteTTSChannelConfig returned error: %v", err)
	}

	deleted, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error for deleted guild: %v", err)
	}
	if deleted != nil {
		t.Fatalf("expected deleted guild config to be nil, got %+v", deleted)
	}
	remaining, err := db.GetTTSChannelConfig("guild-2")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error for remaining guild: %v", err)
	}
	assertTTSChannelConfig(t, remaining, &ttsChannelRow{
		guildID:           "guild-2",
		channelID:         stringPtr("channel-2"),
		externalBotUserID: stringPtr("external-bot-user-2"),
		chatRoleID:        stringPtr("chat-role-2"),
		enabled:           false,
	})
	assertExactTTSChannelRowCount(t, db.db, `SELECT COUNT(*) FROM tts_channels`, 1)
}

func TestDeleteTTSChannelConfigMissingGuildIsNoop(t *testing.T) {
	db := newTestDatabase(t)

	if err := db.DeleteTTSChannelConfig("missing-guild"); err != nil {
		t.Fatalf("DeleteTTSChannelConfig returned error for missing guild: %v", err)
	}

	assertExactTTSChannelRowCount(t, db.db, `SELECT COUNT(*) FROM tts_channels`, 0)
}

func TestRestoreTTSChannelConfigRestoresExactGenerationAndTimestamps(t *testing.T) {
	db := newTestDatabase(t)
	createdAt := time.Date(2026, time.April, 1, 12, 0, 0, 0, time.UTC)
	updatedAt := createdAt.Add(10 * time.Minute)

	if _, err := db.db.Exec(`
		INSERT INTO tts_channels (
			guild_id,
			channel_id,
			external_tts_bot_user_id,
			chat_role_id,
			config_generation,
			enabled,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, "guild-1", "channel-before", "bot-before", "chat-role-before", int64(12), false, createdAt, updatedAt); err != nil {
		t.Fatalf("failed to seed TTS channel snapshot: %v", err)
	}

	snapshot, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error for snapshot: %v", err)
	}
	if snapshot == nil {
		t.Fatal("expected seeded TTS channel snapshot")
	}

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("probe-channel"),
		ExternalBotUserID: stringPtr("probe-bot"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for probe mutation: %v", err)
	}

	if err := db.RestoreTTSChannelConfig(snapshot); err != nil {
		t.Fatalf("RestoreTTSChannelConfig returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error after restore: %v", err)
	}
	if stored == nil {
		t.Fatal("expected restored TTS channel config")
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		chatRoleID:        stringPtr("chat-role-before"),
		enabled:           false,
	})
	if stored.ConfigGeneration != 12 {
		t.Fatalf("expected restored config_generation 12, got %d", stored.ConfigGeneration)
	}
	if !stored.CreatedAt.Equal(createdAt) {
		t.Fatalf("expected restored created_at %s, got %s", createdAt, stored.CreatedAt)
	}
	if !stored.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("expected restored updated_at %s, got %s", updatedAt, stored.UpdatedAt)
	}
}

func TestUpsertTTSConfigFieldsPreserveOtherValues(t *testing.T) {
	db := newTestDatabase(t)

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-1"),
		ExternalBotUserID: stringPtr("external-bot-user-1"),
		ChatRoleID:        stringPtr("chat-role-1"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for seed config: %v", err)
	}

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
	db := newTestDatabase(t)

	if _, err := db.UpsertTTSExternalBotUserID("guild-1", "external-bot-user-1"); err != nil {
		t.Fatalf("UpsertTTSExternalBotUserID returned error for empty guild row: %v", err)
	}
	if _, err := db.UpsertTTSChatRoleID("guild-1", "chat-role-1"); err != nil {
		t.Fatalf("UpsertTTSChatRoleID returned error for existing guild row: %v", err)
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
}

func TestReplaceTTSChannelConfigTrimsStoredIDs(t *testing.T) {
	db := newTestDatabase(t)

	_, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-1"),
		ExternalBotUserID: stringPtr("  external-bot-user-1  "),
		ChatRoleID:        stringPtr("  chat-role-1  "),
		Enabled:           true,
	})
	if err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error: %v", err)
	}

	stored, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	assertTTSChannelConfig(t, stored, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-1"),
		externalBotUserID: stringPtr("external-bot-user-1"),
		chatRoleID:        stringPtr("chat-role-1"),
		enabled:           true,
	})
}

func TestReplaceTTSChannelConfigNormalizesBlankChannelIDToNull(t *testing.T) {
	db := newTestDatabase(t)

	_, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("  \t  "),
		ExternalBotUserID: stringPtr("external-bot-user-1"),
		ChatRoleID:        stringPtr("chat-role-1"),
		Enabled:           true,
	})
	if err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error: %v", err)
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
		t.Fatalf("expected blank ReplaceTTSChannelConfig channel_id to persist as NULL, got %q", rawChannelID.String)
	}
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

func TestRestoreTTSUserVoiceRestoresExactVoiceRow(t *testing.T) {
	db := newTestDatabase(t)
	createdAt := time.Date(2026, time.April, 2, 9, 0, 0, 0, time.UTC)
	updatedAt := createdAt.Add(15 * time.Minute)

	if _, err := db.db.Exec(`
		INSERT INTO tts_user_voices (id, guild_id, user_id, voice_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, int64(44), "guild-1", "user-1", tts.VoiceKeyEdgeMale, createdAt, updatedAt); err != nil {
		t.Fatalf("failed to seed TTS user voice snapshot: %v", err)
	}

	snapshot, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error for snapshot: %v", err)
	}
	if snapshot == nil {
		t.Fatal("expected seeded TTS user voice snapshot")
	}

	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for probe mutation: %v", err)
	}

	if err := db.RestoreTTSUserVoice(snapshot); err != nil {
		t.Fatalf("RestoreTTSUserVoice returned error: %v", err)
	}

	stored, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error after restore: %v", err)
	}
	if stored == nil {
		t.Fatal("expected restored TTS user voice")
	}
	if stored.ID != 44 {
		t.Fatalf("expected restored id 44, got %d", stored.ID)
	}
	if stored.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected restored voice %q, got %q", tts.VoiceKeyEdgeMale, stored.VoiceKey)
	}
	if !stored.CreatedAt.Equal(createdAt) {
		t.Fatalf("expected restored created_at %s, got %s", createdAt, stored.CreatedAt)
	}
	if !stored.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("expected restored updated_at %s, got %s", updatedAt, stored.UpdatedAt)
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

func TestUpsertMusicChannelIDCreatesGuildScopedRow(t *testing.T) {
	db := newTestDatabase(t)

	stored, err := db.UpsertMusicChannelID("guild-1", " music-channel-1 ")
	if err != nil {
		t.Fatalf("UpsertMusicChannelID returned error: %v", err)
	}
	if stored.GuildID != "guild-1" || stored.ChannelID == nil || *stored.ChannelID != "music-channel-1" {
		t.Fatalf("unexpected stored music channel: %+v", stored)
	}
	if stored.ConfigGeneration != 1 || !stored.Enabled {
		t.Fatalf("unexpected stored music channel metadata: %+v", stored)
	}

	loaded, err := db.GetMusicChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetMusicChannelConfig returned error: %v", err)
	}
	if loaded == nil || loaded.ChannelID == nil || *loaded.ChannelID != "music-channel-1" {
		t.Fatalf("unexpected loaded music channel: %+v", loaded)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	loaded, err = db.GetMusicChannelConfigContext(ctx, "guild-1")
	if loaded != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup returned config=%+v, error=%v; want nil and context.Canceled", loaded, err)
	}
}

func TestUpsertMusicChannelIDIncrementsGenerationOnlyWhenChanged(t *testing.T) {
	db := newTestDatabase(t)

	first, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("first UpsertMusicChannelID returned error: %v", err)
	}
	same, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("same UpsertMusicChannelID returned error: %v", err)
	}
	changed, err := db.UpsertMusicChannelID("guild-1", "music-channel-2")
	if err != nil {
		t.Fatalf("changed UpsertMusicChannelID returned error: %v", err)
	}

	if same.ConfigGeneration != first.ConfigGeneration {
		t.Fatalf("same channel generation = %d, want %d", same.ConfigGeneration, first.ConfigGeneration)
	}
	if changed.ConfigGeneration != first.ConfigGeneration+1 {
		t.Fatalf("changed channel generation = %d, want %d", changed.ConfigGeneration, first.ConfigGeneration+1)
	}
}

func TestMusicPanelMessageIDCASAndChannelChange(t *testing.T) {
	db := newTestDatabase(t)

	stored, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("UpsertMusicChannelID returned error: %v", err)
	}
	panelMessageID := "panel-message-1"
	swapped, err := db.CompareAndSwapMusicPanelMessageID("guild-1", "music-channel-1", stored.ConfigGeneration, nil, &panelMessageID, nil)
	if err != nil {
		t.Fatalf("CompareAndSwapMusicPanelMessageID returned error: %v", err)
	}
	if !swapped {
		t.Fatal("expected initial panel message CAS to succeed")
	}

	loaded, err := db.GetMusicChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetMusicChannelConfig returned error: %v", err)
	}
	if loaded.PanelMessageID == nil || *loaded.PanelMessageID != panelMessageID {
		t.Fatalf("loaded panel message ID = %v, want %q", loaded.PanelMessageID, panelMessageID)
	}

	same, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("same-channel UpsertMusicChannelID returned error: %v", err)
	}
	if same.ConfigGeneration != stored.ConfigGeneration {
		t.Fatalf("same-channel generation = %d, want %d", same.ConfigGeneration, stored.ConfigGeneration)
	}
	if same.PanelMessageID == nil || *same.PanelMessageID != panelMessageID {
		t.Fatalf("same-channel panel message ID = %v, want %q", same.PanelMessageID, panelMessageID)
	}

	newPanelMessageID := "panel-message-2"
	staleExpected := "different-panel"
	swapped, err = db.CompareAndSwapMusicPanelMessageID("guild-1", "music-channel-1", stored.ConfigGeneration, &staleExpected, &newPanelMessageID, nil)
	if err != nil {
		t.Fatalf("stale CompareAndSwapMusicPanelMessageID returned error: %v", err)
	}
	if swapped {
		t.Fatal("expected stale panel message CAS to fail")
	}
	loaded, err = db.GetMusicChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetMusicChannelConfig after stale CAS returned error: %v", err)
	}
	if loaded.PanelMessageID == nil || *loaded.PanelMessageID != panelMessageID {
		t.Fatalf("stale CAS changed panel message ID to %v", loaded.PanelMessageID)
	}

	changed, err := db.UpsertMusicChannelID("guild-1", "music-channel-2")
	if err != nil {
		t.Fatalf("changed-channel UpsertMusicChannelID returned error: %v", err)
	}
	if changed.PanelMessageID != nil {
		t.Fatalf("changed channel preserved stale panel message ID: %v", *changed.PanelMessageID)
	}
	if changed.ConfigGeneration != stored.ConfigGeneration+1 {
		t.Fatalf("changed-channel generation = %d, want %d", changed.ConfigGeneration, stored.ConfigGeneration+1)
	}
}

func TestListAllMusicChannelConfigsReturnsEnabledConfiguredRows(t *testing.T) {
	db := newTestDatabase(t)

	if _, err := db.UpsertMusicChannelID("guild-enabled", "music-channel-1"); err != nil {
		t.Fatalf("failed to insert enabled music channel: %v", err)
	}
	if _, err := db.UpsertMusicChannelID("guild-disabled", "music-channel-2"); err != nil {
		t.Fatalf("failed to insert disabled candidate music channel: %v", err)
	}
	if _, err := db.DB().Exec(`UPDATE music_channels SET enabled = FALSE WHERE guild_id = $1`, "guild-disabled"); err != nil {
		t.Fatalf("failed to disable music channel: %v", err)
	}
	if _, err := db.DB().Exec(`INSERT INTO music_channels (guild_id, channel_id, enabled) VALUES ($1, NULL, TRUE)`, "guild-empty"); err != nil {
		t.Fatalf("failed to insert empty music channel config: %v", err)
	}

	configs, err := db.ListAllMusicChannelConfigs()
	if err != nil {
		t.Fatalf("ListAllMusicChannelConfigs returned error: %v", err)
	}
	if len(configs) != 1 {
		t.Fatalf("expected one enabled configured music channel, got %d: %+v", len(configs), configs)
	}
	if configs[0].GuildID != "guild-enabled" || configs[0].ChannelID == nil || *configs[0].ChannelID != "music-channel-1" {
		t.Fatalf("unexpected listed music channel: %+v", configs[0])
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
