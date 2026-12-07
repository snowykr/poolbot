package database

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

var (
	repositoryHarnessOnce    sync.Once
	repositoryHarness        *repositoryTestHarness
	repositoryHarnessErr     error
	repositoryHarnessCleanup func()
)

func stringPtr(value string) *string {
	return &value
}

func timePtr(value time.Time) *time.Time {
	return &value
}

func stringPtrsEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return *a == *b
}

func timePtrsEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.Equal(*b)
}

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

func TestNullableStringPtrTreatsBlankStringsAsNil(t *testing.T) {
	t.Run("invalid stays nil", func(t *testing.T) {
		if got := nullableStringPtr(sql.NullString{}); got != nil {
			t.Fatalf("expected nil for invalid null string, got %q", *got)
		}
	})

	t.Run("whitespace trims to nil", func(t *testing.T) {
		if got := nullableStringPtr(sql.NullString{Valid: true, String: "  \t\n  "}); got != nil {
			t.Fatalf("expected whitespace-only string to normalize to nil, got %q", *got)
		}
	})

	t.Run("non-empty preserves trimmed value", func(t *testing.T) {
		got := nullableStringPtr(sql.NullString{Valid: true, String: "  role-1  "})
		if got == nil {
			t.Fatal("expected non-empty string to remain configured")
		}
		if *got != "role-1" {
			t.Fatalf("expected trimmed configured value, got %q", *got)
		}
	})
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

func TestCartesiaVoiceKeysPersistAcrossUserAndProbeState(t *testing.T) {
	db := newTestDatabase(t)

	testCases := []struct {
		name     string
		voiceKey string
	}{
		{name: "haeun", voiceKey: tts.VoiceKeyCartesiaHaeun},
		{name: "minji", voiceKey: tts.VoiceKeyCartesiaMinji},
		{name: "taehyun", voiceKey: tts.VoiceKeyCartesiaTaehyun},
		{name: "jaewon", voiceKey: tts.VoiceKeyCartesiaJaewon},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			guildID := "guild-" + testCase.name
			userID := "user-" + testCase.name

			if err := db.UpsertTTSUserVoice(guildID, userID, testCase.voiceKey); err != nil {
				t.Fatalf("UpsertTTSUserVoice returned error: %v", err)
			}
			snapshot, err := db.GetTTSUserVoice(guildID, userID)
			if err != nil {
				t.Fatalf("GetTTSUserVoice returned error: %v", err)
			}
			if snapshot == nil || snapshot.VoiceKey != testCase.voiceKey {
				t.Fatalf("expected persisted voice %q, got %+v", testCase.voiceKey, snapshot)
			}

			if err := db.UpsertTTSUserVoice(guildID, userID, tts.VoiceKeyEdgeFemale); err != nil {
				t.Fatalf("UpsertTTSUserVoice returned error for snapshot mutation: %v", err)
			}
			if err := db.RestoreTTSUserVoice(snapshot); err != nil {
				t.Fatalf("RestoreTTSUserVoice returned error: %v", err)
			}

			probeChannel, probeVoice, err := db.ProvisionProbeTTSStateIfUnchanged(
				nil,
				snapshot,
				&models.TTSChannelConfig{
					GuildID:   guildID,
					ChannelID: stringPtr("probe-channel-" + testCase.name),
					Enabled:   true,
				},
				guildID,
				userID,
				testCase.voiceKey,
			)
			if err != nil {
				t.Fatalf("ProvisionProbeTTSStateIfUnchanged returned error: %v", err)
			}
			if probeVoice == nil || probeVoice.VoiceKey != testCase.voiceKey {
				t.Fatalf("expected probe voice %q, got %+v", testCase.voiceKey, probeVoice)
			}

			if _, err := db.RestoreProbeTTSStateIfUnchanged(nil, probeChannel, snapshot, probeVoice, guildID, userID); err != nil {
				t.Fatalf("RestoreProbeTTSStateIfUnchanged returned error: %v", err)
			}
			restored, err := db.GetTTSUserVoice(guildID, userID)
			if err != nil {
				t.Fatalf("GetTTSUserVoice returned error after probe restore: %v", err)
			}
			if restored == nil || restored.VoiceKey != testCase.voiceKey {
				t.Fatalf("expected restored voice %q, got %+v", testCase.voiceKey, restored)
			}
		})
	}
}
func TestProvisionProbeTTSStateIfUnchangedReturnsPersistedRowsAndRestores(t *testing.T) {
	db := newTestDatabase(t)
	channelCreatedAt := time.Date(2026, time.April, 1, 12, 0, 0, 0, time.UTC)
	channelUpdatedAt := channelCreatedAt.Add(10 * time.Minute)
	voiceCreatedAt := time.Date(2026, time.April, 2, 9, 0, 0, 0, time.UTC)
	voiceUpdatedAt := voiceCreatedAt.Add(15 * time.Minute)

	if _, err := db.db.Exec(`
		INSERT INTO tts_channels (
			id,
			guild_id,
			channel_id,
			external_tts_bot_user_id,
			chat_role_id,
			config_generation,
			enabled,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, int64(11), "guild-1", "channel-before", "bot-before", "chat-role-before", int64(12), false, channelCreatedAt, channelUpdatedAt); err != nil {
		t.Fatalf("failed to seed TTS channel snapshot: %v", err)
	}
	if _, err := db.db.Exec(`
		INSERT INTO tts_user_voices (id, guild_id, user_id, voice_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, int64(44), "guild-1", "user-1", tts.VoiceKeyEdgeMale, voiceCreatedAt, voiceUpdatedAt); err != nil {
		t.Fatalf("failed to seed TTS user voice snapshot: %v", err)
	}

	previousChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error for snapshot: %v", err)
	}
	previousVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error for snapshot: %v", err)
	}

	probeChannel, probeVoice, err := db.ProvisionProbeTTSStateIfUnchanged(
		previousChannel,
		previousVoice,
		&models.TTSChannelConfig{
			GuildID:           "guild-1",
			ChannelID:         stringPtr("probe-channel"),
			ExternalBotUserID: stringPtr("probe-bot"),
			Enabled:           true,
		},
		"guild-1",
		"user-1",
		tts.VoiceKeyEdgeFemale,
	)
	if err != nil {
		t.Fatalf("ProvisionProbeTTSStateIfUnchanged returned error: %v", err)
	}
	if probeChannel == nil || probeVoice == nil {
		t.Fatalf("expected persisted probe rows, got channel=%+v voice=%+v", probeChannel, probeVoice)
	}
	if probeChannel.ChannelID == nil || *probeChannel.ChannelID != "probe-channel" {
		t.Fatalf("expected probe channel row to persist probe-channel, got %+v", probeChannel)
	}
	if probeVoice.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected probe voice %q, got %+v", tts.VoiceKeyEdgeFemale, probeVoice)
	}

	if _, err := db.RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel, previousVoice, probeVoice, "guild-1", "user-1"); err != nil {
		t.Fatalf("RestoreProbeTTSStateIfUnchanged returned error: %v", err)
	}

	restoredChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error after restore: %v", err)
	}
	assertTTSChannelConfig(t, restoredChannel, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		chatRoleID:        stringPtr("chat-role-before"),
		enabled:           false,
	})
	restoredVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error after restore: %v", err)
	}
	if restoredVoice == nil || restoredVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected restored voice %q, got %+v", tts.VoiceKeyEdgeMale, restoredVoice)
	}
}

func TestProvisionProbeTTSStateIfUnchangedRejectsConcurrentChannelChange(t *testing.T) {
	db := newTestDatabase(t)

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-before"),
		ExternalBotUserID: stringPtr("bot-before"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for seed config: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, _ := db.GetTTSChannelConfig("guild-1")
	previousVoice, _ := db.GetTTSUserVoice("guild-1", "user-1")

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("live-channel"),
		ExternalBotUserID: stringPtr("live-bot"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for concurrent live config change: %v", err)
	}

	probeChannel, probeVoice, err := db.ProvisionProbeTTSStateIfUnchanged(
		previousChannel,
		previousVoice,
		&models.TTSChannelConfig{
			GuildID:           "guild-1",
			ChannelID:         stringPtr("probe-channel"),
			ExternalBotUserID: stringPtr("probe-bot"),
			Enabled:           true,
		},
		"guild-1",
		"user-1",
		tts.VoiceKeyEdgeFemale,
	)
	if !errors.Is(err, ErrProbeTTSStateChanged) {
		t.Fatalf("expected concurrent channel change error, got channel=%+v voice=%+v err=%v", probeChannel, probeVoice, err)
	}

	storedChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error after rejected setup: %v", err)
	}
	assertTTSChannelConfig(t, storedChannel, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("live-channel"),
		externalBotUserID: stringPtr("live-bot"),
		chatRoleID:        nil,
		enabled:           true,
	})
	storedVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error after rejected setup: %v", err)
	}
	if storedVoice == nil || storedVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected existing voice to remain untouched, got %+v", storedVoice)
	}
}

func TestRestoreProbeTTSStateIfUnchangedRestoresPriorStateAtomically(t *testing.T) {
	db := newTestDatabase(t)
	channelCreatedAt := time.Date(2026, time.April, 1, 12, 0, 0, 0, time.UTC)
	channelUpdatedAt := channelCreatedAt.Add(10 * time.Minute)
	voiceCreatedAt := time.Date(2026, time.April, 2, 9, 0, 0, 0, time.UTC)
	voiceUpdatedAt := voiceCreatedAt.Add(15 * time.Minute)

	if _, err := db.db.Exec(`
		INSERT INTO tts_channels (
			id,
			guild_id,
			channel_id,
			external_tts_bot_user_id,
			chat_role_id,
			config_generation,
			enabled,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, int64(11), "guild-1", "channel-before", "bot-before", "chat-role-before", int64(12), false, channelCreatedAt, channelUpdatedAt); err != nil {
		t.Fatalf("failed to seed TTS channel snapshot: %v", err)
	}
	if _, err := db.db.Exec(`
		INSERT INTO tts_user_voices (id, guild_id, user_id, voice_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, int64(44), "guild-1", "user-1", tts.VoiceKeyEdgeMale, voiceCreatedAt, voiceUpdatedAt); err != nil {
		t.Fatalf("failed to seed TTS user voice snapshot: %v", err)
	}

	previousChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error for snapshot: %v", err)
	}
	previousVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error for snapshot: %v", err)
	}
	if previousChannel == nil || previousVoice == nil {
		t.Fatalf("expected seeded snapshot rows, got channel=%+v voice=%+v", previousChannel, previousVoice)
	}

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("probe-channel"),
		ExternalBotUserID: stringPtr("probe-bot"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for probe mutation: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for probe mutation: %v", err)
	}
	probeChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error for probe state: %v", err)
	}
	probeVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error for probe state: %v", err)
	}

	if _, err := db.RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel, previousVoice, probeVoice, "guild-1", "user-1"); err != nil {
		t.Fatalf("RestoreProbeTTSStateIfUnchanged returned error: %v", err)
	}

	restoredChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error after restore: %v", err)
	}
	assertTTSChannelConfig(t, restoredChannel, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		chatRoleID:        stringPtr("chat-role-before"),
		enabled:           false,
	})
	if restoredChannel.ConfigGeneration != 12 {
		t.Fatalf("expected restored config_generation 12, got %d", restoredChannel.ConfigGeneration)
	}

	restoredVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error after restore: %v", err)
	}
	if restoredVoice == nil {
		t.Fatal("expected restored TTS user voice")
	}
	if restoredVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected restored voice %q, got %q", tts.VoiceKeyEdgeMale, restoredVoice.VoiceKey)
	}
	if !restoredVoice.UpdatedAt.Equal(voiceUpdatedAt) {
		t.Fatalf("expected restored voice updated_at %s, got %s", voiceUpdatedAt, restoredVoice.UpdatedAt)
	}
}

func TestRestoreProbeTTSStateIfUnchangedPreservesConcurrentChannelConfigChange(t *testing.T) {
	db := newTestDatabase(t)

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-before"),
		ExternalBotUserID: stringPtr("bot-before"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for seed config: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, _ := db.GetTTSChannelConfig("guild-1")
	previousVoice, _ := db.GetTTSUserVoice("guild-1", "user-1")

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("probe-channel"),
		ExternalBotUserID: stringPtr("probe-bot"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for probe config: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for probe voice: %v", err)
	}
	probeChannel, _ := db.GetTTSChannelConfig("guild-1")
	probeVoice, _ := db.GetTTSUserVoice("guild-1", "user-1")

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("live-channel"),
		ExternalBotUserID: stringPtr("live-bot"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for concurrent live config change: %v", err)
	}

	if _, err := db.RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel, previousVoice, probeVoice, "guild-1", "user-1"); err != nil {
		t.Fatalf("RestoreProbeTTSStateIfUnchanged returned error: %v", err)
	}

	storedChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error after restore: %v", err)
	}
	assertTTSChannelConfig(t, storedChannel, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("live-channel"),
		externalBotUserID: stringPtr("live-bot"),
		chatRoleID:        nil,
		enabled:           true,
	})

	storedVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error after restore: %v", err)
	}
	if storedVoice == nil || storedVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected unchanged probe-owned voice to restore to pre-probe value, got %+v", storedVoice)
	}
}

func TestRestoreProbeTTSStateIfUnchangedPreservesConcurrentUserVoiceChange(t *testing.T) {
	db := newTestDatabase(t)

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-before"),
		ExternalBotUserID: stringPtr("bot-before"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for seed config: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, _ := db.GetTTSChannelConfig("guild-1")
	previousVoice, _ := db.GetTTSUserVoice("guild-1", "user-1")

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("probe-channel"),
		ExternalBotUserID: stringPtr("probe-bot"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for probe config: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for probe voice: %v", err)
	}
	probeChannel, _ := db.GetTTSChannelConfig("guild-1")
	probeVoice, _ := db.GetTTSUserVoice("guild-1", "user-1")

	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for concurrent live voice change: %v", err)
	}

	if _, err := db.RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel, previousVoice, probeVoice, "guild-1", "user-1"); err != nil {
		t.Fatalf("RestoreProbeTTSStateIfUnchanged returned error: %v", err)
	}

	storedChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error after restore: %v", err)
	}
	assertTTSChannelConfig(t, storedChannel, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		chatRoleID:        nil,
		enabled:           true,
	})

	storedVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error after restore: %v", err)
	}
	if storedVoice == nil || storedVoice.VoiceKey != tts.VoiceKeyGTTSKo {
		t.Fatalf("expected concurrent live voice change to be preserved, got %+v", storedVoice)
	}
}

func TestRestoreProbeTTSStateIfUnchangedRollsBackWhenVoiceRestoreFails(t *testing.T) {
	db := newTestDatabase(t)

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("channel-before"),
		ExternalBotUserID: stringPtr("bot-before"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for seed config: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, _ := db.GetTTSChannelConfig("guild-1")
	previousVoice, _ := db.GetTTSUserVoice("guild-1", "user-1")

	if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         stringPtr("probe-channel"),
		ExternalBotUserID: stringPtr("probe-bot"),
		Enabled:           true,
	}); err != nil {
		t.Fatalf("ReplaceTTSChannelConfig returned error for probe config: %v", err)
	}
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for probe voice: %v", err)
	}
	probeChannel, _ := db.GetTTSChannelConfig("guild-1")
	probeVoice, _ := db.GetTTSUserVoice("guild-1", "user-1")

	brokenPreviousVoice := *previousVoice
	brokenPreviousVoice.VoiceKey = "   "

	if _, err := db.RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel, &brokenPreviousVoice, probeVoice, "guild-1", "user-1"); err == nil {
		t.Fatal("expected RestoreProbeTTSStateIfUnchanged to fail with invalid prior voice snapshot")
	}

	storedChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error after failed restore: %v", err)
	}
	assertTTSChannelConfig(t, storedChannel, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("probe-channel"),
		externalBotUserID: stringPtr("probe-bot"),
		chatRoleID:        nil,
		enabled:           true,
	})

	storedVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error after failed restore: %v", err)
	}
	if storedVoice == nil || storedVoice.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected probe voice to remain after rollback, got %+v", storedVoice)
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

	err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  600,
	}, time.Date(2026, time.March, 11, 18, 0, 0, 987654321, time.UTC))
	if err != nil {
		t.Fatalf("ReplaceChannelConfig returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:      true,
		Option:       "timer",
		Interval:     600,
		LastActivity: nil,
	})
}

func TestTimerTTLChangeKeepsLastActivityNil(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)

	err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  300,
	}, time.Date(2026, time.March, 11, 18, 15, 0, 321654987, time.UTC))
	if err != nil {
		t.Fatalf("ReplaceChannelConfig returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:      true,
		Option:       "timer",
		Interval:     300,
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
		{name: "timer requires maximum ttl", option: "timer", interval: models.TimerCleanupMaximumIntervalSeconds + 1, wantMessage: fmt.Sprintf("timer cleanup interval must be at most %d seconds", models.TimerCleanupMaximumIntervalSeconds)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db := newTestDatabase(t)

			err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

func TestReplaceTimerConfigAndRequeueMessageExpiriesRollsBackOnRequeueFailure(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)

	if _, err := db.db.Exec(`ALTER TABLE message_expiries RENAME TO message_expiries_hidden`); err != nil {
		t.Fatalf("failed to hide message_expiries table: %v", err)
	}
	defer func() {
		if _, err := db.db.Exec(`ALTER TABLE message_expiries_hidden RENAME TO message_expiries`); err != nil {
			t.Fatalf("failed to restore message_expiries table: %v", err)
		}
	}()

	err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  300,
	})
	if err == nil {
		t.Fatal("expected atomic timer config requeue to fail when message_expiries is unavailable")
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:          true,
		Option:           "timer",
		Interval:         600,
		LastActivity:     nil,
		ConfigGeneration: int64Ptr(1),
	})
}

func TestReplaceTimerConfigAndRequeueMessageExpiriesUpdatesConfigAndRequeuesRows(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)

	createdAt := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)
	leaseToken := "lease-token"
	workerID := "worker-1"
	lastError := "temporary failure"
	leaseUntil := createdAt.Add(5 * time.Minute)

	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "pending-row",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdAt,
		ExpiresAt:        createdAt.Add(10 * time.Minute),
		AvailableAt:      createdAt.Add(10 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStatePending,
		LastError:        &lastError,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "leased-row",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        createdAt.Add(time.Minute),
		ExpiresAt:        createdAt.Add(11 * time.Minute),
		AvailableAt:      createdAt.Add(11 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         3,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
		LastError:        &lastError,
	})
	deletingToken := "deleting-token"
	deletingWorker := "worker-deleting"
	deletingLeaseUntil := createdAt.Add(6 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "deleting-row",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdAt.Add(2 * time.Minute),
		ExpiresAt:        createdAt.Add(12 * time.Minute),
		AvailableAt:      createdAt.Add(12 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         4,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &deletingToken,
		LeaseUntil:       &deletingLeaseUntil,
		WorkerID:         &deletingWorker,
		LastError:        &lastError,
	})
	noticeExpiresAt := createdAt.Add(90 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "timer-replace-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        createdAt.Add(3 * time.Minute),
		ExpiresAt:        noticeExpiresAt,
		AvailableAt:      noticeExpiresAt,
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})

	config := &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  300,
	}
	if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), config); err != nil {
		t.Fatalf("ReplaceTimerConfigAndRequeueMessageExpiries returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:          true,
		Option:           "timer",
		Interval:         300,
		LastActivity:     nil,
		ConfigGeneration: int64Ptr(2),
	})
	if config.ConfigGeneration == nil || *config.ConfigGeneration != 2 {
		t.Fatalf("expected config generation 2 after atomic timer update, got %+v", config)
	}

	pending := queryMessageExpiryByMessageID(t, db.db, "pending-row")
	if pending == nil {
		t.Fatal("expected pending row to remain queued")
	}
	if pending.State != models.MessageExpiryStatePending || pending.ConfigGeneration != 2 {
		t.Fatalf("expected pending row to be requeued with generation 2, got %+v", pending)
	}
	if pending.ExpiresAt != pending.CreatedAt.Add(5*time.Minute) || pending.AvailableAt != pending.CreatedAt.Add(5*time.Minute) {
		t.Fatalf("expected pending row due time to be recomputed from created_at, got %+v", pending)
	}
	if pending.Attempts != 2 || pending.LastError == nil || *pending.LastError != lastError {
		t.Fatalf("expected pending row to preserve attempts/error metadata, got %+v", pending)
	}

	leased := queryMessageExpiryByMessageID(t, db.db, "leased-row")
	if leased == nil {
		t.Fatal("expected leased row to remain queued")
	}
	if leased.State != models.MessageExpiryStatePending || leased.ConfigGeneration != 2 {
		t.Fatalf("expected leased row to return to pending with generation 2, got %+v", leased)
	}
	if leased.ExpiresAt != leased.CreatedAt.Add(5*time.Minute) || leased.AvailableAt != leased.CreatedAt.Add(5*time.Minute) {
		t.Fatalf("expected leased row due time to be recomputed from created_at, got %+v", leased)
	}
	if leased.Attempts != 0 || leased.LeaseToken != nil || leased.LeaseUntil != nil || leased.WorkerID != nil || leased.LastError != nil {
		t.Fatalf("expected leased row to clear lease state on requeue, got %+v", leased)
	}

	deleting := queryMessageExpiryByMessageID(t, db.db, "deleting-row")
	if deleting == nil {
		t.Fatal("expected deleting row to remain queued")
	}
	if deleting.State != models.MessageExpiryStatePending || deleting.ConfigGeneration != 2 {
		t.Fatalf("expected deleting row to be safely requeued with generation 2, got %+v", deleting)
	}
	if deleting.ExpiresAt != deleting.CreatedAt.Add(5*time.Minute) || deleting.AvailableAt != deleting.CreatedAt.Add(5*time.Minute) {
		t.Fatalf("expected deleting row due time to be recomputed from created_at, got %+v", deleting)
	}
	if deleting.Attempts != 0 || deleting.LeaseToken != nil || deleting.LeaseUntil != nil || deleting.WorkerID != nil || deleting.LastError != nil {
		t.Fatalf("expected deleting row to clear stale delete lease state on requeue, got %+v", deleting)
	}

	notice := queryMessageExpiryByMessageID(t, db.db, "timer-replace-notice")
	if notice == nil {
		t.Fatal("expected music URL notice row to remain queued")
	}
	if notice.Source != models.MessageExpirySourceMusicURLNotice || !notice.ExpiresAt.Equal(noticeExpiresAt) || notice.ConfigGeneration != 0 {
		t.Fatalf("expected music URL notice expiry to remain timer-independent, got %+v", notice)
	}
}

func TestRemoveChannelConfigAndInvalidateMessageExpiriesRollsBackOnExpiryDeleteFailure(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-rollback",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        time.Now().Add(-time.Minute),
		ExpiresAt:        time.Now().Add(-time.Minute),
		AvailableAt:      time.Now().Add(-time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	if _, err := db.db.Exec(`ALTER TABLE message_expiries RENAME TO message_expiries_hidden`); err != nil {
		t.Fatalf("failed to hide message_expiries table: %v", err)
	}
	defer func() {
		if _, err := db.db.Exec(`ALTER TABLE message_expiries_hidden RENAME TO message_expiries`); err != nil {
			t.Fatalf("failed to restore message_expiries table: %v", err)
		}
	}()

	err := db.RemoveChannelConfigAndInvalidateMessageExpiries("guild-1", "channel-1")
	if err == nil {
		t.Fatal("expected atomic config remove and expiry invalidation to fail when message_expiries is unavailable")
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:          true,
		Option:           "timer",
		Interval:         600,
		LastActivity:     nil,
		ConfigGeneration: int64Ptr(1),
	})
	var count int
	if err := db.db.QueryRow(`SELECT COUNT(*) FROM message_expiries_hidden WHERE guild_id = $1 AND channel_id = $2`, "guild-1", "channel-1").Scan(&count); err != nil {
		t.Fatalf("failed to count hidden message_expiries rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected hidden message_expiries rows to remain after rollback, got %d", count)
	}
}

func TestRemoveChannelConfigAndInvalidateMessageExpiriesDeletesConfigAndQueueTogether(t *testing.T) {
	db := newTestDatabase(t)
	now := time.Now().Add(-time.Minute)
	insertChannel(t, db.db, "timer", 600, nil)
	leaseToken := "atomic-disable-lease"
	workerID := "worker-1"
	leaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-pending",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-other-state",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStateDeleting,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-leased",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        now,
		ExpiresAt:        now.Add(time.Minute),
		AvailableAt:      now.Add(time.Minute),
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-2",
		MessageID:        "atomic-disable-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	if err := db.RemoveChannelConfigAndInvalidateMessageExpiries("guild-1", "channel-1"); err != nil {
		t.Fatalf("RemoveChannelConfigAndInvalidateMessageExpiries returned error: %v", err)
	}
	assertChannelRow(t, db.db, nil)
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-pending"); row != nil {
		t.Fatalf("expected pending row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-other-state"); row != nil {
		t.Fatalf("expected deleting row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-leased"); row != nil {
		t.Fatalf("expected leased row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-notice"); row == nil || row.Source != models.MessageExpirySourceMusicURLNotice {
		t.Fatalf("expected music URL notice row to remain queued after timer config removal, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-other-channel"); row == nil {
		t.Fatal("expected other channel row to remain")
	}
}

func TestRemoveTimerConfigIfMatchesAndInvalidateMessageExpiries(t *testing.T) {
	t.Run("matching generation deletes config and queue", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Now().Add(-time.Minute)
		insertChannel(t, db.db, "timer", 600, nil)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-disable-row",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        now,
			ExpiresAt:        now,
			AvailableAt:      now,
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-disable-notice",
			Source:           models.MessageExpirySourceMusicURLNotice,
			CreatedAt:        now,
			ExpiresAt:        now.Add(time.Minute),
			AvailableAt:      now.Add(time.Minute),
			ConfigGeneration: 0,
			State:            models.MessageExpiryStatePending,
		})

		removed, err := db.RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries("guild-1", "channel-1", 600, 1)
		if err != nil {
			t.Fatalf("RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries returned error: %v", err)
		}
		if !removed {
			t.Fatal("expected matching timer config to be removed")
		}
		assertChannelRow(t, db.db, nil)
		if row := queryMessageExpiryByMessageID(t, db.db, "guarded-disable-row"); row != nil {
			t.Fatalf("expected guarded row to be deleted, got %+v", row)
		}
		if row := queryMessageExpiryByMessageID(t, db.db, "guarded-disable-notice"); row == nil || row.Source != models.MessageExpirySourceMusicURLNotice {
			t.Fatalf("expected guarded music URL notice row to remain queued, got %+v", row)
		}
	})

	t.Run("stale generation removes neither config nor queue", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Now().Add(-time.Minute)
		insertChannel(t, db.db, "timer", 600, nil)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-disable-stale",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        now,
			ExpiresAt:        now,
			AvailableAt:      now,
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		removed, err := db.RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries("guild-1", "channel-1", 600, 2)
		if err != nil {
			t.Fatalf("RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries returned error: %v", err)
		}
		if removed {
			t.Fatal("expected stale generation not to remove timer config")
		}
		assertChannelRow(t, db.db, &channelRow{
			Enabled:          true,
			Option:           "timer",
			Interval:         600,
			LastActivity:     nil,
			ConfigGeneration: int64Ptr(1),
		})
		if row := queryMessageExpiryByMessageID(t, db.db, "guarded-disable-stale"); row == nil {
			t.Fatal("expected expiry row to remain on guarded miss")
		}
	})

	t.Run("matching config rolls back when expiry delete fails", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-disable-rollback",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        time.Now().Add(-time.Minute),
			ExpiresAt:        time.Now().Add(-time.Minute),
			AvailableAt:      time.Now().Add(-time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		if _, err := db.db.Exec(`ALTER TABLE message_expiries RENAME TO message_expiries_hidden`); err != nil {
			t.Fatalf("failed to hide message_expiries table: %v", err)
		}
		defer func() {
			if _, err := db.db.Exec(`ALTER TABLE message_expiries_hidden RENAME TO message_expiries`); err != nil {
				t.Fatalf("failed to restore message_expiries table: %v", err)
			}
		}()

		removed, err := db.RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries("guild-1", "channel-1", 600, 1)
		if err == nil {
			t.Fatal("expected guarded atomic timer teardown to fail when message_expiries is unavailable")
		}
		if removed {
			t.Fatal("expected guarded atomic timer teardown not to report removal on rollback")
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:          true,
			Option:           "timer",
			Interval:         600,
			LastActivity:     nil,
			ConfigGeneration: int64Ptr(1),
		})
		var count int
		if err := db.db.QueryRow(`SELECT COUNT(*) FROM message_expiries_hidden WHERE guild_id = $1 AND channel_id = $2`, "guild-1", "channel-1").Scan(&count); err != nil {
			t.Fatalf("failed to count hidden guarded rollback rows: %v", err)
		}
		if count != 1 {
			t.Fatalf("expected hidden guarded rollback rows to remain after rollback, got %d", count)
		}
	})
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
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

func TestUpsertMessageExpiry(t *testing.T) {
	t.Run("initial insert persists expected row values", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := time.Date(2026, time.March, 14, 12, 0, 0, 123456000, time.UTC)
		expiresAt := createdAt.Add(5 * time.Minute)
		availableAt := expiresAt
		expiry := &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "upsert-insert",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      availableAt,
			ConfigGeneration: 7,
		}

		if err := db.UpsertMessageExpiry(expiry); err != nil {
			t.Fatalf("UpsertMessageExpiry returned error: %v", err)
		}

		if expiry.ID == 0 {
			t.Fatalf("expected inserted row id to be populated, got %+v", expiry)
		}
		if expiry.State != models.MessageExpiryStatePending {
			t.Fatalf("expected inserted row state pending, got %+v", expiry)
		}
		if expiry.Attempts != 0 {
			t.Fatalf("expected inserted row attempts=0, got %+v", expiry)
		}
		if expiry.LeaseToken != nil || expiry.LeaseUntil != nil || expiry.WorkerID != nil || expiry.LastError != nil {
			t.Fatalf("expected inserted row to have cleared lease/error fields, got %+v", expiry)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "upsert-insert")
		if stored == nil {
			t.Fatal("expected inserted row to be persisted")
		}
		if stored.GuildID != expiry.GuildID || stored.ChannelID != expiry.ChannelID || stored.MessageID != expiry.MessageID {
			t.Fatalf("expected persisted row identity to match insert, got %+v", stored)
		}
		if stored.Source != expiry.Source || !stored.CreatedAt.Equal(createdAt) || !stored.ExpiresAt.Equal(expiresAt) || !stored.AvailableAt.Equal(availableAt) {
			t.Fatalf("expected persisted timing fields to match insert, got %+v", stored)
		}
		if stored.ConfigGeneration != 7 {
			t.Fatalf("expected persisted config_generation=7, got %+v", stored)
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected persisted row to be pending with attempts=0, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil || stored.LastError != nil {
			t.Fatalf("expected persisted row to have no stale lease/error fields, got %+v", stored)
		}
	})

	t.Run("conflict on message id resets stale state back to pending", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := time.Date(2026, time.March, 14, 13, 0, 0, 0, time.UTC)
		originalExpiresAt := createdAt.Add(10 * time.Minute)
		originalAvailableAt := originalExpiresAt
		leaseToken := "stale-lease-token"
		workerID := "worker-stale"
		leaseUntil := time.Date(2026, time.March, 14, 13, 0, 20, 0, time.UTC)
		lastError := "transient delete failure"
		originalID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "upsert-conflict",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        originalExpiresAt,
			AvailableAt:      originalAvailableAt,
			ConfigGeneration: 3,
			Attempts:         4,
			State:            models.MessageExpiryStateLeased,
			LeaseToken:       &leaseToken,
			LeaseUntil:       &leaseUntil,
			WorkerID:         &workerID,
			LastError:        &lastError,
		})

		updatedCreatedAt := createdAt.Add(30 * time.Second)
		updatedExpiresAt := updatedCreatedAt.Add(5 * time.Minute)
		updatedAvailableAt := updatedCreatedAt.Add(2 * time.Minute)
		expiry := &models.MessageExpiry{
			GuildID:          "guild-2",
			ChannelID:        "channel-2",
			MessageID:        "upsert-conflict",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        updatedCreatedAt,
			ExpiresAt:        updatedExpiresAt,
			AvailableAt:      updatedAvailableAt,
			ConfigGeneration: 11,
		}

		if err := db.UpsertMessageExpiry(expiry); err != nil {
			t.Fatalf("UpsertMessageExpiry returned error: %v", err)
		}

		if expiry.ID != originalID {
			t.Fatalf("expected conflict upsert to keep row id %d, got %+v", originalID, expiry)
		}
		if expiry.State != models.MessageExpiryStatePending || expiry.Attempts != 0 {
			t.Fatalf("expected conflict upsert to reset to pending attempts=0, got %+v", expiry)
		}
		if expiry.LeaseToken != nil || expiry.LeaseUntil != nil || expiry.WorkerID != nil || expiry.LastError != nil {
			t.Fatalf("expected conflict upsert to clear stale lease/error fields, got %+v", expiry)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "upsert-conflict")
		if stored == nil {
			t.Fatal("expected conflict row to remain persisted")
		}
		if stored.ID != originalID {
			t.Fatalf("expected conflict row id to remain %d, got %+v", originalID, stored)
		}
		if stored.GuildID != "guild-2" || stored.ChannelID != "channel-2" || stored.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected conflict upsert to replace identifying fields, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(updatedCreatedAt) || !stored.ExpiresAt.Equal(updatedExpiresAt) || !stored.AvailableAt.Equal(updatedAvailableAt) {
			t.Fatalf("expected conflict upsert to replace timing fields, got %+v", stored)
		}
		if stored.ConfigGeneration != 11 {
			t.Fatalf("expected conflict upsert to replace config_generation=11, got %+v", stored)
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected conflict upsert to reset state and attempts, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil || stored.LastError != nil {
			t.Fatalf("expected conflict upsert to clear stale lease and error fields, got %+v", stored)
		}
	})
}

func TestInsertMissingMessageExpiry(t *testing.T) {
	t.Run("inserts pending row when message id is missing", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := time.Date(2026, time.March, 14, 14, 0, 0, 123456000, time.UTC)
		expiresAt := createdAt.Add(5 * time.Minute)
		expiry := &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "insert-missing-new",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: 5,
		}

		inserted, err := db.InsertMissingMessageExpiry(expiry)
		if err != nil {
			t.Fatalf("InsertMissingMessageExpiry returned error: %v", err)
		}
		if !inserted {
			t.Fatal("expected missing message expiry row to be inserted")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "insert-missing-new")
		if stored == nil {
			t.Fatal("expected inserted row to be persisted")
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected inserted row to start pending with attempts=0, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil || stored.LastError != nil {
			t.Fatalf("expected inserted row to have empty lease/error fields, got %+v", stored)
		}
	})

	for _, tc := range []struct {
		name       string
		state      string
		attempts   int
		leaseToken *string
		leaseUntil *time.Time
		workerID   *string
		lastError  *string
	}{
		{name: "pending row remains unchanged", state: models.MessageExpiryStatePending, attempts: 2, lastError: stringPtr("pending retry")},
		{name: "leased row remains unchanged", state: models.MessageExpiryStateLeased, attempts: 3, leaseToken: stringPtr("lease-token"), leaseUntil: timePtr(time.Date(2026, time.March, 14, 15, 0, 30, 0, time.UTC)), workerID: stringPtr("worker-a"), lastError: stringPtr("transient failure")},
		{name: "failed row remains unchanged", state: models.MessageExpiryStateFailed, attempts: 4, lastError: stringPtr("missing access")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDatabase(t)
			createdAt := time.Date(2026, time.March, 14, 15, 0, 0, 0, time.UTC)
			expiresAt := createdAt.Add(10 * time.Minute)
			availableAt := createdAt.Add(2 * time.Minute)
			insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
				GuildID:          "guild-original",
				ChannelID:        "channel-original",
				MessageID:        "insert-missing-existing",
				Source:           models.MessageExpirySourceBotFollowup,
				CreatedAt:        createdAt,
				ExpiresAt:        expiresAt,
				AvailableAt:      availableAt,
				ConfigGeneration: 9,
				Attempts:         tc.attempts,
				State:            tc.state,
				LeaseToken:       tc.leaseToken,
				LeaseUntil:       tc.leaseUntil,
				WorkerID:         tc.workerID,
				LastError:        tc.lastError,
			})

			inserted, err := db.InsertMissingMessageExpiry(&models.MessageExpiry{
				GuildID:          "guild-new",
				ChannelID:        "channel-new",
				MessageID:        "insert-missing-existing",
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        createdAt.Add(time.Minute),
				ExpiresAt:        createdAt.Add(20 * time.Minute),
				AvailableAt:      createdAt.Add(20 * time.Minute),
				ConfigGeneration: 12,
			})
			if err != nil {
				t.Fatalf("InsertMissingMessageExpiry returned error: %v", err)
			}
			if inserted {
				t.Fatal("expected existing row not to be replaced by insert-missing helper")
			}

			stored := queryMessageExpiryByMessageID(t, db.db, "insert-missing-existing")
			if stored == nil {
				t.Fatal("expected existing row to remain persisted")
			}
			if stored.GuildID != "guild-original" || stored.ChannelID != "channel-original" || stored.Source != models.MessageExpirySourceBotFollowup {
				t.Fatalf("expected existing identity/source fields to remain unchanged, got %+v", stored)
			}
			if !stored.CreatedAt.Equal(createdAt) || !stored.ExpiresAt.Equal(expiresAt) || !stored.AvailableAt.Equal(availableAt) {
				t.Fatalf("expected existing timing fields to remain unchanged, got %+v", stored)
			}
			if stored.ConfigGeneration != 9 || stored.Attempts != tc.attempts || stored.State != tc.state {
				t.Fatalf("expected existing state metadata to remain unchanged, got %+v", stored)
			}
			if !stringPtrsEqual(stored.LeaseToken, tc.leaseToken) || !timePtrsEqual(stored.LeaseUntil, tc.leaseUntil) || !stringPtrsEqual(stored.WorkerID, tc.workerID) || !stringPtrsEqual(stored.LastError, tc.lastError) {
				t.Fatalf("expected existing lease/error fields to remain unchanged, got %+v", stored)
			}
		})
	}
}

func TestEnsureMessageExpiryIfTimerConfigMatches(t *testing.T) {
	t.Run("ensures a new row when timer config snapshot still matches", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		createdAt := time.Date(2026, time.March, 14, 16, 0, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-match",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to succeed for matching timer config snapshot")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-match")
		if stored == nil {
			t.Fatal("expected guarded ensure row to persist")
		}
	})

	t.Run("rejects mismatched payload generation", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		createdAt := time.Date(2026, time.March, 14, 16, 30, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-normalized-generation",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: generation + 10,
		}, 600, generation)
		if err == nil {
			t.Fatal("expected guarded ensure to reject mismatched payload generation")
		}
		if ensured {
			t.Fatal("expected guarded ensure to fail for mismatched payload generation")
		}
		if !strings.Contains(err.Error(), "does not match expected timer config generation") {
			t.Fatalf("expected explicit generation mismatch error, got %v", err)
		}

		if row := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-normalized-generation"); row != nil {
			t.Fatalf("expected mismatched guarded ensure not to persist a row, got %+v", row)
		}
	})

	t.Run("accepts normalized default generation when payload and expectation agree", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)

		createdAt := time.Date(2026, time.March, 14, 16, 35, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-default-generation",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: 0,
		}, 600, 1)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to accept normalized default generation")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-default-generation")
		if stored == nil {
			t.Fatal("expected normalized guarded ensure row to persist")
		}
		if stored.ConfigGeneration != 1 {
			t.Fatalf("expected stored config generation 1 after normalization, got %+v", stored)
		}
	})

	t.Run("revives failed row when timer config snapshot still matches", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		originalCreatedAt := time.Date(2026, time.March, 14, 16, 45, 0, 0, time.UTC)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-revive-failed",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        originalCreatedAt,
			ExpiresAt:        originalCreatedAt.Add(10 * time.Minute),
			AvailableAt:      originalCreatedAt.Add(20 * time.Minute),
			ConfigGeneration: generation,
			Attempts:         4,
			State:            models.MessageExpiryStateFailed,
			LastError:        stringPtr("missing access"),
		})

		revivedCreatedAt := time.Date(2026, time.March, 14, 17, 0, 0, 0, time.UTC)
		revivedExpiresAt := revivedCreatedAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-revive-failed",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        revivedCreatedAt,
			ExpiresAt:        revivedExpiresAt,
			AvailableAt:      revivedExpiresAt,
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to revive failed row for matching timer config snapshot")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-revive-failed")
		if stored == nil {
			t.Fatal("expected revived guarded ensure row to persist")
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected revived row to reset to pending with attempts=0, got %+v", stored)
		}
		if stored.LastError != nil || stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected revived row to clear failure and lease fields, got %+v", stored)
		}
		if stored.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected revived row source to update, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(revivedCreatedAt) || !stored.ExpiresAt.Equal(revivedExpiresAt) || !stored.AvailableAt.Equal(revivedExpiresAt) {
			t.Fatalf("expected revived row timing fields to update, got %+v", stored)
		}
	})

	t.Run("rewrites stale pending row when current timer snapshot matches", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 300, nil)
		const currentGeneration int64 = 8
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", currentGeneration); err != nil {
			t.Fatalf("failed to seed current timer config_generation: %v", err)
		}

		staleCreatedAt := time.Date(2026, time.March, 14, 16, 50, 0, 0, time.UTC)
		staleExpiresAt := staleCreatedAt.Add(10 * time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-rewrite-stale-pending",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        staleCreatedAt,
			ExpiresAt:        staleExpiresAt,
			AvailableAt:      staleExpiresAt,
			ConfigGeneration: currentGeneration - 1,
			Attempts:         2,
			State:            models.MessageExpiryStatePending,
			LastError:        stringPtr("stale pending"),
		})

		freshCreatedAt := time.Date(2026, time.March, 14, 17, 5, 0, 0, time.UTC)
		freshExpiresAt := freshCreatedAt.Add(5 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-rewrite-stale-pending",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        freshCreatedAt,
			ExpiresAt:        freshExpiresAt,
			AvailableAt:      freshExpiresAt,
			ConfigGeneration: currentGeneration,
		}, 300, currentGeneration)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to rewrite stale pending row for current timer snapshot")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-rewrite-stale-pending")
		if stored == nil {
			t.Fatal("expected rewritten stale pending row to persist")
		}
		if stored.ConfigGeneration != currentGeneration || stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected rewritten row to reset to current pending state, got %+v", stored)
		}
		if stored.LastError != nil || stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected rewritten row to clear failure and lease metadata, got %+v", stored)
		}
		if stored.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected rewritten row source to update, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(freshCreatedAt) || !stored.ExpiresAt.Equal(freshExpiresAt) || !stored.AvailableAt.Equal(freshExpiresAt) {
			t.Fatalf("expected rewritten row timing fields to update, got %+v", stored)
		}
	})

	t.Run("does not rewrite music URL notice row on timer message id conflict", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		noticeCreatedAt := time.Date(2026, time.July, 7, 9, 30, 0, 0, time.UTC)
		noticeExpiresAt := noticeCreatedAt.Add(time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-notice-conflict",
			Source:           models.MessageExpirySourceMusicURLNotice,
			CreatedAt:        noticeCreatedAt,
			ExpiresAt:        noticeExpiresAt,
			AvailableAt:      noticeExpiresAt,
			ConfigGeneration: 0,
			State:            models.MessageExpiryStatePending,
		})

		timerCreatedAt := noticeCreatedAt
		timerExpiresAt := timerCreatedAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-notice-conflict",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        timerCreatedAt,
			ExpiresAt:        timerExpiresAt,
			AvailableAt:      timerExpiresAt,
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if ensured {
			t.Fatal("expected timer ensure not to rewrite music URL notice ownership")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-notice-conflict")
		if stored == nil {
			t.Fatal("expected music URL notice row to remain persisted")
		}
		if stored.Source != models.MessageExpirySourceMusicURLNotice {
			t.Fatalf("expected music URL notice source to remain unchanged, got %+v", stored)
		}
		if !stored.ExpiresAt.Equal(noticeExpiresAt) || !stored.AvailableAt.Equal(noticeExpiresAt) || stored.ConfigGeneration != 0 {
			t.Fatalf("expected music URL notice TTL/generation to remain unchanged, got %+v", stored)
		}
	})

	t.Run("returns false when current row is already up to date", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		createdAt := time.Date(2026, time.March, 14, 17, 10, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-current-row",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: generation,
			Attempts:         0,
			State:            models.MessageExpiryStatePending,
		})

		changed, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-current-row",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        createdAt.Add(5 * time.Minute),
			ExpiresAt:        expiresAt.Add(5 * time.Minute),
			AvailableAt:      expiresAt.Add(5 * time.Minute),
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if changed {
			t.Fatal("expected guarded ensure to report no change when the current row is already up to date")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-current-row")
		if stored == nil {
			t.Fatal("expected existing current row to remain present")
		}
		if stored.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected existing current row to remain unchanged, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(createdAt) || !stored.ExpiresAt.Equal(expiresAt) || !stored.AvailableAt.Equal(expiresAt) {
			t.Fatalf("expected existing current row timing fields to remain unchanged, got %+v", stored)
		}
		if stored.ConfigGeneration != generation || stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected existing current row state to remain unchanged, got %+v", stored)
		}
	})

	for _, tc := range []struct {
		name        string
		mutate      func(t *testing.T, db *Database)
		expectedRow *channelRow
	}{
		{
			name: "generation advanced",
			mutate: func(t *testing.T, db *Database) {
				if _, err := db.db.Exec(`
					UPDATE channels
					SET config_generation = $3
					WHERE guild_id = $1 AND channel_id = $2
				`, "guild-1", "channel-1", int64(8)); err != nil {
					t.Fatalf("failed to advance timer config_generation: %v", err)
				}
			},
			expectedRow: &channelRow{Enabled: true, Option: "timer", Interval: 600, LastActivity: nil, ConfigGeneration: int64Ptr(8)},
		},
		{
			name: "disabled config",
			mutate: func(t *testing.T, db *Database) {
				if _, err := db.db.Exec(`
					UPDATE channels
					SET enabled = false
					WHERE guild_id = $1 AND channel_id = $2
				`, "guild-1", "channel-1"); err != nil {
					t.Fatalf("failed to disable timer config: %v", err)
				}
			},
			expectedRow: &channelRow{Enabled: false, Option: "timer", Interval: 600, LastActivity: nil, ConfigGeneration: int64Ptr(7)},
		},
		{
			name: "interval changed",
			mutate: func(t *testing.T, db *Database) {
				if _, err := db.db.Exec(`
					UPDATE channels
					SET interval = $3
					WHERE guild_id = $1 AND channel_id = $2
				`, "guild-1", "channel-1", 300); err != nil {
					t.Fatalf("failed to change timer interval: %v", err)
				}
			},
			expectedRow: &channelRow{Enabled: true, Option: "timer", Interval: 300, LastActivity: nil, ConfigGeneration: int64Ptr(7)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDatabase(t)
			insertChannel(t, db.db, "timer", 600, nil)
			const snapshotGeneration int64 = 7
			if _, err := db.db.Exec(`
				UPDATE channels
				SET config_generation = $3
				WHERE guild_id = $1 AND channel_id = $2
			`, "guild-1", "channel-1", snapshotGeneration); err != nil {
				t.Fatalf("failed to seed timer config_generation: %v", err)
			}
			tc.mutate(t, db)

			createdAt := time.Date(2026, time.March, 14, 17, 0, 0, 0, time.UTC)
			expiresAt := createdAt.Add(10 * time.Minute)
			ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				MessageID:        "guarded-insert-stale",
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        createdAt,
				ExpiresAt:        expiresAt,
				AvailableAt:      expiresAt,
				ConfigGeneration: snapshotGeneration,
			}, 600, snapshotGeneration)
			if err != nil {
				t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
			}
			if ensured {
				t.Fatal("expected guarded ensure to skip stale startup snapshot")
			}

			if row := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-stale"); row != nil {
				t.Fatalf("expected stale guarded ensure not to persist a row, got %+v", row)
			}
			assertChannelRow(t, db.db, tc.expectedRow)
		})
	}
}

func TestClaimDueMessageExpiries(t *testing.T) {
	t.Run("claims due rows in due_at and id order", func(t *testing.T) {
		db := newTestDatabase(t)
		base := time.Date(2026, time.March, 12, 12, 0, 0, 0, time.UTC)
		dbNow := queryDatabaseClock(t, db.db)

		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "future-message",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base.Add(-1 * time.Minute),
			ExpiresAt:        dbNow.Add(10 * time.Minute),
			AvailableAt:      dbNow.Add(-1 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		firstID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "due-first-by-due-at",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base,
			ExpiresAt:        dbNow.Add(-4 * time.Minute),
			AvailableAt:      dbNow.Add(-7 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		secondID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "due-second-by-due-at",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        base.Add(10 * time.Second),
			ExpiresAt:        dbNow.Add(-8 * time.Minute),
			AvailableAt:      dbNow.Add(-3 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "delayed-retry",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base.Add(20 * time.Second),
			ExpiresAt:        dbNow.Add(-8 * time.Minute),
			AvailableAt:      dbNow.Add(10 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		claimed, err := db.ClaimDueMessageExpiries("worker-a")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 2 {
			t.Fatalf("expected 2 claimed rows, got %d", len(claimed))
		}
		if claimed[0].ID != firstID || claimed[1].ID != secondID {
			t.Fatalf("expected claim order [%d %d], got [%d %d]", firstID, secondID, claimed[0].ID, claimed[1].ID)
		}
		for _, expiry := range claimed {
			afterClaim := queryDatabaseClock(t, db.db)
			if expiry.State != models.MessageExpiryStateLeased {
				t.Fatalf("expected claimed state leased, got %+v", expiry)
			}
			if expiry.Attempts != 1 {
				t.Fatalf("expected attempts=1, got %+v", expiry)
			}
			if expiry.LeaseToken == nil || *expiry.LeaseToken == "" {
				t.Fatalf("expected lease token to be populated, got %+v", expiry)
			}
			if expiry.WorkerID == nil || *expiry.WorkerID != "worker-a" {
				t.Fatalf("expected worker_id=worker-a, got %+v", expiry)
			}
			if expiry.LeaseUntil == nil || !expiry.LeaseUntil.After(afterClaim) {
				t.Fatalf("expected lease_until in the future, got %+v", expiry)
			}
			if !expiry.LeaseUntil.After(afterClaim.Add(time.Minute)) {
				t.Fatalf("expected lease_until to provide at least one minute of headroom, got %+v", expiry)
			}
		}
		if claimed[0].LeaseToken == nil || claimed[1].LeaseToken == nil || *claimed[0].LeaseToken != *claimed[1].LeaseToken {
			t.Fatalf("expected claim batch to share one lease token, got %+v and %+v", claimed[0].LeaseToken, claimed[1].LeaseToken)
		}

		future := queryMessageExpiryByMessageID(t, db.db, "future-message")
		if future == nil || future.State != models.MessageExpiryStatePending {
			t.Fatalf("expected future row to remain pending, got %+v", future)
		}
		delayed := queryMessageExpiryByMessageID(t, db.db, "delayed-retry")
		if delayed == nil || delayed.State != models.MessageExpiryStatePending {
			t.Fatalf("expected delayed retry row to remain pending, got %+v", delayed)
		}
	})

	t.Run("breaks due time ties by id", func(t *testing.T) {
		db := newTestDatabase(t)
		dbNow := queryDatabaseClock(t, db.db)

		firstID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "same-due-first-id",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        dbNow.Add(-10 * time.Minute),
			ExpiresAt:        dbNow.Add(-5 * time.Minute),
			AvailableAt:      dbNow.Add(-7 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		secondID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "same-due-second-id",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        dbNow.Add(-9 * time.Minute),
			ExpiresAt:        dbNow.Add(-6 * time.Minute),
			AvailableAt:      dbNow.Add(-5 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		claimed, err := db.ClaimDueMessageExpiries("worker-a")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 2 {
			t.Fatalf("expected 2 claimed rows, got %d", len(claimed))
		}
		if claimed[0].ID != firstID || claimed[1].ID != secondID {
			t.Fatalf("expected equal due times to claim in id order [%d %d], got [%d %d]", firstID, secondID, claimed[0].ID, claimed[1].ID)
		}
	})

	t.Run("concurrent workers do not receive duplicate rows", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Now().Add(-1 * time.Minute)
		for i := range 8 {
			insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				MessageID:        fmt.Sprintf("concurrent-%d", i),
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        now.Add(time.Duration(i) * time.Second),
				ExpiresAt:        now.Add(time.Duration(i) * time.Second),
				AvailableAt:      now.Add(time.Duration(i) * time.Second),
				ConfigGeneration: 1,
				State:            models.MessageExpiryStatePending,
			})
		}

		start := make(chan struct{})
		type claimResult struct {
			rows []*models.MessageExpiry
			err  error
		}
		results := make(chan claimResult, 2)

		go func() {
			<-start
			rows, err := db.ClaimDueMessageExpiries("worker-a")
			results <- claimResult{rows: rows, err: err}
		}()
		go func() {
			<-start
			rows, err := db.ClaimDueMessageExpiries("worker-b")
			results <- claimResult{rows: rows, err: err}
		}()

		close(start)
		first := <-results
		second := <-results
		if first.err != nil {
			t.Fatalf("first ClaimDueMessageExpiries returned error: %v", first.err)
		}
		if second.err != nil {
			t.Fatalf("second ClaimDueMessageExpiries returned error: %v", second.err)
		}

		seen := make(map[int64]string)
		total := 0
		for _, result := range []claimResult{first, second} {
			for _, expiry := range result.rows {
				total++
				worker := ""
				if expiry.WorkerID != nil {
					worker = *expiry.WorkerID
				}
				if previous, ok := seen[expiry.ID]; ok {
					t.Fatalf("message expiry %d was claimed by both %q and %q", expiry.ID, previous, worker)
				}
				seen[expiry.ID] = worker
			}
		}

		if total != 8 {
			t.Fatalf("expected all 8 rows to be claimed once, got %d", total)
		}
	})

	t.Run("limits each claim call to one hundred rows", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Now().Add(-2 * time.Minute)
		for i := range 101 {
			insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				MessageID:        fmt.Sprintf("limited-%03d", i),
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        now.Add(time.Duration(i) * time.Millisecond),
				ExpiresAt:        now.Add(time.Duration(i) * time.Millisecond),
				AvailableAt:      now.Add(time.Duration(i) * time.Millisecond),
				ConfigGeneration: 1,
				State:            models.MessageExpiryStatePending,
			})
		}

		claimed, err := db.ClaimDueMessageExpiries("worker-a")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 100 {
			t.Fatalf("expected first claim to return 100 rows, got %d", len(claimed))
		}

		remainder, err := db.ClaimDueMessageExpiries("worker-b")
		if err != nil {
			t.Fatalf("second ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(remainder) != 1 {
			t.Fatalf("expected second claim to return 1 row, got %d", len(remainder))
		}
	})
}

func TestNextPendingMessageExpiryDueAtQuery(t *testing.T) {
	t.Run("returns nil for empty queue", func(t *testing.T) {
		db := newTestDatabase(t)

		dueAt := queryNextPendingMessageExpiryDueAt(t, db.db)
		if dueAt != nil {
			t.Fatalf("expected nil due time for empty queue, got %v", *dueAt)
		}
	})

	t.Run("orders by greatest available and expires", func(t *testing.T) {
		db := newTestDatabase(t)
		base := time.Date(2026, time.March, 12, 12, 0, 0, 0, time.UTC)

		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "later-retry",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base,
			ExpiresAt:        base.Add(2 * time.Minute),
			AvailableAt:      base.Add(7 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "next-due",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        base.Add(time.Minute),
			ExpiresAt:        base.Add(3 * time.Minute),
			AvailableAt:      base.Add(4 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "failed-row",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base.Add(2 * time.Minute),
			ExpiresAt:        base.Add(time.Minute),
			AvailableAt:      base.Add(time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStateFailed,
		})

		dueAt := queryNextPendingMessageExpiryDueAt(t, db.db)
		if dueAt == nil {
			t.Fatal("expected pending queue to return next due time")
		}
		expected := base.Add(4 * time.Minute).UTC().Truncate(time.Microsecond)
		if !dueAt.Equal(expected) {
			t.Fatalf("expected next due time %v, got %v", expected, *dueAt)
		}
	})
}

func TestDeleteClaimedMessageExpiries(t *testing.T) {
	t.Run("deletes matching claimed rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "delete-success")

		claimed := claimSingleMessageExpiry(t, db, "worker-delete")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		affected, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{authorized})
		if err != nil {
			t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 deleted row, got %d", affected)
		}
		if row := queryMessageExpiryByMessageID(t, db.db, "delete-success"); row != nil {
			t.Fatalf("expected claimed row to be deleted, got %+v", row)
		}
	})

	t.Run("lease token mismatch affects zero rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "delete-mismatch")

		claimed := claimSingleMessageExpiry(t, db, "worker-delete")
		_ = authorizeSingleMessageExpiryForDelete(t, db, claimed)
		staleToken := "stale-token"
		staleClaim := *claimed
		staleClaim.LeaseToken = &staleToken

		affected, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{&staleClaim})
		if err != nil {
			t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 0 {
			t.Fatalf("expected 0 deleted rows for stale token, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "delete-mismatch")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected row to remain deleting after stale delete, got %+v", stored)
		}
	})

	t.Run("returns zero after timer teardown removes authorized row", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "delete-removed")

		claimed := claimSingleMessageExpiry(t, db, "worker-delete")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		affected, err := db.InvalidateMessageExpiriesForChannel("guild-1", "channel-1")
		if err != nil {
			t.Fatalf("InvalidateMessageExpiriesForChannel returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected timer teardown to remove 1 authorized row, got %d", affected)
		}

		deleted, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{authorized})
		if err != nil {
			t.Fatalf("DeleteClaimedMessageExpiries returned error after teardown: %v", err)
		}
		if deleted != 0 {
			t.Fatalf("expected delete finalization to become a no-op after teardown, got %d", deleted)
		}
		if row := queryMessageExpiryByMessageID(t, db.db, "delete-removed"); row != nil {
			t.Fatalf("expected teardown-removed row to stay absent, got %+v", row)
		}
	})
}

func TestAuthorizeClaimedMessageExpiriesForDelete(t *testing.T) {
	t.Run("marks matching leased rows deleting", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-success")

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed.ID {
			t.Fatalf("expected matching claim to authorize, got %+v", authorized)
		}
		if authorized[0].State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected authorized row state deleting, got %+v", authorized[0])
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-success")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected stored row to transition to deleting, got %+v", stored)
		}
		if stored.LeaseUntil == nil || stored.LeaseUntil.Before(time.Now().Add(9*time.Minute)) {
			t.Fatalf("expected authorize to refresh deleting lease into the future, got %+v", stored)
		}
	})

	t.Run("refreshes lease so reaper cannot reclaim an in-flight deleting row", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-refresh")

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		if _, err := db.db.Exec(`
			UPDATE message_expiries
			SET lease_until = clock_timestamp() - interval '1 second'
			WHERE id = $1
		`, claimed.ID); err != nil {
			t.Fatalf("failed to force near-expired lease: %v", err)
		}

		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 {
			t.Fatalf("expected 1 authorized row, got %+v", authorized)
		}
		if authorized[0].LeaseUntil == nil || authorized[0].LeaseUntil.Before(time.Now().Add(9*time.Minute)) {
			t.Fatalf("expected authorize to extend lease for in-flight delete, got %+v", authorized[0])
		}

		affected, err := db.ReapExpiredMessageExpiryLeases()
		if err != nil {
			t.Fatalf("ReapExpiredMessageExpiryLeases returned error: %v", err)
		}
		if affected != 0 {
			t.Fatalf("expected refreshed deleting lease not to be reaped, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-refresh")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected refreshed row to remain deleting after reap, got %+v", stored)
		}
	})

	t.Run("re-authorizes still-owned deleting rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-revalidate")

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("first AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed.ID {
			t.Fatalf("expected first authorize to return claimed row, got %+v", authorized)
		}

		reauthorized, err := db.AuthorizeClaimedMessageExpiriesForDelete(authorized)
		if err != nil {
			t.Fatalf("second AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(reauthorized) != 1 || reauthorized[0].ID != claimed.ID {
			t.Fatalf("expected re-authorization to keep owned deleting row, got %+v", reauthorized)
		}
		if reauthorized[0].State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected re-authorized row state deleting, got %+v", reauthorized[0])
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-revalidate")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected stored row to remain deleting after re-authorization, got %+v", stored)
		}
	})

	t.Run("authorizes music URL notice rows without timer channel config", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := queryDatabaseClock(t, db.db).Add(-2 * time.Minute)
		expiresAt := createdAt.Add(time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "music-text",
			MessageID:        "authorize-music-url-notice",
			Source:           models.MessageExpirySourceMusicURLNotice,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: 0,
			State:            models.MessageExpiryStatePending,
		})

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed.ID {
			t.Fatalf("expected music URL notice claim to authorize, got %+v", authorized)
		}
		if authorized[0].State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected authorized notice row state deleting, got %+v", authorized[0])
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-music-url-notice")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected stored notice row to transition to deleting, got %+v", stored)
		}
	})

	t.Run("returns only currently owned subset", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-owned")
		seedDueMessageExpiry(t, db.db, "authorize-stale")

		claimed, err := db.ClaimDueMessageExpiries("worker-authorize")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 2 {
			t.Fatalf("expected 2 claimed rows, got %d", len(claimed))
		}

		staleToken := "stale-token"
		mixed := []*models.MessageExpiry{claimed[0], {ID: claimed[1].ID, LeaseToken: &staleToken}}
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete(mixed)
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed[0].ID {
			t.Fatalf("expected only owned subset to authorize, got %+v", authorized)
		}

		owned := queryMessageExpiryByMessageID(t, db.db, "authorize-owned")
		if owned == nil || owned.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected owned row to transition to deleting, got %+v", owned)
		}
		stale := queryMessageExpiryByMessageID(t, db.db, "authorize-stale")
		if stale == nil || stale.State != models.MessageExpiryStateLeased {
			t.Fatalf("expected stale row to remain leased, got %+v", stale)
		}
	})

	t.Run("rejects claims when live config no longer authorizes timer delete", func(t *testing.T) {
		tests := []struct {
			name        string
			updateQuery string
			args        []any
		}{
			{
				name:        "disabled config",
				updateQuery: `UPDATE channels SET enabled = false, updated_at = CURRENT_TIMESTAMP WHERE guild_id = $1 AND channel_id = $2`,
				args:        []any{"guild-1", "channel-1"},
			},
			{
				name:        "mode switched away from timer",
				updateQuery: `UPDATE channels SET option = 'inactive', interval = 300, last_activity = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP WHERE guild_id = $1 AND channel_id = $2`,
				args:        []any{"guild-1", "channel-1"},
			},
			{
				name:        "generation advanced",
				updateQuery: `UPDATE channels SET config_generation = config_generation + 1, updated_at = CURRENT_TIMESTAMP WHERE guild_id = $1 AND channel_id = $2`,
				args:        []any{"guild-1", "channel-1"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				db := newTestDatabase(t)
				seedDueMessageExpiry(t, db.db, "authorize-rejected")

				claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
				if _, err := db.db.Exec(tc.updateQuery, tc.args...); err != nil {
					t.Fatalf("failed to update live config for %s: %v", tc.name, err)
				}

				authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
				if err != nil {
					t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
				}
				if len(authorized) != 0 {
					t.Fatalf("expected no authorization after %s, got %+v", tc.name, authorized)
				}

				stored := queryMessageExpiryByMessageID(t, db.db, "authorize-rejected")
				if stored == nil || stored.State != models.MessageExpiryStateLeased {
					t.Fatalf("expected claimed row to remain leased after %s, got %+v", tc.name, stored)
				}
			})
		}
	})
}

func TestReleaseClaimedMessageExpiries(t *testing.T) {
	t.Run("returns claimed rows to pending with retry delay and error", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "release-success")

		claimed := claimSingleMessageExpiry(t, db, "worker-release")
		before := queryDatabaseClock(t, db.db)
		affected, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{claimed}, 2*time.Second, "rate limited")
		if err != nil {
			t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 released row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "release-success")
		if stored == nil {
			t.Fatal("expected released row to remain in queue")
		}
		if stored.State != models.MessageExpiryStatePending {
			t.Fatalf("expected released row to be pending, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected release to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "rate limited" {
			t.Fatalf("expected release to store last error, got %+v", stored)
		}
		after := queryDatabaseClock(t, db.db)
		assertTimeBetween(t, stored.AvailableAt, before.Add(2*time.Second), after.Add(3*time.Second))
	})

	t.Run("returns authorized deleting rows to pending with retry delay and error", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "release-deleting")

		claimed := claimSingleMessageExpiry(t, db, "worker-release")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		before := queryDatabaseClock(t, db.db)
		affected, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{authorized}, 3*time.Second, "temporary delete failure")
		if err != nil {
			t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 released deleting row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "release-deleting")
		if stored == nil {
			t.Fatal("expected released deleting row to remain in queue")
		}
		if stored.State != models.MessageExpiryStatePending {
			t.Fatalf("expected released deleting row to be pending, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected deleting release to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "temporary delete failure" {
			t.Fatalf("expected deleting release to store last error, got %+v", stored)
		}
		after := queryDatabaseClock(t, db.db)
		assertTimeBetween(t, stored.AvailableAt, before.Add(3*time.Second), after.Add(4*time.Second))
	})

	t.Run("lease token mismatch affects zero rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "release-mismatch")

		claimed := claimSingleMessageExpiry(t, db, "worker-release")
		staleToken := "stale-token"
		staleClaim := *claimed
		staleClaim.LeaseToken = &staleToken

		affected, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{&staleClaim}, time.Second, "retry later")
		if err != nil {
			t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 0 {
			t.Fatalf("expected 0 released rows for stale token, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "release-mismatch")
		if stored == nil || stored.State != models.MessageExpiryStateLeased {
			t.Fatalf("expected row to remain leased after stale release, got %+v", stored)
		}
	})
}

func TestMarkClaimedMessageExpiriesFailed(t *testing.T) {
	t.Run("marks leased rows failed", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "failed-claim")

		claimed := claimSingleMessageExpiry(t, db, "worker-fail")
		affected, err := db.MarkClaimedMessageExpiriesFailed([]*models.MessageExpiry{claimed}, "missing permissions")
		if err != nil {
			t.Fatalf("MarkClaimedMessageExpiriesFailed returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 failed row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "failed-claim")
		if stored == nil {
			t.Fatal("expected failed row to remain stored")
		}
		if stored.State != models.MessageExpiryStateFailed {
			t.Fatalf("expected state=failed, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected fail path to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "missing permissions" {
			t.Fatalf("expected fail path to retain last error, got %+v", stored)
		}
	})

	t.Run("marks authorized deleting rows failed", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "failed-deleting")

		claimed := claimSingleMessageExpiry(t, db, "worker-fail")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		affected, err := db.MarkClaimedMessageExpiriesFailed([]*models.MessageExpiry{authorized}, "discord delete permanently failed")
		if err != nil {
			t.Fatalf("MarkClaimedMessageExpiriesFailed returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 failed deleting row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "failed-deleting")
		if stored == nil {
			t.Fatal("expected failed deleting row to remain stored")
		}
		if stored.State != models.MessageExpiryStateFailed {
			t.Fatalf("expected deleting row state=failed, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected deleting fail path to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "discord delete permanently failed" {
			t.Fatalf("expected deleting fail path to retain last error, got %+v", stored)
		}
	})
}

func TestInvalidateMessageExpiriesForChannel(t *testing.T) {
	db := newTestDatabase(t)
	now := time.Now().Add(-1 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-pending-1",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-pending-2",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	leaseToken := "active-lease"
	workerID := "worker-active"
	leaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-leased",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
	})
	deletingToken := "active-deleting"
	deletingWorker := "worker-deleting"
	deletingLeaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-deleting",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &deletingToken,
		LeaseUntil:       &deletingLeaseUntil,
		WorkerID:         &deletingWorker,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        now,
		ExpiresAt:        now.Add(time.Minute),
		AvailableAt:      now.Add(time.Minute),
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-2",
		MessageID:        "invalidate-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	affected, err := db.InvalidateMessageExpiriesForChannel("guild-1", "channel-1")
	if err != nil {
		t.Fatalf("InvalidateMessageExpiriesForChannel returned error: %v", err)
	}
	if affected != 4 {
		t.Fatalf("expected 4 invalidated queued rows, got %d", affected)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-pending-1"); row != nil {
		t.Fatalf("expected pending row 1 to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-pending-2"); row != nil {
		t.Fatalf("expected pending row 2 to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-leased"); row != nil {
		t.Fatalf("expected leased row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-deleting"); row != nil {
		t.Fatalf("expected deleting row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-notice"); row == nil || row.Source != models.MessageExpirySourceMusicURLNotice {
		t.Fatalf("expected music URL notice row to remain queued after timer invalidation, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-other-channel"); row == nil || row.State != models.MessageExpiryStatePending {
		t.Fatalf("expected other channel row to remain pending, got %+v", row)
	}
}

func TestRecomputePendingMessageExpiriesForChannel(t *testing.T) {
	db := newTestDatabase(t)
	createdA := time.Date(2026, time.March, 13, 12, 0, 0, 0, time.UTC)
	createdB := createdA.Add(30 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-pending-a",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-pending-b",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        createdB,
		ExpiresAt:        createdB.Add(10 * time.Minute),
		AvailableAt:      createdB.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	leaseToken := "lease-keep"
	workerID := "worker-keep"
	leaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-leased",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
	})
	recomputeNoticeExpiresAt := createdA.Add(2 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        createdA,
		ExpiresAt:        recomputeNoticeExpiresAt,
		AvailableAt:      recomputeNoticeExpiresAt,
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-2",
		MessageID:        "recompute-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	affected, err := db.RecomputePendingMessageExpiriesForChannel("guild-1", "channel-1", 5*time.Minute, 9)
	if err != nil {
		t.Fatalf("RecomputePendingMessageExpiriesForChannel returned error: %v", err)
	}
	if affected != 2 {
		t.Fatalf("expected 2 recomputed pending rows, got %d", affected)
	}

	rowA := queryMessageExpiryByMessageID(t, db.db, "recompute-pending-a")
	if rowA == nil {
		t.Fatal("expected recomputed pending row a to exist")
	}
	if !rowA.ExpiresAt.Equal(createdA.Add(5*time.Minute)) || !rowA.AvailableAt.Equal(createdA.Add(5*time.Minute)) {
		t.Fatalf("expected recomputed pending row a to use created_at + 5m, got %+v", rowA)
	}
	if rowA.ConfigGeneration != 9 {
		t.Fatalf("expected recomputed pending row a generation 9, got %+v", rowA)
	}

	rowB := queryMessageExpiryByMessageID(t, db.db, "recompute-pending-b")
	if rowB == nil {
		t.Fatal("expected recomputed pending row b to exist")
	}
	if !rowB.ExpiresAt.Equal(createdB.Add(5*time.Minute)) || !rowB.AvailableAt.Equal(createdB.Add(5*time.Minute)) {
		t.Fatalf("expected recomputed pending row b to use created_at + 5m, got %+v", rowB)
	}
	if rowB.ConfigGeneration != 9 {
		t.Fatalf("expected recomputed pending row b generation 9, got %+v", rowB)
	}

	leased := queryMessageExpiryByMessageID(t, db.db, "recompute-leased")
	if leased == nil || leased.State != models.MessageExpiryStateLeased || leased.ConfigGeneration != 1 {
		t.Fatalf("expected leased row to remain untouched, got %+v", leased)
	}
	notice := queryMessageExpiryByMessageID(t, db.db, "recompute-notice")
	if notice == nil || !notice.ExpiresAt.Equal(recomputeNoticeExpiresAt) || notice.ConfigGeneration != 0 {
		t.Fatalf("expected music URL notice row to remain untouched, got %+v", notice)
	}
	other := queryMessageExpiryByMessageID(t, db.db, "recompute-other-channel")
	if other == nil || other.ConfigGeneration != 1 {
		t.Fatalf("expected other channel row to remain untouched, got %+v", other)
	}
}

func TestRequeueMessageExpiriesForChannel(t *testing.T) {
	db := newTestDatabase(t)
	createdA := time.Date(2026, time.March, 13, 12, 0, 0, 0, time.UTC)
	createdB := createdA.Add(30 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-pending-a",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	leaseToken := "lease-requeue"
	workerID := "worker-requeue"
	leaseUntil := time.Now().Add(10 * time.Second)
	claimedID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-leased",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        createdB,
		ExpiresAt:        createdB.Add(10 * time.Minute),
		AvailableAt:      createdB.Add(10 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
	})
	deletingToken := "lease-deleting"
	deletingWorker := "worker-deleting"
	deletingLeaseUntil := time.Now().Add(15 * time.Second)
	deletingID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-deleting",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdB.Add(30 * time.Second),
		ExpiresAt:        createdB.Add(11 * time.Minute),
		AvailableAt:      createdB.Add(11 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         3,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &deletingToken,
		LeaseUntil:       &deletingLeaseUntil,
		WorkerID:         &deletingWorker,
	})
	requeueNoticeExpiresAt := createdA.Add(2 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        createdA,
		ExpiresAt:        requeueNoticeExpiresAt,
		AvailableAt:      requeueNoticeExpiresAt,
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-2",
		MessageID:        "requeue-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	affected, err := db.RequeueMessageExpiriesForChannel("guild-1", "channel-1", 5*time.Minute, 9)
	if err != nil {
		t.Fatalf("RequeueMessageExpiriesForChannel returned error: %v", err)
	}
	if affected != 3 {
		t.Fatalf("expected 3 requeued rows, got %d", affected)
	}

	rowA := queryMessageExpiryByMessageID(t, db.db, "requeue-pending-a")
	if rowA == nil {
		t.Fatal("expected requeued pending row a to exist")
	}
	if !rowA.ExpiresAt.Equal(createdA.Add(5*time.Minute)) || !rowA.AvailableAt.Equal(createdA.Add(5*time.Minute)) {
		t.Fatalf("expected requeued pending row a to use created_at + 5m, got %+v", rowA)
	}
	if rowA.ConfigGeneration != 9 || rowA.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued pending row a generation/state to update, got %+v", rowA)
	}

	leased := queryMessageExpiryByMessageID(t, db.db, "requeue-leased")
	if leased == nil {
		t.Fatal("expected requeued leased row to exist")
	}
	if !leased.ExpiresAt.Equal(createdB.Add(5*time.Minute)) || !leased.AvailableAt.Equal(createdB.Add(5*time.Minute)) {
		t.Fatalf("expected requeued leased row to use created_at + 5m, got %+v", leased)
	}
	if leased.ConfigGeneration != 9 || leased.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued leased row generation/state to update, got %+v", leased)
	}
	if leased.LeaseToken != nil || leased.LeaseUntil != nil || leased.WorkerID != nil {
		t.Fatalf("expected requeued leased row to clear lease fields, got %+v", leased)
	}
	if leased.Attempts != 0 {
		t.Fatalf("expected requeued leased row attempts to reset, got %+v", leased)
	}

	deleting := queryMessageExpiryByMessageID(t, db.db, "requeue-deleting")
	if deleting == nil {
		t.Fatal("expected deleting row to exist")
	}
	if deleting.State != models.MessageExpiryStatePending || deleting.ConfigGeneration != 9 {
		t.Fatalf("expected deleting row to be safely requeued, got %+v", deleting)
	}
	if !deleting.ExpiresAt.Equal(deleting.CreatedAt.Add(5*time.Minute)) || !deleting.AvailableAt.Equal(deleting.CreatedAt.Add(5*time.Minute)) {
		t.Fatalf("expected requeued deleting row to use created_at + 5m, got %+v", deleting)
	}
	if deleting.LeaseToken != nil || deleting.LeaseUntil != nil || deleting.WorkerID != nil {
		t.Fatalf("expected requeued deleting row to clear stale delete lease fields, got %+v", deleting)
	}
	if deleting.Attempts != 0 || deleting.LastError != nil {
		t.Fatalf("expected requeued deleting row to reset retry metadata, got %+v", deleting)
	}

	deleted, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{{ID: claimedID, LeaseToken: &leaseToken}})
	if err != nil {
		t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("expected stale pre-requeue lease token delete to affect 0 rows, got %d", deleted)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "requeue-leased"); row == nil || row.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued leased row to remain pending after stale delete attempt, got %+v", row)
	}

	deleted, err = db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{{ID: deletingID, LeaseToken: &deletingToken}})
	if err != nil {
		t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("expected stale deleting lease token delete to affect 0 rows after requeue, got %d", deleted)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "requeue-deleting"); row == nil || row.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued deleting row to remain pending after stale delete attempt, got %+v", row)
	}

	released, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{{ID: deletingID, LeaseToken: &deletingToken}}, time.Second, "stale delete retry")
	if err != nil {
		t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
	}
	if released != 0 {
		t.Fatalf("expected stale deleting lease token release to affect 0 rows after requeue, got %d", released)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "requeue-deleting"); row == nil || row.State != models.MessageExpiryStatePending || row.LastError != nil {
		t.Fatalf("expected requeued deleting row to remain unchanged after stale release attempt, got %+v", row)
	}

	notice := queryMessageExpiryByMessageID(t, db.db, "requeue-notice")
	if notice == nil || !notice.ExpiresAt.Equal(requeueNoticeExpiresAt) || notice.ConfigGeneration != 0 {
		t.Fatalf("expected music URL notice row to remain untouched by timer requeue, got %+v", notice)
	}

	other := queryMessageExpiryByMessageID(t, db.db, "requeue-other-channel")
	if other == nil || other.ConfigGeneration != 1 {
		t.Fatalf("expected other channel row to remain untouched, got %+v", other)
	}
}

func TestReapExpiredMessageExpiryLeases(t *testing.T) {
	db := newTestDatabase(t)
	now := time.Now().Add(-1 * time.Minute)
	expiredToken := "expired-lease"
	expiredWorker := "worker-expired"
	expiredLeaseUntil := time.Now().Add(-5 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "reap-expired",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &expiredToken,
		LeaseUntil:       &expiredLeaseUntil,
		WorkerID:         &expiredWorker,
	})
	activeToken := "active-lease"
	activeWorker := "worker-active"
	activeLeaseUntil := time.Now().Add(20 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "reap-active",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &activeToken,
		LeaseUntil:       &activeLeaseUntil,
		WorkerID:         &activeWorker,
	})
	expiredDeletingToken := "expired-deleting"
	expiredDeletingWorker := "worker-expired-deleting"
	expiredDeletingLeaseUntil := time.Now().Add(-3 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "reap-expired-deleting",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &expiredDeletingToken,
		LeaseUntil:       &expiredDeletingLeaseUntil,
		WorkerID:         &expiredDeletingWorker,
	})

	before := time.Now()
	affected, err := db.ReapExpiredMessageExpiryLeases()
	if err != nil {
		t.Fatalf("ReapExpiredMessageExpiryLeases returned error: %v", err)
	}
	if affected != 2 {
		t.Fatalf("expected 2 reaped rows, got %d", affected)
	}

	expired := queryMessageExpiryByMessageID(t, db.db, "reap-expired")
	if expired == nil {
		t.Fatal("expected expired leased row to remain in queue")
	}
	if expired.State != models.MessageExpiryStatePending {
		t.Fatalf("expected expired leased row to return to pending, got %+v", expired)
	}
	if expired.LeaseToken != nil || expired.LeaseUntil != nil || expired.WorkerID != nil {
		t.Fatalf("expected reaper to clear lease fields, got %+v", expired)
	}
	assertTimeBetween(t, expired.AvailableAt, before.Add(-time.Second), time.Now().Add(time.Second))

	expiredDeleting := queryMessageExpiryByMessageID(t, db.db, "reap-expired-deleting")
	if expiredDeleting == nil {
		t.Fatal("expected expired deleting row to remain in queue")
	}
	if expiredDeleting.State != models.MessageExpiryStatePending {
		t.Fatalf("expected expired deleting row to return to pending, got %+v", expiredDeleting)
	}
	if expiredDeleting.LeaseToken != nil || expiredDeleting.LeaseUntil != nil || expiredDeleting.WorkerID != nil {
		t.Fatalf("expected expired deleting row to clear lease fields, got %+v", expiredDeleting)
	}

	active := queryMessageExpiryByMessageID(t, db.db, "reap-active")
	if active == nil || active.State != models.MessageExpiryStateLeased {
		t.Fatalf("expected active lease to remain leased, got %+v", active)
	}
}

type channelRow struct {
	Enabled          bool
	Option           string
	Interval         int
	LastActivity     *time.Time
	ConfigGeneration *int64
}

func claimSingleMessageExpiry(t *testing.T, db *Database, workerID string) *models.MessageExpiry {
	t.Helper()

	claimed, err := db.ClaimDueMessageExpiries(workerID)
	if err != nil {
		t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("expected one claimed row, got %d", len(claimed))
	}

	return claimed[0]
}

func authorizeSingleMessageExpiryForDelete(t *testing.T, db *Database, claimed *models.MessageExpiry) *models.MessageExpiry {
	t.Helper()

	authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
	if err != nil {
		t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
	}
	if len(authorized) != 1 {
		t.Fatalf("expected one authorized row, got %d", len(authorized))
	}

	return authorized[0]
}

func seedDueMessageExpiry(t *testing.T, db *sql.DB, messageID string) int64 {
	t.Helper()

	createdAt := queryDatabaseClock(t, db).Add(-10 * time.Minute)
	expiresAt := createdAt.Add(10 * time.Minute)
	if _, err := db.Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, true, 'timer', 600, NULL)
		ON CONFLICT (guild_id, channel_id) DO NOTHING
	`, "guild-1", "channel-1"); err != nil {
		t.Fatalf("failed to seed timer channel for message expiry: %v", err)
	}

	return insertMessageExpiryRow(t, db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        messageID,
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdAt,
		ExpiresAt:        expiresAt,
		AvailableAt:      expiresAt,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
}

func insertMessageExpiryRow(t *testing.T, db *sql.DB, expiry *models.MessageExpiry) int64 {
	t.Helper()

	if expiry == nil {
		t.Fatal("expected message expiry seed data")
	}
	if expiry.State == "" {
		expiry.State = models.MessageExpiryStatePending
	}
	if expiry.Source == "" {
		expiry.Source = models.MessageExpirySourceUserMessage
	}

	var id int64
	if err := db.QueryRow(`
		INSERT INTO message_expiries (
			guild_id,
			channel_id,
			message_id,
			source,
			created_at,
			expires_at,
			available_at,
			config_generation,
			attempts,
			state,
			lease_token,
			lease_until,
			worker_id,
			last_error
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		RETURNING id
	`, expiry.GuildID, expiry.ChannelID, expiry.MessageID, expiry.Source, expiry.CreatedAt, expiry.ExpiresAt, expiry.AvailableAt, expiry.ConfigGeneration, expiry.Attempts, expiry.State, expiry.LeaseToken, expiry.LeaseUntil, expiry.WorkerID, expiry.LastError).Scan(&id); err != nil {
		t.Fatalf("failed to insert message expiry row: %v", err)
	}

	return id
}

func queryMessageExpiryByMessageID(t *testing.T, db *sql.DB, messageID string) *models.MessageExpiry {
	t.Helper()

	row := db.QueryRow(`
		SELECT id, guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, attempts, state, lease_token, lease_until, worker_id, last_error, inserted_at, updated_at
		FROM message_expiries
		WHERE message_id = $1
	`, messageID)

	expiry := &models.MessageExpiry{}
	if err := scanMessageExpiry(row, expiry); err != nil {
		if err == sql.ErrNoRows {
			return nil
		}
		t.Fatalf("failed to query message expiry row %q: %v", messageID, err)
	}

	return expiry
}

func assertTimeBetween(t *testing.T, got, lower, upper time.Time) {
	t.Helper()

	if got.Before(lower) || got.After(upper) {
		t.Fatalf("expected time %v to be between %v and %v", got, lower, upper)
	}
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

	if _, err := db.Exec(`TRUNCATE TABLE channels, message_expiries, music_channels, tts_channels, tts_role_grants, tts_role_grant_recoveries, tts_role_grant_receipts, tts_user_voices RESTART IDENTITY CASCADE`); err != nil {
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

func queryDatabaseClock(t *testing.T, db *sql.DB) time.Time {
	t.Helper()

	var dbNow time.Time
	if err := db.QueryRow(`SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
		t.Fatalf("failed to query database clock: %v", err)
	}

	return dbNow.UTC()
}

func queryNextPendingMessageExpiryDueAt(t *testing.T, db *sql.DB) *time.Time {
	t.Helper()

	var dueAt time.Time
	err := db.QueryRow(`
		SELECT GREATEST(available_at, expires_at) AS due_at
		FROM message_expiries
		WHERE state = 'pending'
		ORDER BY GREATEST(available_at, expires_at), id
		LIMIT 1
	`).Scan(&dueAt)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil
		}
		t.Fatalf("failed to query next pending message expiry due time: %v", err)
	}

	normalized := dueAt.UTC().Truncate(time.Microsecond)
	return &normalized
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
