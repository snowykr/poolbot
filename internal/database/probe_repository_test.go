package database

import (
	"errors"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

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
