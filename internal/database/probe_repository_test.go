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

	for i, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			guildID := "guild-" + testCase.name
			userID := "user-" + testCase.name
			probeVoiceKey := testCases[(i+1)%len(testCases)].voiceKey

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
				probeVoiceKey,
			)
			if err != nil {
				t.Fatalf("ProvisionProbeTTSStateIfUnchanged returned error: %v", err)
			}
			if probeChannel == nil || probeVoice == nil || probeVoice.VoiceKey != probeVoiceKey {
				t.Fatalf("expected probe channel and voice %q, got channel=%+v voice=%+v", probeVoiceKey, probeChannel, probeVoice)
			}

			if restored, err := db.RestoreProbeTTSStateIfUnchanged(nil, probeChannel, snapshot, probeVoice, guildID, userID); err != nil || !restored {
				t.Fatalf("expected probe state to restore, got restored=%t err=%v", restored, err)
			}
			if channel, err := db.GetTTSChannelConfig(guildID); err != nil || channel != nil {
				t.Fatalf("expected probe-created channel to be removed, got channel=%+v err=%v", channel, err)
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

func TestCartesiaVoiceKeySameAsCurrentProvisionsAndRestores(t *testing.T) {
	db := newTestDatabase(t)
	const (
		guildID   = "guild-1"
		userID    = "user-1"
		voiceKey  = tts.VoiceKeyCartesiaHaeun
		channelID = "probe-channel"
	)
	createdAt := time.Date(2026, time.April, 2, 9, 0, 0, 0, time.UTC)
	updatedAt := createdAt.Add(15 * time.Minute)
	if _, err := db.db.Exec(`
		INSERT INTO tts_user_voices (guild_id, user_id, voice_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5)
	`, guildID, userID, voiceKey, createdAt, updatedAt); err != nil {
		t.Fatalf("failed to seed TTS user voice snapshot: %v", err)
	}
	snapshot, err := db.GetTTSUserVoice(guildID, userID)
	if err != nil || snapshot == nil || snapshot.VoiceKey != voiceKey {
		t.Fatalf("expected persisted voice %q, got voice=%+v err=%v", voiceKey, snapshot, err)
	}

	probeChannel, probeVoice, err := db.ProvisionProbeTTSStateIfUnchanged(
		nil,
		snapshot,
		&models.TTSChannelConfig{
			GuildID:   guildID,
			ChannelID: stringPtr(channelID),
			Enabled:   true,
		},
		guildID,
		userID,
		voiceKey,
	)
	if err != nil {
		t.Fatalf("ProvisionProbeTTSStateIfUnchanged returned error: %v", err)
	}
	assertTTSChannelConfig(t, probeChannel, &ttsChannelRow{
		guildID:   guildID,
		channelID: stringPtr(channelID),
		enabled:   true,
	})
	if probeVoice == nil || probeVoice.VoiceKey != voiceKey || probeVoice.ID != snapshot.ID || !probeVoice.CreatedAt.Equal(createdAt) || probeVoice.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("expected same voice row and key with refreshed updated_at, got snapshot=%+v probe=%+v", snapshot, probeVoice)
	}

	if restored, err := db.RestoreProbeTTSStateIfUnchanged(nil, probeChannel, snapshot, probeVoice, guildID, userID); err != nil || !restored {
		t.Fatalf("expected probe state to restore, got restored=%t err=%v", restored, err)
	}
	if channel, err := db.GetTTSChannelConfig(guildID); err != nil || channel != nil {
		t.Fatalf("expected probe-created channel to be removed, got channel=%+v err=%v", channel, err)
	}
	restored, err := db.GetTTSUserVoice(guildID, userID)
	if err != nil || restored == nil || restored.VoiceKey != voiceKey || restored.ID != snapshot.ID || !restored.CreatedAt.Equal(createdAt) || !restored.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("expected original same-key voice row after restore, got snapshot=%+v restored=%+v err=%v", snapshot, restored, err)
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

	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		enabled:           true,
	})
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil || previousChannel == nil {
		t.Fatalf("expected seeded TTS channel snapshot, got channel=%+v err=%v", previousChannel, err)
	}
	previousVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil || previousVoice == nil {
		t.Fatalf("expected seeded TTS voice snapshot, got voice=%+v err=%v", previousVoice, err)
	}

	if _, err := db.UpsertTTSChannelID("guild-1", "live-channel"); err != nil {
		t.Fatalf("UpsertTTSChannelID returned error for concurrent live change: %v", err)
	}
	if _, err := db.UpsertTTSExternalBotUserID("guild-1", "live-bot"); err != nil {
		t.Fatalf("UpsertTTSExternalBotUserID returned error for concurrent live change: %v", err)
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
	db := newNonUTCTTSTestDatabase(t)
	kst := time.FixedZone("KST", 9*60*60)
	channelCreatedAt := time.Date(2026, time.April, 1, 21, 0, 0, 123456000, kst)
	channelUpdatedAt := channelCreatedAt.Add(10*time.Minute + time.Microsecond)
	voiceCreatedAt := time.Date(2026, time.April, 2, 18, 0, 0, 654321000, kst)
	voiceUpdatedAt := voiceCreatedAt.Add(15*time.Minute + 2*time.Microsecond)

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
	assertTTSTimestampsUTC(t, previousChannel.CreatedAt, previousChannel.UpdatedAt)
	assertTTSTimestampsUTC(t, previousVoice.CreatedAt, previousVoice.UpdatedAt)
	if !previousChannel.CreatedAt.Equal(channelCreatedAt) || !previousChannel.UpdatedAt.Equal(channelUpdatedAt) ||
		!previousVoice.CreatedAt.Equal(voiceCreatedAt) || !previousVoice.UpdatedAt.Equal(voiceUpdatedAt) {
		t.Fatalf("expected exact seeded timestamps, got channel=%+v voice=%+v", previousChannel, previousVoice)
	}

	beforeApply := queryDatabaseClock(t, db.db)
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
	afterApply := queryDatabaseClock(t, db.db)
	if probeChannel == nil || probeChannel.ConfigGeneration != 13 || probeVoice == nil || probeVoice.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected probe state to differ from the prior snapshot, got channel=%+v voice=%+v", probeChannel, probeVoice)
	}
	assertTTSTimestampsUTC(t, probeChannel.CreatedAt, probeChannel.UpdatedAt)
	assertTTSTimestampsUTC(t, probeVoice.CreatedAt, probeVoice.UpdatedAt)
	if !probeChannel.CreatedAt.Equal(channelCreatedAt) || !probeVoice.CreatedAt.Equal(voiceCreatedAt) {
		t.Fatalf("probe apply changed created_at: channel=%+v voice=%+v", probeChannel, probeVoice)
	}
	assertTimeBetween(t, probeChannel.UpdatedAt, beforeApply, afterApply)
	assertTimeBetween(t, probeVoice.UpdatedAt, beforeApply, afterApply)

	if restored, err := db.RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel, previousVoice, probeVoice, "guild-1", "user-1"); err != nil || !restored {
		t.Fatalf("expected probe state to restore, got restored=%t err=%v", restored, err)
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
	if restoredChannel.ID != 11 || restoredChannel.ConfigGeneration != 12 {
		t.Fatalf("expected restored channel ID 11 and config_generation 12, got ID=%d generation=%d", restoredChannel.ID, restoredChannel.ConfigGeneration)
	}
	assertTTSTimestampsUTC(t, restoredChannel.CreatedAt, restoredChannel.UpdatedAt)
	if !restoredChannel.CreatedAt.Equal(channelCreatedAt) || !restoredChannel.UpdatedAt.Equal(channelUpdatedAt) {
		t.Fatalf("expected restored channel timestamps (%s, %s), got (%s, %s)", channelCreatedAt, channelUpdatedAt, restoredChannel.CreatedAt, restoredChannel.UpdatedAt)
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
	if restoredVoice.ID != 44 {
		t.Fatalf("expected restored voice ID 44, got %d", restoredVoice.ID)
	}
	assertTTSTimestampsUTC(t, restoredVoice.CreatedAt, restoredVoice.UpdatedAt)
	if !restoredVoice.CreatedAt.Equal(voiceCreatedAt) || !restoredVoice.UpdatedAt.Equal(voiceUpdatedAt) {
		t.Fatalf("expected restored voice timestamps (%s, %s), got (%s, %s)", voiceCreatedAt, voiceUpdatedAt, restoredVoice.CreatedAt, restoredVoice.UpdatedAt)
	}
}

func TestProbeTTSStateCASPreservesTimestampOnlyChanges(t *testing.T) {
	db := newNonUTCTTSTestDatabase(t)

	for _, tc := range []struct {
		table  string
		update string
	}{
		{table: "tts_channels", update: `UPDATE tts_channels SET updated_at = updated_at + interval '1 microsecond' WHERE guild_id = $1 RETURNING updated_at`},
		{table: "tts_user_voices", update: `UPDATE tts_user_voices SET updated_at = updated_at WHERE guild_id = $1 RETURNING updated_at`},
	} {
		t.Run(tc.table, func(t *testing.T) {
			guildID := "guild-" + tc.table
			const userID = "user-1"
			config := &models.TTSChannelConfig{GuildID: guildID, ChannelID: stringPtr("probe-channel"), Enabled: true}
			owner := mustConn(t.Context(), t, db.db)
			beforeApply := queryDatabaseClock(t, db.db)
			channel, voice, err := db.ProvisionProbeTTSStateIfUnchanged(nil, nil, config, guildID, userID, tts.VoiceKeyEdgeFemale)
			afterApply := queryDatabaseClock(t, db.db)
			if err != nil || channel == nil || voice == nil {
				t.Fatalf("expected probe-created rows, got channel=%+v voice=%+v err=%v", channel, voice, err)
			}
			assertTTSTimestampsUTC(t, channel.CreatedAt, channel.UpdatedAt)
			assertTTSTimestampsUTC(t, voice.CreatedAt, voice.UpdatedAt)
			assertTimeBetween(t, channel.CreatedAt, beforeApply, afterApply)
			assertTimeBetween(t, channel.UpdatedAt, beforeApply, afterApply)
			assertTimeBetween(t, voice.CreatedAt, beforeApply, afterApply)
			assertTimeBetween(t, voice.UpdatedAt, beforeApply, afterApply)

			// A different session changes only updated_at. For user voices the
			// installed BEFORE UPDATE trigger supplies the actual value.
			var ownerUpdatedAt time.Time
			if err := owner.QueryRowContext(t.Context(), tc.update, guildID).Scan(&ownerUpdatedAt); err != nil {
				t.Fatalf("failed to advance %s updated_at: %v", tc.table, err)
			}
			previousUpdatedAt := channel.UpdatedAt
			if tc.table == "tts_user_voices" {
				previousUpdatedAt = voice.UpdatedAt
			}
			if !ownerUpdatedAt.After(previousUpdatedAt) {
				t.Fatalf("%s fixture must advance updated_at: got %v after %v", tc.table, ownerUpdatedAt, previousUpdatedAt)
			}
			nextConfig := &models.TTSChannelConfig{GuildID: guildID, ChannelID: stringPtr("other-channel"), Enabled: true}
			if _, _, err := db.ProvisionProbeTTSStateIfUnchanged(channel, voice, nextConfig, guildID, userID, tts.VoiceKeyEdgeMale); !errors.Is(err, ErrProbeTTSStateChanged) {
				t.Fatalf("expected stale probe apply to reject newer %s timestamp, got %v", tc.table, err)
			}
			if restored, err := db.RestoreProbeTTSStateIfUnchanged(nil, channel, nil, voice, guildID, userID); err != nil || restored {
				t.Fatalf("expected partial restore to preserve newer %s row, got restored=%t err=%v", tc.table, restored, err)
			}

			storedChannel, err := db.GetTTSChannelConfig(guildID)
			if err != nil {
				t.Fatalf("GetTTSChannelConfig after restore: %v", err)
			}
			storedVoice, err := db.GetTTSUserVoice(guildID, userID)
			if err != nil {
				t.Fatalf("GetTTSUserVoice after restore: %v", err)
			}
			if tc.table == "tts_channels" {
				assertTTSChannelConfig(t, storedChannel, &ttsChannelRow{guildID: guildID, channelID: config.ChannelID, enabled: true})
				assertTTSTimestampsUTC(t, storedChannel.CreatedAt, storedChannel.UpdatedAt)
				if storedChannel.ID != channel.ID || storedChannel.ConfigGeneration != channel.ConfigGeneration ||
					!storedChannel.CreatedAt.Equal(channel.CreatedAt) || !storedChannel.UpdatedAt.Equal(ownerUpdatedAt) || storedVoice != nil {
					t.Fatalf("expected newer channel preserved and unchanged probe voice removed, got channel=%+v voice=%+v", storedChannel, storedVoice)
				}
			} else {
				wantVoice := *voice
				wantVoice.UpdatedAt = ownerUpdatedAt.UTC()
				if storedVoice == nil || *storedVoice != wantVoice || storedChannel != nil {
					t.Fatalf("expected newer voice %+v preserved and unchanged probe channel removed, got channel=%+v voice=%+v", wantVoice, storedChannel, storedVoice)
				}
			}
		})
	}
}

func TestRestoreProbeTTSStateIfUnchangedPreservesConcurrentChannelConfigChange(t *testing.T) {
	db := newTestDatabase(t)

	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		enabled:           true,
	})
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil || previousChannel == nil {
		t.Fatalf("expected seeded TTS channel snapshot, got channel=%+v err=%v", previousChannel, err)
	}
	previousVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil || previousVoice == nil {
		t.Fatalf("expected seeded TTS voice snapshot, got voice=%+v err=%v", previousVoice, err)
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

	if _, err := db.UpsertTTSChannelID("guild-1", "live-channel"); err != nil {
		t.Fatalf("UpsertTTSChannelID returned error for concurrent live change: %v", err)
	}
	if _, err := db.UpsertTTSExternalBotUserID("guild-1", "live-bot"); err != nil {
		t.Fatalf("UpsertTTSExternalBotUserID returned error for concurrent live change: %v", err)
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

	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		enabled:           true,
	})
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil || previousChannel == nil {
		t.Fatalf("expected seeded TTS channel snapshot, got channel=%+v err=%v", previousChannel, err)
	}
	previousVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil || previousVoice == nil {
		t.Fatalf("expected seeded TTS voice snapshot, got voice=%+v err=%v", previousVoice, err)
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

	insertPostgresTTSChannelConfig(t, db.db, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("channel-before"),
		externalBotUserID: stringPtr("bot-before"),
		enabled:           true,
	})
	if err := db.UpsertTTSUserVoice("guild-1", "user-1", tts.VoiceKeyEdgeMale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
	}
	previousChannel, err := db.GetTTSChannelConfig("guild-1")
	if err != nil || previousChannel == nil {
		t.Fatalf("expected seeded TTS channel snapshot, got channel=%+v err=%v", previousChannel, err)
	}
	previousVoice, err := db.GetTTSUserVoice("guild-1", "user-1")
	if err != nil || previousVoice == nil {
		t.Fatalf("expected seeded TTS voice snapshot, got voice=%+v err=%v", previousVoice, err)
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
