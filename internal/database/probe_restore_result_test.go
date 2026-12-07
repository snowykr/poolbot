package database

import (
	"testing"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestRestoreProbeTTSStateIfUnchangedReportsWhetherItRestored(t *testing.T) {
	const (
		guildID = "guild-1"
		userID  = "user-1"
	)
	probeConfig := func() *models.TTSChannelConfig {
		return &models.TTSChannelConfig{
			GuildID:           guildID,
			ChannelID:         stringPtr("probe-channel"),
			ExternalBotUserID: stringPtr("probe-bot"),
			Enabled:           true,
		}
	}

	for _, tc := range []struct {
		name          string
		duringProbe   func(*testing.T, *Database)
		wantRestored  bool
		wantChannelID string
		wantVoiceKey  string
	}{
		{
			name:          "probe rows untouched",
			duringProbe:   func(*testing.T, *Database) {},
			wantRestored:  true,
			wantChannelID: "channel-before",
			wantVoiceKey:  tts.VoiceKeyEdgeMale,
		},
		{
			name: "identical TTS config saved again during the probe",
			duringProbe: func(t *testing.T, db *Database) {
				t.Helper()
				if _, err := db.ReplaceTTSChannelConfig(probeConfig()); err != nil {
					t.Fatalf("ReplaceTTSChannelConfig returned error for identical save: %v", err)
				}
			},
			wantRestored:  true,
			wantChannelID: "channel-before",
			wantVoiceKey:  tts.VoiceKeyEdgeMale,
		},
		{
			name: "TTS config changed during the probe",
			duringProbe: func(t *testing.T, db *Database) {
				t.Helper()
				if _, err := db.UpsertTTSChannelID(guildID, "live-channel"); err != nil {
					t.Fatalf("UpsertTTSChannelID returned error for live change: %v", err)
				}
			},
			wantRestored:  false,
			wantChannelID: "live-channel",
			wantVoiceKey:  tts.VoiceKeyEdgeMale,
		},
		{
			name: "listener voice changed during the probe",
			duringProbe: func(t *testing.T, db *Database) {
				t.Helper()
				if err := db.UpsertTTSUserVoice(guildID, userID, tts.VoiceKeyGTTSKo); err != nil {
					t.Fatalf("UpsertTTSUserVoice returned error for live change: %v", err)
				}
			},
			wantRestored:  false,
			wantChannelID: "channel-before",
			wantVoiceKey:  tts.VoiceKeyGTTSKo,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDatabase(t)
			if _, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
				GuildID:           guildID,
				ChannelID:         stringPtr("channel-before"),
				ExternalBotUserID: stringPtr("bot-before"),
				Enabled:           true,
			}); err != nil {
				t.Fatalf("ReplaceTTSChannelConfig returned error for seed config: %v", err)
			}
			if err := db.UpsertTTSUserVoice(guildID, userID, tts.VoiceKeyEdgeMale); err != nil {
				t.Fatalf("UpsertTTSUserVoice returned error for seed voice: %v", err)
			}
			previousChannel, err := db.GetTTSChannelConfig(guildID)
			if err != nil {
				t.Fatalf("GetTTSChannelConfig returned error for snapshot: %v", err)
			}
			previousVoice, err := db.GetTTSUserVoice(guildID, userID)
			if err != nil {
				t.Fatalf("GetTTSUserVoice returned error for snapshot: %v", err)
			}
			probeChannel, probeVoice, err := db.ProvisionProbeTTSStateIfUnchanged(previousChannel, previousVoice, probeConfig(), guildID, userID, tts.VoiceKeyEdgeFemale)
			if err != nil {
				t.Fatalf("ProvisionProbeTTSStateIfUnchanged returned error: %v", err)
			}

			tc.duringProbe(t, db)

			restored, err := db.RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel, previousVoice, probeVoice, guildID, userID)
			if err != nil {
				t.Fatalf("RestoreProbeTTSStateIfUnchanged returned error: %v", err)
			}
			if restored != tc.wantRestored {
				t.Fatalf("expected restored=%t, got %t", tc.wantRestored, restored)
			}

			storedChannel, err := db.GetTTSChannelConfig(guildID)
			if err != nil {
				t.Fatalf("GetTTSChannelConfig returned error after restore: %v", err)
			}
			if storedChannel == nil || storedChannel.ChannelID == nil || *storedChannel.ChannelID != tc.wantChannelID {
				t.Fatalf("expected stored TTS channel %q, got %+v", tc.wantChannelID, storedChannel)
			}
			storedVoice, err := db.GetTTSUserVoice(guildID, userID)
			if err != nil {
				t.Fatalf("GetTTSUserVoice returned error after restore: %v", err)
			}
			if storedVoice == nil || storedVoice.VoiceKey != tc.wantVoiceKey {
				t.Fatalf("expected stored voice %q, got %+v", tc.wantVoiceKey, storedVoice)
			}
		})
	}
}

func TestRestoreProbeTTSStateIfUnchangedReportsRestoredWhenProbeOwnsNothing(t *testing.T) {
	db := newTestDatabase(t)

	restored, err := db.RestoreProbeTTSStateIfUnchanged(nil, nil, nil, nil, "guild-1", "user-1")
	if err != nil {
		t.Fatalf("RestoreProbeTTSStateIfUnchanged returned error: %v", err)
	}
	if !restored {
		t.Fatal("expected nothing probe-owned to count as restored")
	}
}
