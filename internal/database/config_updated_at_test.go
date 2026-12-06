package database

import (
	"fmt"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestConfigUpsertOnlyMovesUpdatedAtWhenTheConfigChanges(t *testing.T) {
	db := newTestDatabase(t)
	pinned := time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name  string
		table string
		save  func(guildID, value string) error
	}{
		{
			name:  "ReplaceTTSChannelConfig",
			table: "tts_channels",
			save: func(guildID, value string) error {
				_, err := db.ReplaceTTSChannelConfig(&models.TTSChannelConfig{GuildID: guildID, ChannelID: &value, Enabled: true})
				return err
			},
		},
		{
			name:  "UpsertTTSChannelID",
			table: "tts_channels",
			save: func(guildID, value string) error {
				_, err := db.UpsertTTSChannelID(guildID, value)
				return err
			},
		},
		{
			name:  "UpsertTTSExternalBotUserID",
			table: "tts_channels",
			save: func(guildID, value string) error {
				_, err := db.UpsertTTSExternalBotUserID(guildID, value)
				return err
			},
		},
		{
			name:  "UpsertTTSChatRoleID",
			table: "tts_channels",
			save: func(guildID, value string) error {
				_, err := db.UpsertTTSChatRoleID(guildID, value)
				return err
			},
		},
		{
			name:  "UpsertMusicChannelID",
			table: "music_channels",
			save: func(guildID, value string) error {
				_, err := db.UpsertMusicChannelID(guildID, value)
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guildID := "guild-" + tc.name
			updatedAt := func() time.Time {
				t.Helper()
				var stored time.Time
				if err := db.db.QueryRow(fmt.Sprintf(`SELECT updated_at FROM %s WHERE guild_id = $1`, tc.table), guildID).Scan(&stored); err != nil {
					t.Fatalf("failed to read updated_at: %v", err)
				}
				return stored
			}

			if err := tc.save(guildID, "first"); err != nil {
				t.Fatalf("initial save returned error: %v", err)
			}
			if _, err := db.db.Exec(fmt.Sprintf(`UPDATE %s SET updated_at = $1 WHERE guild_id = $2`, tc.table), pinned, guildID); err != nil {
				t.Fatalf("failed to pin updated_at: %v", err)
			}

			if err := tc.save(guildID, "first"); err != nil {
				t.Fatalf("identical save returned error: %v", err)
			}
			if got := updatedAt(); !got.Equal(pinned) {
				t.Fatalf("expected identical save to leave updated_at at %s, got %s", pinned, got)
			}

			if err := tc.save(guildID, "second"); err != nil {
				t.Fatalf("changing save returned error: %v", err)
			}
			if got := updatedAt(); !got.After(pinned) {
				t.Fatalf("expected changing save to move updated_at past %s, got %s", pinned, got)
			}
		})
	}
}
