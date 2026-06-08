package bot

import (
	"context"
	"testing"
)

func runMusicPanelAdmission(t *testing.T, b *Bot, guildID, userID, query string) error {
	t.Helper()
	_, err := b.addMusicTrack(context.Background(), musicAddTrackRequest{
		GuildID:        guildID,
		UserID:         userID,
		VoiceChannelID: "voice-1",
		Query:          query,
		Source:         "panel_modal",
	})
	return err
}
