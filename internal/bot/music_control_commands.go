package bot

import (
	"fmt"
	"strings"

	"poolbot/internal/music"
)

func (b *Bot) musicSnapshot(guildID string) music.SessionSnapshot {
	if strings.TrimSpace(guildID) == "" {
		return music.SessionSnapshot{}
	}
	manager := b.getMusicSessionManager()
	if manager == nil {
		return music.SessionSnapshot{}
	}
	return manager.Snapshot(guildID)
}

func formatMusicTrack(track music.Track) string {
	title := strings.TrimSpace(track.Title)
	if title == "" {
		title = "제목 없음"
	}
	duration := strings.TrimSpace(track.Duration)
	if duration == "" {
		return title
	}
	return fmt.Sprintf("%s (%s)", title, duration)
}
