package bot

import (
	"errors"
	"strings"
	"sync"
)

const defaultMusicActiveSpoolLimitPerGuild = 1

var errMusicDownloadSpoolQuotaExceeded = errors.New("music active download spool quota exceeded")

func (b *Bot) reserveMusicDownloadSpoolSlot(guildID string) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return func() {}, nil
	}
	limit := b.musicActiveSpoolLimitPerGuild()
	if limit <= 0 {
		return func() {}, nil
	}

	b.musicDownloadSpoolMux.Lock()
	if b.musicDownloadSpools == nil {
		b.musicDownloadSpools = make(map[string]int)
	}
	if b.musicDownloadSpools[normalizedGuildID] >= limit {
		b.musicDownloadSpoolMux.Unlock()
		return nil, errMusicDownloadSpoolQuotaExceeded
	}
	b.musicDownloadSpools[normalizedGuildID]++
	b.musicDownloadSpoolMux.Unlock()

	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			b.musicDownloadSpoolMux.Lock()
			defer b.musicDownloadSpoolMux.Unlock()
			remaining := b.musicDownloadSpools[normalizedGuildID] - 1
			if remaining <= 0 {
				delete(b.musicDownloadSpools, normalizedGuildID)
				return
			}
			b.musicDownloadSpools[normalizedGuildID] = remaining
		})
	}, nil
}

func (b *Bot) musicActiveSpoolLimitPerGuild() int {
	if b == nil || b.config == nil {
		return defaultMusicActiveSpoolLimitPerGuild
	}
	return b.config.MusicActiveSpoolLimitPerGuild
}
