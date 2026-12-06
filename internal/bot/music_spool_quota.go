package bot

import (
	"errors"
	"fmt"
	"strings"
	"sync"
)

const (
	defaultMusicActiveSpoolMaxBytesPerGuild int64 = 3221225472
	musicActiveSpoolMaxBytesHost            int64 = 8589934592
)

var errMusicDownloadSpoolQuotaExceeded = errors.New("music active download spool quota exceeded")

type musicDownloadSpoolQuota interface {
	Reserve(bytes int64) error
	Release()
}

type noopMusicDownloadSpoolQuota struct{}

func (noopMusicDownloadSpoolQuota) Reserve(int64) error { return nil }
func (noopMusicDownloadSpoolQuota) Release()            {}

type botMusicDownloadSpoolQuota struct {
	bot     *Bot
	guildID string
	max     int64
	hostMax int64

	mu       sync.Mutex
	reserved int64
	release  sync.Once
}

func (b *Bot) newMusicDownloadSpoolQuota(guildID string) musicDownloadSpoolQuota {
	if b == nil {
		return noopMusicDownloadSpoolQuota{}
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return noopMusicDownloadSpoolQuota{}
	}
	maxBytes := b.musicActiveSpoolMaxBytesPerGuild()
	if maxBytes <= 0 {
		return noopMusicDownloadSpoolQuota{}
	}
	return &botMusicDownloadSpoolQuota{bot: b, guildID: normalizedGuildID, max: maxBytes, hostMax: max(musicActiveSpoolMaxBytesHost, maxBytes)}
}

func (q *botMusicDownloadSpoolQuota) Reserve(bytes int64) error {
	if q == nil || q.bot == nil || bytes <= 0 || q.max <= 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	q.bot.musicDownloadSpoolMux.Lock()
	defer q.bot.musicDownloadSpoolMux.Unlock()
	if q.bot.musicDownloadSpools == nil {
		q.bot.musicDownloadSpools = make(map[string]int64)
	}
	current := q.bot.musicDownloadSpools[q.guildID]
	if current+bytes > q.max {
		return fmt.Errorf("reserve music download spool bytes: %w", errMusicDownloadSpoolQuotaExceeded)
	}
	var hostTotal int64
	for _, guildBytes := range q.bot.musicDownloadSpools {
		hostTotal += guildBytes
	}
	if hostTotal+bytes > q.hostMax {
		return fmt.Errorf("reserve music download spool bytes across guilds: %w", errMusicDownloadSpoolQuotaExceeded)
	}
	q.bot.musicDownloadSpools[q.guildID] = current + bytes
	q.reserved += bytes
	return nil
}

func (q *botMusicDownloadSpoolQuota) Release() {
	if q == nil || q.bot == nil {
		return
	}
	q.release.Do(func() {
		q.mu.Lock()
		reserved := q.reserved
		q.reserved = 0
		q.mu.Unlock()
		if reserved <= 0 {
			return
		}
		q.bot.musicDownloadSpoolMux.Lock()
		defer q.bot.musicDownloadSpoolMux.Unlock()
		remaining := q.bot.musicDownloadSpools[q.guildID] - reserved
		if remaining <= 0 {
			delete(q.bot.musicDownloadSpools, q.guildID)
			return
		}
		q.bot.musicDownloadSpools[q.guildID] = remaining
	})
}

func (b *Bot) musicActiveSpoolMaxBytesPerGuild() int64 {
	if b == nil || b.config == nil {
		return defaultMusicActiveSpoolMaxBytesPerGuild
	}
	return b.config.MusicActiveSpoolMaxBytesPerGuild
}
