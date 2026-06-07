package bot

import (
	"fmt"
	"strings"

	"poolbot/internal/music"
)

const (
	musicCommandStopMessage       = "재생을 정지하고 대기열을 비웠습니다."
	musicCommandSkipMessage       = "현재 곡을 건너뛰었습니다."
	musicCommandQueueEmptyMessage = "대기열이 비어 있습니다."
)

func (b *Bot) handleMusicStopCommandHandle(handle commandInteractionHandle, ctx poolBotInteractionContext) {
	if strings.TrimSpace(ctx.GuildID) == "" {
		b.respondWithEmbedHandle(handle, "❌ 오류", "서버에서만 사용할 수 있는 명령어입니다.", musicCommandErrorColor, true)
		return
	}
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		return
	}
	if !b.stopMusic(ctx.GuildID) {
		b.followUpWithEmbedHandle(handle, "🎵 음악", musicCommandIdleMessage, musicCommandColor)
		return
	}
	b.followUpWithEmbedHandle(handle, "⏹️ 정지", musicCommandStopMessage, musicCommandColor)
}

func (b *Bot) handleMusicSkipCommandHandle(handle commandInteractionHandle, ctx poolBotInteractionContext) {
	if strings.TrimSpace(ctx.GuildID) == "" {
		b.respondWithEmbedHandle(handle, "❌ 오류", "서버에서만 사용할 수 있는 명령어입니다.", musicCommandErrorColor, true)
		return
	}
	if !b.skipMusic(ctx.GuildID) {
		b.respondWithEmbedHandle(handle, "🎵 음악", musicCommandIdleMessage, musicCommandColor, true)
		return
	}
	b.respondWithEmbedHandle(handle, "⏭️ 건너뛰기", musicCommandSkipMessage, musicCommandColor, true)
}

func (b *Bot) handleMusicQueueCommandHandle(handle commandInteractionHandle, ctx poolBotInteractionContext) {
	snapshot := b.musicSnapshot(ctx.GuildID)
	if len(snapshot.Queue) == 0 {
		if snapshot.Current != nil {
			b.respondWithEmbedHandle(handle, "🎵 대기열", musicCommandQueueEmptyMessage, musicCommandColor, true)
			return
		}
		b.respondWithEmbedHandle(handle, "🎵 음악", musicCommandIdleMessage, musicCommandColor, true)
		return
	}
	b.respondWithEmbedHandle(handle, "🎵 대기열", formatMusicQueue(snapshot.Queue), musicCommandColor, true)
}

func (b *Bot) handleMusicCurrentCommandHandle(handle commandInteractionHandle, ctx poolBotInteractionContext) {
	snapshot := b.musicSnapshot(ctx.GuildID)
	if snapshot.Current == nil {
		b.respondWithEmbedHandle(handle, "🎵 음악", musicCommandIdleMessage, musicCommandColor, true)
		return
	}
	b.respondWithEmbedHandle(handle, "🎵 현재곡", formatMusicTrack(*snapshot.Current), musicCommandColor, true)
}

func (b *Bot) stopMusic(guildID string) bool {
	manager := b.getMusicSessionManager()
	return manager != nil && manager.Stop(guildID)
}

func (b *Bot) skipMusic(guildID string) bool {
	manager := b.getMusicSessionManager()
	return manager != nil && manager.Skip(guildID)
}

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

func formatMusicQueue(queue []music.Track) string {
	lines := make([]string, 0, len(queue))
	for index, track := range queue {
		lines = append(lines, fmt.Sprintf("%d. %s", index+1, formatMusicTrack(track)))
	}
	return strings.Join(lines, "\n")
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
