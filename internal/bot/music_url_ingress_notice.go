package bot

import (
	"strings"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/models"
)

func (b *Bot) scheduleMusicNoticeDelete(guildID, channelID, noticeID string, ttl time.Duration) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	noticeID = strings.TrimSpace(noticeID)
	if guildID == "" || channelID == "" || noticeID == "" || ttl < 0 {
		return
	}
	if b.enqueueMusicNoticeExpiry(guildID, channelID, noticeID, ttl) {
		return
	}
	ctx := b.musicCommandContext()
	if err := ctx.Err(); err != nil {
		return
	}
	go func() {
		if !b.waitForCleanupDelay(ctx, ttl) || ctx.Err() != nil {
			return
		}
		b.deleteMusicNoticeMessage(guildID, channelID, noticeID)
	}()
}

func (b *Bot) enqueueMusicNoticeExpiry(guildID, channelID, noticeID string, ttl time.Duration) bool {
	createdAt, err := messageSnowflakeTimestamp(noticeID)
	if err != nil {
		logger.Warn("Falling back to in-memory music URL notice delete for message %s in channel %s due to invalid snowflake timestamp: %v", noticeID, channelID, err)
		return false
	}
	createdAt = normalizeTimestamp(createdAt)
	expiresAt := createdAt.Add(ttl)
	expiry := &models.MessageExpiry{
		GuildID:          guildID,
		ChannelID:        channelID,
		MessageID:        noticeID,
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        createdAt,
		ExpiresAt:        expiresAt,
		AvailableAt:      expiresAt,
		ConfigGeneration: 0,
	}
	if err := b.upsertMessageExpiry(expiry); err != nil {
		logger.Warn("Falling back to in-memory music URL notice delete for message %s in channel %s after expiry enqueue failed: %v", noticeID, channelID, err)
		return false
	}
	return true
}

func (b *Bot) deleteMusicNoticeMessage(guildID, channelID, noticeID string) {
	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q", "music_url_ingress", "notice_delete", "runtime_unavailable", guildID, channelID, noticeID)
		return
	}
	if err := runtime.ChannelMessageDelete(channelID, noticeID); err != nil {
		kind := runtime.ClassifyMessageRESTError(err)
		if kind == discordMessageRESTErrorUnknownMessage {
			return
		}
		message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q"
		args := []interface{}{"music_url_ingress", "notice_delete", string(kind), guildID, channelID, noticeID}
		message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", "url_ingress_notice_delete")
		logger.Warn(message, args...)
	}
}
