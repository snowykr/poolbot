package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

func (b *Bot) scheduleMusicNoticeDelete(ctx context.Context, guildID, channelID, noticeID string, ttl time.Duration, expectedTopology database.CleanupTopologyVersion) {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	noticeID = strings.TrimSpace(noticeID)
	if guildID == "" || channelID == "" || noticeID == "" || ttl < 0 {
		return
	}
	err := b.enqueueMusicNoticeExpiry(ctx, guildID, channelID, noticeID, ttl, expectedTopology)
	if err == nil || errors.Is(err, database.ErrCleanupTopologyChanged) {
		return
	}
	if ctx.Err() != nil || !b.musicNoticeTopologyMatches(ctx, guildID, channelID, expectedTopology) {
		return
	}
	logger.Warn("Falling back to in-memory music URL notice delete for message %s in channel %s: %v", noticeID, channelID, err)
	go func() {
		if !b.waitForCleanupDelay(ctx, ttl) || ctx.Err() != nil {
			return
		}
		if !b.musicNoticeTopologyMatches(ctx, guildID, channelID, expectedTopology) || ctx.Err() != nil {
			return
		}
		b.deleteMusicNoticeMessage(guildID, channelID, noticeID)
	}()
}

func (b *Bot) musicNoticeTopologyMatches(ctx context.Context, guildID, channelID string, expectedTopology database.CleanupTopologyVersion) bool {
	if b.db == nil {
		return true
	}
	current, active, err := b.db.ReadCleanupTopology(ctx, guildID, channelID)
	if err != nil {
		logger.Warn("Skipping in-memory music URL notice delete in channel %s: could not verify cleanup topology: %v", channelID, err)
		return false
	}
	return active && current == expectedTopology
}

func (b *Bot) enqueueMusicNoticeExpiry(ctx context.Context, guildID, channelID, noticeID string, ttl time.Duration, expectedTopology database.CleanupTopologyVersion) error {
	createdAt, err := messageSnowflakeTimestamp(noticeID)
	if err != nil {
		return fmt.Errorf("invalid snowflake timestamp: %w", err)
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
	return b.upsertMessageExpiry(ctx, expiry, expectedTopology)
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
