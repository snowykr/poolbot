package bot

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

const musicURLIngressNoticeTTL = time.Minute

type musicURLIngressResult struct {
	consumed bool
	reason   string
}

type musicURLMessageHandle struct {
	guildID     string
	channelID   string
	messageID   string
	authorID    string
	authorIsBot bool
	content     string
	webhookID   string
	messageType int
}

func newMusicURLMessageHandle(message *discordMessageCreate) musicURLMessageHandle {
	raw := messageCreateMessage(message)
	messageType := discordMessageTypeDefaultRaw
	if raw != nil {
		messageType = raw.Type
	}
	return musicURLMessageHandle{
		guildID:     messageCreateGuildID(message),
		channelID:   messageCreateChannelID(message),
		messageID:   messageCreateID(message),
		authorID:    messageCreateAuthorID(message),
		authorIsBot: messageCreateAuthorIsBot(message),
		content:     messageContentValue(raw),
		webhookID:   messageCreateWebhookID(message),
		messageType: messageType,
	}
}

func (b *Bot) handleMusicURLMessageIngressHandle(handle musicURLMessageHandle) musicURLIngressResult {
	if b == nil {
		return musicURLIngressResult{reason: "bot_unavailable"}
	}
	guildID := strings.TrimSpace(handle.guildID)
	channelID := strings.TrimSpace(handle.channelID)
	messageID := strings.TrimSpace(handle.messageID)
	userID := strings.TrimSpace(handle.authorID)
	if guildID == "" || channelID == "" || messageID == "" || userID == "" || handle.authorIsBot || strings.TrimSpace(handle.webhookID) != "" || handle.messageType != discordMessageTypeDefaultRaw {
		return musicURLIngressResult{reason: "unsupported_message"}
	}
	query, ok := plainYouTubeMusicURL(handle.content)
	if !ok {
		return musicURLIngressResult{reason: "not_plain_youtube_url"}
	}
	config, err := b.getMusicPanelConfig(guildID)
	if err != nil || config == nil || !config.Enabled || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != channelID {
		if err != nil {
			message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q"
			args := []interface{}{"music_url_ingress", "config_lookup", "ignored", guildID, channelID, messageID}
			message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", "config_lookup")
			logger.Warn(message, args...)
		}
		return musicURLIngressResult{reason: "music_channel_mismatch"}
	}
	result := musicURLIngressResult{consumed: true, reason: "consumed"}
	if b.currentMusicUserVoiceChannelID(guildID, userID) == "" {
		b.rejectMusicURLMessageInBackground(guildID, channelID, messageID, userID, "missing_voice", errMusicUserVoiceChannelRequired)
		return result
	}
	slot, reserved := b.reserveMusicGuildWork(guildID)
	if !reserved {
		b.rejectMusicURLMessageInBackground(guildID, channelID, messageID, userID, "guild_busy", errMusicMetadataResolutionPending)
		return result
	}
	defer slot.cancelUnlessStarted()
	slot.start(musicGuildWork{
		run: func(ctx context.Context) {
			b.addMusicTrackFromURLMessage(ctx, guildID, channelID, messageID, userID, query)
		},
		abandoned: func(reason error) {
			if errors.Is(reason, errMusicRequestFailed) {
				b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, reason)
				return
			}
			outcome := "shutdown"
			if errors.Is(reason, errMusicRequestStopped) {
				outcome = "cancelled_by_stop"
			}
			b.rejectMusicURLMessage(guildID, channelID, messageID, userID, outcome, reason)
		},
	})
	return result
}

func (b *Bot) rejectMusicURLMessageInBackground(guildID, channelID, messageID, userID, outcome string, reason error) {
	if b.goBackground("music_url_ingress_reject", func() {
		b.rejectMusicURLMessage(guildID, channelID, messageID, userID, outcome, reason)
	}) {
		return
	}
	b.rejectMusicURLMessage(guildID, channelID, messageID, userID, "shutdown", errMusicRequestShutdown)
}

func (b *Bot) rejectMusicURLMessage(guildID, channelID, messageID, userID, outcome string, reason error) {
	defer b.deleteConsumedMusicURLMessage(guildID, channelID, messageID, userID)

	logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "add_track", outcome, guildID, channelID, messageID, userID)
	b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, reason)
}

func (b *Bot) addMusicTrackFromURLMessage(requestCtx context.Context, guildID, channelID, messageID, userID, query string) {
	defer b.deleteConsumedMusicURLMessage(guildID, channelID, messageID, userID)

	voiceChannelID := b.currentMusicUserVoiceChannelID(guildID, userID)
	if voiceChannelID == "" {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "add_track", "missing_voice", guildID, channelID, messageID, userID)
		b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, errMusicUserVoiceChannelRequired)
		return
	}
	ctx, cancel := context.WithTimeout(requestCtx, musicMetadataTimeout)
	defer cancel()
	_, err := b.addMusicTrack(ctx, musicAddTrackRequest{
		GuildID:        guildID,
		UserID:         userID,
		VoiceChannelID: voiceChannelID,
		Query:          query,
		Source:         "message_url",
		PlaybackFailureNotifier: func(track music.Track) {
			b.registerMusicURLPlaybackFailureNotifier(track, guildID, channelID, messageID, userID)
		},
	})
	if musicRequestStopped(requestCtx) {
		if err == nil {
			b.stopMusicAfterStoppedRequestWasQueued(guildID)
		}
		logger.Info("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "add_track", "cancelled_by_stop", guildID, channelID, messageID, userID)
		b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, errMusicRequestStopped)
		return
	}
	if err != nil {
		message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q"
		args := []interface{}{"music_url_ingress", "add_track", "failed", guildID, channelID, messageID, userID}
		message, args = appendMusicOperatorErrorFields(message, args, err, "youtube_metadata", "resolve_metadata", query)
		logger.Warn(message, args...)
		b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, err)
		return
	}
	b.refreshMusicPanel(guildID)
	logger.Info("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "add_track", "queued", guildID, channelID, messageID, userID)
}

func (b *Bot) registerMusicURLPlaybackFailureNotifier(track music.Track, guildID, channelID, messageID, userID string) {
	b.registerMusicPlaybackFailureNotifierWithFailureSender(track, commandInteractionHandle{}, messageID, nil, func(spec commandMessageSpec) error {
		runtime := b.resolveDiscordRuntime()
		if runtime == nil {
			return errors.New("discord runtime is unavailable")
		}
		noticeSpec := spec.toDiscordMessageSpec()
		noticeSpec.Content = requesterMention(userID, "")
		noticeSpec.Ephemeral = false
		notice, err := runtime.CreateChannelMessage(channelID, noticeSpec)
		if err != nil {
			return err
		}
		if hasMessage(notice) {
			b.scheduleMusicNoticeDelete(guildID, channelID, notice.ID, musicURLIngressNoticeTTL)
		}
		return nil
	})
}

func (b *Bot) deleteConsumedMusicURLMessage(guildID, channelID, messageID, userID string) {
	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "delete_message", "runtime_unavailable", guildID, channelID, messageID, userID)
		return
	}
	if err := runtime.ChannelMessageDelete(channelID, messageID); err != nil {
		kind := runtime.ClassifyMessageRESTError(err)
		if kind == discordMessageRESTErrorUnknownMessage {
			return
		}
		message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q"
		args := []interface{}{"music_url_ingress", "delete_message", string(kind), guildID, channelID, messageID, userID}
		message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", "delete_message")
		logger.Warn(message, args...)
	}
}

func (b *Bot) notifyMusicURLIngressFailure(guildID, channelID, messageID, userID string, err error) {
	description := musicURLIngressFailureNoticeDescription(err)
	if description == "" {
		return
	}
	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "notify_failure", "runtime_unavailable", guildID, channelID, messageID, userID)
		return
	}
	spec := discordMessageSpec{
		Content: requesterMention(userID, ""),
		Embeds: []discordEmbedSpec{{
			Title:       "❌ 오류",
			Description: description,
			Color:       musicCommandErrorColor,
		}},
	}
	notice, sendErr := runtime.CreateChannelMessage(channelID, spec)
	if sendErr != nil {
		message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q"
		args := []interface{}{"music_url_ingress", "notify_failure", "send_failed", guildID, channelID, messageID, userID}
		message, args = appendMusicOperatorErrorFields(message, args, sendErr, "discord_panel", "url_ingress_notify")
		logger.Warn(message, args...)
		return
	}
	if hasMessage(notice) {
		b.scheduleMusicNoticeDelete(guildID, channelID, notice.ID, musicURLIngressNoticeTTL)
	}
}

func musicURLIngressFailureNoticeDescription(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, errMusicRequestShutdown), errors.Is(err, errMusicRequestStopped):
		return musicGuildWorkAbandonedMessage(err)
	case errors.Is(err, errMusicDiscordTokenUnconfigured), errors.Is(err, errMusicDisgoVoiceManagerUnavailable):
		return "음악 재생 봇이 아직 준비 중입니다. 잠시 후 다시 시도해 주세요."
	case errors.Is(err, errMusicUserVoiceChannelRequired),
		errors.Is(err, errMusicMetadataResolutionPending),
		errors.Is(err, errMusicLiveTrackUnsupported),
		errors.Is(err, music.ErrQueueFull),
		errors.Is(err, music.ErrVoiceChannelConflict),
		errors.Is(err, youtube.ErrCountryRestricted),
		errors.Is(err, youtube.ErrPlaylistURLUnsupported),
		errors.Is(err, youtube.ErrBotVerificationRequired):
		return musicAddTrackErrorMessage(err)
	default:
		return "노래를 대기열에 추가하지 못했습니다. 잠시 후 다시 시도해 주세요."
	}
}

func plainYouTubeMusicURL(content string) (string, bool) {
	trimmed := strings.TrimSpace(content)
	fields := strings.Fields(trimmed)
	if len(fields) != 1 || fields[0] != trimmed {
		return "", false
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", false
	}
	host := strings.ToLower(parsed.Hostname())
	switch host {
	case "youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be":
		return trimmed, true
	default:
		return "", false
	}
}
