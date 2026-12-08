package bot

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

const (
	musicURLIngressNoticeTTL     = time.Minute
	musicURLIngressNoticeTimeout = 10 * time.Second

	// Match the durable per-guild arm cap, but count preflights regardless of
	// whether the corresponding intent was abandoned, promoted or retained.
	musicURLNoticeHistoryGuildLimit = 32
	musicURLNoticeHistoryGuilds     = 1024
)

var (
	errMusicFailureNoticeRuntimeUnavailable = errors.New("discord runtime is unavailable")
	errMusicURLNoticeHistoryBudget          = errors.New("music URL notice history budget exhausted")
)

type musicURLNoticeHistoryBudget struct {
	mu     sync.Mutex
	guilds map[string]*musicURLNoticeHistoryWindow
}

type musicURLNoticeHistoryWindow struct {
	admitted [musicURLNoticeHistoryGuildLimit]time.Time
	next     int
}

func (b *musicURLNoticeHistoryBudget) take(guildID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	cutoff := now.Add(-musicURLIngressNoticeTTL)
	window := b.guilds[guildID]
	if window == nil {
		if len(b.guilds) == musicURLNoticeHistoryGuilds {
			// Churn must not evict an active guild's budget and give it a
			// fresh burst. Reclaim only empty windows, or fail closed.
			for guild, entry := range b.guilds {
				last := (entry.next + musicURLNoticeHistoryGuildLimit - 1) % musicURLNoticeHistoryGuildLimit
				if !entry.admitted[last].After(cutoff) {
					delete(b.guilds, guild)
				}
			}
			if len(b.guilds) == musicURLNoticeHistoryGuilds {
				return false
			}
		}
		if b.guilds == nil {
			b.guilds = make(map[string]*musicURLNoticeHistoryWindow)
		}
		window = &musicURLNoticeHistoryWindow{}
		b.guilds[guildID] = window
	}
	if window.admitted[window.next].After(cutoff) {
		return false
	}
	window.admitted[window.next] = now
	window.next = (window.next + 1) % musicURLNoticeHistoryGuildLimit
	return true
}

type musicURLIngressAdmission uint8

const (
	musicURLIngressNotCandidate musicURLIngressAdmission = iota
	musicURLIngressScheduled
	musicURLIngressDropped
)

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

func musicURLCandidateQuery(handle musicURLMessageHandle) (string, bool) {
	if strings.TrimSpace(handle.guildID) == "" || strings.TrimSpace(handle.channelID) == "" || strings.TrimSpace(handle.messageID) == "" || strings.TrimSpace(handle.authorID) == "" || handle.authorIsBot || strings.TrimSpace(handle.webhookID) != "" || handle.messageType != discordMessageTypeDefaultRaw {
		return "", false
	}
	return plainYouTubeMusicURL(handle.content)
}

func (b *Bot) handleMusicURLMessageIngressHandle(handle musicURLMessageHandle, complete func(config *models.MusicChannel, nonMusic bool)) musicURLIngressAdmission {
	start, _, admission := b.reserveMusicURLMessageIngress(handle, complete)
	if start != nil {
		start()
	}
	return admission
}

// reserveMusicURLMessageIngress reserves source order before earlier gateway work settles.
// The caller must start or cancel a successful reservation exactly once.
func (b *Bot) reserveMusicURLMessageIngress(handle musicURLMessageHandle, complete func(config *models.MusicChannel, nonMusic bool)) (start, cancel func(), admission musicURLIngressAdmission) {
	query, ok := musicURLCandidateQuery(handle)
	if b == nil || !ok {
		return nil, nil, musicURLIngressNotCandidate
	}
	guildID := strings.TrimSpace(handle.guildID)
	channelID := strings.TrimSpace(handle.channelID)
	messageID := strings.TrimSpace(handle.messageID)
	userID := strings.TrimSpace(handle.authorID)
	var completed atomic.Bool
	decisionCtx := b.musicCommandContext()
	settle := func(config *models.MusicChannel, nonMusic bool) {
		if !completed.CompareAndSwap(false, true) {
			return
		}
		if decisionCtx.Err() != nil {
			config, nonMusic = nil, false
		}
		if complete != nil {
			runRecovered("music_url_ingress_completion", func() { complete(config, nonMusic) })
		}
	}
	discard := func(outcome string) {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "preflight", outcome, guildID, channelID, messageID, userID)
	}
	if b.musicCommandContext().Err() != nil {
		discard("shutdown")
		settle(nil, false)
		return nil, nil, musicURLIngressDropped
	}
	// Keep the lifetime observed by this message even if its ordered work
	// starts only after the guild has left and rejoined.
	topology, open := b.captureCleanupTopology(guildID + ":" + channelID)
	slot, reserved := b.reserveMusicGuildWork(guildID)
	if !reserved {
		discard("guild_busy")
		settle(nil, false)
		return nil, nil, musicURLIngressDropped
	}
	decisionCtx = slot.ctx
	context.AfterFunc(slot.ctx, func() { settle(nil, false) })
	authorized := false
	var sendFailure func(commandMessageSpec) error
	work := musicGuildWork{
		run: func(ctx context.Context) {
			defer settle(nil, false)
			if reason := slot.abandonReason(); reason != nil {
				discard("cancelled_before_authorization")
				return
			}
			config, err := b.getMusicPanelConfig(guildID)
			if reason := slot.abandonReason(); reason != nil {
				discard("cancelled_before_authorization")
				return
			}
			if err != nil || config == nil || !config.Enabled || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != channelID {
				if err != nil {
					message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q"
					args := []interface{}{"music_url_ingress", "config_lookup", "ignored", guildID, channelID, messageID}
					message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", "config_lookup")
					logger.Warn(message, args...)
					config = nil
				}
				if slot.abandonReason() == nil {
					settle(config, true)
				}
				return
			}
			authorized = true
			settle(nil, false)
			sendFailure = b.newMusicURLFailureNoticeSender(topology, open, userID, config.ConfigGeneration)
			b.addMusicTrackFromURLMessage(ctx, guildID, channelID, messageID, userID, query, sendFailure)
		},
		abandoned: func(reason error) {
			settle(nil, false)
			if !authorized {
				discard("abandoned_before_authorization")
				return
			}
			if sendFailure != nil {
				b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, reason, sendFailure)
			}
		},
	}
	return func() {
		defer slot.cancelUnlessStarted()
		slot.start(work)
	}, slot.cancelUnlessStarted, musicURLIngressScheduled
}

func (b *Bot) addMusicTrackFromURLMessage(requestCtx context.Context, guildID, channelID, messageID, userID, query string, sendFailure func(commandMessageSpec) error) {
	defer b.deleteConsumedMusicURLMessage(guildID, channelID, messageID, userID)

	voiceChannelID := b.currentMusicUserVoiceChannelID(guildID, userID)
	if voiceChannelID == "" {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "add_track", "missing_voice", guildID, channelID, messageID, userID)
		b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, errMusicUserVoiceChannelRequired, sendFailure)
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
			b.registerMusicPlaybackFailureNotifierWithFailureSender(track, commandInteractionHandle{}, messageID, nil, sendFailure)
		},
	})
	if musicRequestStopped(requestCtx) {
		if err == nil {
			b.stopMusicAfterStoppedRequestWasQueued(guildID)
		}
		logger.Info("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "add_track", "cancelled_by_stop", guildID, channelID, messageID, userID)
		b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, errMusicRequestStopped, sendFailure)
		return
	}
	if err != nil {
		message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q"
		args := []interface{}{"music_url_ingress", "add_track", "failed", guildID, channelID, messageID, userID}
		message, args = appendMusicOperatorErrorFields(message, args, err, "youtube_metadata", "resolve_metadata", query)
		logger.Warn(message, args...)
		b.notifyMusicURLIngressFailure(guildID, channelID, messageID, userID, err, sendFailure)
		return
	}
	b.refreshMusicPanel(guildID)
	logger.Info("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "add_track", "queued", guildID, channelID, messageID, userID)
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

func (b *Bot) notifyMusicURLIngressFailure(guildID, channelID, messageID, userID string, err error, sendFailure func(commandMessageSpec) error) {
	description := musicURLIngressFailureNoticeDescription(err)
	if description == "" {
		return
	}
	spec := newCommandEmbedMessageSpec("❌ 오류", description, musicCommandErrorColor, false)
	if sendErr := sendFailure(spec); sendErr != nil {
		if sendErr == errMusicFailureNoticeRuntimeUnavailable {
			logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "notify_failure", "runtime_unavailable", guildID, channelID, messageID, userID)
			return
		}
		message := "event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q"
		args := []interface{}{"music_url_ingress", "notify_failure", "send_failed", guildID, channelID, messageID, userID}
		message, args = appendMusicOperatorErrorFields(message, args, sendErr, "discord_panel", "url_ingress_notify")
		logger.Warn(message, args...)
	}
}

func (b *Bot) newMusicURLFailureNoticeSender(topology cleanupTopologyWitness, open bool, userID string, generation int64) func(commandMessageSpec) error {
	commandCtx := b.musicCommandContext()
	ctx, cancel := context.WithTimeout(commandCtx, musicURLIngressNoticeTimeout)
	defer cancel()
	// Bind the durable lifetime before metadata, voice, or playback can wait.
	// Both failure paths share this one attempt; neither may take a fresh target.
	target, targetErr := b.captureMusicNoticeSendTarget(ctx, topology, open)
	var once sync.Once
	return func(spec commandMessageSpec) (sendErr error) {
		once.Do(func() {
			if targetErr != nil {
				sendErr = targetErr
				return
			}
			ctx, cancel := context.WithTimeout(commandCtx, musicURLIngressNoticeTimeout)
			defer cancel()
			sendErr = b.sendDurableMusicFailureNotice(ctx, target, userID, generation, spec, true)
		})
		return sendErr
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
