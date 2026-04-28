package bot

import (
	stdErrors "errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/logger"
	"poolbot/internal/tts"
)

const (
	ttsIngressMaxTextRunes     = 160
	ttsIngressTruncationSuffix = " 이하 생략"
)

var (
	ttsIngressCodeBlockPattern              = regexp.MustCompile("(?s)```.*?```")
	ttsIngressInlineCodePattern             = regexp.MustCompile("`[^`]+`")
	ttsIngressURLPattern                    = regexp.MustCompile(`(?i)\b(?:https?://|www\.)\S+`)
	ttsIngressChannelMentionPattern         = regexp.MustCompile(`<#(\d+)>`)
	ttsIngressRoleMentionPattern            = regexp.MustCompile(`<@&(\d+)>`)
	ttsIngressUserMentionPattern            = regexp.MustCompile(`<@!?(\d+)>`)
	ttsIngressCustomEmojiPattern            = regexp.MustCompile(`<a?:[A-Za-z0-9_]+:\d+>`)
	ttsIngressJamoSequencePattern           = regexp.MustCompile(`[ㄱ-ㅎㅏ-ㅣ]+`)
	ttsIngressUnsupportedPunctuationPattern = regexp.MustCompile(`[$&+;<=@>` + "`" + `{|}]`)
)

type ttsIngressDropReason string

const (
	ttsIngressDropReasonDM                      ttsIngressDropReason = "dm_message"
	ttsIngressDropReasonWebhook                 ttsIngressDropReason = "webhook_message"
	ttsIngressDropReasonSystem                  ttsIngressDropReason = "system_message"
	ttsIngressDropReasonBotAuthor               ttsIngressDropReason = "bot_author"
	ttsIngressDropReasonSelectedBotUnconfigured ttsIngressDropReason = "selected_bot_unconfigured"
	ttsIngressDropReasonSelectedBotExternal     ttsIngressDropReason = "selected_bot_external"
	ttsIngressDropReasonBotIdentityUnavailable  ttsIngressDropReason = "bot_identity_unavailable"
	ttsIngressDropReasonTTSChannelUnconfigured  ttsIngressDropReason = "tts_channel_unconfigured"
	ttsIngressDropReasonTTSChannelMismatch      ttsIngressDropReason = "tts_channel_mismatch"
	ttsIngressDropReasonChannelTypeUnavailable  ttsIngressDropReason = "channel_type_unavailable"
	ttsIngressDropReasonUnsupportedChannelType  ttsIngressDropReason = "unsupported_channel_type"
	ttsIngressDropReasonThread                  ttsIngressDropReason = "thread_message"
	ttsIngressDropReasonStickerOnly             ttsIngressDropReason = "sticker_only_message"
	ttsIngressDropReasonAttachmentOnly          ttsIngressDropReason = "attachment_only_message"
	ttsIngressDropReasonEmbedOnly               ttsIngressDropReason = "embed_only_message"
	ttsIngressDropReasonNormalizedEmpty         ttsIngressDropReason = "normalized_empty"
	ttsIngressDropReasonGuildStateUnavailable   ttsIngressDropReason = "guild_state_unavailable"
	ttsIngressDropReasonVoiceStateUnavailable   ttsIngressDropReason = "voice_state_unavailable"
	ttsIngressDropReasonAuthorNotInVoice        ttsIngressDropReason = "author_not_in_voice"
	ttsIngressDropReasonVoiceChannelUnavailable ttsIngressDropReason = "voice_channel_unavailable"
	ttsIngressDropReasonStageVoice              ttsIngressDropReason = "stage_voice_author"
	ttsIngressDropReasonVoiceChannelConflict    ttsIngressDropReason = "voice_channel_conflict"
	ttsIngressDropReasonVoiceLookupFailed       ttsIngressDropReason = "voice_lookup_failed"
	ttsIngressDropReasonEnqueueFailed           ttsIngressDropReason = "enqueue_failed"
)

type ttsIngressJob struct {
	GuildID                               string
	TextChannelID                         string
	MessageID                             string
	JobID                                 string
	AuthorID                              string
	NormalizedText                        string
	TargetVoiceChannelID                  string
	VoiceKey                              string
	ConfigGeneration                      int64
	IngressStartedAt                      time.Time
	EnqueuedAt                            time.Time
	PlaybackStartedAt                     time.Time
	speakingSignaledAt                    time.Time
	streamOpenedAt                        time.Time
	firstStreamBodyByteAt                 time.Time
	firstCompleteOpusPacketAt             time.Time
	firstNonDTXOpusPacketAt               time.Time
	IngressMS                             int64
	QueueWaitMS                           int64
	ReadyMS                               int64
	JoinMS                                int64
	SynthMS                               int64
	SidecarTranscodeMS                    int64
	EncodeMS                              int64
	PacketParseMS                         int64
	TimeToStreamOpenMS                    int64
	StreamOpenToFirstBodyByteMS           int64
	FirstBodyByteToFirstOpusPacketMS      int64
	FirstSendOpusFrameMS                  int64
	TimeToFirstNonDTXOpusPacketMS         int64
	SidecarFirstAudibleMS                 int64
	SidecarInitialLowEnergyFrames         int64
	InitialDTXPacketCount                 int64
	FirstPacketWasDTX                     bool
	TimeToSpeakingSignalMS                int64
	TimeToFirstSendMS                     int64
	TimeToFirstTransportEgressMS          int64
	TimeToLastTransportEgressMS           int64
	SpeakingToFirstTransportEgressMS      int64
	SpeakingToFirstNonDTXOpusPacketMS     int64
	TransportDrainMS                      int64
	TransportInitialPendingFrames         int64
	InterJobGapMS                         int64
	VoiceConnectionGeneration             int64
	WarmVoiceConnectionReused             bool
	DiagnosticVoiceReconnectBeforeAttempt bool
	ConfigLookupSource                    string
}

type ttsIngressDropLogContext struct {
	SelfBotUserID           string
	SelectedBotUserID       string
	ConfiguredTextChannelID string
}

func (b *Bot) handleTTSIngress(s *discordgo.Session, m *discordgo.MessageCreate) {
	ingressStartedAt := time.Now()
	job, dropReason, dropLogContext, err := b.buildTTSIngressJob(s, m)
	if err != nil {
		logger.Warn("Failed to evaluate TTS ingress for message %s in guild %s: %v", ttsIngressMessageID(m), ttsIngressMessageGuildID(m), err)
		logTTSEvent(ttsLogLevelWarn, ttsLogEventAdmission, ttsLogOutcomeFailure, string(ttsIngressDropReasonVoiceLookupFailed), ttsPlaybackLogFields(nil, map[string]string{"error": err.Error(), "guild_id": ttsIngressMessageGuildID(m), "message_id": ttsIngressMessageID(m)}))
		return
	}
	if job == nil {
		logger.Debug("Dropped TTS ingress for message %s in guild %s: %s", ttsIngressMessageID(m), ttsIngressMessageGuildID(m), dropReason)
		logTTSEvent(ttsLogLevelDebug, ttsLogEventAdmission, ttsLogOutcomeDrop, string(dropReason), b.ttsIngressDropLogFields(s, m, dropReason, dropLogContext))
		return
	}
	job.IngressStartedAt = ingressStartedAt
	job.IngressMS = durationMillis(ingressStartedAt)
	job.EnqueuedAt = time.Now()
	if err := b.enqueueTTSIngressJob(job); err != nil {
		logger.Warn("Failed to enqueue TTS ingress job for message %s in guild %s: %v", job.MessageID, job.GuildID, err)
		reason := string(ttsIngressDropReasonEnqueueFailed)
		if stdErrors.Is(err, errTTSQueueFull) {
			reason = ttsLogReasonQueueFull
		}
		logger.Debug("Dropped TTS ingress for message %s in guild %s: %s", job.MessageID, job.GuildID, reason)
		logTTSEvent(ttsLogLevelWarn, ttsLogEventAdmission, ttsLogOutcomeDrop, reason, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return
	}
	logTTSEvent(ttsLogLevelDebug, ttsLogEventAdmission, ttsLogOutcomeAccept, ttsLogReasonAccepted, ttsPlaybackLogFields(job, nil))
}

func (b *Bot) buildTTSIngressJob(s *discordgo.Session, m *discordgo.MessageCreate) (*ttsIngressJob, ttsIngressDropReason, *ttsIngressDropLogContext, error) {
	if m == nil || m.Message == nil {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}

	guildID := strings.TrimSpace(m.GuildID)
	if guildID == "" {
		return nil, ttsIngressDropReasonDM, nil, nil
	}
	if strings.TrimSpace(m.WebhookID) != "" {
		return nil, ttsIngressDropReasonWebhook, nil, nil
	}
	if m.Author == nil {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}
	if m.Author.Bot && !b.isAllowedTTSE2EBotAuthor(m.Author.ID) {
		return nil, ttsIngressDropReasonBotAuthor, nil, nil
	}
	if !ttsIngressMessageTypeSupported(m.Type) {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}
	if reason := classifyTTSNonTextPayload(m.Message); reason != "" {
		return nil, reason, nil, nil
	}

	config, err := b.getTTSChannelConfig(guildID)
	if err != nil {
		return nil, ttsIngressDropReasonVoiceLookupFailed, nil, err
	}

	selectedBotUserID := ""
	configuredTextChannelID := ""
	configGeneration := int64(0)
	if config != nil {
		selectedBotUserID = normalizeOptionalString(config.ExternalBotUserID)
		configuredTextChannelID = normalizeOptionalString(config.ChannelID)
		configGeneration = config.ConfigGeneration
	}
	dropLogContext := &ttsIngressDropLogContext{
		SelectedBotUserID:       selectedBotUserID,
		ConfiguredTextChannelID: configuredTextChannelID,
	}
	if selectedBotUserID == "" {
		return nil, ttsIngressDropReasonSelectedBotUnconfigured, dropLogContext, nil
	}

	selfUserID := b.currentBotUserID(s)
	dropLogContext.SelfBotUserID = selfUserID
	if selfUserID == "" {
		return nil, ttsIngressDropReasonBotIdentityUnavailable, dropLogContext, nil
	}
	if selectedBotUserID != selfUserID {
		return nil, ttsIngressDropReasonSelectedBotExternal, dropLogContext, nil
	}
	if configuredTextChannelID == "" {
		return nil, ttsIngressDropReasonTTSChannelUnconfigured, nil, nil
	}
	if strings.TrimSpace(m.ChannelID) != configuredTextChannelID {
		return nil, ttsIngressDropReasonTTSChannelMismatch, nil, nil
	}

	textChannel, err := b.getCachedChannel(m.ChannelID)
	if err != nil || textChannel == nil {
		return nil, ttsIngressDropReasonChannelTypeUnavailable, nil, nil
	}
	if textChannel.IsThread() {
		return nil, ttsIngressDropReasonThread, nil, nil
	}
	if textChannel.Type != discordgo.ChannelTypeGuildText {
		return nil, ttsIngressDropReasonUnsupportedChannelType, nil, nil
	}

	session := b.resolveDiscordSession(s)
	if session == nil || session.State == nil {
		return nil, ttsIngressDropReasonGuildStateUnavailable, nil, nil
	}
	guild, err := session.State.Guild(guildID)
	if err != nil || guild == nil {
		return nil, ttsIngressDropReasonGuildStateUnavailable, nil, nil
	}

	authorID := strings.TrimSpace(m.Author.ID)
	if authorID == "" {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}
	voiceState := ttsIngressFindVoiceState(guild.VoiceStates, authorID)
	if voiceState == nil {
		return nil, ttsIngressDropReasonAuthorNotInVoice, nil, nil
	}
	voiceChannelID := strings.TrimSpace(voiceState.ChannelID)
	if voiceChannelID == "" {
		return nil, ttsIngressDropReasonVoiceStateUnavailable, nil, nil
	}
	voiceChannel, err := b.getCachedChannel(voiceChannelID)
	if err != nil || voiceChannel == nil {
		return nil, ttsIngressDropReasonVoiceChannelUnavailable, nil, nil
	}
	if voiceChannel.Type == discordgo.ChannelTypeGuildStageVoice {
		return nil, ttsIngressDropReasonStageVoice, nil, nil
	}
	if voiceChannel.Type != discordgo.ChannelTypeGuildVoice {
		return nil, ttsIngressDropReasonVoiceChannelUnavailable, nil, nil
	}
	lockedVoiceChannelID := b.currentTTSTargetVoiceChannelID(guildID)
	if lockedVoiceChannelID != "" && lockedVoiceChannelID != voiceChannelID {
		return nil, ttsIngressDropReasonVoiceChannelConflict, nil, nil
	}

	normalizedText := b.normalizeTTSMessageContent(guildID, m.Message)
	if normalizedText == "" {
		return nil, ttsIngressDropReasonNormalizedEmpty, nil, nil
	}
	voiceKey, err := b.ttsIngressVoiceKeyForUser(guildID, authorID)
	if err != nil {
		return nil, ttsIngressDropReasonVoiceLookupFailed, nil, err
	}

	return &ttsIngressJob{
		GuildID:              guildID,
		TextChannelID:        strings.TrimSpace(m.ChannelID),
		MessageID:            strings.TrimSpace(m.ID),
		JobID:                fmt.Sprintf("%s:%s", guildID, strings.TrimSpace(m.ID)),
		AuthorID:             authorID,
		NormalizedText:       normalizedText,
		TargetVoiceChannelID: voiceChannelID,
		VoiceKey:             voiceKey,
		ConfigGeneration:     configGeneration,
	}, "", nil, nil
}

func (b *Bot) isAllowedTTSE2EBotAuthor(userID string) bool {
	if b == nil || b.config == nil {
		return false
	}
	allowedUserID := strings.TrimSpace(b.config.TTSE2EAllowedBotAuthorID)
	if allowedUserID == "" {
		return false
	}
	return strings.TrimSpace(userID) == allowedUserID
}

func (b *Bot) normalizeTTSMessageContent(guildID string, message *discordgo.Message) string {
	if message == nil {
		return ""
	}

	normalized := message.Content
	normalized = ttsIngressCodeBlockPattern.ReplaceAllString(normalized, " 코드 ")
	normalized = ttsIngressInlineCodePattern.ReplaceAllString(normalized, " 코드 ")
	normalized = ttsIngressURLPattern.ReplaceAllString(normalized, " 링크 ")
	normalized = b.replaceTTSChannelMentions(normalized, message)
	normalized = b.replaceTTSRoleMentions(guildID, normalized)
	normalized = b.replaceTTSUserMentions(guildID, normalized, message)
	normalized = ttsIngressCustomEmojiPattern.ReplaceAllString(normalized, " ")
	normalized = stripTTSUnicodeEmoji(normalized)
	normalized = normalizeTTSHangulJamoSequences(normalized)
	normalized = stripTTSUnsupportedPunctuation(normalized)
	normalized = strings.Join(strings.Fields(normalized), " ")
	normalized = strings.TrimSpace(normalized)
	if !ttsTextHasLetterOrNumber(normalized) {
		return ""
	}

	return truncateTTSIngressText(normalized)
}

func ttsTextHasLetterOrNumber(content string) bool {
	for _, r := range content {
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			return true
		}
	}

	return false
}

func (b *Bot) replaceTTSChannelMentions(content string, message *discordgo.Message) string {
	mentionedChannels := make(map[string]*discordgo.Channel, len(message.MentionChannels))
	for _, channel := range message.MentionChannels {
		if channel == nil {
			continue
		}
		mentionedChannels[strings.TrimSpace(channel.ID)] = channel
	}

	return ttsIngressChannelMentionPattern.ReplaceAllStringFunc(content, func(raw string) string {
		match := ttsIngressChannelMentionPattern.FindStringSubmatch(raw)
		if len(match) != 2 {
			return "채널"
		}
		channelID := strings.TrimSpace(match[1])
		if channel := mentionedChannels[channelID]; channel != nil {
			if name := strings.TrimSpace(channel.Name); name != "" {
				return name + " 채널"
			}
		}
		if channel, err := b.getCachedChannel(channelID); err == nil && channel != nil {
			if name := strings.TrimSpace(channel.Name); name != "" {
				return name + " 채널"
			}
		}

		return "채널"
	})
}

func (b *Bot) replaceTTSRoleMentions(guildID, content string) string {
	roleByID := make(map[string]*discordgo.Role)
	if session := b.resolveDiscordSession(nil); session != nil && session.State != nil {
		if guild, err := session.State.Guild(guildID); err == nil && guild != nil {
			for _, role := range guild.Roles {
				if role == nil {
					continue
				}
				roleByID[strings.TrimSpace(role.ID)] = role
			}
		}
	}

	return ttsIngressRoleMentionPattern.ReplaceAllStringFunc(content, func(raw string) string {
		match := ttsIngressRoleMentionPattern.FindStringSubmatch(raw)
		if len(match) != 2 {
			return "역할"
		}
		if role := roleByID[strings.TrimSpace(match[1])]; role != nil {
			if name := strings.TrimSpace(role.Name); name != "" {
				return name + " 역할"
			}
		}

		return "역할"
	})
}

func (b *Bot) replaceTTSUserMentions(guildID, content string, message *discordgo.Message) string {
	mentionedUsers := make(map[string]*discordgo.User, len(message.Mentions))
	for _, user := range message.Mentions {
		if user == nil {
			continue
		}
		mentionedUsers[strings.TrimSpace(user.ID)] = user
	}

	return ttsIngressUserMentionPattern.ReplaceAllStringFunc(content, func(raw string) string {
		match := ttsIngressUserMentionPattern.FindStringSubmatch(raw)
		if len(match) != 2 {
			return "사용자님"
		}
		userID := strings.TrimSpace(match[1])
		displayName := b.ttsIngressDisplayNameForUser(guildID, userID, mentionedUsers[userID])
		if displayName == "" {
			return "사용자님"
		}

		return displayName + "님"
	})
}

func (b *Bot) ttsIngressDisplayNameForUser(guildID, userID string, user *discordgo.User) string {
	session := b.resolveDiscordSession(nil)
	if session != nil && session.State != nil {
		if member, err := session.State.Member(guildID, userID); err == nil && member != nil {
			if nick := strings.TrimSpace(member.Nick); nick != "" {
				return nick
			}
			if member.User != nil {
				if username := strings.TrimSpace(member.User.Username); username != "" {
					return username
				}
			}
		}
	}
	if user != nil {
		if username := strings.TrimSpace(user.Username); username != "" {
			return username
		}
	}

	return ""
}

func (b *Bot) ttsIngressVoiceKeyForUser(guildID, userID string) (string, error) {
	voiceKey := b.defaultTTSVoiceKey()
	userVoice, err := b.getTTSUserVoice(guildID, userID)
	if err != nil {
		return "", err
	}
	if userVoice == nil || strings.TrimSpace(userVoice.VoiceKey) == "" {
		return voiceKey, nil
	}

	return normalizeRuntimeTTSVoiceKey(userVoice.VoiceKey), nil
}

func (b *Bot) defaultTTSVoiceKey() string {
	if b != nil && b.config != nil {
		if voiceKey := strings.TrimSpace(b.config.TTSDefaultVoiceKey); voiceKey != "" {
			return normalizeRuntimeTTSVoiceKey(voiceKey)
		}
	}

	return tts.VoiceKeyEdgeFemale
}

func normalizeRuntimeTTSVoiceKey(voiceKey string) string {
	return tts.NormalizeVoiceKey(voiceKey)
}

func (b *Bot) currentBotUserID(session *discordgo.Session) string {
	resolved := b.resolveDiscordSession(session)
	if resolved != nil && resolved.State != nil && resolved.State.User != nil {
		return strings.TrimSpace(resolved.State.User.ID)
	}

	return ""
}

func (b *Bot) ttsIngressDropLogFields(session *discordgo.Session, message *discordgo.MessageCreate, dropReason ttsIngressDropReason, dropLogContext *ttsIngressDropLogContext) map[string]string {
	fields := ttsMessageLogFields(message)
	switch dropReason {
	case ttsIngressDropReasonSelectedBotExternal, ttsIngressDropReasonSelectedBotUnconfigured, ttsIngressDropReasonBotIdentityUnavailable:
		if dropLogContext != nil {
			if selfUserID := strings.TrimSpace(dropLogContext.SelfBotUserID); selfUserID != "" {
				fields["self_bot_user_id"] = selfUserID
			}
			if selectedBotUserID := strings.TrimSpace(dropLogContext.SelectedBotUserID); selectedBotUserID != "" {
				fields["selected_bot_user_id"] = selectedBotUserID
			}
			if configuredTextChannelID := strings.TrimSpace(dropLogContext.ConfiguredTextChannelID); configuredTextChannelID != "" {
				fields["configured_tts_channel_id"] = configuredTextChannelID
			}
			return fields
		}
		if selfUserID := b.currentBotUserID(session); selfUserID != "" {
			fields["self_bot_user_id"] = selfUserID
		}
		guildID := ttsIngressMessageGuildID(message)
		if guildID == "" {
			return fields
		}
		config, err := b.getTTSChannelConfig(guildID)
		if err != nil || config == nil {
			return fields
		}
		if selectedBotUserID := normalizeOptionalString(config.ExternalBotUserID); selectedBotUserID != "" {
			fields["selected_bot_user_id"] = selectedBotUserID
		}
		if configuredTextChannelID := normalizeOptionalString(config.ChannelID); configuredTextChannelID != "" {
			fields["configured_tts_channel_id"] = configuredTextChannelID
		}
	}

	return fields
}

func ttsIngressFindVoiceState(voiceStates []*discordgo.VoiceState, userID string) *discordgo.VoiceState {
	userID = strings.TrimSpace(userID)
	for _, voiceState := range voiceStates {
		if voiceState == nil {
			continue
		}
		if strings.TrimSpace(voiceState.UserID) == userID {
			return voiceState
		}
	}

	return nil
}

func classifyTTSNonTextPayload(message *discordgo.Message) ttsIngressDropReason {
	if message == nil {
		return ttsIngressDropReasonSystem
	}
	if strings.TrimSpace(message.Content) != "" {
		return ""
	}
	if len(message.StickerItems) > 0 {
		return ttsIngressDropReasonStickerOnly
	}
	if len(message.Attachments) > 0 {
		return ttsIngressDropReasonAttachmentOnly
	}
	if len(message.Embeds) > 0 {
		return ttsIngressDropReasonEmbedOnly
	}

	return ""
}

func ttsIngressMessageTypeSupported(messageType discordgo.MessageType) bool {
	switch messageType {
	case discordgo.MessageTypeDefault, discordgo.MessageTypeReply:
		return true
	default:
		return false
	}
}

func normalizeOptionalString(value *string) string {
	if value == nil {
		return ""
	}

	return strings.TrimSpace(*value)
}

func stripTTSUnicodeEmoji(content string) string {
	if content == "" {
		return ""
	}

	var builder strings.Builder
	builder.Grow(len(content))
	for _, r := range content {
		if isTTSUnicodeEmojiRune(r) {
			builder.WriteRune(' ')
			continue
		}
		builder.WriteRune(r)
	}

	return builder.String()
}

func normalizeTTSHangulJamoSequences(content string) string {
	if content == "" {
		return ""
	}

	return ttsIngressJamoSequencePattern.ReplaceAllStringFunc(content, func(raw string) string {
		runes := []rune(raw)
		if len(runes) == 0 {
			return raw
		}

		var builder strings.Builder
		builder.Grow(len(raw) * 3)
		for _, r := range runes {
			switch r {
			case 'ㄱ':
				builder.WriteString("기")
			case 'ㄲ':
				builder.WriteString("끼")
			case 'ㄴ':
				builder.WriteString("니")
			case 'ㅋ':
				builder.WriteString("키")
			case 'ㅌ':
				builder.WriteString("티")
			case 'ㄷ':
				builder.WriteString("디")
			case 'ㄸ':
				builder.WriteString("띠")
			case 'ㄹ':
				builder.WriteString("리")
			case 'ㅁ':
				builder.WriteString("미")
			case 'ㅂ':
				builder.WriteString("비")
			case 'ㅃ':
				builder.WriteString("삐")
			case 'ㅍ':
				builder.WriteString("피")
			case 'ㅅ':
				builder.WriteString("시")
			case 'ㅆ':
				builder.WriteString("씨")
			case 'ㅈ':
				builder.WriteString("지")
			case 'ㅉ':
				builder.WriteString("찌")
			case 'ㅊ':
				builder.WriteString("치")
			case 'ㅎ':
				builder.WriteString("히")
			case 'ㅇ':
				builder.WriteString("이")
			case 'ㅏ':
				builder.WriteString("아")
			case 'ㅐ':
				builder.WriteString("애")
			case 'ㅑ':
				builder.WriteString("야")
			case 'ㅒ':
				builder.WriteString("얘")
			case 'ㅓ':
				builder.WriteString("어")
			case 'ㅔ':
				builder.WriteString("에")
			case 'ㅕ':
				builder.WriteString("여")
			case 'ㅖ':
				builder.WriteString("예")
			case 'ㅗ':
				builder.WriteString("오")
			case 'ㅘ':
				builder.WriteString("와")
			case 'ㅙ':
				builder.WriteString("왜")
			case 'ㅚ':
				builder.WriteString("외")
			case 'ㅛ':
				builder.WriteString("요")
			case 'ㅜ':
				builder.WriteString("우")
			case 'ㅝ':
				builder.WriteString("워")
			case 'ㅞ':
				builder.WriteString("웨")
			case 'ㅟ':
				builder.WriteString("위")
			case 'ㅠ':
				builder.WriteString("유")
			case 'ㅡ':
				builder.WriteString("으")
			case 'ㅢ':
				builder.WriteString("의")
			case 'ㅣ':
				builder.WriteString("이")
			default:
				builder.WriteRune(r)
			}
		}
		return builder.String()
	})
}

func stripTTSUnsupportedPunctuation(content string) string {
	if content == "" {
		return ""
	}
	return ttsIngressUnsupportedPunctuationPattern.ReplaceAllString(content, " ")
}

func isTTSUnicodeEmojiRune(r rune) bool {
	if r == '\u200d' || r == '\ufe0f' || r == '\u20e3' {
		return true
	}
	if r >= '\U0001F000' && r <= '\U0001FAFF' {
		return true
	}
	if r >= '\U0001F1E6' && r <= '\U0001F1FF' {
		return true
	}
	if r >= '\u2600' && r <= '\u27BF' {
		return true
	}
	if unicode.Is(unicode.Mn, r) && r == '\ufe0f' {
		return true
	}

	return false
}

func truncateTTSIngressText(content string) string {
	if content == "" {
		return ""
	}

	runes := []rune(content)
	if len(runes) <= ttsIngressMaxTextRunes {
		return content
	}

	return string(runes[:ttsIngressMaxTextRunes]) + ttsIngressTruncationSuffix
}

func ttsIngressMessageID(m *discordgo.MessageCreate) string {
	if m == nil || m.Message == nil {
		return ""
	}

	return strings.TrimSpace(m.ID)
}

func ttsIngressMessageGuildID(m *discordgo.MessageCreate) string {
	if m == nil || m.Message == nil {
		return ""
	}

	return strings.TrimSpace(m.GuildID)
}
