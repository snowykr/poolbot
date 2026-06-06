package bot

import (
	stdErrors "errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"poolbot/internal/logger"
	"poolbot/internal/tts"
)

const (
	ttsIngressMaxTextRunes     = 160
	ttsIngressTruncationSuffix = " 이하 생략"
)

var (
	ttsIngressCodeBlockPattern      = regexp.MustCompile("(?s)```.*?```")
	ttsIngressInlineCodePattern     = regexp.MustCompile("`[^`]+`")
	ttsIngressURLPattern            = regexp.MustCompile(`(?i)\b(?:https?://|www\.)\S+`)
	ttsIngressChannelMentionPattern = regexp.MustCompile(`<#(\d+)>`)
	ttsIngressRoleMentionPattern    = regexp.MustCompile(`<@&(\d+)>`)
	ttsIngressUserMentionPattern    = regexp.MustCompile(`<@!?(\d+)>`)
	ttsIngressCustomEmojiPattern    = regexp.MustCompile(`<a?:[A-Za-z0-9_]+:\d+>`)
	ttsIngressJamoSequencePattern   = regexp.MustCompile(`[ㄱ-ㅎㅏ-ㅣ]+`)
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

type ttsIngressMessageType string

const (
	ttsIngressMessageTypeUnknown ttsIngressMessageType = "unknown"
	ttsIngressMessageTypeDefault ttsIngressMessageType = "default"
	ttsIngressMessageTypeReply   ttsIngressMessageType = "reply"
)

const (
	discordMessageTypeDefaultRaw = 0
	discordMessageTypeReplyRaw   = 19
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

type ttsIngressMentionChannel struct {
	ID   string
	Name string
}

type ttsIngressMentionUser struct {
	ID       string
	Username string
}

type ttsIngressPayload struct {
	Content         string
	HasStickerItems bool
	HasAttachments  bool
	HasEmbeds       bool
	MentionChannels []ttsIngressMentionChannel
	Mentions        []ttsIngressMentionUser
}

func isEmptyTTSIngressPayload(payload ttsIngressPayload) bool {
	return strings.TrimSpace(payload.Content) == "" &&
		!payload.HasStickerItems &&
		!payload.HasAttachments &&
		!payload.HasEmbeds &&
		len(payload.MentionChannels) == 0 &&
		len(payload.Mentions) == 0
}

type ttsIngressMessageHandle struct {
	source      *discordMessageCreate
	message     *discordMessage
	payload     ttsIngressPayload
	guildID     string
	channelID   string
	messageID   string
	authorID    string
	hasAuthor   bool
	authorIsBot bool
	webhookID   string
	messageType ttsIngressMessageType
}

func newTTSIngressPayloadFromMessage(message *discordMessage) ttsIngressPayload {
	payload := ttsIngressPayload{
		Content:         messageContentValue(message),
		HasStickerItems: messageHasStickerItems(message),
		HasAttachments:  messageHasAttachments(message),
		HasEmbeds:       messageHasEmbeds(message),
	}
	for _, channel := range messageMentionChannelsValue(message) {
		if !hasChannel(channel) {
			continue
		}
		payload.MentionChannels = append(payload.MentionChannels, ttsIngressMentionChannel{
			ID:   channelID(channel),
			Name: channelName(channel),
		})
	}
	for _, user := range messageMentionsValue(message) {
		if user == nil {
			continue
		}
		payload.Mentions = append(payload.Mentions, ttsIngressMentionUser{
			ID:       userID(user),
			Username: userUsername(user),
		})
	}
	return payload
}

func newTTSIngressMessageHandle(message *discordMessageCreate) ttsIngressMessageHandle {
	rawMessage := messageCreateMessage(message)
	return ttsIngressMessageHandle{
		source:      message,
		message:     rawMessage,
		payload:     newTTSIngressPayloadFromMessage(rawMessage),
		guildID:     messageCreateGuildID(message),
		channelID:   messageCreateChannelID(message),
		messageID:   messageCreateID(message),
		authorID:    messageCreateAuthorID(message),
		hasAuthor:   hasMessageCreateAuthor(message),
		authorIsBot: messageCreateAuthorIsBot(message),
		webhookID:   messageCreateWebhookID(message),
		messageType: messageCreateType(message),
	}
}

func (b *Bot) handleTTSIngress(m *discordMessageCreate) {
	b.handleTTSIngressHandle(newTTSIngressMessageHandle(m))
}

func (b *Bot) handleTTSIngressHandle(handle ttsIngressMessageHandle) {

	ingressStartedAt := time.Now()
	job, dropReason, dropLogContext, err := b.buildTTSIngressJobHandle(handle)
	if err != nil {
		logger.Warn("Failed to evaluate TTS ingress for message %s in guild %s: %v", handle.messageID, handle.guildID, err)
		logTTSEvent(ttsLogLevelWarn, ttsLogEventAdmission, ttsLogOutcomeFailure, string(ttsIngressDropReasonVoiceLookupFailed), ttsPlaybackLogFields(nil, map[string]string{"error": err.Error(), "guild_id": handle.guildID, "message_id": handle.messageID}))
		return
	}
	if job == nil {
		logger.Debug("Dropped TTS ingress for message %s in guild %s: %s", handle.messageID, handle.guildID, dropReason)
		logTTSEvent(ttsLogLevelDebug, ttsLogEventAdmission, ttsLogOutcomeDrop, string(dropReason), b.ttsIngressDropLogFieldsHandle(handle, dropReason, dropLogContext))
		return
	}
	job.IngressStartedAt = ingressStartedAt
	job.IngressMS = durationMillis(ingressStartedAt)
	job.EnqueuedAt = time.Now()
	var enqueueErr error
	if b.enqueueTTSIngressJobFn != nil {
		enqueueErr = b.enqueueTTSIngressJobFn(job)
	} else {
		manager := b.getTTSSessionManager()
		if manager == nil {
			enqueueErr = fmt.Errorf("TTS session manager is unavailable")
		} else {
			enqueueErr = manager.Enqueue(job)
		}
	}
	if enqueueErr != nil {
		logger.Warn("Failed to enqueue TTS ingress job for message %s in guild %s: %v", job.MessageID, job.GuildID, enqueueErr)
		reason := string(ttsIngressDropReasonEnqueueFailed)
		if stdErrors.Is(enqueueErr, errTTSQueueFull) {
			reason = ttsLogReasonQueueFull
		}
		logger.Debug("Dropped TTS ingress for message %s in guild %s: %s", job.MessageID, job.GuildID, reason)
		logTTSEvent(ttsLogLevelWarn, ttsLogEventAdmission, ttsLogOutcomeDrop, reason, ttsPlaybackLogFields(job, map[string]string{"error": enqueueErr.Error()}))
		return
	}
	logTTSEvent(ttsLogLevelDebug, ttsLogEventAdmission, ttsLogOutcomeAccept, ttsLogReasonAccepted, ttsPlaybackLogFields(job, nil))
}

func (b *Bot) buildTTSIngressJob(m *discordMessageCreate) (*ttsIngressJob, ttsIngressDropReason, *ttsIngressDropLogContext, error) {
	return b.buildTTSIngressJobHandle(newTTSIngressMessageHandle(m))
}

func (b *Bot) buildTTSIngressJobHandle(handle ttsIngressMessageHandle) (*ttsIngressJob, ttsIngressDropReason, *ttsIngressDropLogContext, error) {

	payload := handle.payload
	if isEmptyTTSIngressPayload(payload) && hasMessage(handle.message) {
		payload = newTTSIngressPayloadFromMessage(handle.message)
	}
	if !hasMessage(handle.message) && isEmptyTTSIngressPayload(payload) {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}

	guildID := strings.TrimSpace(handle.guildID)
	if guildID == "" {
		return nil, ttsIngressDropReasonDM, nil, nil
	}
	if handle.webhookID != "" {
		return nil, ttsIngressDropReasonWebhook, nil, nil
	}
	if !handle.hasAuthor {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}
	if handle.authorIsBot && !b.isAllowedTTSE2EBotAuthor(handle.authorID) {
		return nil, ttsIngressDropReasonBotAuthor, nil, nil
	}
	if !ttsIngressMessageTypeSupported(handle.messageType) {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}
	if reason := classifyTTSNonTextPayloadPayload(payload); reason != "" {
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

	selfUserID := b.ownedBotUserID()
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
	if handle.channelID != configuredTextChannelID {
		return nil, ttsIngressDropReasonTTSChannelMismatch, nil, nil
	}

	textChannel, err := b.getCachedChannel(handle.channelID)
	if err != nil || textChannel == nil {
		return nil, ttsIngressDropReasonChannelTypeUnavailable, nil, nil
	}
	if channelIsThread(textChannel) {
		return nil, ttsIngressDropReasonThread, nil, nil
	}
	if !channelIsGuildText(textChannel) {
		return nil, ttsIngressDropReasonUnsupportedChannelType, nil, nil
	}

	guild := b.ownedGuildState(guildID)
	if !hasGuild(guild) {
		return nil, ttsIngressDropReasonGuildStateUnavailable, nil, nil
	}

	authorID := strings.TrimSpace(handle.authorID)
	if authorID == "" {
		return nil, ttsIngressDropReasonSystem, nil, nil
	}
	voiceState := func() *discordVoiceState {
		guild := b.ownedGuildState(guildID)
		if !hasGuild(guild) {
			return nil
		}
		return ttsIngressFindVoiceState(guildVoiceStates(guild), authorID)
	}()
	if voiceState == nil {
		return nil, ttsIngressDropReasonAuthorNotInVoice, nil, nil
	}
	voiceChannelID := voiceStateChannelID(voiceState)
	if voiceChannelID == "" {
		return nil, ttsIngressDropReasonVoiceStateUnavailable, nil, nil
	}
	voiceChannel, err := b.getCachedChannel(voiceChannelID)
	if err != nil || voiceChannel == nil {
		return nil, ttsIngressDropReasonVoiceChannelUnavailable, nil, nil
	}
	if channelIsGuildStageVoice(voiceChannel) {
		return nil, ttsIngressDropReasonStageVoice, nil, nil
	}
	if !channelIsGuildVoice(voiceChannel) {
		return nil, ttsIngressDropReasonVoiceChannelUnavailable, nil, nil
	}
	lockedVoiceChannelID := b.currentTTSTargetVoiceChannelID(guildID)
	if lockedVoiceChannelID != "" && lockedVoiceChannelID != voiceChannelID {
		return nil, ttsIngressDropReasonVoiceChannelConflict, nil, nil
	}
	lockedMusicVoiceChannelID := b.currentMusicTargetVoiceChannelID(guildID)
	if lockedMusicVoiceChannelID != "" && lockedMusicVoiceChannelID != voiceChannelID {
		return nil, ttsIngressDropReasonVoiceChannelConflict, nil, nil
	}

	normalizedText := b.normalizeTTSMessageContentPayload(guildID, payload)
	if normalizedText == "" {
		return nil, ttsIngressDropReasonNormalizedEmpty, nil, nil
	}
	voiceKey, err := b.ttsIngressVoiceKeyForUser(guildID, authorID)
	if err != nil {
		return nil, ttsIngressDropReasonVoiceLookupFailed, nil, err
	}

	return &ttsIngressJob{
		GuildID:              guildID,
		TextChannelID:        handle.channelID,
		MessageID:            handle.messageID,
		JobID:                fmt.Sprintf("%s:%s", guildID, handle.messageID),
		AuthorID:             authorID,
		NormalizedText:       normalizedText,
		TargetVoiceChannelID: voiceChannelID,
		VoiceKey:             voiceKey,
		ConfigGeneration:     configGeneration,
	}, "", nil, nil
}

func (b *Bot) ownedGuildState(guildID string) *discordGuild {
	guild, err := b.resolvedStateGuild(guildID)
	if err != nil {
		return nil
	}
	return guild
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

func (b *Bot) normalizeTTSMessageContent(guildID string, message *discordMessage) string {
	return b.normalizeTTSMessageContentPayload(guildID, newTTSIngressPayloadFromMessage(message))
}

func (b *Bot) normalizeTTSMessageContentPayload(guildID string, payload ttsIngressPayload) string {

	normalized := strings.TrimSpace(payload.Content)
	if normalized == "" {
		return ""
	}
	normalized = ttsIngressCodeBlockPattern.ReplaceAllString(normalized, " 코드 ")
	normalized = ttsIngressInlineCodePattern.ReplaceAllString(normalized, " 코드 ")
	normalized = ttsIngressURLPattern.ReplaceAllString(normalized, " 링크 ")
	normalized = b.replaceTTSChannelMentionsPayload(normalized, payload)
	normalized = b.replaceTTSRoleMentions(guildID, normalized)
	normalized = b.replaceTTSUserMentionsPayload(guildID, normalized, payload)
	normalized = ttsIngressCustomEmojiPattern.ReplaceAllString(normalized, " ")
	normalized = stripTTSUnicodeEmoji(normalized)
	normalized = normalizeTTSHangulJamoSequences(normalized)
	normalized = strings.ReplaceAll(normalized, ";", " 땀 ")
	normalized = strings.Join(strings.Fields(normalized), " ")
	normalized = strings.TrimSpace(normalized)
	if normalized == "" || !containsTTSSpeakableText(normalized) {
		return ""
	}

	return truncateTTSIngressText(normalized)
}

func containsTTSSpeakableText(text string) bool {
	for _, r := range text {
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			return true
		}
	}
	return false
}

func (b *Bot) replaceTTSChannelMentionsPayload(content string, payload ttsIngressPayload) string {
	mentionedChannels := make(map[string]ttsIngressMentionChannel, len(payload.MentionChannels))
	for _, channel := range payload.MentionChannels {
		if strings.TrimSpace(channel.ID) == "" {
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
		if channel, ok := mentionedChannels[channelID]; ok {
			if name := strings.TrimSpace(channel.Name); name != "" {
				return name + " 채널"
			}
		}
		if channel, err := b.getCachedChannel(channelID); err == nil && channel != nil {
			if name := channelName(channel); name != "" {
				return name + " 채널"
			}
		}

		return "채널"
	})
}

func (b *Bot) replaceTTSRoleMentions(guildID, content string) string {
	roleByID := make(map[string]*discordRole)
	if guild := b.ownedGuildState(guildID); guild != nil {
		for _, role := range guildRoles(guild) {
			if role == nil {
				continue
			}
			roleByID[strings.TrimSpace(role.ID)] = role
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

func (b *Bot) replaceTTSUserMentionsPayload(guildID, content string, payload ttsIngressPayload) string {
	mentionedUsers := make(map[string]*discordUser, len(payload.Mentions))
	for _, user := range payload.Mentions {
		if strings.TrimSpace(user.ID) == "" {
			continue
		}
		mentionedUsers[strings.TrimSpace(user.ID)] = &discordUser{ID: user.ID, Username: user.Username}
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

func (b *Bot) ownedGuildMemberState(guildID, userID string) *discordMember {
	member, err := b.resolvedStateMember(guildID, userID)
	if err != nil {
		return nil
	}
	return member
}

func (b *Bot) cacheOwnedGuildMemberState(guildID string, member *discordMember) error {
	if !hasMember(member) {
		return nil
	}
	if memberGuildID(member) == "" {
		assignMemberGuildID(member, guildID)
	}
	cache, err := b.ownedDiscordStateCacheOrError()
	if err != nil {
		return nil
	}
	return cache.MemberAdd(member)
}

func (b *Bot) ttsIngressDisplayNameForUser(guildID, userID string, user *discordUser) string {
	if member := b.ownedGuildMemberState(guildID, userID); member != nil {
		if nick := memberNick(member); nick != "" {
			return nick
		}
		if memberHasUser(member) {
			if username := memberUsername(member); username != "" {
				return username
			}
		}
	}
	if username := userUsername(user); username != "" {
		return username
	}

	return ""
}

func (b *Bot) ttsIngressVoiceKeyForUser(guildID, userID string) (string, error) {
	voiceKey := tts.VoiceKeyEdgeFemale
	if b != nil && b.config != nil {
		if configuredVoiceKey := strings.TrimSpace(b.config.TTSDefaultVoiceKey); configuredVoiceKey != "" {
			voiceKey = normalizeRuntimeTTSVoiceKey(configuredVoiceKey)
		}
	}
	userVoice, err := b.getTTSUserVoice(guildID, userID)
	if err != nil {
		return "", err
	}
	if userVoice == nil || strings.TrimSpace(userVoice.VoiceKey) == "" {
		return voiceKey, nil
	}

	return normalizeRuntimeTTSVoiceKey(userVoice.VoiceKey), nil
}

func normalizeRuntimeTTSVoiceKey(voiceKey string) string {
	return tts.NormalizeVoiceKey(voiceKey)
}

func (b *Bot) hasOwnedDiscordState() bool {
	return b.resolveDiscordStateCache() != nil
}

func (b *Bot) ownedBotUserID() string {
	return b.resolvedBotUserID()
}

func (b *Bot) resolvedBotUserID() string {
	cache := b.resolveDiscordStateCache()
	if cache != nil {
		if resolvedUserID := userID(cache.User()); resolvedUserID != "" {
			return resolvedUserID
		}
	}
	return b.readyBotUserIDSnapshot()
}

func (b *Bot) currentBotUserIDHandle(handle commandInteractionHandle) string {
	if ownedUserID := strings.TrimSpace(b.ownedBotUserID()); ownedUserID != "" {
		return ownedUserID
	}
	return strings.TrimSpace(handle.selfUserID)
}

func (b *Bot) ttsIngressDropLogFieldsHandle(handle ttsIngressMessageHandle, dropReason ttsIngressDropReason, dropLogContext *ttsIngressDropLogContext) map[string]string {
	fields := ttsIngressMessageLogFields(handle)
	if fields == nil {
		fields = map[string]string{}
	}
	if messageID := strings.TrimSpace(handle.messageID); messageID != "" {
		fields["message_id"] = messageID
	}
	if guildID := strings.TrimSpace(handle.guildID); guildID != "" {
		fields["guild_id"] = guildID
	}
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
		if selfUserID := b.ownedBotUserID(); selfUserID != "" {
			fields["self_bot_user_id"] = selfUserID
		}
		guildID := strings.TrimSpace(handle.guildID)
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

func ttsIngressFindVoiceState(voiceStates []*discordVoiceState, userID string) *discordVoiceState {
	userID = strings.TrimSpace(userID)
	for _, voiceState := range voiceStates {
		if voiceState == nil {
			continue
		}
		if voiceStateUserID(voiceState) == userID {
			return voiceState
		}
	}

	return nil
}

func classifyTTSNonTextPayloadPayload(payload ttsIngressPayload) ttsIngressDropReason {
	if strings.TrimSpace(payload.Content) != "" {
		return ""
	}
	if payload.HasStickerItems {
		return ttsIngressDropReasonStickerOnly
	}
	if payload.HasAttachments {
		return ttsIngressDropReasonAttachmentOnly
	}
	if payload.HasEmbeds {
		return ttsIngressDropReasonEmbedOnly
	}

	return ttsIngressDropReasonSystem
}

func ttsIngressMessageTypeSupported(messageType ttsIngressMessageType) bool {
	switch messageType {
	case ttsIngressMessageTypeDefault, ttsIngressMessageTypeReply:
		return true
	default:
		return false
	}
}

func ttsIngressMessageTypeFromRaw(messageType int) ttsIngressMessageType {
	switch messageType {
	case discordMessageTypeDefaultRaw:
		return ttsIngressMessageTypeDefault
	case discordMessageTypeReplyRaw:
		return ttsIngressMessageTypeReply
	default:
		return ttsIngressMessageTypeUnknown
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
