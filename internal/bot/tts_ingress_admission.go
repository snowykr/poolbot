package bot

import (
	stdErrors "errors"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/logger"
)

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
	enqueueErr := b.enqueueTTSIngressJob(job)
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

func (b *Bot) enqueueTTSIngressJob(job *ttsIngressJob) error {
	if b.enqueueTTSIngressJobFn != nil {
		return b.enqueueTTSIngressJobFn(job)
	}
	manager := b.getTTSSessionManager()
	if manager == nil {
		return fmt.Errorf("TTS session manager is unavailable")
	}
	return manager.Enqueue(job)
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
