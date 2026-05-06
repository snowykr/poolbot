package bot

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

const (
	autoCleanupTimeRequiredMessage  = "자동 삭제에는 시간을 입력하거나 '끄기'를 사용하세요."
	timerCleanupMinimumTTLMessage   = "타이머 삭제는 최소 1분부터 설정할 수 있습니다."
	timerCleanupMaximumTTLMessage   = "타이머 삭제는 최대 10분까지 설정할 수 있습니다."
	autoCleanupInvalidTimeMessage   = "잘못된 시간 형식입니다.\n예: 30초, 10분, 1시간, 1일"
	autoCleanupDisabledMessage      = "✅ 자동 삭제가 비활성화되었습니다."
	autoCleanupDisabledStatus       = "이 채널에는 자동 삭제가 설정되어 있지 않습니다."
	autoCleanupInvalidConfigStatus  = "자동 삭제 설정이 손상되었습니다. 다시 설정해 주세요."
	autoCleanupUnknownOptionMessage = "알 수 없는 삭제 옵션입니다. 다시 시도해 주세요."
)

const legacyDeleteOptionPeriodic = "주기적 삭제"

const ttsVoiceSaveExternalMessage = "목소리 설정을 저장했어요. 이 설정은 /풀봇 tts 봇에서 PoolBot을 선택한 경우에만 적용돼요."

const (
	discordPermissionAdministrator  int64 = 1 << 3
	discordPermissionManageMessages int64 = 1 << 13
)

func ttsVoiceDisplayName(voiceKey string) string {
	switch tts.NormalizeVoiceKey(voiceKey) {
	case tts.VoiceKeyEdgeFemale:
		return "Edge TTS 여성"
	case tts.VoiceKeyEdgeMale:
		return "Edge TTS 남성"
	case tts.VoiceKeyGTTSKo:
		return "gTTS 한국어(보조)"
	default:
		return "Edge TTS 여성"
	}
}

var (
	deleteCommandRoleNames           = []string{"관리자", "봇 관리자", "봇관리자", "풀봇"}
	ttsConfigRoleNames               = []string{"관리자", "풀봇", "봇", "봇 관리자", "봇관리자"}
	ttsConfigPermissionDeniedMessage = buildRolePermissionDeniedMessage("서버 관리자(Administrator)", ttsConfigRoleNames)
)

func (b *Bot) registerCommands() error {
	logger.Info("Registering slash commands via bulk overwrite...")
	applicationID := b.ownedBotUserID()
	if applicationID == "" {
		return fmt.Errorf("discord bot user is unavailable")
	}

	// Bulk overwrite: 모든 명령어를 한 번의 API 호출로 등록/업데이트
	// 기존 명령어는 자동으로 교체되며, 배열에 없는 명령어는 삭제됨
	registeredCommands, err := b.registerGlobalCommands(
		applicationID,
		commandDefinitions,
	)

	if err != nil {
		return fmt.Errorf("failed to register global commands: %w", err)
	}

	logger.Info("Successfully registered %d command(s)", len(registeredCommands))
	for _, cmd := range registeredCommands {
		logger.Debug("Registered command: %s (ID: %s)", cmd.Name, cmd.ID)
	}

	return nil
}

func (b *Bot) handleApplicationCommandInteractionHandle(handle commandInteractionHandle) {
	data, err := handle.applicationCommandData()
	if err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", err.Error(), 0xED4245, true)
		return
	}

	switch data.Name {
	case "풀봇":
		invocation, err := parsePoolBotCommandInvocationHandle(handle)
		if err != nil {
			b.respondWithEmbedHandle(handle, "❌ 오류", err.Error(), 0xED4245, true)
			return
		}
		ctx, err := parsePoolBotInteractionContextHandle(handle)
		if err != nil {
			b.respondWithEmbedHandle(handle, "❌ 오류", err.Error(), 0xED4245, true)
			return
		}
		b.handlePoolBotCommandInvocationHandle(handle, ctx, invocation)
	}
}

func (b *Bot) handlePoolBotCommandInvocationHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, invocation poolBotCommandInvocation) {
	switch invocation.PrimaryName {
	case "삭제":
		// 삭제 명령어는 관리자 권한 필요
		if !b.checkUserPermissionsContext(ctx) {
			b.respondWithEmbedHandle(handle, "❌ 권한 없음",
				"이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할",
				0xED4245, true)
			return
		}

		if err := b.respondInteractionDeferredHandle(handle); err != nil {
			b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
			return
		}

		req, err := parseDeleteCommandRequest(invocation.Options)
		if err != nil {
			b.followUpWithEmbedHandle(handle, "❌ 오류", err.Error(), 0xED4245)
			return
		}

		channel, err := b.getChannel(req.ChannelID)
		if err != nil {
			b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
			return
		}
		target := newCleanupChannelTarget(channel)

		switch req.Option {
		case "비활성시 삭제", legacyDeleteOptionPeriodic:
			b.handleInactiveCleanupTargetHandle(handle, target, req.TimeStr)
		case "타이머 삭제":
			b.handleTimerCleanupTargetHandle(handle, target, req.TimeStr)
		case "즉시 삭제":
			b.handleImmediateCleanupTargetHandle(handle, target, req.TimeStr)
		case "상태":
			config, err := b.getChannelConfig(target.GuildID, target.ID)
			if err != nil {
				logger.Error("Failed to get channel config: %v", err)
				b.followUpWithEmbedHandle(handle, "❌ 오류 발생",
					"상태를 확인하는 중 오류가 발생했습니다.", 0xED4245)
				return
			}

			now := b.timerNow()
			description := buildCleanupStatusDescription(config, b.timezone, now)
			b.followUpWithEmbedHandle(handle, fmt.Sprintf("ℹ️ %s 채널 상태", target.Name), description, 0x5865F2)
		default:
			b.followUpWithEmbedHandle(handle, "❌ 오류", autoCleanupUnknownOptionMessage, 0xED4245)
		}

	case "tts":
		switch invocation.LeafName {
		case "채널":
			if !b.checkTTSConfigPermissionsContext(ctx) {
				b.respondWithEmbedHandle(handle, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSChannelHandle(handle, invocation.Options)

		case "봇":
			if !b.checkTTSConfigPermissionsContext(ctx) {
				b.respondWithEmbedHandle(handle, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSExternalBotUserWithContextHandle(handle, ctx, invocation.Options)

		case "채팅역할":
			if !b.checkTTSConfigPermissionsContext(ctx) {
				b.respondWithEmbedHandle(handle, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSChatRoleWithContextHandle(handle, ctx, invocation.Options)

		case "목소리":
			// TTS 목소리 설정은 모든 사용자 가능
			b.handleTTSVoiceWithContextHandle(handle, ctx, invocation.Options)
		}
	}
}

func (b *Bot) handleInactiveCleanupTargetHandle(handle commandInteractionHandle, channel cleanupChannelTarget, timeStr string) {
	interval, disable, validationMessage := parseAutoCleanupTime(CleanupModeInactive, timeStr)
	if validationMessage != "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", validationMessage, 0xED4245)
		return
	}

	if disable {
		if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
			logger.Error("Failed to disable inactive cleanup: %v", err)
			b.followUpWithEmbedHandle(handle, "❌ 오류",
				"비활성시 삭제 비활성화에 실패했습니다.", 0xED4245)
			return
		}

		b.followUpWithEmbedHandle(handle, fmt.Sprintf("%s 채널 설정", channel.Name),
			autoCleanupDisabledMessage, 0x57F287)
		return
	}

	if err := b.applyAutoCleanupConfigTarget(channel, CleanupModeInactive, interval); err != nil {
		logger.Error("Failed to start cleanup task: %v", err)
		b.followUpWithEmbedHandle(handle, "❌ 오류",
			"비활성시 삭제 설정에 실패했습니다.", 0xED4245)
		return
	}

	formattedTime := formatTimeDisplay(timeStr)
	description := buildInactiveEnableDescription(formattedTime)

	b.followUpWithEmbedHandle(handle, fmt.Sprintf("✅ %s 채널 설정 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) handleTimerCleanupTargetHandle(handle commandInteractionHandle, channel cleanupChannelTarget, timeStr string) {
	interval, disable, validationMessage := parseAutoCleanupTime(CleanupModeTimer, timeStr)
	if validationMessage != "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", validationMessage, 0xED4245)
		return
	}

	if disable {
		if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
			logger.Error("Failed to disable timer cleanup: %v", err)
			b.followUpWithEmbedHandle(handle, "❌ 오류",
				"타이머 삭제 비활성화에 실패했습니다.", 0xED4245)
			return
		}

		b.followUpWithEmbedHandle(handle, fmt.Sprintf("%s 채널 설정", channel.Name),
			autoCleanupDisabledMessage, 0x57F287)
		return
	}

	if err := b.applyAutoCleanupConfigTarget(channel, CleanupModeTimer, interval); err != nil {
		logger.Error("Failed to configure timer cleanup: %v", err)
		b.followUpWithEmbedHandle(handle, "❌ 오류",
			"타이머 삭제 설정에 실패했습니다.", 0xED4245)
		return
	}

	formattedTime := formatTimeDisplay(timeStr)
	description := buildTimerEnableDescription(formattedTime)
	b.followUpWithEmbedHandle(handle, fmt.Sprintf("✅ %s 채널 설정 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) applyAutoCleanupConfigTarget(channel cleanupChannelTarget, mode string, interval int) error {
	now := normalizeTimestamp(time.Now())
	taskKey := channel.taskKey()
	observedOwner := b.currentCleanupTask(taskKey)
	var previousConfig *models.Channel
	previousSnapshotKnown := observedOwner != nil
	persistedSnapshotLoaded := false
	previousSnapshotLookupFailed := false
	shouldLoadPersistedSnapshot := observedOwner == nil || mode == CleanupModeTimer || observedOwner.Mode != CleanupModeTimer
	if shouldLoadPersistedSnapshot && (b.getChannelConfigFn != nil || b.db != nil) {
		var err error
		previousConfig, err = b.getChannelConfig(channel.GuildID, channel.ID)
		if err != nil {
			logger.Warn("Proceeding with cleanup config apply for channel %s without previous config snapshot: %v", channel.ID, err)
			previousConfig = nil
			previousSnapshotKnown = false
			previousSnapshotLookupFailed = true
		} else {
			previousSnapshotKnown = true
			persistedSnapshotLoaded = true
		}
	}
	config := &models.ChannelConfig{
		GuildID:   channel.GuildID,
		ChannelID: channel.ID,
		Enabled:   true,
		Option:    mode,
		Interval:  interval,
	}

	previousModeHint := ""
	if observedOwner != nil {
		previousModeHint = observedOwner.Mode
	}
	hadTimerConfig := previousModeHint == CleanupModeTimer
	if persistedSnapshotLoaded {
		if previousConfig != nil && previousConfig.Enabled {
			normalizedMode, err := normalizePersistedCleanupConfig(previousConfig.Option, previousConfig.Interval)
			if err == nil {
				hadTimerConfig = normalizedMode == CleanupModeTimer
			}
		} else {
			hadTimerConfig = false
		}
	}

	timerQueueReconciled := false
	if mode == CleanupModeTimer && (!previousSnapshotKnown || hadTimerConfig) {
		if err := b.replaceTimerConfigAndRequeueMessageExpiries(config); err != nil {
			return err
		}
		if !previousSnapshotKnown {
			b.launchTimerStartupRestore(channel.GuildID, channel.ID, 0)
		}
		timerQueueReconciled = true
	} else {
		if err := b.replaceChannelConfig(config, now); err != nil {
			return err
		}
	}

	var requestedLastActivity *time.Time
	if mode == CleanupModeInactive {
		requestedLastActivity = &now
	}

	persistedGeneration := defaultTimerGeneration
	if config.ConfigGeneration != nil {
		persistedGeneration = *config.ConfigGeneration
	}
	if !timerQueueReconciled {
		if err := b.reconcileTimerQueueForConfigChangeTarget(channel, previousConfig, previousSnapshotKnown, previousSnapshotLookupFailed, previousModeHint, mode, interval, persistedGeneration); err != nil {
			return err
		}
	}
	overlappingStopObserved := b.cleanupStopInProgress(taskKey)

	if err := b.dispatchCommandCleanupRuntimeForCommandTarget(channel, mode, interval, requestedLastActivity, observedOwner, persistedGeneration); err != nil {
		return err
	}

	return b.ensureCommandCleanupRuntimeForCommandTarget(channel, mode, interval, requestedLastActivity, observedOwner, persistedGeneration, overlappingStopObserved)
}

func (b *Bot) reconcileTimerQueueForConfigChangeTarget(channel cleanupChannelTarget, previousConfig *models.Channel, previousSnapshotKnown bool, previousSnapshotLookupFailed bool, previousModeHint, newMode string, newInterval int, newGeneration int64) error {
	if channel.ID == "" {
		return nil
	}

	previousMode := previousModeHint
	hadTimerConfig := previousMode == CleanupModeTimer
	if previousConfig != nil && previousConfig.Enabled {
		normalizedMode, err := normalizePersistedCleanupConfig(previousConfig.Option, previousConfig.Interval)
		if err == nil {
			previousMode = normalizedMode
			hadTimerConfig = normalizedMode == CleanupModeTimer
		}
	}

	if newMode == CleanupModeTimer {
		if previousSnapshotKnown && !hadTimerConfig {
			b.launchTimerStartupRestore(channel.GuildID, channel.ID, 0)
			return nil
		}

		_, err := b.requeueMessageExpiriesForChannel(
			channel.GuildID,
			channel.ID,
			time.Duration(newInterval)*time.Second,
			normalizeTimerGeneration(newGeneration),
		)
		if err != nil {
			return fmt.Errorf("failed to reconcile timer expiry queue for channel %s after config update: %w", channel.ID, err)
		}
		return nil
	}

	if previousMode != CleanupModeTimer && !previousSnapshotLookupFailed {
		return nil
	}

	_, err := b.invalidateMessageExpiriesForChannel(channel.GuildID, channel.ID)
	if err != nil {
		return fmt.Errorf("failed to invalidate timer expiry queue for channel %s after timer disable: %w", channel.ID, err)
	}

	return nil
}

func (b *Bot) dispatchCommandCleanupRuntimeForCommandTarget(channel cleanupChannelTarget, mode string, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generationHint int64) error {
	if mode == CleanupModeInactive {
		if observedOwner == nil && b.startInactiveCleanupRuntimeFn != nil {
			return b.startInactiveCleanupRuntimeFn(channel.legacyChannel(), interval, lastActivity)
		}

		return b.startInactiveCleanupRuntimeWithGenerationHintTarget(channel, interval, lastActivity, observedOwner, generationHint)
	}
	if mode == CleanupModeTimer {
		taskKey := channel.taskKey()
		removedTask, _ := b.removeObservedCleanupTask(taskKey, observedOwner)
		cancelObservedCleanupTask(removedTask)
		return nil
	}

	return fmt.Errorf("unknown cleanup mode: %q", mode)
}

func (b *Bot) currentCommandCleanupRuntimeMatches(taskKey, mode string, interval int, lastActivity *time.Time, generation int64) bool {
	currentTask := b.currentCleanupTask(taskKey)

	switch mode {
	case CleanupModeInactive:
		return matchesInactiveCleanupTask(currentTask, interval, lastActivity, generation)
	case CleanupModeTimer:
		return currentTask == nil
	default:
		return false
	}
}

func (b *Bot) persistedCommandCleanupConfigMatches(guildID, channelID, mode string, interval int, lastActivity *time.Time, generation int64) (bool, error) {
	switch mode {
	case CleanupModeInactive:
		_, matches, err := b.currentInactiveSnapshotConfig(guildID, channelID, interval, lastActivity, generation)
		if err != nil {
			return false, err
		}

		return matches, nil
	case CleanupModeTimer:
		matches, checked := b.isExpectedTimerCleanupConfig(guildID, channelID, interval, generation)
		if !checked {
			return false, nil
		}

		return matches, nil
	default:
		return false, fmt.Errorf("unknown cleanup mode: %q", mode)
	}
}

func (b *Bot) ensureCommandCleanupRuntimeForCommandTarget(channel cleanupChannelTarget, mode string, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generation int64, overlappingStopObserved bool) error {
	taskKey := channel.taskKey()
	if b.currentCommandCleanupRuntimeMatches(taskKey, mode, interval, lastActivity, generation) {
		return nil
	}

	stopWasInProgress := b.cleanupStopInProgress(taskKey)
	if stopWasInProgress {
		if !b.waitForCleanupTaskStopResolution(b.backgroundContext(), taskKey, nil) {
			return nil
		}
	}

	if b.currentCommandCleanupRuntimeMatches(taskKey, mode, interval, lastActivity, generation) {
		return nil
	}
	if !overlappingStopObserved && !stopWasInProgress {
		return nil
	}
	if b.backgroundContext().Err() != nil {
		return nil
	}
	currentTask := b.currentCleanupTask(taskKey)
	if currentTask != nil && currentTask != observedOwner {
		return nil
	}

	if err := b.dispatchCommandCleanupRuntimeForCommandTarget(channel, mode, interval, lastActivity, currentTask, generation); err != nil {
		return err
	}

	if b.currentCommandCleanupRuntimeMatches(taskKey, mode, interval, lastActivity, generation) {
		return nil
	}
	if b.getChannelConfigFn == nil && b.db == nil {
		return nil
	}

	matchesPersistedConfig, err := b.persistedCommandCleanupConfigMatches(channel.GuildID, channel.ID, mode, interval, lastActivity, generation)
	if err != nil {
		return err
	}
	if !matchesPersistedConfig {
		return nil
	}

	return fmt.Errorf("cleanup runtime for channel %s did not converge to requested %s config", channel.ID, mode)
}

func parseAutoCleanupTime(mode string, timeStr string) (int, bool, string) {
	normalizedTime := strings.TrimSpace(strings.ToLower(timeStr))
	if normalizedTime == "" {
		return 0, false, autoCleanupTimeRequiredMessage
	}

	if normalizedTime == "끄기" {
		return 0, true, ""
	}

	if normalizedTime == "전체" || normalizedTime == "all" || normalizedTime == "off" {
		return 0, false, autoCleanupTimeRequiredMessage
	}

	interval := parseTimeString(normalizedTime)
	if interval <= 0 {
		return 0, false, autoCleanupInvalidTimeMessage
	}

	if mode == CleanupModeTimer && interval < models.TimerCleanupMinimumIntervalSeconds {
		return 0, false, timerCleanupMinimumTTLMessage
	}
	if mode == CleanupModeTimer && interval > models.TimerCleanupMaximumIntervalSeconds {
		return 0, false, timerCleanupMaximumTTLMessage
	}

	return interval, false, ""
}

func normalizeImmediateCleanupInput(timeStr string) (*time.Duration, string, bool) {
	if timeStr == "" {
		return nil, "", true
	}

	normalizedTime := strings.TrimSpace(strings.ToLower(timeStr))
	if normalizedTime == "" {
		return nil, "", false
	}
	if normalizedTime == "전체" || normalizedTime == "all" {
		return nil, "", true
	}

	seconds := parseTimeString(normalizedTime)
	if seconds <= 0 {
		return nil, "", false
	}

	duration := time.Duration(seconds) * time.Second
	return &duration, formatTimeDisplay(normalizedTime), true
}

func (b *Bot) handleImmediateCleanupTargetHandle(handle commandInteractionHandle, channel cleanupChannelTarget, timeStr string) {
	duration, formattedTime, ok := normalizeImmediateCleanupInput(timeStr)
	if !ok {
		b.followUpWithEmbedHandle(handle, "❌ 잘못된 시간 형식",
			"올바른 시간 형식을 입력해주세요.\n예: 30초, 10분, 1시간, 1일", 0xED4245)
		return
	}

	deleted, err := b.executeImmediateCleanupTarget(channel, duration)
	if err != nil {
		logger.Error("Failed to execute immediate cleanup: %v", err)
		b.followUpWithEmbedHandle(handle, "❌ 오류 발생",
			fmt.Sprintf("메시지 삭제 중 오류가 발생했습니다: %v", err), 0xED4245)
		return
	}

	var description string
	if duration == nil {
		description = fmt.Sprintf("모든 메시지 %d개가 삭제되었습니다.", deleted)
	} else {
		description = fmt.Sprintf("%s 동안의 메시지 %d개가 삭제되었습니다.", formattedTime, deleted)
	}

	b.followUpWithEmbedHandle(handle, fmt.Sprintf("✅ %s 채널 청소 완료", channel.Name), description, 0x57F287)
}

func buildInactiveEnableDescription(formattedTime string) string {
	return fmt.Sprintf("비활성시 삭제가 설정되었습니다.\n\n• 비활성 기준 시간: %s\n\n마지막 활동 후 %s 뒤에 메시지를 정리합니다.",
		formattedTime, formattedTime)
}

func buildTimerEnableDescription(formattedTime string) string {
	return fmt.Sprintf("타이머 삭제가 설정되었습니다.\n\n• 메시지 보관 시간: %s\n\n각 메시지는 저장된 만료 시각에 맞춰 가능한 한 가깝게 삭제됩니다.",
		formattedTime)
}

func buildCleanupStatusDescription(config *models.Channel, timezone *time.Location, now time.Time) string {
	if config == nil || !config.Enabled {
		return autoCleanupDisabledStatus
	}

	normalizedMode, err := NormalizeCleanupMode(config.Option)
	if err != nil || !isAutoCleanupIntervalValid(normalizedMode, config.Interval) {
		return autoCleanupInvalidConfigStatus
	}

	if normalizedMode == CleanupModeInactive {
		return buildInactiveStatusDescription(config.Interval, config.LastActivity, timezone, now)
	}

	if normalizedMode == CleanupModeTimer {
		return buildTimerStatusDescription(config.Interval)
	}

	return autoCleanupInvalidConfigStatus
}

func isAutoCleanupIntervalValid(mode string, interval int) bool {
	if interval <= 0 {
		return false
	}
	if mode == CleanupModeTimer && (interval < models.TimerCleanupMinimumIntervalSeconds || interval > models.TimerCleanupMaximumIntervalSeconds) {
		return false
	}
	return true
}

func buildInactiveStatusDescription(intervalSeconds int, lastActivity *time.Time, timezone *time.Location, now time.Time) string {
	if timezone == nil {
		timezone = time.UTC
	}

	intervalStr := formatInterval(intervalSeconds)

	var lastActivityStr, timeElapsedStr string
	if lastActivity != nil {
		lastActivityStr = lastActivity.In(timezone).Format("2006-01-02 15:04:05")
		elapsed := now.UTC().Sub(*lastActivity)
		timeElapsedStr = formatDuration(elapsed)
	} else {
		lastActivityStr = "기록 없음"
		timeElapsedStr = "알 수 없음"
	}

	description := fmt.Sprintf("**• 비활성 기준 시간**: %s\n**• 마지막 활동 시간**: %s\n**• 마지막 활동으로부터 경과**: %s\n\n",
		intervalStr, lastActivityStr, timeElapsedStr)

	if lastActivity != nil {
		nextCleanup := lastActivity.Add(time.Duration(intervalSeconds) * time.Second)
		timeUntil := nextCleanup.Sub(now.UTC())

		if timeUntil > 0 {
			description += fmt.Sprintf("**• 다음 청소까지 남은 시간**: %s", formatDuration(timeUntil))
		} else {
			description += "**• 상태**: 곧 청소될 예정입니다."
		}
	}

	return description
}

func buildTimerStatusDescription(intervalSeconds int) string {
	ttlStr := formatInterval(intervalSeconds)
	return fmt.Sprintf("**• 메시지 보관 시간**: %s\n\n각 메시지는 저장된 만료 시각에 맞춰 가능한 한 가깝게 삭제됩니다.",
		ttlStr)
}

func (b *Bot) checkUserPermissionsContext(ctx poolBotInteractionContext) bool {
	permissions := ctx.MemberPermissions
	if permissions&discordPermissionAdministrator != 0 || permissions&discordPermissionManageMessages != 0 {
		return true
	}
	if ctx.GuildID == "" || len(ctx.MemberRoleIDs) == 0 {
		return false
	}
	return b.memberHasNamedRole(ctx.GuildID, ctx.MemberRoleIDs, deleteCommandRoleNames)
}

func (b *Bot) checkTTSConfigPermissionsContext(ctx poolBotInteractionContext) bool {
	permissions := ctx.MemberPermissions
	if permissions&discordPermissionAdministrator != 0 {
		return true
	}
	if ctx.GuildID == "" || len(ctx.MemberRoleIDs) == 0 {
		return false
	}
	return b.memberHasNamedRole(ctx.GuildID, ctx.MemberRoleIDs, ttsConfigRoleNames)
}

func buildRolePermissionDeniedMessage(administratorLabel string, roleNames []string) string {
	administratorLabel = strings.TrimSpace(administratorLabel)
	quotedRoles := make([]string, 0, len(roleNames))
	for _, roleName := range roleNames {
		roleName = strings.TrimSpace(roleName)
		if roleName == "" {
			continue
		}
		quotedRoles = append(quotedRoles, fmt.Sprintf("'%s'", roleName))
	}

	roleRequirement := strings.Join(quotedRoles, " or ")
	switch {
	case administratorLabel != "" && roleRequirement != "":
		return fmt.Sprintf("이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: %s 또는 %s 역할", administratorLabel, roleRequirement)
	case administratorLabel != "":
		return fmt.Sprintf("이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: %s", administratorLabel)
	case roleRequirement != "":
		return fmt.Sprintf("이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: %s 역할", roleRequirement)
	default:
		return "이 명령어를 실행할 권한이 없습니다."
	}
}

func (b *Bot) memberHasNamedRole(guildID string, memberRoleIDs []string, requiredRoles []string) bool {
	for _, roleID := range memberRoleIDs {
		guildRole, err := b.getRoleFromSession(nil, guildID, roleID)
		if err != nil {
			continue
		}
		for _, requiredRole := range requiredRoles {
			if strings.EqualFold(guildRole.Name, requiredRole) {
				return true
			}
		}
	}

	return false
}

func (b *Bot) interactionMemberCanTargetRole(guildID string, memberPermissions int64, memberRoleIDs []string, rolePosition int) (bool, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false, nil
	}

	if memberPermissions&discordPermissionAdministrator != 0 {
		return true, nil
	}

	highestPosition := 0
	for _, memberRoleID := range memberRoleIDs {
		memberRole, err := b.getRoleFromSession(nil, guildID, memberRoleID)
		if err != nil {
			return false, fmt.Errorf("failed to resolve requesting member role %s in guild %s: %w", memberRoleID, guildID, err)
		}
		if memberRole != nil && memberRole.Position > highestPosition {
			highestPosition = memberRole.Position
		}
	}

	return rolePosition < highestPosition, nil
}

func (b *Bot) respondWithEmbedHandle(handle commandInteractionHandle, title, description string, color int, ephemeral bool) {
	spec := newCommandEmbedMessageSpec(title, description, color, ephemeral)
	if handle.respondSpecFn != nil {
		err := handle.respondSpecFn(spec, commandInteractionResponseCreateMessage)
		if err != nil {
			logger.Warn("Failed to send interaction response, retrying once: %v", err)
			time.Sleep(RetryDelay)
			if err := handle.respondSpecFn(spec, commandInteractionResponseCreateMessage); err != nil {
				logger.Error("Failed to send interaction response after retry: %v", err)
			}
		}
		return
	}
	response := spec.legacyInteractionResponse(commandInteractionResponseCreateMessage)

	err := b.respondToInteractionHandle(handle, response)
	if err != nil {
		logger.Warn("Failed to send interaction response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := b.respondToInteractionHandle(handle, response); err != nil {
			logger.Error("Failed to send interaction response after retry: %v", err)
		}
	}
}

func (b *Bot) respondInteractionDeferredHandle(handle commandInteractionHandle) error {
	spec := commandMessageSpec{Ephemeral: true}
	if handle.respondSpecFn != nil {
		err := handle.respondSpecFn(spec, commandInteractionResponseDeferredMessage)
		if err != nil {
			logger.Warn("Failed to send deferred response, retrying once: %v", err)
			time.Sleep(RetryDelay)
			if err := handle.respondSpecFn(spec, commandInteractionResponseDeferredMessage); err != nil {
				logger.Error("Failed to send deferred response after retry: %v", err)
				return err
			}
		}
		return nil
	}
	response := spec.legacyInteractionResponse(commandInteractionResponseDeferredMessage)

	err := b.respondToInteractionHandle(handle, response)
	if err != nil {
		logger.Warn("Failed to send deferred response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := b.respondToInteractionHandle(handle, response); err != nil {
			logger.Error("Failed to send deferred response after retry: %v", err)
			return err
		}
	}
	return nil
}

func (b *Bot) followUpWithEmbedHandle(handle commandInteractionHandle, title, description string, color int) {
	if b.followUpWithEmbedHandleFn != nil {
		b.followUpWithEmbedHandleFn(handle, title, description, color)
		return
	}
	if b.followUpWithEmbedFn != nil {
		b.followUpWithEmbedFn(nil, handle.source, title, description, color)
		return
	}

	spec := newCommandEmbedMessageSpec(title, description, color, true)
	if handle.followupSpecFn != nil {
		err := handle.followupSpecFn(spec)
		if err != nil {
			logger.Warn("Failed to send followup message, retrying once: %v", err)
			time.Sleep(RetryDelay)
			if err := handle.followupSpecFn(spec); err != nil {
				logger.Error("Failed to send followup message after retry: %v", err)
			}
		}
		return
	}
	params := spec.legacyWebhookParams()

	_, err := b.createFollowupMessageHandle(handle, true, params)
	if err != nil {
		logger.Warn("Failed to send followup message, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if _, err := b.createFollowupMessageHandle(handle, true, params); err != nil {
			logger.Error("Failed to send followup message after retry: %v", err)
		}
	}
}

func parseTimeString(timeStr string) int {
	timeStr = strings.TrimSpace(strings.ToLower(timeStr))

	if timeStr == "끄기" || timeStr == "off" {
		return 0
	}

	if timeStr == "전체" || timeStr == "all" {
		return 0
	}

	// Seconds
	if strings.HasSuffix(timeStr, "초") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "초"))
		if err == nil {
			return val
		}
	}

	if strings.HasSuffix(timeStr, "s") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "s"))
		if err == nil {
			return val
		}
	}

	// Minutes (convert to seconds)
	if strings.HasSuffix(timeStr, "분") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "분"))
		if err == nil {
			return val * SecondsPerMinute
		}
	}

	if strings.HasSuffix(timeStr, "m") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "m"))
		if err == nil {
			return val * SecondsPerMinute
		}
	}

	// Hours (convert to seconds)
	if strings.HasSuffix(timeStr, "시간") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "시간"))
		if err == nil {
			return val * SecondsPerHour
		}
	}

	if strings.HasSuffix(timeStr, "h") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "h"))
		if err == nil {
			return val * SecondsPerHour
		}
	}

	// Days (convert to seconds)
	if strings.HasSuffix(timeStr, "일") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "일"))
		if err == nil {
			return val * SecondsPerDay
		}
	}

	if strings.HasSuffix(timeStr, "d") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "d"))
		if err == nil {
			return val * SecondsPerDay
		}
	}

	// If no unit specified, treat as minutes (convert to seconds)
	val, err := strconv.Atoi(timeStr)
	if err == nil {
		return val * SecondsPerMinute
	}

	return -1
}

func formatTimeDisplay(timeStr string) string {
	timeStr = strings.TrimSpace(strings.ToLower(timeStr))

	if timeStr == "끄기" || timeStr == "off" || timeStr == "전체" || timeStr == "all" {
		return timeStr
	}

	if strings.HasSuffix(timeStr, "초") || strings.HasSuffix(timeStr, "분") ||
		strings.HasSuffix(timeStr, "시간") || strings.HasSuffix(timeStr, "일") ||
		strings.HasSuffix(timeStr, "s") || strings.HasSuffix(timeStr, "m") ||
		strings.HasSuffix(timeStr, "h") || strings.HasSuffix(timeStr, "d") {
		return timeStr
	}

	if _, err := strconv.Atoi(timeStr); err == nil {
		return timeStr + "분"
	}

	return timeStr
}

func formatInterval(seconds int) string {
	if seconds < 60 {
		return fmt.Sprintf("%d초", seconds)
	}

	minutes := seconds / 60
	remainingSeconds := seconds % 60

	if minutes < 60 {
		if remainingSeconds == 0 {
			return fmt.Sprintf("%d분", minutes)
		}
		return fmt.Sprintf("%d분 %d초", minutes, remainingSeconds)
	}

	hours := minutes / 60
	remainingMinutes := minutes % 60

	if hours < 24 {
		if remainingMinutes == 0 && remainingSeconds == 0 {
			return fmt.Sprintf("%d시간", hours)
		} else if remainingSeconds == 0 {
			return fmt.Sprintf("%d시간 %d분", hours, remainingMinutes)
		} else if remainingMinutes == 0 {
			return fmt.Sprintf("%d시간 %d초", hours, remainingSeconds)
		}
		return fmt.Sprintf("%d시간 %d분 %d초", hours, remainingMinutes, remainingSeconds)
	}

	days := hours / 24
	remainingHours := hours % 24

	parts := []string{fmt.Sprintf("%d일", days)}
	if remainingHours > 0 {
		parts = append(parts, fmt.Sprintf("%d시간", remainingHours))
	}
	if remainingMinutes > 0 {
		parts = append(parts, fmt.Sprintf("%d분", remainingMinutes))
	}
	if remainingSeconds > 0 {
		parts = append(parts, fmt.Sprintf("%d초", remainingSeconds))
	}

	return strings.Join(parts, " ")
}

func formatDuration(d time.Duration) string {
	totalSeconds := int(d.Seconds())
	days := totalSeconds / SecondsPerDay
	hours := (totalSeconds % SecondsPerDay) / SecondsPerHour
	minutes := (totalSeconds % SecondsPerHour) / SecondsPerMinute
	seconds := totalSeconds % SecondsPerMinute

	parts := []string{}
	if days > 0 {
		parts = append(parts, fmt.Sprintf("%d일", days))
	}
	if hours > 0 {
		parts = append(parts, fmt.Sprintf("%d시간", hours))
	}
	if minutes > 0 {
		parts = append(parts, fmt.Sprintf("%d분", minutes))
	}
	if seconds > 0 || len(parts) == 0 {
		parts = append(parts, fmt.Sprintf("%d초", seconds))
	}

	return strings.Join(parts, " ")
}

func (b *Bot) triggerTTSAccessReconcileAfterConfigSave(guildID string) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	b.scheduleGuildTTSAccessReconcile(guildID)
}

func appendTTSConfigReloadFallbackNotice(description string) string {
	return description + "\n\n설정 저장은 완료되었습니다. 현재 전체 설정 상태를 다시 확인하지 못했지만, 동기화가 예약되었습니다."
}

func hasConfiguredTTSValue(value *string) bool {
	return value != nil && strings.TrimSpace(*value) != ""
}

func selectedTTSBotUserID(config *models.TTSChannel) string {
	if config == nil {
		return ""
	}
	return normalizeOptionalString(config.ExternalBotUserID)
}

func selectedTTSBotUsesExternalPlayback(selfUserID string, config *models.TTSChannel) bool {
	selfUserID = strings.TrimSpace(selfUserID)
	selectedBotUserID := selectedTTSBotUserID(config)
	return selfUserID != "" && selectedBotUserID != "" && selectedBotUserID != selfUserID
}

func ttsSelectedBotSavePlaybackModeDescription(selfUserID, selectedUserID string) string {
	selfUserID = strings.TrimSpace(selfUserID)
	selectedUserID = strings.TrimSpace(selectedUserID)
	if selfUserID != "" && selectedUserID == selfUserID {
		return "**재생 모드**: PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다."
	}
	return "**재생 모드**: PoolBot의 직접 음성 참여가 비활성화되었습니다. 선택한 봇이 TTS 재생을 담당합니다."
}

func (b *Bot) ttsPlaybackModeDescription(selfUserID string, config *models.TTSChannel) string {
	selectedBotUserID := selectedTTSBotUserID(config)
	if selectedBotUserID == "" {
		return "**재생 모드**: 아직 활성화되지 않았습니다. `/풀봇 tts 봇`에서 PoolBot 자신을 선택해야 음성 참여가 활성화됩니다."
	}

	selfUserID = strings.TrimSpace(selfUserID)
	if selfUserID != "" && selectedBotUserID == selfUserID {
		return "**재생 모드**: PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다."
	}
	if selfUserID == "" {
		return fmt.Sprintf("**재생 모드**: 현재 선택된 TTS 봇은 <@%s> 입니다. PoolBot이 직접 재생하도록 하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 선택하세요.", selectedBotUserID)
	}

	return fmt.Sprintf("**재생 모드**: 현재 선택된 TTS 봇은 <@%s> 입니다. PoolBot의 직접 음성 참여는 비활성화되어 있습니다. PoolBot으로 재생하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 다시 선택하세요.", selectedBotUserID)
}

func (b *Bot) handleTTSChannelHandle(handle commandInteractionHandle, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}

	req, err := parseTTSChannelCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", err.Error(), 0xED4245)
		return
	}

	channel, err := b.getChannel(req.ChannelID)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}

	selectedChannelID := channel.ID
	if err := b.upsertTTSChannelID(channel.GuildID, selectedChannelID); err != nil {
		logger.Error("Failed to save TTS channel config for guild %s: %v", channel.GuildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 채널 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	b.triggerTTSAccessReconcileAfterConfigSave(channel.GuildID)
	config, err := b.getTTSChannelConfig(channel.GuildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", channel.GuildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: channel.GuildID, ChannelID: &selectedChannelID, Enabled: true}
	}
	currentBotUserID := b.currentBotUserIDHandle(handle)

	description := fmt.Sprintf("**선택한 채널**: %s", channel.Mention())
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else {
		description += "\n" + b.ttsPlaybackModeDescription(currentBotUserID, config)
		if hasConfiguredTTSValue(config.ExternalBotUserID) && hasConfiguredTTSValue(config.ChatRoleID) {
			description += "\n**접근 제어 상태**: 완료\n\n선택된 TTS 봇과 채팅 역할까지 모두 설정되어 있습니다."
		} else {
			missing := make([]string, 0, 2)
			if !hasConfiguredTTSValue(config.ExternalBotUserID) {
				missing = append(missing, "선택된 TTS 봇")
			}
			if !hasConfiguredTTSValue(config.ChatRoleID) {
				missing = append(missing, "채팅 역할")
			}
			description += fmt.Sprintf("\n**접근 제어 상태**: 역할 설정 대기 중\n\n아직 %s 설정이 완료되지 않았습니다. 나중에 설정해도 됩니다.", strings.Join(missing, " 및 "))
		}
	}

	b.followUpWithEmbedHandle(handle, "🔊 TTS 채널 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSExternalBotUserWithContextHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := ctx.GuildID
	if guildID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "서버 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}

	req, err := parseTTSExternalBotUserCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
		return
	}

	user, ok := ctx.ResolvedUsers[req.UserID]
	if !ok || user == nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
		return
	}
	if member, ok := ctx.ResolvedMembers[req.UserID]; !ok || member == nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 계정은 서버 멤버가 아닙니다.", 0xED4245)
		return
	}
	if !userIsBot(user) {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 계정은 봇 계정이 아닙니다.", 0xED4245)
		return
	}

	currentBotUserID := b.currentBotUserIDHandle(handle)

	selectedUserID := req.UserID
	if err := b.upsertTTSExternalBotUserID(guildID, selectedUserID); err != nil {
		logger.Error("Failed to save TTS external bot config for guild %s: %v", guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 봇 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	b.triggerTTSAccessReconcileAfterConfigSave(guildID)
	config, err := b.getTTSChannelConfig(guildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", guildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedUserID, Enabled: true}
	}

	description := fmt.Sprintf("**선택한 봇**: <@%s>", req.UserID)
	description += "\n" + ttsSelectedBotSavePlaybackModeDescription(currentBotUserID, selectedUserID)
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else if hasConfiguredTTSValue(config.ChannelID) && hasConfiguredTTSValue(config.ChatRoleID) {
		description += "\n**접근 제어 상태**: 완료\n\n채널과 채팅 역할까지 모두 설정되어 있습니다."
	} else {
		missing := make([]string, 0, 2)
		if !hasConfiguredTTSValue(config.ChannelID) {
			missing = append(missing, "TTS 채널")
		}
		if !hasConfiguredTTSValue(config.ChatRoleID) {
			missing = append(missing, "채팅 역할")
		}
		description += fmt.Sprintf("\n**접근 제어 상태**: 역할 설정 대기 중\n\n아직 %s 설정이 완료되지 않았습니다. 나중에 설정해도 됩니다.", strings.Join(missing, " 및 "))
	}

	b.followUpWithEmbedHandle(handle, "🛡️ TTS 봇 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSChatRoleWithContextHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := ctx.GuildID
	if guildID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "서버 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}

	req, err := parseTTSChatRoleCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", err.Error(), 0xED4245)
		return
	}

	selectedRole, err := b.getRoleFromSession(nil, guildID, req.RoleID)
	if err != nil {
		logger.Error("Failed to load TTS chat role %s for guild %s: %v", req.RoleID, guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "역할을 찾는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if selectedRole == nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "역할을 찾을 수 없습니다.", 0xED4245)
		return
	}
	if strings.TrimSpace(selectedRole.ID) == guildID {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할은 @everyone 역할이라 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}

	hasManageRoles, assignable, err := b.canAssignRole(nil, guildID, selectedRole)
	if err != nil {
		logger.Error("Failed to validate TTS chat role %s for guild %s: %v", selectedRole.ID, guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "채팅 역할을 검증하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if !hasManageRoles {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "봇에 역할 관리 권한이 없어 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	if selectedRole.Managed {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할은 관리형 역할이라 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	if !assignable {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할이 봇의 최고 역할보다 높거나 같아 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	requesterCanTargetRole, err := b.interactionMemberCanTargetRole(guildID, ctx.MemberPermissions, ctx.MemberRoleIDs, selectedRole.Position)
	if err != nil {
		logger.Error("Failed to validate requesting member hierarchy for TTS chat role %s in guild %s: %v", selectedRole.ID, guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "요청자의 역할 권한을 검증하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if !requesterCanTargetRole {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할이 요청자의 최고 역할보다 높거나 같아 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}

	selectedRoleID := selectedRole.ID
	if err := b.upsertTTSChatRoleID(guildID, selectedRoleID); err != nil {
		logger.Error("Failed to save TTS chat role config for guild %s: %v", guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 채팅 역할 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	b.triggerTTSAccessReconcileAfterConfigSave(guildID)
	config, err := b.getTTSChannelConfig(guildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", guildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: guildID, ChatRoleID: &selectedRoleID, Enabled: true}
	}
	currentBotUserID := b.currentBotUserIDHandle(handle)

	description := fmt.Sprintf("**선택한 채팅 역할**: <@&%s>", selectedRole.ID)
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else {
		description += "\n" + b.ttsPlaybackModeDescription(currentBotUserID, config)
		if hasConfiguredTTSValue(config.ChannelID) && hasConfiguredTTSValue(config.ExternalBotUserID) {
			description += "\n**접근 제어 상태**: 완료\n\n채널과 선택된 TTS 봇까지 모두 설정되어 있습니다."
		} else {
			missing := make([]string, 0, 2)
			if !hasConfiguredTTSValue(config.ChannelID) {
				missing = append(missing, "TTS 채널")
			}
			if !hasConfiguredTTSValue(config.ExternalBotUserID) {
				missing = append(missing, "선택된 TTS 봇")
			}
			description += fmt.Sprintf("\n**접근 제어 상태**: 역할 설정 대기 중\n\n아직 %s 설정이 완료되지 않았습니다. 나중에 설정해도 됩니다.", strings.Join(missing, " 및 "))
		}
	}

	b.followUpWithEmbedHandle(handle, "💬 TTS 채팅 역할 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSVoiceWithContextHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := ctx.GuildID
	if guildID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "서버에서만 사용할 수 있는 명령어입니다.", 0xED4245)
		return
	}
	if ctx.MemberUserID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "사용자 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}
	currentBotUserID := b.currentBotUserIDHandle(handle)

	req, err := parseTTSVoiceCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", err.Error(), 0xED4245)
		return
	}
	voiceKey := req.VoiceKey
	if !tts.IsCanonicalVoiceKey(voiceKey) && voiceKey != tts.LegacyVoiceKeyKRDefault {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "지원하지 않는 목소리입니다.", 0xED4245)
		return
	}
	voiceKey = tts.NormalizeVoiceKey(voiceKey)

	if err := b.upsertTTSUserVoice(guildID, ctx.MemberUserID, voiceKey); err != nil {
		logger.Error("Failed to save TTS voice for guild %s user %s: %v", guildID, ctx.MemberUserID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 목소리 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	config, err := b.getTTSChannelConfig(guildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", guildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: guildID, ExternalBotUserID: nil, Enabled: true}
	}

	description := fmt.Sprintf("**선택한 목소리**: %s (`%s`)\n\n설정이 저장되었습니다.", ttsVoiceDisplayName(voiceKey), voiceKey)
	if configSnapshotKnown && selectedTTSBotUsesExternalPlayback(currentBotUserID, config) {
		description += "\n\n" + ttsVoiceSaveExternalMessage
	}
	b.followUpWithEmbedHandle(handle, "🎤 TTS 목소리 설정 완료", description, 0x57F287)
}
