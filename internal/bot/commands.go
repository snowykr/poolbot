package bot

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/bwmarrin/discordgo"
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

var ttsVoiceChoices = []*discordgo.ApplicationCommandOptionChoice{
	{Name: "Edge TTS 여성", Value: tts.VoiceKeyEdgeFemale},
	{Name: "Edge TTS 남성", Value: tts.VoiceKeyEdgeMale},
	{Name: "gTTS 한국어(보조)", Value: tts.VoiceKeyGTTSKo},
}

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

	commands = []*discordgo.ApplicationCommand{
		{
			Name:        "풀봇",
			Description: "채널의 메시지를 관리하고 TTS 기능을 설정합니다.",
			Options: []*discordgo.ApplicationCommandOption{
				// 삭제 서브커맨드
				{
					Type:        discordgo.ApplicationCommandOptionSubCommand,
					Name:        "삭제",
					Description: "채널의 메시지를 삭제합니다.",
					Options: []*discordgo.ApplicationCommandOption{
						{
							Type:        discordgo.ApplicationCommandOptionChannel,
							Name:        "채널",
							Description: "대상 채널을 지정하세요.",
							Required:    true,
							ChannelTypes: []discordgo.ChannelType{
								discordgo.ChannelTypeGuildText,
							},
						},
						{
							Type:        discordgo.ApplicationCommandOptionString,
							Name:        "옵션",
							Description: "삭제 옵션을 선택하세요",
							Required:    true,
							Choices: []*discordgo.ApplicationCommandOptionChoice{
								{
									Name:  "비활성시 삭제",
									Value: "비활성시 삭제",
								},
								{
									Name:  "타이머 삭제",
									Value: "타이머 삭제",
								},
								{
									Name:  "즉시 삭제",
									Value: "즉시 삭제",
								},
								{
									Name:  "상태",
									Value: "상태",
								},
							},
						},
						{
							Type:        discordgo.ApplicationCommandOptionString,
							Name:        "시간",
							Description: "시간을 지정하세요. 예: 30초, 10분, 1시간, 1일, 끄기",
							Required:    false,
						},
					},
				},
				// TTS 서브커맨드 그룹
				{
					Type:        discordgo.ApplicationCommandOptionSubCommandGroup,
					Name:        "tts",
					Description: "TTS 기능을 설정합니다.",
					Options: []*discordgo.ApplicationCommandOption{
						// TTS 채널 서브커맨드
						{
							Type:        discordgo.ApplicationCommandOptionSubCommand,
							Name:        "채널",
							Description: "TTS 메시지를 읽을 채널을 설정합니다.",
							Options: []*discordgo.ApplicationCommandOption{
								{
									Type:        discordgo.ApplicationCommandOptionChannel,
									Name:        "채널",
									Description: "TTS 메시지를 읽을 텍스트 채널을 선택하세요.",
									Required:    true,
									ChannelTypes: []discordgo.ChannelType{
										discordgo.ChannelTypeGuildText,
									},
								},
							},
						},
						// TTS 목소리 서브커맨드
						{
							Type:        discordgo.ApplicationCommandOptionSubCommand,
							Name:        "목소리",
							Description: "TTS 목소리를 선택합니다.",
							Options: []*discordgo.ApplicationCommandOption{
								{
									Type:        discordgo.ApplicationCommandOptionString,
									Name:        "선택",
									Description: "사용할 목소리를 선택하세요.",
									Required:    true,
									Choices:     ttsVoiceChoices,
								},
							},
						},
						{
							Type:        discordgo.ApplicationCommandOptionSubCommand,
							Name:        "봇",
							Description: "TTS 재생을 담당할 봇 계정을 설정합니다.",
							Options: []*discordgo.ApplicationCommandOption{
								{
									Type:        discordgo.ApplicationCommandOptionUser,
									Name:        "봇",
									Description: "재생용 봇 계정을 선택하세요.",
									Required:    true,
								},
							},
						},
						{
							Type:        discordgo.ApplicationCommandOptionSubCommand,
							Name:        "채팅역할",
							Description: "TTS 채팅 역할을 설정합니다.",
							Options: []*discordgo.ApplicationCommandOption{
								{
									Type:        discordgo.ApplicationCommandOptionRole,
									Name:        "역할",
									Description: "사용할 채팅 역할을 선택하세요.",
									Required:    true,
								},
							},
						},
					},
				},
			},
		},
	}
)

func (b *Bot) registerCommands() error {
	logger.Info("Registering slash commands via bulk overwrite...")

	// Bulk overwrite: 모든 명령어를 한 번의 API 호출로 등록/업데이트
	// 기존 명령어는 자동으로 교체되며, 배열에 없는 명령어는 삭제됨
	registeredCommands, err := b.bulkOverwriteCommands(
		b.session.State.User.ID,
		"", // 빈 문자열 = 전역 명령어
		commands,
	)

	if err != nil {
		return fmt.Errorf("failed to bulk overwrite commands: %w", err)
	}

	logger.Info("Successfully registered %d command(s)", len(registeredCommands))
	for _, cmd := range registeredCommands {
		logger.Debug("Registered command: %s (ID: %s)", cmd.Name, cmd.ID)
	}

	return nil
}

func (b *Bot) onInteractionCreate(s *discordgo.Session, i *discordgo.InteractionCreate) {
	if i.Type != discordgo.InteractionApplicationCommand {
		return
	}

	data := i.ApplicationCommandData()

	switch data.Name {
	case "풀봇":
		b.handlePoolBotCommand(s, i)
	}
}

func (b *Bot) handlePoolBotCommand(s *discordgo.Session, i *discordgo.InteractionCreate) {
	data := i.ApplicationCommandData()
	options := data.Options

	if len(options) == 0 {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 옵션이 없습니다.", 0xED4245, true)
		return
	}

	// 서브커맨드 또는 서브커맨드 그룹 파싱
	switch options[0].Name {
	case "삭제":
		// 삭제 명령어는 관리자 권한 필요
		if !b.checkUserPermissions(i) {
			b.respondWithEmbed(s, i, "❌ 권한 없음",
				"이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할",
				0xED4245, true)
			return
		}
		b.handleDeleteCommand(s, i, options[0].Options)

	case "tts":
		// TTS 서브커맨드 그룹 처리
		if len(options[0].Options) == 0 {
			b.respondWithEmbed(s, i, "❌ 오류", "TTS 명령어 옵션이 없습니다.", 0xED4245, true)
			return
		}

		switch options[0].Options[0].Name {
		case "채널":
			if !b.checkTTSConfigPermissions(i) {
				b.respondWithEmbed(s, i, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSChannel(s, i, options[0].Options[0].Options)

		case "봇":
			if !b.checkTTSConfigPermissions(i) {
				b.respondWithEmbed(s, i, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSExternalBotUser(s, i, options[0].Options[0].Options)

		case "채팅역할":
			if !b.checkTTSConfigPermissions(i) {
				b.respondWithEmbed(s, i, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSChatRole(s, i, options[0].Options[0].Options)

		case "목소리":
			// TTS 목소리 설정은 모든 사용자 가능
			b.handleTTSVoice(s, i, options[0].Options[0].Options)
		}
	}
}

func (b *Bot) handleDeleteCommand(s *discordgo.Session, i *discordgo.InteractionCreate, options []*discordgo.ApplicationCommandInteractionDataOption) {
	// Defer 응답
	if err := b.respondInteractionDeferred(s, i); err != nil {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}

	var channelID, option, timeStr string

	for _, opt := range options {
		switch opt.Name {
		case "채널":
			channelID = opt.ChannelValue(nil).ID
		case "옵션":
			option = opt.StringValue()
		case "시간":
			timeStr = opt.StringValue()
		}
	}

	channel, err := b.getChannel(channelID)
	if err != nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}

	switch option {
	case "비활성시 삭제":
		b.handleInactiveCleanup(s, i, channel, timeStr)
	case legacyDeleteOptionPeriodic:
		b.handleInactiveCleanup(s, i, channel, timeStr)
	case "타이머 삭제":
		b.handleTimerCleanup(s, i, channel, timeStr)
	case "즉시 삭제":
		b.handleImmediateCleanup(s, i, channel, timeStr)
	case "상태":
		b.handleShowStatus(s, i, channel)
	default:
		b.followUpWithEmbed(s, i, "❌ 오류", autoCleanupUnknownOptionMessage, 0xED4245)
	}
}

func (b *Bot) handleInactiveCleanup(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel, timeStr string) {
	interval, disable, validationMessage := parseAutoCleanupTime(CleanupModeInactive, timeStr)
	if validationMessage != "" {
		b.followUpWithEmbed(s, i, "❌ 오류", validationMessage, 0xED4245)
		return
	}

	if disable {
		if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
			logger.Error("Failed to disable inactive cleanup: %v", err)
			b.followUpWithEmbed(s, i, "❌ 오류",
				"비활성시 삭제 비활성화에 실패했습니다.", 0xED4245)
			return
		}

		b.followUpWithEmbed(s, i, fmt.Sprintf("%s 채널 설정", channel.Name),
			autoCleanupDisabledMessage, 0x57F287)
		return
	}

	if err := b.applyAutoCleanupConfig(channel, CleanupModeInactive, interval); err != nil {
		logger.Error("Failed to start cleanup task: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류",
			"비활성시 삭제 설정에 실패했습니다.", 0xED4245)
		return
	}

	formattedTime := formatTimeDisplay(timeStr)
	description := buildInactiveEnableDescription(formattedTime)

	b.followUpWithEmbed(s, i, fmt.Sprintf("✅ %s 채널 설정 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) handleTimerCleanup(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel, timeStr string) {
	interval, disable, validationMessage := parseAutoCleanupTime(CleanupModeTimer, timeStr)
	if validationMessage != "" {
		b.followUpWithEmbed(s, i, "❌ 오류", validationMessage, 0xED4245)
		return
	}

	if disable {
		if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
			logger.Error("Failed to disable timer cleanup: %v", err)
			b.followUpWithEmbed(s, i, "❌ 오류",
				"타이머 삭제 비활성화에 실패했습니다.", 0xED4245)
			return
		}

		b.followUpWithEmbed(s, i, fmt.Sprintf("%s 채널 설정", channel.Name),
			autoCleanupDisabledMessage, 0x57F287)
		return
	}

	if err := b.applyAutoCleanupConfig(channel, CleanupModeTimer, interval); err != nil {
		logger.Error("Failed to configure timer cleanup: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류",
			"타이머 삭제 설정에 실패했습니다.", 0xED4245)
		return
	}

	formattedTime := formatTimeDisplay(timeStr)
	description := buildTimerEnableDescription(formattedTime)
	b.followUpWithEmbed(s, i, fmt.Sprintf("✅ %s 채널 설정 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) applyAutoCleanupConfig(channel *discordgo.Channel, mode string, interval int) error {
	now := normalizeTimestamp(time.Now())
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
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
		if err := b.reconcileTimerQueueForConfigChange(channel, previousConfig, previousSnapshotKnown, previousSnapshotLookupFailed, previousModeHint, mode, interval, persistedGeneration); err != nil {
			return err
		}
	}
	overlappingStopObserved := b.cleanupStopInProgress(taskKey)

	if err := b.dispatchCommandCleanupRuntimeForCommand(channel, mode, interval, requestedLastActivity, observedOwner, persistedGeneration); err != nil {
		return err
	}

	return b.ensureCommandCleanupRuntimeForCommand(channel, mode, interval, requestedLastActivity, observedOwner, persistedGeneration, overlappingStopObserved)
}

func (b *Bot) reconcileTimerQueueForConfigChange(channel *discordgo.Channel, previousConfig *models.Channel, previousSnapshotKnown bool, previousSnapshotLookupFailed bool, previousModeHint, newMode string, newInterval int, newGeneration int64) error {
	if channel == nil {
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

func (b *Bot) dispatchCommandCleanupRuntimeForCommand(channel *discordgo.Channel, mode string, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generationHint int64) error {
	if mode == CleanupModeInactive {
		return b.dispatchInactiveCleanupRuntimeForCommand(channel, interval, lastActivity, observedOwner, generationHint)
	}
	if mode == CleanupModeTimer {
		taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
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

func (b *Bot) ensureCommandCleanupRuntimeForCommand(channel *discordgo.Channel, mode string, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generation int64, overlappingStopObserved bool) error {
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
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

	if err := b.dispatchCommandCleanupRuntimeForCommand(channel, mode, interval, lastActivity, currentTask, generation); err != nil {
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

func (b *Bot) handleImmediateCleanup(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel, timeStr string) {
	duration, formattedTime, ok := normalizeImmediateCleanupInput(timeStr)
	if !ok {
		b.followUpWithEmbed(s, i, "❌ 잘못된 시간 형식",
			"올바른 시간 형식을 입력해주세요.\n예: 30초, 10분, 1시간, 1일", 0xED4245)
		return
	}

	deleted, err := b.executeImmediateCleanupNow(channel, duration)
	if err != nil {
		logger.Error("Failed to execute immediate cleanup: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류 발생",
			fmt.Sprintf("메시지 삭제 중 오류가 발생했습니다: %v", err), 0xED4245)
		return
	}

	var description string
	if duration == nil {
		description = fmt.Sprintf("모든 메시지 %d개가 삭제되었습니다.", deleted)
	} else {
		description = fmt.Sprintf("%s 동안의 메시지 %d개가 삭제되었습니다.", formattedTime, deleted)
	}

	b.followUpWithEmbed(s, i, fmt.Sprintf("✅ %s 채널 청소 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) handleShowStatus(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel) {
	config, err := b.getChannelConfig(channel.GuildID, channel.ID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류 발생",
			"상태를 확인하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}

	now := b.timerNow()
	description := buildCleanupStatusDescription(config, b.timezone, now)
	b.followUpWithEmbed(s, i, fmt.Sprintf("ℹ️ %s 채널 상태", channel.Name), description, 0x5865F2)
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

func (b *Bot) checkUserPermissions(i *discordgo.InteractionCreate) bool {
	if i.Member == nil {
		return false
	}

	permissions := i.Member.Permissions
	if permissions&discordgo.PermissionAdministrator != 0 || permissions&discordgo.PermissionManageMessages != 0 {
		return true
	}

	return b.memberHasNamedRole(i.GuildID, i.Member.Roles, deleteCommandRoleNames)
}

func (b *Bot) checkTTSConfigPermissions(i *discordgo.InteractionCreate) bool {
	if i == nil || i.Member == nil {
		return false
	}

	permissions := i.Member.Permissions
	if permissions&discordgo.PermissionAdministrator != 0 {
		return true
	}

	return b.memberHasNamedRole(i.GuildID, i.Member.Roles, ttsConfigRoleNames)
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
		guildRole, err := b.getRole(guildID, roleID)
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

func (b *Bot) interactionMemberCanTargetRole(session *discordgo.Session, i *discordgo.InteractionCreate, role *discordgo.Role) (bool, error) {
	if i == nil || i.Member == nil {
		return false, nil
	}
	if role == nil {
		return false, fmt.Errorf("role is nil")
	}

	guildID := strings.TrimSpace(i.GuildID)
	if guildID == "" {
		return false, nil
	}

	if i.Member.Permissions&discordgo.PermissionAdministrator != 0 {
		return true, nil
	}

	highestPosition := 0
	for _, memberRoleID := range i.Member.Roles {
		memberRole, err := b.getRoleFromSession(session, guildID, memberRoleID)
		if err != nil {
			return false, fmt.Errorf("failed to resolve requesting member role %s in guild %s: %w", memberRoleID, guildID, err)
		}
		if memberRole != nil && memberRole.Position > highestPosition {
			highestPosition = memberRole.Position
		}
	}

	return role.Position < highestPosition, nil
}

func (b *Bot) respondWithEmbed(s *discordgo.Session, i *discordgo.InteractionCreate, title, description string, color int, ephemeral bool) {
	flags := discordgo.MessageFlags(0)
	if ephemeral {
		flags = discordgo.MessageFlagsEphemeral
	}

	response := &discordgo.InteractionResponse{
		Type: discordgo.InteractionResponseChannelMessageWithSource,
		Data: &discordgo.InteractionResponseData{
			Embeds: []*discordgo.MessageEmbed{
				{
					Title:       title,
					Description: description,
					Color:       color,
				},
			},
			Flags: flags,
		},
	}

	err := b.respondToInteraction(s, i, response)
	if err != nil {
		logger.Warn("Failed to send interaction response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := b.respondToInteraction(s, i, response); err != nil {
			logger.Error("Failed to send interaction response after retry: %v", err)
		}
	}
}

func (b *Bot) respondInteractionDeferred(s *discordgo.Session, i *discordgo.InteractionCreate) error {
	response := &discordgo.InteractionResponse{
		Type: discordgo.InteractionResponseDeferredChannelMessageWithSource,
		Data: &discordgo.InteractionResponseData{
			Flags: discordgo.MessageFlagsEphemeral,
		},
	}

	err := b.respondToInteraction(s, i, response)
	if err != nil {
		logger.Warn("Failed to send deferred response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := b.respondToInteraction(s, i, response); err != nil {
			logger.Error("Failed to send deferred response after retry: %v", err)
			return err
		}
	}
	return nil
}

func (b *Bot) followUpWithEmbed(s *discordgo.Session, i *discordgo.InteractionCreate, title, description string, color int) {
	if b.followUpWithEmbedFn != nil {
		b.followUpWithEmbedFn(s, i, title, description, color)
		return
	}

	params := &discordgo.WebhookParams{
		Embeds: []*discordgo.MessageEmbed{
			{
				Title:       title,
				Description: description,
				Color:       color,
			},
		},
		Flags: discordgo.MessageFlagsEphemeral,
	}

	_, err := b.createFollowupMessage(s, i, true, params)
	if err != nil {
		logger.Warn("Failed to send followup message, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if _, err := b.createFollowupMessage(s, i, true, params); err != nil {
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

	if b.scheduleGuildTTSAccessStartupReconcileFn != nil {
		b.scheduleGuildTTSAccessStartupReconcileFn(guildID)
		return
	}
	if b.scheduleGuildTTSAccessReconcileFn != nil {
		b.scheduleGuildTTSAccessReconcileFn(guildID)
		return
	}
	b.scheduleGuildTTSAccessSnapshotReconcile(guildID, nil)
}

func appendTTSConfigReloadFallbackNotice(description string) string {
	return description + "\n\n설정 저장은 완료되었습니다. 현재 전체 설정 상태를 다시 확인하지 못했지만, 동기화가 예약되었습니다."
}

func hasConfiguredTTSValue(value *string) bool {
	return value != nil && strings.TrimSpace(*value) != ""
}

func (b *Bot) ttsPlaybackModeDescription(session *discordgo.Session, config *models.TTSChannel) string {
	selectedBotUserID := ""
	if config != nil {
		selectedBotUserID = normalizeOptionalString(config.ExternalBotUserID)
	}
	if selectedBotUserID == "" {
		return "**재생 모드**: 아직 활성화되지 않았습니다. `/풀봇 tts 봇`에서 PoolBot 자신을 선택해야 음성 참여가 활성화됩니다."
	}

	selfUserID := b.currentBotUserID(session)
	if selfUserID != "" && selectedBotUserID == selfUserID {
		return "**재생 모드**: PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다."
	}
	if selfUserID == "" {
		return fmt.Sprintf("**재생 모드**: 현재 선택된 TTS 봇은 <@%s> 입니다. PoolBot이 직접 재생하도록 하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 선택하세요.", selectedBotUserID)
	}

	return fmt.Sprintf("**재생 모드**: 현재 선택된 TTS 봇은 <@%s> 입니다. PoolBot의 직접 음성 참여는 비활성화되어 있습니다. PoolBot으로 재생하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 다시 선택하세요.", selectedBotUserID)
}

func (b *Bot) handleTTSChannel(s *discordgo.Session, i *discordgo.InteractionCreate, options []*discordgo.ApplicationCommandInteractionDataOption) {
	if err := b.respondInteractionDeferred(s, i); err != nil {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}

	var channelID string
	for _, opt := range options {
		if opt.Name == "채널" {
			value, ok := opt.Value.(string)
			if !ok {
				b.followUpWithEmbed(s, i, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
				return
			}
			channelID = strings.TrimSpace(value)
			break
		}
	}
	if channelID == "" {
		b.followUpWithEmbed(s, i, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}

	channel, err := b.getChannel(channelID)
	if err != nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}

	selectedChannelID := channel.ID
	if err := b.upsertTTSChannelID(channel.GuildID, selectedChannelID); err != nil {
		logger.Error("Failed to save TTS channel config for guild %s: %v", channel.GuildID, err)
		b.followUpWithEmbed(s, i, "❌ 오류", "TTS 채널 설정을 저장하지 못했습니다.", 0xED4245)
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

	description := fmt.Sprintf("**선택한 채널**: %s", channel.Mention())
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else {
		description += "\n" + b.ttsPlaybackModeDescription(s, config)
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

	b.followUpWithEmbed(s, i, "🔊 TTS 채널 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSExternalBotUser(s *discordgo.Session, i *discordgo.InteractionCreate, options []*discordgo.ApplicationCommandInteractionDataOption) {
	if err := b.respondInteractionDeferred(s, i); err != nil {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := strings.TrimSpace(i.GuildID)
	if guildID == "" {
		b.followUpWithEmbed(s, i, "❌ 오류", "서버 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}

	data := i.ApplicationCommandData()
	resolved := data.Resolved
	if resolved == nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
		return
	}

	var userID string
	userFound := false
	for _, opt := range options {
		if opt.Name == "봇" {
			userFound = true
			value, ok := opt.Value.(string)
			if !ok {
				b.followUpWithEmbed(s, i, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
				return
			}
			userID = strings.TrimSpace(value)
			break
		}
	}
	if !userFound || userID == "" {
		b.followUpWithEmbed(s, i, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
		return
	}

	user, ok := resolved.Users[userID]
	if !ok || user == nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
		return
	}
	if member, ok := resolved.Members[userID]; !ok || member == nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "선택한 계정은 서버 멤버가 아닙니다.", 0xED4245)
		return
	}
	if !user.Bot {
		b.followUpWithEmbed(s, i, "❌ 오류", "선택한 계정은 봇 계정이 아닙니다.", 0xED4245)
		return
	}

	currentBotUserID := b.currentBotUserID(s)

	selectedUserID := userID
	if err := b.upsertTTSExternalBotUserID(guildID, selectedUserID); err != nil {
		logger.Error("Failed to save TTS external bot config for guild %s: %v", guildID, err)
		b.followUpWithEmbed(s, i, "❌ 오류", "TTS 봇 설정을 저장하지 못했습니다.", 0xED4245)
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

	description := fmt.Sprintf("**선택한 봇**: <@%s>", userID)
	if currentBotUserID != "" && selectedUserID == currentBotUserID {
		description += "\n**재생 모드**: PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다."
	} else {
		description += "\n**재생 모드**: PoolBot의 직접 음성 참여가 비활성화되었습니다. 선택한 봇이 TTS 재생을 담당합니다."
	}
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

	b.followUpWithEmbed(s, i, "🛡️ TTS 봇 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSChatRole(s *discordgo.Session, i *discordgo.InteractionCreate, options []*discordgo.ApplicationCommandInteractionDataOption) {
	if err := b.respondInteractionDeferred(s, i); err != nil {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := strings.TrimSpace(i.GuildID)
	if guildID == "" {
		b.followUpWithEmbed(s, i, "❌ 오류", "서버 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}

	var selectedRole *discordgo.Role
	for _, opt := range options {
		if opt.Name == "역할" {
			value, ok := opt.Value.(string)
			if !ok {
				b.followUpWithEmbed(s, i, "❌ 오류", "역할을 찾을 수 없습니다.", 0xED4245)
				return
			}
			roleID := strings.TrimSpace(value)
			if roleID == "" {
				b.followUpWithEmbed(s, i, "❌ 오류", "역할을 찾을 수 없습니다.", 0xED4245)
				return
			}
			resolvedRole, err := b.getRoleFromSession(s, guildID, roleID)
			if err != nil {
				b.followUpWithEmbed(s, i, "❌ 오류", "역할을 찾을 수 없습니다.", 0xED4245)
				return
			}
			selectedRole = resolvedRole
			break
		}
	}
	if selectedRole == nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "역할을 찾을 수 없습니다.", 0xED4245)
		return
	}
	if strings.TrimSpace(selectedRole.ID) == guildID {
		b.followUpWithEmbed(s, i, "❌ 오류", "선택한 역할은 @everyone 역할이라 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}

	hasManageRoles, assignable, err := b.canAssignRole(s, guildID, selectedRole)
	if err != nil {
		logger.Error("Failed to validate TTS chat role %s for guild %s: %v", selectedRole.ID, guildID, err)
		b.followUpWithEmbed(s, i, "❌ 오류", "채팅 역할을 검증하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if !hasManageRoles {
		b.followUpWithEmbed(s, i, "❌ 오류", "봇에 역할 관리 권한이 없어 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	if selectedRole.Managed {
		b.followUpWithEmbed(s, i, "❌ 오류", "선택한 역할은 관리형 역할이라 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	if !assignable {
		b.followUpWithEmbed(s, i, "❌ 오류", "선택한 역할이 봇의 최고 역할보다 높거나 같아 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	requesterCanTargetRole, err := b.interactionMemberCanTargetRole(s, i, selectedRole)
	if err != nil {
		logger.Error("Failed to validate requesting member hierarchy for TTS chat role %s in guild %s: %v", selectedRole.ID, guildID, err)
		b.followUpWithEmbed(s, i, "❌ 오류", "요청자의 역할 권한을 검증하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if !requesterCanTargetRole {
		b.followUpWithEmbed(s, i, "❌ 오류", "선택한 역할이 요청자의 최고 역할보다 높거나 같아 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}

	selectedRoleID := selectedRole.ID
	if err := b.upsertTTSChatRoleID(guildID, selectedRoleID); err != nil {
		logger.Error("Failed to save TTS chat role config for guild %s: %v", guildID, err)
		b.followUpWithEmbed(s, i, "❌ 오류", "TTS 채팅 역할 설정을 저장하지 못했습니다.", 0xED4245)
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

	description := fmt.Sprintf("**선택한 채팅 역할**: <@&%s>", selectedRole.ID)
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else {
		description += "\n" + b.ttsPlaybackModeDescription(s, config)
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

	b.followUpWithEmbed(s, i, "💬 TTS 채팅 역할 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSVoice(s *discordgo.Session, i *discordgo.InteractionCreate, options []*discordgo.ApplicationCommandInteractionDataOption) {
	if err := b.respondInteractionDeferred(s, i); err != nil {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := strings.TrimSpace(i.GuildID)
	if guildID == "" {
		b.followUpWithEmbed(s, i, "❌ 오류", "서버에서만 사용할 수 있는 명령어입니다.", 0xED4245)
		return
	}
	if i == nil || i.Member == nil || i.Member.User == nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "사용자 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}
	currentBotUserID := b.currentBotUserID(s)

	var voiceKey string
	for _, opt := range options {
		if opt.Name == "선택" {
			if value, ok := opt.Value.(string); ok {
				voiceKey = strings.TrimSpace(value)
			} else {
				voiceKey = strings.TrimSpace(fmt.Sprint(opt.Value))
			}
		}
	}
	if voiceKey == "" && len(options) > 0 {
		if value, ok := options[0].Value.(string); ok {
			voiceKey = strings.TrimSpace(value)
		} else {
			voiceKey = strings.TrimSpace(fmt.Sprint(options[0].Value))
		}
	}
	if voiceKey == "" {
		b.followUpWithEmbed(s, i, "❌ 오류", "지원하지 않는 목소리입니다.", 0xED4245)
		return
	}
	if !tts.IsCanonicalVoiceKey(voiceKey) && voiceKey != tts.LegacyVoiceKeyKRDefault {
		b.followUpWithEmbed(s, i, "❌ 오류", "지원하지 않는 목소리입니다.", 0xED4245)
		return
	}
	voiceKey = tts.NormalizeVoiceKey(voiceKey)

	if err := b.upsertTTSUserVoice(guildID, strings.TrimSpace(i.Member.User.ID), voiceKey); err != nil {
		logger.Error("Failed to save TTS voice for guild %s user %s: %v", guildID, i.Member.User.ID, err)
		b.followUpWithEmbed(s, i, "❌ 오류", "TTS 목소리 설정을 저장하지 못했습니다.", 0xED4245)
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
	if configSnapshotKnown {
		selectedBotUserID := normalizeOptionalString(config.ExternalBotUserID)
		if currentBotUserID != "" && selectedBotUserID != "" && selectedBotUserID != currentBotUserID {
			description += "\n\n" + ttsVoiceSaveExternalMessage
		}
	}
	b.followUpWithEmbed(s, i, "🎤 TTS 목소리 설정 완료", description, 0x57F287)
}
