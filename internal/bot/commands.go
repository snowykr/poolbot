package bot

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

var (
	commands = []*discordgo.ApplicationCommand{
		{
			Name:        "풀봇",
			Description: "채널의 메시지를 관리합니다.",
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
							Name:  "주기적 삭제",
							Value: "주기적 삭제",
						},
						{
							Name:  "즉시 삭제",
							Value: "즉시 삭제",
						},
						{
							Name:  "상태",
							Value: "상태",
						},
						{
							Name:  "청소 모드 설정",
							Value: "청소 모드 설정",
						},
					},
				},
				{
					Type:        discordgo.ApplicationCommandOptionString,
					Name:        "시간",
					Description: "시간을 지정하세요. 예: 30초, 10분, 1시간, 1일, 끄기 (단위 미입력 시 기본 단위 '분' 적용)",
					Required:    false,
				},
				{
					Type:        discordgo.ApplicationCommandOptionString,
					Name:        "청소모드",
					Description: "청소 모드를 선택하세요 (배치/전체/시간기반)",
					Required:    false,
					Choices: []*discordgo.ApplicationCommandOptionChoice{
						{
							Name:  "배치 (최근 N개 메시지만 삭제)",
							Value: models.CleanupModeBatch,
						},
						{
							Name:  "전체 (채널의 모든 메시지 삭제)",
							Value: models.CleanupModeFull,
						},
						{
							Name:  "시간 기반 (최근 N시간 메시지 삭제)",
							Value: models.CleanupModeTimeBased,
						},
					},
				},
				{
					Type:        discordgo.ApplicationCommandOptionInteger,
					Name:        "배치크기",
					Description: "배치 모드에서 삭제할 메시지 수 (1-100, 기본값: 100)",
					Required:    false,
					MinValue:    func() *float64 { v := 1.0; return &v }(),
					MaxValue:    100,
				},
				{
					Type:        discordgo.ApplicationCommandOptionInteger,
					Name:        "시간창",
					Description: "시간 기반 모드에서 삭제할 메시지의 시간 범위 (시간 단위)",
					Required:    false,
					MinValue:    func() *float64 { v := 1.0; return &v }(),
					MaxValue:    336, // 14 days - matches Discord bulk delete limit
				},
			},
		},
	}
)

func (b *Bot) registerCommands() error {
	logger.Info("Registering slash commands...")

	for _, cmd := range commands {
		_, err := b.session.ApplicationCommandCreate(b.session.State.User.ID, "", cmd)
		if err != nil {
			return fmt.Errorf("failed to create command %s: %w", cmd.Name, err)
		}
		logger.Info("Registered command: %s", cmd.Name)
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
	if !b.checkUserPermissions(i) {
		b.respondWithEmbed(s, i, "❌ 권한 없음",
			"이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할",
			0xED4245, true)
		return
	}

	s.InteractionRespond(i.Interaction, &discordgo.InteractionResponse{
		Type: discordgo.InteractionResponseDeferredChannelMessageWithSource,
		Data: &discordgo.InteractionResponseData{
			Flags: discordgo.MessageFlagsEphemeral,
		},
	})

	data := i.ApplicationCommandData()
	options := data.Options
	var channelID, option, timeStr, cleanupMode string
	var batchSize, timeWindow int64

	for _, opt := range options {
		switch opt.Name {
		case "채널":
			channelID = opt.ChannelValue(s).ID
		case "옵션":
			option = opt.StringValue()
		case "시간":
			timeStr = opt.StringValue()
		case "청소모드":
			cleanupMode = opt.StringValue()
		case "배치크기":
			batchSize = opt.IntValue()
		case "시간창":
			timeWindow = opt.IntValue()
		}
	}

	channel, err := s.Channel(channelID)
	if err != nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}

	switch option {
	case "주기적 삭제":
		b.handlePeriodicCleanup(s, i, channel, timeStr)
	case "즉시 삭제":
		b.handleImmediateCleanup(s, i, channel, timeStr)
	case "상태":
		b.handleShowStatus(s, i, channel)
	case "청소 모드 설정":
		b.handleCleanupModeConfig(s, i, channel, cleanupMode, int(batchSize), int(timeWindow))
	}
}

func (b *Bot) handlePeriodicCleanup(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel, timeStr string) {
	if timeStr == "" || timeStr == "끄기" {
		if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
			logger.Warn("Failed to stop cleanup task: %v", err)
		}

		b.followUpWithEmbed(s, i, fmt.Sprintf("%s 채널 설정", channel.Name),
			"✅ 주기적 삭제가 비활성화되었습니다.", 0x57F287)
		return
	}

	interval := parseTimeString(timeStr)
	if interval <= 0 {
		b.followUpWithEmbed(s, i, "❌ 오류",
			"잘못된 시간 형식입니다.\n예: 30초, 10분, 1시간, 1일", 0xED4245)
		return
	}

	if err := b.startCleanupTask(channel, interval, nil); err != nil {
		logger.Error("Failed to start cleanup task: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류",
			"주기적 삭제 설정에 실패했습니다.", 0xED4245)
		return
	}

	formattedTime := formatTimeDisplay(timeStr)
	description := fmt.Sprintf("주기적 삭제가 설정되었습니다.\n\n• 삭제 주기: %s\n• 마지막 활동 시간: 기록 없음\n\n채널에 메시지가 없으면 %s 후 자동으로 삭제됩니다.",
		formattedTime, formattedTime)

	b.followUpWithEmbed(s, i, fmt.Sprintf("✅ %s 채널 설정 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) handleImmediateCleanup(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel, timeStr string) {
	var duration *time.Duration

	if timeStr != "" && timeStr != "전체" {
		seconds := parseTimeString(timeStr)
		if seconds <= 0 {
			b.followUpWithEmbed(s, i, "❌ 잘못된 시간 형식",
				"올바른 시간 형식을 입력해주세요.\n예: 30초, 10분, 1시간, 1일", 0xED4245)
			return
		}
		d := time.Duration(seconds) * time.Second
		duration = &d
	}

	deleted, err := b.executeImmediateCleanup(channel, duration)
	if err != nil {
		logger.Error("Failed to execute immediate cleanup: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류 발생",
			fmt.Sprintf("메시지 삭제 중 오류가 발생했습니다: %v", err), 0xED4245)
		return
	}

	var description string
	if timeStr == "" || timeStr == "전체" {
		description = fmt.Sprintf("모든 메시지 %d개가 삭제되었습니다.", deleted)
	} else {
		description = fmt.Sprintf("%s 동안의 메시지 %d개가 삭제되었습니다.", timeStr, deleted)
	}

	b.followUpWithEmbed(s, i, fmt.Sprintf("✅ %s 채널 청소 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) handleShowStatus(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel) {
	config, err := b.db.GetChannelConfig(channel.GuildID, channel.ID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류 발생",
			"상태를 확인하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}

	if config == nil || !config.Enabled {
		b.followUpWithEmbed(s, i, fmt.Sprintf("ℹ️ %s 채널 상태", channel.Name),
			"이 채널에는 주기적 삭제가 설정되어 있지 않습니다.", 0x5865F2)
		return
	}

	intervalStr := formatInterval(config.Interval)

	// Format cleanup mode information
	cleanupMode := config.CleanupMode
	if cleanupMode == "" {
		cleanupMode = models.CleanupModeBatch
	}

	var cleanupModeStr string
	switch cleanupMode {
	case models.CleanupModeBatch:
		cleanupModeStr = fmt.Sprintf("배치 (최근 %d개)", config.BatchSize)
	case models.CleanupModeFull:
		cleanupModeStr = "전체 (모든 메시지)"
	case models.CleanupModeTimeBased:
		if config.TimeWindowHours != nil {
			cleanupModeStr = fmt.Sprintf("시간 기반 (최근 %d시간)", *config.TimeWindowHours)
		} else {
			cleanupModeStr = "시간 기반 (설정 오류)"
		}
	default:
		cleanupModeStr = cleanupMode
	}

	var lastActivityStr, timeElapsedStr string
	if config.LastActivity != nil {
		// Display in configured timezone
		lastActivityStr = config.LastActivity.In(b.timezone).Format("2006-01-02 15:04:05")
		// Calculate elapsed time in UTC
		elapsed := time.Now().UTC().Sub(*config.LastActivity)
		timeElapsedStr = formatDuration(elapsed)
	} else {
		lastActivityStr = "기록 없음"
		timeElapsedStr = "알 수 없음"
	}

	description := fmt.Sprintf("**• 설정된 삭제 주기**: %s\n**• 청소 모드**: %s\n**• 마지막 활동 시간**: %s\n**• 마지막 활동으로부터 경과**: %s\n\n",
		intervalStr, cleanupModeStr, lastActivityStr, timeElapsedStr)

	if config.LastActivity != nil {
		// Calculate next cleanup in UTC
		nextCleanup := config.LastActivity.Add(time.Duration(config.Interval) * time.Second)
		timeUntil := nextCleanup.Sub(time.Now().UTC())

		if timeUntil > 0 {
			description += fmt.Sprintf("**• 다음 청소까지 남은 시간**: %s", formatDuration(timeUntil))
		} else {
			description += "**• 상태**: 곧 청소될 예정입니다."
		}
	}

	b.followUpWithEmbed(s, i, fmt.Sprintf("ℹ️ %s 채널 상태", channel.Name), description, 0x5865F2)
}

func (b *Bot) handleCleanupModeConfig(s *discordgo.Session, i *discordgo.InteractionCreate, channel *discordgo.Channel, cleanupMode string, batchSize, timeWindow int) {
	// Get existing config
	config, err := b.db.GetChannelConfig(channel.GuildID, channel.ID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류 발생",
			"설정을 가져오는 중 오류가 발생했습니다.", 0xED4245)
		return
	}

	// Validate cleanup mode
	if cleanupMode == "" {
		b.followUpWithEmbed(s, i, "❌ 오류",
			"청소 모드를 선택해주세요 (배치/전체/시간기반).", 0xED4245)
		return
	}

	if cleanupMode != models.CleanupModeBatch && cleanupMode != models.CleanupModeFull && cleanupMode != models.CleanupModeTimeBased {
		b.followUpWithEmbed(s, i, "❌ 오류",
			"올바르지 않은 청소 모드입니다. 배치, 전체, 또는 시간기반을 선택하세요.", 0xED4245)
		return
	}

	// Validate parameters based on cleanup mode
	if cleanupMode == models.CleanupModeTimeBased && timeWindow <= 0 {
		b.followUpWithEmbed(s, i, "❌ 오류",
			"시간 기반 모드를 사용하려면 '시간창' 옵션을 지정해야 합니다.", 0xED4245)
		return
	}

	// Set defaults
	// Note: Discord command interface enforces MaxValue: 100, but we also validate
	// upper bounds in the repository layer (repository.go:65) as defense-in-depth
	if batchSize <= 0 {
		batchSize = 100
	}

	// Create or update config
	var newConfig *models.ChannelConfig
	if config != nil {
		newConfig = &models.ChannelConfig{
			GuildID:      channel.GuildID,
			ChannelID:    channel.ID,
			Enabled:      config.Enabled,
			Option:       config.Option,
			Interval:     config.Interval,
			LastActivity: config.LastActivity,
			CleanupMode:  cleanupMode,
			BatchSize:    batchSize,
		}
	} else {
		newConfig = &models.ChannelConfig{
			GuildID:     channel.GuildID,
			ChannelID:   channel.ID,
			Enabled:     false,
			Option:      "periodic",
			Interval:    60,
			CleanupMode: cleanupMode,
			BatchSize:   batchSize,
		}
	}

	if cleanupMode == models.CleanupModeTimeBased && timeWindow > 0 {
		newConfig.TimeWindowHours = &timeWindow
	}

	if err := b.db.UpsertChannelConfig(newConfig); err != nil {
		logger.Error("Failed to update cleanup mode: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류",
			"청소 모드 설정 중 오류가 발생했습니다.", 0xED4245)
		return
	}

	// Format success message
	var modeDescription string
	switch cleanupMode {
	case models.CleanupModeBatch:
		modeDescription = fmt.Sprintf("배치 모드 (주기마다 최근 %d개 메시지 삭제)", batchSize)
	case models.CleanupModeFull:
		modeDescription = "전체 모드 (주기마다 채널의 모든 메시지 삭제)"
	case models.CleanupModeTimeBased:
		modeDescription = fmt.Sprintf("시간 기반 모드 (주기마다 최근 %d시간의 메시지 삭제)", timeWindow)
	}

	description := fmt.Sprintf("청소 모드가 설정되었습니다.\n\n• 청소 모드: %s\n\n주기적 삭제가 활성화되어 있다면 다음 청소부터 적용됩니다.",
		modeDescription)

	b.followUpWithEmbed(s, i, fmt.Sprintf("✅ %s 채널 청소 모드 설정", channel.Name), description, 0x57F287)
}

func (b *Bot) checkUserPermissions(i *discordgo.InteractionCreate) bool {
	if i.Member == nil {
		return false
	}

	permissions := i.Member.Permissions
	if permissions&discordgo.PermissionAdministrator != 0 || permissions&discordgo.PermissionManageMessages != 0 {
		return true
	}

	requiredRoles := []string{"관리자", "봇 관리자", "봇관리자", "풀봇"}
	for _, role := range i.Member.Roles {
		guildRole, err := b.session.State.Role(i.GuildID, role)
		if err != nil {
			continue
		}
		for _, reqRole := range requiredRoles {
			if strings.EqualFold(guildRole.Name, reqRole) {
				return true
			}
		}
	}

	return false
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

	err := s.InteractionRespond(i.Interaction, response)
	if err != nil {
		logger.Warn("Failed to send interaction response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := s.InteractionRespond(i.Interaction, response); err != nil {
			logger.Error("Failed to send interaction response after retry: %v", err)
		}
	}
}

func (b *Bot) followUpWithEmbed(s *discordgo.Session, i *discordgo.InteractionCreate, title, description string, color int) {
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

	_, err := s.FollowupMessageCreate(i.Interaction, true, params)
	if err != nil {
		logger.Warn("Failed to send followup message, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if _, err := s.FollowupMessageCreate(i.Interaction, true, params); err != nil {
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
