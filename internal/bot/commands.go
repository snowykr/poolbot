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
							},
						},
						{
							Type:        discordgo.ApplicationCommandOptionString,
							Name:        "시간",
							Description: "시간을 지정하세요. 예: 30초, 10분, 1시간, 1일, 끄기 (단위 미입력 시 기본 단위 '분' 적용)",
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
							Description: "TTS가 활성화될 채널을 설정합니다. (관리자 전용)",
							Options: []*discordgo.ApplicationCommandOption{
								{
									Type:        discordgo.ApplicationCommandOptionChannel,
									Name:        "채널",
									Description: "TTS를 활성화할 채널을 선택하세요.",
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
									Choices: []*discordgo.ApplicationCommandOptionChoice{
										{Name: "남자1", Value: "male1"},
										{Name: "남자2", Value: "male2"},
										{Name: "여자1", Value: "female1"},
										{Name: "여자2", Value: "female2"},
									},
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
	registeredCommands, err := b.session.ApplicationCommandBulkOverwrite(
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
			// TTS 채널 설정은 관리자 권한 필요
			if !b.checkUserPermissions(i) {
				b.respondWithEmbed(s, i, "❌ 권한 없음",
					"이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할",
					0xED4245, true)
				return
			}
			b.handleTTSChannel(s, i, options[0].Options[0].Options)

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
			channelID = opt.ChannelValue(s).ID
		case "옵션":
			option = opt.StringValue()
		case "시간":
			timeStr = opt.StringValue()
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

	description := fmt.Sprintf("**• 설정된 삭제 주기**: %s\n**• 마지막 활동 시간**: %s\n**• 마지막 활동으로부터 경과**: %s\n\n",
		intervalStr, lastActivityStr, timeElapsedStr)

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

func (b *Bot) respondInteractionDeferred(s *discordgo.Session, i *discordgo.InteractionCreate) error {
	response := &discordgo.InteractionResponse{
		Type: discordgo.InteractionResponseDeferredChannelMessageWithSource,
		Data: &discordgo.InteractionResponseData{
			Flags: discordgo.MessageFlagsEphemeral,
		},
	}

	err := s.InteractionRespond(i.Interaction, response)
	if err != nil {
		logger.Warn("Failed to send deferred response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := s.InteractionRespond(i.Interaction, response); err != nil {
			logger.Error("Failed to send deferred response after retry: %v", err)
			return err
		}
	}
	return nil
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

// TTS 채널 설정 핸들러
//
// KNOWN ISSUE: 이 기능은 현재 Discord 암호화 모드 비호환성으로 인해 작동하지 않습니다.
// 봇이 음성 채널에 접속을 시도하지만 4016 에러(Unknown encryption mode)로 실패합니다.
// discordgo v0.29.0은 deprecated된 xsalsa20_poly1305를 사용하지만,
// Discord는 aead_xchacha20_poly1305_rtpsize를 요구합니다.
// 공식 수정이 나올 때까지 음성 기능은 사용할 수 없습니다.
func (b *Bot) handleTTSChannel(s *discordgo.Session, i *discordgo.InteractionCreate, options []*discordgo.ApplicationCommandInteractionDataOption) {
	if err := b.respondInteractionDeferred(s, i); err != nil {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}

	var channelID string
	for _, opt := range options {
		if opt.Name == "채널" {
			channelID = opt.ChannelValue(s).ID
		}
	}

	channel, err := s.Channel(channelID)
	if err != nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}

	// Check if it's a text channel
	if channel.Type != discordgo.ChannelTypeGuildText {
		b.followUpWithEmbed(s, i, "❌ 오류", "텍스트 채널만 TTS 채널로 설정할 수 있습니다.", 0xED4245)
		return
	}

	guildID := i.GuildID

	// Check if user is in a voice channel
	voiceState, err := s.State.VoiceState(guildID, i.Member.User.ID)
	if err != nil || voiceState == nil {
		b.followUpWithEmbed(s, i, "❌ 오류", "음성 채널에 먼저 접속해주세요.", 0xED4245)
		return
	}

	voiceChannelID := voiceState.ChannelID

	// Join voice channel
	if err := b.ttsService.JoinVoiceChannel(s, guildID, voiceChannelID); err != nil {
		logger.Error("Failed to join voice channel: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류", "음성 채널 접속에 실패했습니다.", 0xED4245)
		return
	}

	// Enable TTS for the text channel
	config := &models.TTSChannelConfig{
		GuildID:   guildID,
		ChannelID: channelID,
		Enabled:   true,
	}

	if err := b.db.UpsertTTSChannel(config); err != nil {
		logger.Error("Failed to save TTS channel config: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류", "TTS 설정 저장에 실패했습니다.", 0xED4245)
		return
	}

	voiceChannel, err := s.Channel(voiceChannelID)
	if err != nil {
		logger.Warn("Failed to get voice channel name: %v", err)
	}

	voiceChannelName := voiceChannelID
	if voiceChannel != nil {
		voiceChannelName = voiceChannel.Name
	}

	description := fmt.Sprintf("**텍스트 채널**: %s\n**음성 채널**: %s\n\n✅ 이제 이 텍스트 채널의 메시지가 음성으로 읽혀집니다!", channel.Mention(), voiceChannelName)
	b.followUpWithEmbed(s, i, "🔊 TTS 활성화", description, 0x57F287)
}

// TTS 목소리 설정 핸들러
//
// NOTE: 이 함수는 목소리 선호도를 DB에 저장하는 것까지는 정상 작동하지만,
// 실제 TTS 재생은 음성 연결 문제(4016 에러)로 인해 작동하지 않습니다.
// 사용자는 설정을 완료할 수 있으나 음성은 재생되지 않습니다.
func (b *Bot) handleTTSVoice(s *discordgo.Session, i *discordgo.InteractionCreate, options []*discordgo.ApplicationCommandInteractionDataOption) {
	if err := b.respondInteractionDeferred(s, i); err != nil {
		b.respondWithEmbed(s, i, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}

	var voice string
	for _, opt := range options {
		if opt.Name == "선택" {
			voice = opt.StringValue()
		}
	}

	// voice 값에 따라 한글 이름 매핑
	voiceName := ""
	switch voice {
	case "male1":
		voiceName = "남자1 (Adam)"
	case "male2":
		voiceName = "남자2 (Arnold)"
	case "female1":
		voiceName = "여자1 (Bella)"
	case "female2":
		voiceName = "여자2 (Rachel)"
	}

	guildID := i.GuildID
	userID := i.Member.User.ID

	// Save user's voice preference
	if err := b.db.UpsertUserVoice(userID, guildID, voice); err != nil {
		logger.Error("Failed to save user voice preference: %v", err)
		b.followUpWithEmbed(s, i, "❌ 오류", "음성 설정 저장에 실패했습니다.", 0xED4245)
		return
	}

	description := fmt.Sprintf("**선택한 목소리**: %s\n\n✅ 이제 당신의 메시지는 이 목소리로 읽혀집니다!", voiceName)
	b.followUpWithEmbed(s, i, "🎤 TTS 목소리 설정", description, 0x57F287)
}
