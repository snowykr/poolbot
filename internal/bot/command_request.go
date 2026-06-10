package bot

import (
	"errors"
	"fmt"
	"strings"
)

const deleteCommandShapeChangedMessage = "삭제 명령 형식이 변경되었습니다. /풀봇 삭제 끄기 채널:<채널>, /풀봇 삭제 설정 ..., 또는 /풀봇 삭제 상태 [채널:<채널>] 형식을 사용해 주세요"

type poolBotCommandInvocation struct {
	CommandName string
	PrimaryName string
	LeafName    string
	Options     []*commandInteractionOption
}

func parsePoolBotCommandInvocationHandle(handle commandInteractionHandle) (poolBotCommandInvocation, error) {
	data, err := handle.applicationCommandData()
	if err != nil {
		return poolBotCommandInvocation{}, err
	}

	invocation := poolBotCommandInvocation{CommandName: data.Name}
	if len(data.Options) == 0 {
		return invocation, fmt.Errorf("명령어 옵션이 없습니다")
	}

	primary := data.Options[0]
	invocation.PrimaryName = primary.Name

	switch primary.Name {
	case "삭제", "tts", "음악":
		if len(primary.Options) == 0 {
			return invocation, fmt.Errorf("%s 명령어 옵션이 없습니다", primary.Name)
		}
		leaf := primary.Options[0]
		if leaf.Type != commandInteractionOptionType(discordApplicationCommandOptionSubCommand) {
			if primary.Name == "삭제" {
				return invocation, errors.New(deleteCommandShapeChangedMessage)
			}
			return invocation, fmt.Errorf("%s 명령어 옵션이 없습니다", primary.Name)
		}
		invocation.LeafName = leaf.Name
		invocation.Options = leaf.Options
	default:
		invocation.LeafName = primary.Name
		invocation.Options = primary.Options
	}

	return invocation, nil
}

type poolBotInteractionContext struct {
	GuildID           string
	ChannelID         string
	MemberPermissions int64
	MemberRoleIDs     []string
	MemberUserID      string
	ResolvedUsers     map[string]*commandResolvedUser
	ResolvedMembers   map[string]*commandResolvedMember
}

func parsePoolBotInteractionContextHandle(handle commandInteractionHandle) (poolBotInteractionContext, error) {
	if handle.contextOverride != nil {
		return *handle.contextOverride, nil
	}
	if handle.inner == nil {
		return poolBotInteractionContext{}, fmt.Errorf("interaction is nil")
	}

	ctx := poolBotInteractionContext{
		GuildID:         strings.TrimSpace(handle.guildID),
		ChannelID:       strings.TrimSpace(handle.channelID),
		ResolvedUsers:   map[string]*commandResolvedUser{},
		ResolvedMembers: map[string]*commandResolvedMember{},
	}
	if handle.inner.Member != nil {
		ctx.MemberPermissions = handle.inner.Member.Permissions
		ctx.MemberRoleIDs = append(ctx.MemberRoleIDs, handle.inner.Member.Roles...)
		if handle.inner.Member.User != nil {
			ctx.MemberUserID = strings.TrimSpace(handle.inner.Member.User.ID)
		}
	}

	data, err := handle.applicationCommandData()
	if err != nil {
		return poolBotInteractionContext{}, err
	}
	resolved := data.Resolved
	if resolved != nil {
		if resolved.Users != nil {
			ctx.ResolvedUsers = resolved.Users
		}
		if resolved.Members != nil {
			ctx.ResolvedMembers = resolved.Members
		}
	}

	return ctx, nil
}

type deleteCommandRequest struct {
	ChannelID string
	Option    string
	TimeStr   string
}

type deleteStatusCommandRequest struct {
	ChannelID string
}

type ttsChannelCommandRequest struct {
	ChannelID string
}

type ttsExternalBotUserCommandRequest struct {
	UserID string
}

type ttsChatRoleCommandRequest struct {
	RoleID string
}

type ttsVoiceCommandRequest struct {
	VoiceKey string
}

type musicChannelCommandRequest struct {
	ChannelID string
}

func parseDeleteCommandRequest(options []*commandInteractionOption) (deleteCommandRequest, error) {
	req := deleteCommandRequest{}
	for _, opt := range options {
		switch opt.Name {
		case "채널":
			value, err := parseCommandOptionStringValue(opt)
			if err != nil {
				return req, fmt.Errorf("채널을 찾을 수 없습니다")
			}
			req.ChannelID = value
		case "옵션":
			value, err := parseCommandOptionStringValue(opt)
			if err != nil {
				return req, fmt.Errorf("삭제 옵션을 읽을 수 없습니다")
			}
			req.Option = value
		case "시간":
			value, err := parseCommandOptionStringValue(opt)
			if err != nil {
				return req, fmt.Errorf("시간 옵션을 읽을 수 없습니다")
			}
			req.TimeStr = value
		}
	}
	if req.ChannelID == "" {
		return req, fmt.Errorf("채널을 찾을 수 없습니다")
	}
	return req, nil
}

func parseDeleteStatusCommandRequest(options []*commandInteractionOption, defaultChannelID string) (deleteStatusCommandRequest, error) {
	req := deleteStatusCommandRequest{ChannelID: strings.TrimSpace(defaultChannelID)}
	for _, opt := range options {
		if opt.Name != "채널" {
			continue
		}
		value, err := parseCommandOptionStringValue(opt)
		if err != nil {
			return req, fmt.Errorf("채널을 찾을 수 없습니다")
		}
		req.ChannelID = value
		break
	}
	if req.ChannelID == "" {
		return req, fmt.Errorf("채널을 찾을 수 없습니다")
	}
	return req, nil
}

func parseDeleteDisableCommandRequest(options []*commandInteractionOption) (ttsChannelCommandRequest, error) {
	return parseTTSChannelCommandRequest(options)
}
func parseTTSChannelCommandRequest(options []*commandInteractionOption) (ttsChannelCommandRequest, error) {
	req := ttsChannelCommandRequest{}
	for _, opt := range options {
		if opt.Name != "채널" {
			continue
		}
		value, err := parseCommandOptionStringValue(opt)
		if err != nil {
			return req, fmt.Errorf("채널을 찾을 수 없습니다")
		}
		req.ChannelID = value
		break
	}
	if req.ChannelID == "" {
		return req, fmt.Errorf("채널을 찾을 수 없습니다")
	}
	return req, nil
}

func parseTTSExternalBotUserCommandRequest(options []*commandInteractionOption) (ttsExternalBotUserCommandRequest, error) {
	req := ttsExternalBotUserCommandRequest{}
	for _, opt := range options {
		if opt.Name != "봇" {
			continue
		}
		value, err := parseCommandOptionStringValue(opt)
		if err != nil {
			return req, fmt.Errorf("봇을 찾을 수 없습니다")
		}
		req.UserID = value
		break
	}
	if req.UserID == "" {
		return req, fmt.Errorf("봇을 찾을 수 없습니다")
	}
	return req, nil
}

func parseTTSChatRoleCommandRequest(options []*commandInteractionOption) (ttsChatRoleCommandRequest, error) {
	req := ttsChatRoleCommandRequest{}
	for _, opt := range options {
		if opt.Name != "역할" {
			continue
		}
		value, err := parseCommandOptionStringValue(opt)
		if err != nil {
			return req, fmt.Errorf("역할을 찾을 수 없습니다")
		}
		req.RoleID = value
		break
	}
	if req.RoleID == "" {
		return req, fmt.Errorf("역할을 찾을 수 없습니다")
	}
	return req, nil
}

func parseTTSVoiceCommandRequest(options []*commandInteractionOption) (ttsVoiceCommandRequest, error) {
	req := ttsVoiceCommandRequest{}
	for _, opt := range options {
		if opt.Name != "선택" {
			continue
		}
		value, err := parseCommandOptionStringValue(opt)
		if err != nil {
			return req, fmt.Errorf("지원하지 않는 목소리입니다")
		}
		req.VoiceKey = value
		break
	}
	if req.VoiceKey == "" && len(options) > 0 {
		value, err := parseCommandOptionStringValue(options[0])
		if err != nil {
			return req, fmt.Errorf("지원하지 않는 목소리입니다")
		}
		req.VoiceKey = value
	}
	if req.VoiceKey == "" {
		return req, fmt.Errorf("지원하지 않는 목소리입니다")
	}
	return req, nil
}

func parseMusicChannelCommandRequest(options []*commandInteractionOption) (musicChannelCommandRequest, error) {
	req := musicChannelCommandRequest{}
	for _, opt := range options {
		if opt.Name != "채널" {
			continue
		}
		value, err := parseCommandOptionStringValue(opt)
		if err != nil {
			return req, fmt.Errorf("채널을 찾을 수 없습니다")
		}
		req.ChannelID = value
		break
	}
	if req.ChannelID == "" {
		return req, fmt.Errorf("채널을 찾을 수 없습니다")
	}
	return req, nil
}

func parseCommandOptionStringValue(opt *commandInteractionOption) (string, error) {
	if opt == nil {
		return "", fmt.Errorf("option is nil")
	}
	value, ok := opt.Value.(string)
	if !ok {
		return "", fmt.Errorf("option value is not a string")
	}
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", fmt.Errorf("option value is empty")
	}
	return trimmed, nil
}
