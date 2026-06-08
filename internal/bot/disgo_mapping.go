package bot

import (
	disgodiscord "github.com/disgoorg/disgo/discord"
)

func newDiscordUserFromDisgoOAuth2User(user disgodiscord.OAuth2User) *discordUser {
	return &discordUser{
		ID:       user.ID.String(),
		Username: user.Username,
		Bot:      user.Bot,
	}
}

func newDiscordUserFromDisgoUser(user disgodiscord.User) *discordUser {
	return &discordUser{
		ID:       user.ID.String(),
		Username: user.Username,
		Bot:      user.Bot,
	}
}

func newDiscordRoleFromDisgo(role disgodiscord.Role) *discordRole {
	return &discordRole{
		ID:          role.ID.String(),
		Name:        role.Name,
		Color:       role.Color,
		Position:    role.Position,
		Permissions: int64(role.Permissions),
		Managed:     role.Managed,
	}
}

func newDiscordRolesFromDisgo(roles []disgodiscord.Role) []*discordRole {
	if len(roles) == 0 {
		return nil
	}
	converted := make([]*discordRole, 0, len(roles))
	for _, role := range roles {
		converted = append(converted, newDiscordRoleFromDisgo(role))
	}
	return converted
}

func mapDiscordVoiceStateFromDisgo(voiceState disgodiscord.VoiceState, member *disgodiscord.Member) *discordVoiceState {
	if voiceState.UserID == 0 {
		return nil
	}
	converted := &discordVoiceState{
		UserID:    voiceState.UserID.String(),
		SessionID: voiceState.SessionID,
		Deaf:      voiceState.GuildDeaf,
		Mute:      voiceState.GuildMute,
	}
	if voiceState.GuildID != 0 {
		converted.GuildID = voiceState.GuildID.String()
	}
	if voiceState.ChannelID != nil {
		converted.ChannelID = voiceState.ChannelID.String()
	}
	if member != nil {
		converted.Member = newDiscordMemberFromDisgo(*member)
		if converted.Member != nil && converted.Member.GuildID == "" {
			converted.Member.GuildID = converted.GuildID
		}
	}
	return converted
}

func newDiscordVoiceStatesFromDisgo(voiceStates []disgodiscord.VoiceState) []*discordVoiceState {
	if len(voiceStates) == 0 {
		return nil
	}
	converted := make([]*discordVoiceState, 0, len(voiceStates))
	for _, voiceState := range voiceStates {
		if mapped := mapDiscordVoiceStateFromDisgo(voiceState, nil); mapped != nil {
			converted = append(converted, mapped)
		}
	}
	return converted
}

func newDiscordGuildFromDisgoGuild(guild disgodiscord.Guild) *discordGuild {
	return &discordGuild{
		ID:      guild.ID.String(),
		Name:    guild.Name,
		OwnerID: guild.OwnerID.String(),
	}
}

func mapDiscordGuildFromDisgoGatewayGuild(guild disgodiscord.GatewayGuild) *discordGuild {
	converted := newDiscordGuildFromDisgoGuild(guild.Guild)
	if converted == nil {
		return nil
	}
	converted.Unavailable = guild.Unavailable
	if len(guild.Roles) > 0 {
		converted.Roles = newDiscordRolesFromDisgo(guild.Roles)
	}
	if len(guild.Members) > 0 {
		converted.Members = newDiscordMembersFromDisgo(guild.Members)
	}
	if len(guild.Channels) > 0 {
		converted.Channels = newDiscordChannelsFromDisgo(guild.Channels)
	}
	if len(guild.VoiceStates) > 0 {
		converted.VoiceStates = newDiscordVoiceStatesFromDisgo(guild.VoiceStates)
	}
	for _, voiceState := range converted.VoiceStates {
		if voiceState != nil && voiceState.GuildID == "" {
			voiceState.GuildID = converted.ID
		}
	}
	for _, member := range converted.Members {
		if member != nil && member.GuildID == "" {
			member.GuildID = converted.ID
		}
	}
	return converted
}

func newDiscordMemberFromDisgo(member disgodiscord.Member) *discordMember {
	converted := &discordMember{
		GuildID: member.GuildID.String(),
		User:    newDiscordUserFromDisgoUser(member.User),
		Roles:   make([]string, 0, len(member.RoleIDs)),
		Deaf:    member.Deaf,
		Mute:    member.Mute,
		Pending: member.Pending,
		Flags:   int(member.Flags),
	}
	if member.Nick != nil {
		converted.Nick = *member.Nick
	}
	if member.JoinedAt != nil {
		converted.JoinedAt = *member.JoinedAt
	}
	for _, roleID := range member.RoleIDs {
		converted.Roles = append(converted.Roles, roleID.String())
	}
	return converted
}

func newDiscordMembersFromDisgo(members []disgodiscord.Member) []*discordMember {
	if len(members) == 0 {
		return nil
	}
	converted := make([]*discordMember, 0, len(members))
	for _, member := range members {
		converted = append(converted, newDiscordMemberFromDisgo(member))
	}
	return converted
}

func newDiscordChannelFromDisgoChannel(channel disgodiscord.Channel) *discordChannel {
	if channel == nil {
		return nil
	}
	converted := &discordChannel{
		ID:   channel.ID().String(),
		Type: discordChannelType(channel.Type()),
	}
	if guildChannel, ok := channel.(disgodiscord.GuildChannel); ok {
		converted.GuildID = guildChannel.GuildID().String()
		converted.Name = guildChannel.Name()
	}
	return converted
}

func newDiscordChannelsFromDisgo(channels []disgodiscord.GuildChannel) []*discordChannel {
	if len(channels) == 0 {
		return nil
	}
	converted := make([]*discordChannel, 0, len(channels))
	for _, channel := range channels {
		converted = append(converted, newDiscordChannelFromDisgoChannel(channel))
	}
	return converted
}

func newDiscordMessageFromDisgo(message disgodiscord.Message) *discordMessage {
	converted := &discordMessage{
		ID:      message.ID.String(),
		Content: message.Content,
		Author:  newDiscordUserFromDisgoUser(message.Author),
		Type:    int(message.Type),
	}
	if createdAt, err := messageSnowflakeTimestamp(message.ID.String()); err == nil {
		converted.Timestamp = createdAt
	}
	if message.GuildID != nil {
		converted.GuildID = message.GuildID.String()
	}
	if message.ChannelID != 0 {
		converted.ChannelID = message.ChannelID.String()
	}
	if message.Member != nil {
		converted.Member = newDiscordMemberFromDisgo(*message.Member)
		if converted.Member != nil && converted.Member.GuildID == "" {
			converted.Member.GuildID = converted.GuildID
		}
	}
	if message.WebhookID != nil {
		converted.WebhookID = message.WebhookID.String()
	}
	for _, mention := range message.Mentions {
		converted.Mentions = append(converted.Mentions, newDiscordUserFromDisgoUser(mention))
	}
	for _, mentionChannel := range message.MentionChannels {
		converted.MentionChannels = append(converted.MentionChannels, &discordChannel{
			GuildID: mentionChannel.GuildID.String(),
			ID:      mentionChannel.ID.String(),
			Name:    mentionChannel.Name,
			Type:    discordChannelType(mentionChannel.Type),
		})
	}
	for _, roleID := range message.MentionRoles {
		converted.MentionRoles = append(converted.MentionRoles, roleID.String())
	}
	for _, attachment := range message.Attachments {
		converted.Attachments = append(converted.Attachments, &discordMessageAttachment{ID: attachment.ID.String(), Filename: attachment.Filename})
	}
	for _, embed := range message.Embeds {
		converted.Embeds = append(converted.Embeds, &discordMessageEmbed{Title: embed.Title, Description: embed.Description, Color: embed.Color})
	}
	for _, stickerItem := range message.StickerItems {
		converted.StickerItems = append(converted.StickerItems, &discordStickerItem{ID: stickerItem.ID.String(), Name: stickerItem.Name})
	}
	return converted
}

func newDiscordMessagesFromDisgo(messages []disgodiscord.Message) []*discordMessage {
	if len(messages) == 0 {
		return nil
	}
	converted := make([]*discordMessage, 0, len(messages))
	for _, message := range messages {
		converted = append(converted, newDiscordMessageFromDisgo(message))
	}
	return converted
}
