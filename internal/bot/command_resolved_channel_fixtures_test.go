package bot

import "strings"

const resolvedChannelFixtureAppPermissions = discordPermissionViewChannel | discordPermissionReadMessageHistory | discordPermissionManageMessages

func resolvedChannelsForOptions(guildID string, memberPermissions int64, options []*discordApplicationCommandDataOption) map[string]*commandResolvedChannel {
	resolved := map[string]*commandResolvedChannel{}
	for _, option := range options {
		if option == nil {
			continue
		}
		if channelID, ok := option.Value.(string); ok && option.Type == discordApplicationCommandOptionChannel {
			channelID = strings.TrimSpace(channelID)
			resolved[channelID] = &commandResolvedChannel{
				ID:                channelID,
				GuildID:           guildID,
				Type:              discordChannelTypeGuildText,
				MemberPermissions: memberPermissions | discordPermissionViewChannel,
				AppPermissions:    resolvedChannelFixtureAppPermissions,
			}
		}
		for channelID, channel := range resolvedChannelsForOptions(guildID, memberPermissions, option.Options) {
			resolved[channelID] = channel
		}
	}
	return resolved
}

func resolveInteractionChannelOptions(i *discordInteractionCreate) {
	data := i.ApplicationCommandData()
	if data.Resolved == nil {
		data.Resolved = &discordApplicationCommandInteractionDataResolved{}
	}
	memberPermissions := int64(0)
	if i.Member != nil {
		memberPermissions = i.Member.Permissions
	}
	data.Resolved.Channels = resolvedChannelsForOptions(i.GuildID, memberPermissions, data.Options)
	i.Data = data
}

func interactionContextTargetingChannel(guildID string, memberPermissions int64, channelID string) poolBotInteractionContext {
	return poolBotInteractionContext{
		GuildID:           guildID,
		MemberPermissions: memberPermissions,
		ResolvedChannels: resolvedChannelsForOptions(guildID, memberPermissions, []*discordApplicationCommandDataOption{
			newChannelOption("채널", channelID),
		}),
	}
}
