package bot

import (
	"fmt"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
)

func newDisgoCommandInteractionHandle(event *disgoevents.ApplicationCommandInteractionCreate) commandInteractionHandle {
	if event == nil {
		return commandInteractionHandle{}
	}

	handle := commandInteractionHandle{}
	if event.GenericEvent != nil && event.Client() != nil {
		if event.Client().Caches != nil {
			if selfUser, ok := event.Client().Caches.SelfUser(); ok {
				handle.selfUserID = selfUser.ID.String()
			}
		}
	}
	if guildID := event.GuildID(); guildID != nil {
		handle.guildID = guildID.String()
	}
	if channel := event.Channel(); channel.MessageChannel != nil {
		handle.channelID = channel.ID().String()
	}

	if data, ok := event.Data.(disgodiscord.SlashCommandInteractionData); ok {
		converted := convertDisgoSlashCommandData(data)
		handle.commandData = &converted
	}
	handle.respondSpecFn = func(spec commandMessageSpec, responseType commandInteractionResponseType) error {
		return event.Respond(disgoInteractionResponseType(responseType), spec.disgoMessageCreate())
	}
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		return event.Respond(disgoInteractionResponseType(responseType), spec.disgoMessageCreate())
	}
	handle.respondModalSpecFn = func(spec discordModalSpec) error {
		return event.Respond(disgodiscord.InteractionResponseTypeModal, spec.disgoModalCreate())
	}
	handle.followupSpecFn = func(spec commandMessageSpec) (*discordMessage, error) {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return nil, fmt.Errorf("disgo followup sender is unavailable")
		}
		message, err := event.Client().Rest.CreateFollowupMessage(event.ApplicationID(), event.Token(), spec.disgoMessageCreate())
		if err != nil {
			return nil, err
		}
		return newDiscordMessageFromDisgo(*message), nil
	}

	ctx := buildDisgoInteractionContext(event)
	handle.contextOverride = &ctx
	return handle
}

func buildDisgoInteractionContext(event *disgoevents.ApplicationCommandInteractionCreate) poolBotInteractionContext {
	ctx := poolBotInteractionContext{
		ResolvedUsers:    map[string]*commandResolvedUser{},
		ResolvedMembers:  map[string]*commandResolvedMember{},
		ResolvedChannels: map[string]*commandResolvedChannel{},
	}
	if event == nil {
		return ctx
	}
	if guildID := event.GuildID(); guildID != nil {
		ctx.GuildID = guildID.String()
	}
	if channel := event.Channel(); channel.MessageChannel != nil {
		ctx.ChannelID = channel.ID().String()
	}

	if member := event.Member(); member != nil {
		ctx.MemberPermissions = int64(member.Permissions)
		if len(member.RoleIDs) > 0 {
			ctx.MemberRoleIDs = make([]string, 0, len(member.RoleIDs))
			for _, roleID := range member.RoleIDs {
				ctx.MemberRoleIDs = append(ctx.MemberRoleIDs, roleID.String())
			}
		}
		ctx.MemberUserID = member.User.ID.String()
	}

	if data, ok := event.Data.(disgodiscord.SlashCommandInteractionData); ok {
		if len(data.Resolved.Users) > 0 {
			for id, user := range data.Resolved.Users {
				ctx.ResolvedUsers[id.String()] = &commandResolvedUser{
					ID:       user.ID.String(),
					Username: user.Username,
					Bot:      user.Bot,
				}
			}
		}
		if len(data.Resolved.Members) > 0 {
			for id, member := range data.Resolved.Members {
				converted := &commandResolvedMember{
					User:  &commandResolvedUser{ID: member.User.ID.String(), Username: member.User.Username, Bot: member.User.Bot},
					Roles: make([]string, 0, len(member.RoleIDs)),
				}
				if member.Nick != nil {
					converted.Nick = *member.Nick
				}
				for _, roleID := range member.RoleIDs {
					converted.Roles = append(converted.Roles, roleID.String())
				}
				ctx.ResolvedMembers[id.String()] = converted
			}
		}
		for id, channel := range data.Resolved.Channels {
			resolvedGuildID := ""
			if channel.GuildID != 0 {
				resolvedGuildID = channel.GuildID.String()
			}
			ctx.ResolvedChannels[id.String()] = &commandResolvedChannel{
				ID:                channel.ID.String(),
				GuildID:           resolvedGuildID,
				Type:              discordChannelType(channel.Type),
				MemberPermissions: int64(channel.Permissions),
				AppPermissions:    int64(channel.AppPermissions),
			}
		}
	}

	return ctx
}

func convertDisgoSlashCommandData(data disgodiscord.SlashCommandInteractionData) commandApplicationCommandData {
	converted := commandApplicationCommandData{
		Name: data.CommandName(),
	}

	leafOptions := convertDisgoSlashCommandOptions(data.Options)
	if data.SubCommandGroupName != nil && data.SubCommandName != nil {
		converted.Options = []*commandInteractionOption{{
			Type: commandInteractionOptionType(discordApplicationCommandOptionSubCommandGroup),
			Name: *data.SubCommandGroupName,
			Options: []*commandInteractionOption{{
				Type:    commandInteractionOptionType(discordApplicationCommandOptionSubCommand),
				Name:    *data.SubCommandName,
				Options: leafOptions,
			}},
		}}
		return converted
	}
	if data.SubCommandName != nil {
		converted.Options = []*commandInteractionOption{{
			Type:    commandInteractionOptionType(discordApplicationCommandOptionSubCommand),
			Name:    *data.SubCommandName,
			Options: leafOptions,
		}}
		return converted
	}
	converted.Options = leafOptions
	return converted
}

func convertDisgoSlashCommandOptions(options map[string]disgodiscord.SlashCommandOption) []*commandInteractionOption {
	if len(options) == 0 {
		return nil
	}
	converted := make([]*commandInteractionOption, 0, len(options))
	for name, option := range options {
		var value interface{}
		switch option.Type {
		case disgodiscord.ApplicationCommandOptionTypeString:
			value = option.String()
		case disgodiscord.ApplicationCommandOptionTypeUser,
			disgodiscord.ApplicationCommandOptionTypeChannel,
			disgodiscord.ApplicationCommandOptionTypeRole,
			disgodiscord.ApplicationCommandOptionTypeMentionable:
			value = option.Snowflake().String()
		case disgodiscord.ApplicationCommandOptionTypeBool:
			value = option.Bool()
		case disgodiscord.ApplicationCommandOptionTypeInt:
			value = float64(option.Int())
		case disgodiscord.ApplicationCommandOptionTypeFloat:
			value = option.Float()
		default:
			continue
		}
		converted = append(converted, &commandInteractionOption{
			Name:  name,
			Value: value,
		})
	}
	return converted
}

func disgoInteractionResponseType(responseType commandInteractionResponseType) disgodiscord.InteractionResponseType {
	switch responseType {
	case commandInteractionResponseCreateMessage:
		return disgodiscord.InteractionResponseTypeCreateMessage
	case commandInteractionResponseDeferredMessage:
		return disgodiscord.InteractionResponseTypeDeferredCreateMessage
	case commandInteractionResponseDeferredUpdateMessage:
		return disgodiscord.InteractionResponseTypeDeferredUpdateMessage
	case commandInteractionResponseUpdateMessage:
		return disgodiscord.InteractionResponseTypeUpdateMessage
	case commandInteractionResponseModal:
		return disgodiscord.InteractionResponseTypeModal
	default:
		return disgodiscord.InteractionResponseTypeCreateMessage
	}
}
