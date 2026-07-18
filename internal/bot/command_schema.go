package bot

import (
	disgodiscord "github.com/disgoorg/disgo/discord"
)

type commandOptionType string

const (
	commandOptionTypeSubCommand      commandOptionType = "sub_command"
	commandOptionTypeSubCommandGroup commandOptionType = "sub_command_group"
	commandOptionTypeString          commandOptionType = "string"
	commandOptionTypeUser            commandOptionType = "user"
	commandOptionTypeChannel         commandOptionType = "channel"
	commandOptionTypeRole            commandOptionType = "role"
)

type commandChannelType string

const (
	commandChannelTypeGuildText commandChannelType = "guild_text"
)

type commandOptionChoiceSpec struct {
	Name  string
	Value string
}

type commandOptionSpec struct {
	Type         commandOptionType
	Name         string
	Description  string
	Required     bool
	Choices      []commandOptionChoiceSpec
	ChannelTypes []commandChannelType
	Options      []commandOptionSpec
}

type commandSpec struct {
	Name        string
	Description string
	Options     []commandOptionSpec
}

func cloneCommandSpecs(specs []commandSpec) []commandSpec {
	clone := make([]commandSpec, len(specs))
	for i, spec := range specs {
		clone[i] = commandSpec{
			Name:        spec.Name,
			Description: spec.Description,
			Options:     cloneCommandOptionSpecs(spec.Options),
		}
	}
	return clone
}

func cloneCommandOptionSpecs(specs []commandOptionSpec) []commandOptionSpec {
	clone := make([]commandOptionSpec, len(specs))
	for i, spec := range specs {
		clone[i] = commandOptionSpec{
			Type:         spec.Type,
			Name:         spec.Name,
			Description:  spec.Description,
			Required:     spec.Required,
			Choices:      append([]commandOptionChoiceSpec(nil), spec.Choices...),
			ChannelTypes: append([]commandChannelType(nil), spec.ChannelTypes...),
			Options:      cloneCommandOptionSpecs(spec.Options),
		}
	}
	return clone
}

func buildDisgoApplicationCommands(specs []commandSpec) []disgodiscord.ApplicationCommandCreate {
	commands := make([]disgodiscord.ApplicationCommandCreate, 0, len(specs))
	for _, spec := range specs {
		commands = append(commands, disgodiscord.SlashCommandCreate{
			Name:        spec.Name,
			Description: spec.Description,
			Options:     buildDisgoCommandOptions(spec.Options),
		})
	}
	return commands
}

func buildDisgoCommandOptions(specs []commandOptionSpec) []disgodiscord.ApplicationCommandOption {
	options := make([]disgodiscord.ApplicationCommandOption, 0, len(specs))
	for _, spec := range specs {
		switch spec.Type {
		case commandOptionTypeSubCommand:
			options = append(options, disgodiscord.ApplicationCommandOptionSubCommand{
				Name:        spec.Name,
				Description: spec.Description,
				Options:     buildDisgoCommandOptions(spec.Options),
			})
		case commandOptionTypeSubCommandGroup:
			options = append(options, disgodiscord.ApplicationCommandOptionSubCommandGroup{
				Name:        spec.Name,
				Description: spec.Description,
				Options:     buildDisgoSubCommands(spec.Options),
			})
		case commandOptionTypeString:
			options = append(options, disgodiscord.ApplicationCommandOptionString{
				Name:        spec.Name,
				Description: spec.Description,
				Required:    spec.Required,
				Choices:     buildDisgoStringChoices(spec.Choices),
			})
		case commandOptionTypeUser:
			options = append(options, disgodiscord.ApplicationCommandOptionUser{
				Name:        spec.Name,
				Description: spec.Description,
				Required:    spec.Required,
			})
		case commandOptionTypeChannel:
			options = append(options, disgodiscord.ApplicationCommandOptionChannel{
				Name:         spec.Name,
				Description:  spec.Description,
				Required:     spec.Required,
				ChannelTypes: buildDisgoChannelTypes(spec.ChannelTypes),
			})
		case commandOptionTypeRole:
			options = append(options, disgodiscord.ApplicationCommandOptionRole{
				Name:        spec.Name,
				Description: spec.Description,
				Required:    spec.Required,
			})
		default:
			panic("unsupported disgo command option type: " + string(spec.Type))
		}
	}
	return options
}

func buildDisgoSubCommands(specs []commandOptionSpec) []disgodiscord.ApplicationCommandOptionSubCommand {
	options := make([]disgodiscord.ApplicationCommandOptionSubCommand, 0, len(specs))
	for _, spec := range specs {
		if spec.Type != commandOptionTypeSubCommand {
			panic("subcommand group contains non-subcommand option: " + string(spec.Type))
		}
		options = append(options, disgodiscord.ApplicationCommandOptionSubCommand{
			Name:        spec.Name,
			Description: spec.Description,
			Options:     buildDisgoCommandOptions(spec.Options),
		})
	}
	return options
}

func buildDisgoStringChoices(specs []commandOptionChoiceSpec) []disgodiscord.ApplicationCommandOptionChoiceString {
	choices := make([]disgodiscord.ApplicationCommandOptionChoiceString, 0, len(specs))
	for _, spec := range specs {
		choices = append(choices, disgodiscord.ApplicationCommandOptionChoiceString{
			Name:  spec.Name,
			Value: spec.Value,
		})
	}
	return choices
}

func buildDisgoChannelTypes(specs []commandChannelType) []disgodiscord.ChannelType {
	channelTypes := make([]disgodiscord.ChannelType, 0, len(specs))
	for _, spec := range specs {
		channelTypes = append(channelTypes, disgoChannelType(spec))
	}
	return channelTypes
}

func disgoChannelType(channelType commandChannelType) disgodiscord.ChannelType {
	switch channelType {
	case commandChannelTypeGuildText:
		return disgodiscord.ChannelTypeGuildText
	default:
		panic("unsupported disgo channel type: " + string(channelType))
	}
}
