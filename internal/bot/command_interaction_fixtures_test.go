package bot

func newCommandInteractionHandleWithIdentity(i *discordInteractionCreate, selfUserID string) commandInteractionHandle {
	if i == nil {
		return commandInteractionHandle{}
	}
	inner := i.Interaction
	guildID := i.GuildID
	channelID := i.ChannelID
	if inner != nil {
		if guildID == "" {
			guildID = inner.GuildID
		}
		if channelID == "" {
			channelID = inner.ChannelID
		}
	}
	return commandInteractionHandle{
		source:     i,
		inner:      inner,
		selfUserID: selfUserID,
		guildID:    guildID,
		channelID:  channelID,
	}
}

func (s commandMessageSpec) discordInteractionResponse(responseType any) *discordInteractionResponse {
	return &discordInteractionResponse{
		Type: resolveDiscordInteractionResponseType(responseType),
		Data: &discordInteractionResponseData{
			Embeds: s.discordEmbeds(),
			Flags:  s.discordFlags(),
		},
	}
}

func resolveDiscordInteractionResponseType(responseType any) discordInteractionResponseType {
	switch typed := responseType.(type) {
	case commandInteractionResponseType:
		return typed.discord()
	case discordInteractionResponseType:
		return typed
	default:
		return discordInteractionResponseCreateMessageWithSource
	}
}

func (t commandInteractionResponseType) discord() discordInteractionResponseType {
	switch t {
	case commandInteractionResponseCreateMessage:
		return discordInteractionResponseCreateMessageWithSource
	case commandInteractionResponseDeferredMessage:
		return discordInteractionResponseDeferredMessageWithSource
	case commandInteractionResponseDeferredUpdateMessage:
		return discordInteractionResponseDeferredUpdateMessage
	case commandInteractionResponseUpdateMessage:
		return discordInteractionResponseUpdateMessage
	case commandInteractionResponseModal:
		return discordInteractionResponseModal
	default:
		return discordInteractionResponseCreateMessageWithSource
	}
}
