package bot

import (
	"fmt"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	"github.com/disgoorg/snowflake/v2"
)

func newDisgoComponentInteractionHandle(event *disgoevents.ComponentInteractionCreate) commandInteractionHandle {
	if event == nil {
		return commandInteractionHandle{}
	}
	handle := commandInteractionHandle{}
	if event.GenericEvent != nil && event.Client() != nil && event.Client().Caches != nil {
		if selfUser, ok := event.Client().Caches.SelfUser(); ok {
			handle.selfUserID = selfUser.ID.String()
		}
	}
	if guildID := event.GuildID(); guildID != nil {
		handle.guildID = guildID.String()
	}
	handle.channelID = event.Channel().ID().String()
	handle.inner = &discordInteraction{
		ID:            event.ID().String(),
		ApplicationID: event.ApplicationID().String(),
		Type:          discordInteractionMessageComponent,
		GuildID:       handle.guildID,
		ChannelID:     handle.channelID,
		Token:         event.Token(),
		User:          newDiscordUserFromDisgoUser(event.User()),
	}
	if member := event.Member(); member != nil {
		handle.inner.Member = newDiscordMemberFromDisgo(member.Member)
		handle.inner.Member.Permissions = int64(member.Permissions)
	}
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		switch responseType {
		case commandInteractionResponseDeferredUpdateMessage:
			return event.DeferUpdateMessage()
		case commandInteractionResponseUpdateMessage:
			return event.UpdateMessage(spec.disgoMessageUpdate())
		default:
			return event.CreateMessage(spec.disgoMessageCreate())
		}
	}
	handle.respondModalSpecFn = func(spec discordModalSpec) error { return event.Modal(spec.disgoModalCreate()) }
	handle.updateOriginalResponseFn = func(spec discordMessageSpec) (*discordMessage, error) {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return nil, fmt.Errorf("disgo original response updater is unavailable")
		}
		message, err := event.Client().Rest.UpdateInteractionResponse(event.ApplicationID(), event.Token(), spec.disgoMessageUpdate())
		if err != nil {
			return nil, err
		}
		converted := newDiscordMessageFromDisgo(*message)
		return converted, nil
	}
	handle.deleteOriginalResponseFn = func() error {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return fmt.Errorf("disgo original response deleter is unavailable")
		}
		return event.Client().Rest.DeleteInteractionResponse(event.ApplicationID(), event.Token())
	}
	return handle
}

func newDisgoModalSubmitInteractionHandle(event *disgoevents.ModalSubmitInteractionCreate) commandInteractionHandle {
	if event == nil {
		return commandInteractionHandle{}
	}
	handle := commandInteractionHandle{}
	if event.GenericEvent != nil && event.Client() != nil && event.Client().Caches != nil {
		if selfUser, ok := event.Client().Caches.SelfUser(); ok {
			handle.selfUserID = selfUser.ID.String()
		}
	}
	if guildID := event.GuildID(); guildID != nil {
		handle.guildID = guildID.String()
	}
	if channel := event.Channel(); channel.MessageChannel != nil {
		handle.channelID = channel.ID().String()
	}
	handle.inner = &discordInteraction{
		ID:            event.ID().String(),
		ApplicationID: event.ApplicationID().String(),
		Type:          discordInteractionModalSubmit,
		GuildID:       handle.guildID,
		ChannelID:     handle.channelID,
		Token:         event.Token(),
		User:          newDiscordUserFromDisgoUser(event.User()),
	}
	if member := event.Member(); member != nil {
		handle.inner.Member = newDiscordMemberFromDisgo(member.Member)
		handle.inner.Member.Permissions = int64(member.Permissions)
	}
	deferredOriginalPending := false
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		switch responseType {
		case commandInteractionResponseDeferredMessage:
			if err := event.DeferCreateMessage(spec.Ephemeral); err != nil {
				return err
			}
			deferredOriginalPending = true
			return nil
		case commandInteractionResponseDeferredUpdateMessage:
			return event.DeferUpdateMessage()
		case commandInteractionResponseUpdateMessage:
			return event.UpdateMessage(spec.disgoMessageUpdate())
		default:
			return event.CreateMessage(spec.disgoMessageCreate())
		}
	}
	handle.followupSpecFn = func(spec commandMessageSpec) (*discordMessage, error) {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return nil, fmt.Errorf("disgo followup sender is unavailable")
		}
		message, err := event.Client().Rest.CreateFollowupMessage(event.ApplicationID(), event.Token(), spec.disgoMessageCreate())
		if err != nil {
			return nil, err
		}
		converted := newDiscordMessageFromDisgo(*message)
		if deferredOriginalPending {
			converted.InteractionOriginal = true
			deferredOriginalPending = false
		}
		return converted, nil
	}
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return nil, fmt.Errorf("disgo followup sender is unavailable")
		}
		message, err := event.Client().Rest.CreateFollowupMessage(event.ApplicationID(), event.Token(), spec.disgoMessageCreate())
		if err != nil {
			return nil, err
		}
		converted := newDiscordMessageFromDisgo(*message)
		if deferredOriginalPending {
			converted.InteractionOriginal = true
			deferredOriginalPending = false
		}
		return converted, nil
	}
	handle.updateOriginalResponseFn = func(spec discordMessageSpec) (*discordMessage, error) {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return nil, fmt.Errorf("disgo original response updater is unavailable")
		}
		message, err := event.Client().Rest.UpdateInteractionResponse(event.ApplicationID(), event.Token(), spec.disgoMessageUpdate())
		if err != nil {
			return nil, err
		}
		converted := newDiscordMessageFromDisgo(*message)
		return converted, nil
	}
	handle.deleteFollowupFn = func(messageID string) error {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return fmt.Errorf("disgo followup deleter is unavailable")
		}
		parsedMessageID, parseErr := snowflake.Parse(messageID)
		if parseErr == nil && parsedMessageID != 0 {
			return event.Client().Rest.DeleteFollowupMessage(event.ApplicationID(), event.Token(), parsedMessageID)
		}
		return fmt.Errorf("invalid disgo followup message id %q", messageID)
	}
	handle.deleteOriginalResponseFn = func() error {
		if event.GenericEvent == nil || event.Client() == nil || event.Client().Rest == nil {
			return fmt.Errorf("disgo original response deleter is unavailable")
		}
		return event.Client().Rest.DeleteInteractionResponse(event.ApplicationID(), event.Token())
	}
	return handle
}

func musicPanelComponentDataFromDisgo(event *disgoevents.ComponentInteractionCreate) musicPanelComponentData {
	if event == nil {
		return musicPanelComponentData{}
	}
	data := musicPanelComponentData{CustomID: event.Data.CustomID(), MessageID: event.Message.ID.String()}
	if selectData, ok := event.Data.(disgodiscord.StringSelectMenuInteractionData); ok {
		data.Values = append([]string(nil), selectData.Values...)
	}
	return data
}

func musicPanelModalDataFromDisgo(event *disgoevents.ModalSubmitInteractionCreate) musicPanelModalData {
	if event == nil {
		return musicPanelModalData{}
	}
	values := map[string]string{}
	for _, row := range event.Data.Components {
		switch component := row.(type) {
		case disgodiscord.LabelComponent:
			if input, ok := component.Component.(disgodiscord.TextInputComponent); ok {
				values[input.CustomID] = input.Value
			}
		case disgodiscord.ActionRowComponent:
			for _, nested := range component.Components {
				if input, ok := nested.(disgodiscord.TextInputComponent); ok {
					values[input.CustomID] = input.Value
				}
			}
		}
	}
	messageID := ""
	if event.Message != nil {
		messageID = event.Message.ID.String()
	}
	return musicPanelModalData{CustomID: event.Data.CustomID, Values: values, MessageID: messageID}
}
