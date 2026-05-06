package bot

import "fmt"

type commandApplicationCommandData = legacyApplicationCommandData
type commandInteractionOption = legacyApplicationCommandDataOption
type commandResolvedUser = legacyUser
type commandResolvedMember = legacyMember
type commandInteractionResponseType string

const (
	commandInteractionResponseCreateMessage   commandInteractionResponseType = "create_message"
	commandInteractionResponseDeferredMessage commandInteractionResponseType = "deferred_message"
)

type commandInteractionHandle struct {
	source          *legacyInteractionCreate
	inner           *legacyInteraction
	commandData     *legacyApplicationCommandData
	contextOverride *poolBotInteractionContext
	respondSpecFn   func(spec commandMessageSpec, responseType commandInteractionResponseType) error
	followupSpecFn  func(spec commandMessageSpec) error
	selfUserID      string
	guildID         string
	channelID       string
}

func newCommandInteractionHandleWithIdentity(i *legacyInteractionCreate, selfUserID string) commandInteractionHandle {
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

func (b *Bot) onInteractionCreate(s *legacySession, i *legacyInteractionCreate) {
	if i == nil {
		return
	}
	interactionType := legacyInteractionType(0)
	if i.Interaction != nil {
		interactionType = i.Type
	}
	if interactionType != legacyInteractionApplicationCommand {
		return
	}

	b.handleApplicationCommandInteractionHandle(newCommandInteractionHandleWithIdentity(i, b.resolvedSessionBotUserID(s)))
}

func (h commandInteractionHandle) applicationCommandData() (legacyApplicationCommandData, error) {
	if h.commandData != nil {
		return *h.commandData, nil
	}
	if h.source != nil {
		return h.source.ApplicationCommandData(), nil
	}
	if h.inner == nil {
		return legacyApplicationCommandData{}, fmt.Errorf("interaction is nil")
	}
	data, ok := h.inner.Data.(legacyApplicationCommandData)
	if !ok {
		return legacyApplicationCommandData{}, fmt.Errorf("interaction command data is unavailable")
	}
	return data, nil
}

func (s commandMessageSpec) legacyInteractionResponse(responseType any) *legacyInteractionResponse {
	return &legacyInteractionResponse{
		Type: resolveLegacyInteractionResponseType(responseType),
		Data: &legacyInteractionResponseData{
			Embeds: s.legacyEmbeds(),
			Flags:  s.legacyFlags(),
		},
	}
}

func (s commandMessageSpec) legacyWebhookParams() *legacyWebhookParams {
	return &legacyWebhookParams{
		Embeds: s.legacyEmbeds(),
		Flags:  s.legacyFlags(),
	}
}

func (s commandMessageSpec) legacyEmbeds() []*legacyMessageEmbed {
	if len(s.Embeds) == 0 {
		return nil
	}
	embeds := make([]*legacyMessageEmbed, 0, len(s.Embeds))
	for _, embed := range s.Embeds {
		embeds = append(embeds, &legacyMessageEmbed{
			Title:       embed.Title,
			Description: embed.Description,
			Color:       embed.Color,
		})
	}
	return embeds
}

func (s commandMessageSpec) legacyFlags() legacyMessageFlags {
	if s.Ephemeral {
		return legacyMessageFlagEphemeral
	}
	return 0
}

func resolveLegacyInteractionResponseType(responseType any) legacyInteractionResponseType {
	switch typed := responseType.(type) {
	case commandInteractionResponseType:
		return typed.legacy()
	case legacyInteractionResponseType:
		return typed
	default:
		return legacyInteractionResponseCreateMessageWithSource
	}
}

func (t commandInteractionResponseType) legacy() legacyInteractionResponseType {
	switch t {
	case commandInteractionResponseCreateMessage:
		return legacyInteractionResponseCreateMessageWithSource
	case commandInteractionResponseDeferredMessage:
		return legacyInteractionResponseDeferredMessageWithSource
	default:
		return legacyInteractionResponseCreateMessageWithSource
	}
}
