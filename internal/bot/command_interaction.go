package bot

import "fmt"

type commandInteractionOptionType int

type commandApplicationCommandData struct {
	ID       string
	Name     string
	Options  []*commandInteractionOption
	Resolved *commandApplicationCommandResolvedData
}

type commandApplicationCommandResolvedData struct {
	Users    map[string]*commandResolvedUser
	Members  map[string]*commandResolvedMember
	Channels map[string]*commandResolvedChannel
}

type commandResolvedChannel struct {
	ID                string
	GuildID           string
	Type              discordChannelType
	MemberPermissions int64
	AppPermissions    int64
}

type commandInteractionOption struct {
	Type    commandInteractionOptionType
	Name    string
	Value   any
	Options []*commandInteractionOption
}

type commandResolvedUser = discordUser
type commandResolvedMember = discordMember
type commandInteractionResponseType string

const (
	commandInteractionResponseCreateMessage         commandInteractionResponseType = "create_message"
	commandInteractionResponseDeferredMessage       commandInteractionResponseType = "deferred_message"
	commandInteractionResponseDeferredUpdateMessage commandInteractionResponseType = "deferred_update_message"
	commandInteractionResponseUpdateMessage         commandInteractionResponseType = "update_message"
	commandInteractionResponseModal                 commandInteractionResponseType = "modal"
)

type commandInteractionHandle struct {
	source                   *discordInteractionCreate
	inner                    *discordInteraction
	commandData              *commandApplicationCommandData
	contextOverride          *poolBotInteractionContext
	respondSpecFn            func(spec commandMessageSpec, responseType commandInteractionResponseType) error
	respondMessageSpecFn     func(spec discordMessageSpec, responseType commandInteractionResponseType) error
	respondModalSpecFn       func(spec discordModalSpec) error
	followupSpecFn           func(spec commandMessageSpec) (*discordMessage, error)
	followupDiscordSpecFn    func(spec discordMessageSpec) (*discordMessage, error)
	updateOriginalResponseFn func(spec discordMessageSpec) (*discordMessage, error)
	deleteFollowupFn         func(messageID string) error
	deleteOriginalResponseFn func() error
	selfUserID               string
	guildID                  string
	channelID                string
}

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

func (b *Bot) onInteractionCreate(i *discordInteractionCreate) {
	if i == nil {
		return
	}
	interactionType := discordInteractionType(0)
	if i.Interaction != nil {
		interactionType = i.Type
	}
	if interactionType == discordInteractionApplicationCommand {
		b.handleApplicationCommandInteractionHandle(newCommandInteractionHandleWithIdentity(i, b.resolvedBotUserID()))
		return
	}
}

func (h commandInteractionHandle) applicationCommandData() (commandApplicationCommandData, error) {
	if h.commandData != nil {
		return *h.commandData, nil
	}
	if h.source != nil {
		return newCommandApplicationCommandDataFromDiscord(h.source.ApplicationCommandData()), nil
	}
	if h.inner == nil {
		return commandApplicationCommandData{}, fmt.Errorf("interaction is nil")
	}
	switch data := h.inner.Data.(type) {
	case commandApplicationCommandData:
		return data, nil
	case *commandApplicationCommandData:
		if data != nil {
			return *data, nil
		}
	case discordApplicationCommandData:
		return newCommandApplicationCommandDataFromDiscord(data), nil
	case *discordApplicationCommandData:
		if data != nil {
			return newCommandApplicationCommandDataFromDiscord(*data), nil
		}
	}
	return commandApplicationCommandData{}, fmt.Errorf("interaction command data is unavailable")
}

func newCommandApplicationCommandDataFromDiscord(data discordApplicationCommandData) commandApplicationCommandData {
	return commandApplicationCommandData{
		ID:       data.ID,
		Name:     data.Name,
		Options:  newCommandInteractionOptionsFromDiscord(data.Options),
		Resolved: newCommandApplicationCommandResolvedDataFromDiscord(data.Resolved),
	}
}

func newCommandApplicationCommandResolvedDataFromDiscord(resolved *discordApplicationCommandInteractionDataResolved) *commandApplicationCommandResolvedData {
	if resolved == nil {
		return nil
	}
	return &commandApplicationCommandResolvedData{
		Users:    resolved.Users,
		Members:  resolved.Members,
		Channels: resolved.Channels,
	}
}

func newCommandInteractionOptionsFromDiscord(options []*discordApplicationCommandDataOption) []*commandInteractionOption {
	if len(options) == 0 {
		return nil
	}
	converted := make([]*commandInteractionOption, 0, len(options))
	for _, option := range options {
		if option == nil {
			continue
		}
		converted = append(converted, &commandInteractionOption{
			Type:    commandInteractionOptionType(option.Type),
			Name:    option.Name,
			Value:   option.Value,
			Options: newCommandInteractionOptionsFromDiscord(option.Options),
		})
	}
	return converted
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

func (s commandMessageSpec) discordWebhookParams() *discordWebhookParams {
	return &discordWebhookParams{
		Embeds: s.discordEmbeds(),
		Flags:  s.discordFlags(),
	}
}

func (s commandMessageSpec) discordEmbeds() []*discordMessageEmbed {
	if len(s.Embeds) == 0 {
		return nil
	}
	embeds := make([]*discordMessageEmbed, 0, len(s.Embeds))
	for _, embed := range s.Embeds {
		embeds = append(embeds, &discordMessageEmbed{
			Title:       embed.Title,
			Description: embed.Description,
			Color:       embed.Color,
		})
	}
	return embeds
}

func (s commandMessageSpec) discordFlags() discordMessageFlags {
	if s.Ephemeral {
		return discordMessageFlagEphemeral
	}
	return 0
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

func (h commandInteractionHandle) respondDiscordMessageSpec(spec discordMessageSpec, responseType commandInteractionResponseType) error {
	if h.respondMessageSpecFn != nil {
		return h.respondMessageSpecFn(spec, responseType)
	}
	if h.respondSpecFn != nil {
		return h.respondSpecFn(commandMessageSpec{Embeds: commandEmbedsFromDiscordEmbeds(spec.Embeds), Ephemeral: spec.Ephemeral}, responseType)
	}
	return fmt.Errorf("interaction responder is unavailable")
}

func (h commandInteractionHandle) respondDiscordModalSpec(spec discordModalSpec) error {
	if h.respondModalSpecFn != nil {
		return h.respondModalSpecFn(spec)
	}
	return fmt.Errorf("interaction modal responder is unavailable")
}

func (h commandInteractionHandle) deleteFollowup(messageID string) error {
	if h.deleteFollowupFn == nil {
		return fmt.Errorf("interaction followup deleter is unavailable")
	}
	return h.deleteFollowupFn(messageID)
}

func (h commandInteractionHandle) deleteOriginalResponse() error {
	if h.deleteOriginalResponseFn == nil {
		return fmt.Errorf("interaction original response deleter is unavailable")
	}
	return h.deleteOriginalResponseFn()
}

func (h commandInteractionHandle) updateOriginalResponse(spec discordMessageSpec) (*discordMessage, error) {
	if h.updateOriginalResponseFn == nil {
		return nil, fmt.Errorf("interaction original response updater is unavailable")
	}
	return h.updateOriginalResponseFn(spec)
}

func commandEmbedsFromDiscordEmbeds(embeds []discordEmbedSpec) []commandEmbedSpec {
	if len(embeds) == 0 {
		return nil
	}
	converted := make([]commandEmbedSpec, 0, len(embeds))
	for _, embed := range embeds {
		converted = append(converted, commandEmbedSpec{
			Title:       embed.Title,
			Description: embed.Description,
			Color:       embed.Color,
		})
	}
	return converted
}
