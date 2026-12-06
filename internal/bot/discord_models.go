package bot

import (
	"fmt"
	"time"
)

type discordInteractionType int
type discordInteractionResponseType int
type discordMessageFlags int
type discordChannelType int

const (
	discordInteractionApplicationCommand                discordInteractionType         = 2
	discordInteractionMessageComponent                  discordInteractionType         = 3
	discordInteractionModalSubmit                       discordInteractionType         = 5
	discordInteractionResponseCreateMessageWithSource   discordInteractionResponseType = 4
	discordInteractionResponseDeferredMessageWithSource discordInteractionResponseType = 5
	discordInteractionResponseDeferredUpdateMessage     discordInteractionResponseType = 6
	discordInteractionResponseUpdateMessage             discordInteractionResponseType = 7
	discordInteractionResponseModal                     discordInteractionResponseType = 9
	discordMessageFlagEphemeral                         discordMessageFlags            = 1 << 6
)

const (
	discordChannelTypeUnknown           discordChannelType = -1
	discordChannelTypeGuildText         discordChannelType = 0
	discordChannelTypeDM                discordChannelType = 1
	discordChannelTypeGuildVoice        discordChannelType = 2
	discordChannelTypeGuildPublicThread discordChannelType = 11
	discordChannelTypeGuildStageVoice   discordChannelType = 13
)

const (
	discordLogDebug         = 1
	discordLogInformational = 2
	discordLogWarning       = 3
	discordLogError         = 4
)

const discordMessageTypeDefault = 0

var errDiscordStateNotFound = fmt.Errorf("state cache entry not found")

func newDiscordState() *discordState { return &discordState{} }

type discordState struct {
	User     *discordUser
	Guilds   []*discordGuild
	Channels []*discordChannel
	Ready    discordReady
}

func (s *discordState) Guild(guildID string) (*discordGuild, error) {
	if s == nil {
		return nil, errDiscordStateNotFound
	}
	for _, guild := range s.Guilds {
		if guild != nil && guild.ID == guildID {
			return guild, nil
		}
	}
	return nil, errDiscordStateNotFound
}

func (s *discordState) Member(guildID, userID string) (*discordMember, error) {
	guild, err := s.Guild(guildID)
	if err != nil {
		return nil, err
	}
	for _, member := range guild.Members {
		if member != nil && member.User != nil && member.User.ID == userID {
			return member, nil
		}
	}
	return nil, errDiscordStateNotFound
}

func (s *discordState) MemberAdd(member *discordMember) error {
	if s == nil || member == nil || member.User == nil {
		return errDiscordStateNotFound
	}
	guild, err := s.Guild(member.GuildID)
	if err != nil {
		guild = &discordGuild{ID: member.GuildID}
		if addErr := s.GuildAdd(guild); addErr != nil {
			return addErr
		}
	}
	for index, existing := range guild.Members {
		if existing != nil && existing.User != nil && existing.User.ID == member.User.ID {
			guild.Members[index] = member
			return nil
		}
	}
	guild.Members = append(guild.Members, member)
	return nil
}

func (s *discordState) GuildAdd(guild *discordGuild) error {
	if s == nil || guild == nil {
		return errDiscordStateNotFound
	}
	for index, existing := range s.Guilds {
		if existing != nil && existing.ID == guild.ID {
			if len(guild.Members) == 0 {
				guild.Members = existing.Members
			}
			if len(guild.Roles) == 0 {
				guild.Roles = existing.Roles
			}
			if len(guild.Channels) == 0 {
				guild.Channels = existing.Channels
			}
			if guild.OwnerID == "" {
				guild.OwnerID = existing.OwnerID
			}
			if guild.Name == "" {
				guild.Name = existing.Name
			}
			s.Guilds[index] = guild
			return nil
		}
	}
	s.Guilds = append(s.Guilds, guild)
	return nil
}

func (s *discordState) Role(guildID, roleID string) (*discordRole, error) {
	guild, err := s.Guild(guildID)
	if err != nil {
		return nil, err
	}
	for _, role := range guild.Roles {
		if role != nil && role.ID == roleID {
			return role, nil
		}
	}
	return nil, errDiscordStateNotFound
}

func (s *discordState) Channel(channelID string) (*discordChannel, error) {
	if s == nil {
		return nil, errDiscordStateNotFound
	}
	for _, channel := range s.Channels {
		if channel != nil && channel.ID == channelID {
			return channel, nil
		}
	}
	for _, guild := range s.Guilds {
		if guild == nil {
			continue
		}
		for _, channel := range guild.Channels {
			if channel != nil && channel.ID == channelID {
				return channel, nil
			}
		}
	}
	return nil, errDiscordStateNotFound
}

func (s *discordState) UserChannelPermissions(userID, channelID string) (int64, error) {
	channel, err := s.Channel(channelID)
	if err != nil {
		return 0, err
	}
	guild, err := s.Guild(channel.GuildID)
	if err != nil {
		return 0, err
	}
	if guild.OwnerID == userID {
		return discordPermissionAdministrator, nil
	}
	rolesByID := make(map[string]*discordRole, len(guild.Roles))
	for _, role := range guild.Roles {
		if role != nil {
			rolesByID[role.ID] = role
		}
	}
	var permissions int64
	if everyone := rolesByID[guild.ID]; everyone != nil {
		permissions |= everyone.Permissions
	}
	for _, member := range guild.Members {
		if member == nil || member.User == nil || member.User.ID != userID {
			continue
		}
		for _, roleID := range member.Roles {
			if role := rolesByID[roleID]; role != nil {
				permissions |= role.Permissions
			}
		}
		return permissions, nil
	}
	return permissions, nil
}

type discordGuild struct {
	ID          string               `json:"id"`
	Name        string               `json:"name"`
	Unavailable bool                 `json:"unavailable"`
	OwnerID     string               `json:"owner_id"`
	Roles       []*discordRole       `json:"roles"`
	Members     []*discordMember     `json:"members"`
	VoiceStates []*discordVoiceState `json:"voice_states"`
	Channels    []*discordChannel    `json:"channels"`
}

// Guild is the SDK-neutral boundary model for a Discord guild.
type Guild = discordGuild

type discordInteraction struct {
	ID            string                 `json:"id"`
	AppID         string                 `json:"app_id"`
	ApplicationID string                 `json:"application_id"`
	Type          discordInteractionType `json:"type"`
	Data          any                    `json:"data"`
	GuildID       string                 `json:"guild_id"`
	ChannelID     string                 `json:"channel_id"`
	Member        *discordMember         `json:"member"`
	User          *discordUser           `json:"user"`
	Token         string                 `json:"token"`
}

// Interaction is the SDK-neutral boundary model for a Discord interaction.
type Interaction = discordInteraction

type discordInteractionCreate struct {
	*Interaction
}

func (i *discordInteractionCreate) ApplicationCommandData() discordApplicationCommandData {
	if i == nil || i.Interaction == nil {
		return discordApplicationCommandData{}
	}
	if data, ok := i.Data.(discordApplicationCommandData); ok {
		return data
	}
	if data, ok := i.Data.(*discordApplicationCommandData); ok && data != nil {
		return *data
	}
	return discordApplicationCommandData{}
}

type discordInteractionResponse struct {
	Type discordInteractionResponseType  `json:"type"`
	Data *discordInteractionResponseData `json:"data,omitempty"`
}

type discordInteractionResponseData struct {
	Content string                 `json:"content,omitempty"`
	Embeds  []*discordMessageEmbed `json:"embeds,omitempty"`
	Flags   discordMessageFlags    `json:"flags,omitempty"`
}

type discordMember struct {
	GuildID     string       `json:"guild_id"`
	User        *discordUser `json:"user"`
	Nick        string       `json:"nick"`
	Roles       []string     `json:"roles"`
	Permissions int64        `json:"permissions,string,omitempty"`
	Deaf        bool         `json:"deaf"`
	Mute        bool         `json:"mute"`
	Pending     bool         `json:"pending"`
	Flags       int          `json:"flags"`
	JoinedAt    time.Time    `json:"joined_at"`
}

type discordMessage struct {
	ID                  string                      `json:"id"`
	GuildID             string                      `json:"guild_id"`
	ChannelID           string                      `json:"channel_id"`
	Content             string                      `json:"content"`
	Author              *discordUser                `json:"author"`
	Member              *discordMember              `json:"member"`
	Type                int                         `json:"type"`
	WebhookID           string                      `json:"webhook_id"`
	Mentions            []*discordUser              `json:"mentions"`
	MentionRoles        []string                    `json:"mention_roles"`
	MentionChannels     []*discordChannel           `json:"mention_channels"`
	Attachments         []*discordMessageAttachment `json:"attachments"`
	Embeds              []*discordMessageEmbed      `json:"embeds"`
	StickerItems        []*discordStickerItem       `json:"sticker_items"`
	Timestamp           time.Time                   `json:"timestamp"`
	InteractionOriginal bool                        `json:"-"`
}

// Message is the SDK-neutral boundary model for a Discord message.
type Message = discordMessage

type discordMessageCreate struct {
	*Message
}

type discordMessageEmbed struct {
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	Color       int    `json:"color,omitempty"`
}

type discordRole struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Color       int    `json:"color"`
	Position    int    `json:"position"`
	Permissions int64  `json:"permissions,string,omitempty"`
	Managed     bool   `json:"managed"`
}

type discordUser struct {
	ID       string `json:"id"`
	Username string `json:"username"`
	Bot      bool   `json:"bot"`
}

type discordVoiceState struct {
	GuildID   string         `json:"guild_id"`
	ChannelID string         `json:"channel_id"`
	UserID    string         `json:"user_id"`
	SessionID string         `json:"session_id"`
	Member    *discordMember `json:"member"`
	Deaf      bool           `json:"deaf"`
	Mute      bool           `json:"mute"`
}

// VoiceState is the SDK-neutral boundary model for a Discord voice state.
type VoiceState = discordVoiceState

type discordWebhookParams struct {
	Content string                 `json:"content,omitempty"`
	Embeds  []*discordMessageEmbed `json:"embeds,omitempty"`
	Flags   discordMessageFlags    `json:"flags,omitempty"`
}

type discordApplicationCommandData struct {
	ID       string                                            `json:"id"`
	Name     string                                            `json:"name"`
	Options  []*discordApplicationCommandDataOption            `json:"options"`
	Resolved *discordApplicationCommandInteractionDataResolved `json:"resolved"`
}

type discordApplicationCommandInteractionDataResolved struct {
	Users    map[string]*discordUser            `json:"users"`
	Members  map[string]*discordMember          `json:"members"`
	Channels map[string]*commandResolvedChannel `json:"channels"`
}

type discordApplicationCommandDataOption struct {
	Type    discordApplicationCommandOptionType    `json:"type"`
	Name    string                                 `json:"name"`
	Value   any                                    `json:"value"`
	Options []*discordApplicationCommandDataOption `json:"options"`
}

type discordChannel struct {
	GuildID string             `json:"guild_id"`
	ID      string             `json:"id"`
	Name    string             `json:"name"`
	Type    discordChannelType `json:"type"`
}

func (c *discordChannel) Mention() string {
	if c == nil || c.ID == "" {
		return ""
	}
	return "<#" + c.ID + ">"
}

func (c *discordChannel) IsThread() bool {
	if c == nil {
		return false
	}
	return c.Type == 10 || c.Type == 11 || c.Type == 12
}

type discordReady struct {
	User   *discordUser    `json:"user"`
	Guilds []*discordGuild `json:"guilds"`
}

type discordResumed struct {
	Trace []string `json:"trace"`
}

type discordVoiceStateUpdate struct {
	*VoiceState
	BeforeUpdate *discordVoiceState `json:"before_update"`
}

type discordVoiceServerUpdate struct {
	GuildID  string `json:"guild_id"`
	Token    string `json:"token"`
	Endpoint string `json:"endpoint"`
}

type discordGuildCreate struct {
	*Guild
}

type discordMessageAttachment struct {
	ID       string `json:"id"`
	Filename string `json:"filename"`
}

type discordStickerItem struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type discordApplicationCommandOptionType int

const (
	discordApplicationCommandOptionSubCommand      discordApplicationCommandOptionType = 1
	discordApplicationCommandOptionSubCommandGroup discordApplicationCommandOptionType = 2
	discordApplicationCommandOptionString          discordApplicationCommandOptionType = 3
	discordApplicationCommandOptionUser            discordApplicationCommandOptionType = 6
	discordApplicationCommandOptionChannel         discordApplicationCommandOptionType = 7
	discordApplicationCommandOptionRole            discordApplicationCommandOptionType = 8
)

type discordApplicationCommand struct {
	ID          string                             `json:"id"`
	Name        string                             `json:"name"`
	Description string                             `json:"description"`
	Options     []*discordApplicationCommandOption `json:"options"`
}

type discordApplicationCommandOption struct {
	Type         discordApplicationCommandOptionType      `json:"type"`
	Name         string                                   `json:"name"`
	Description  string                                   `json:"description"`
	Required     bool                                     `json:"required"`
	Choices      []*discordApplicationCommandOptionChoice `json:"choices"`
	ChannelTypes []discordChannelType                     `json:"channel_types"`
	Options      []*discordApplicationCommandOption       `json:"options"`
}

type discordApplicationCommandOptionChoice struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

var commands = buildDiscordApplicationCommands(commandDefinitions)

func buildDiscordApplicationCommands(specs []commandSpec) []*discordApplicationCommand {
	commands := make([]*discordApplicationCommand, 0, len(specs))
	for _, spec := range specs {
		commands = append(commands, &discordApplicationCommand{Name: spec.Name, Description: spec.Description, Options: buildDiscordCommandOptions(spec.Options)})
	}
	return commands
}

func buildDiscordCommandOptions(specs []commandOptionSpec) []*discordApplicationCommandOption {
	options := make([]*discordApplicationCommandOption, 0, len(specs))
	for _, spec := range specs {
		options = append(options, &discordApplicationCommandOption{Type: discordCommandOptionType(spec.Type), Name: spec.Name, Description: spec.Description, Required: spec.Required, Choices: buildDiscordOptionChoices(spec.Choices), ChannelTypes: buildDiscordChannelTypes(spec.ChannelTypes), Options: buildDiscordCommandOptions(spec.Options)})
	}
	return options
}

func buildDiscordOptionChoices(specs []commandOptionChoiceSpec) []*discordApplicationCommandOptionChoice {
	choices := make([]*discordApplicationCommandOptionChoice, 0, len(specs))
	for _, spec := range specs {
		choices = append(choices, &discordApplicationCommandOptionChoice{Name: spec.Name, Value: spec.Value})
	}
	return choices
}

func buildDiscordChannelTypes(specs []commandChannelType) []discordChannelType {
	channelTypes := make([]discordChannelType, 0, len(specs))
	for _, spec := range specs {
		switch spec {
		case commandChannelTypeGuildText:
			channelTypes = append(channelTypes, discordChannelTypeGuildText)
		default:
			panic("unsupported discord channel type: " + string(spec))
		}
	}
	return channelTypes
}

func discordCommandOptionType(optionType commandOptionType) discordApplicationCommandOptionType {
	switch optionType {
	case commandOptionTypeSubCommand:
		return discordApplicationCommandOptionSubCommand
	case commandOptionTypeSubCommandGroup:
		return discordApplicationCommandOptionSubCommandGroup
	case commandOptionTypeString:
		return discordApplicationCommandOptionString
	case commandOptionTypeUser:
		return discordApplicationCommandOptionUser
	case commandOptionTypeChannel:
		return discordApplicationCommandOptionChannel
	case commandOptionTypeRole:
		return discordApplicationCommandOptionRole
	default:
		panic("unsupported discord command option type: " + string(optionType))
	}
}

type discordVoiceConnection struct {
	GuildID      string
	ChannelID    string
	OpusSend     chan []byte
	Ready        bool
	SpeakingFn   func(bool) error
	DisconnectFn func() error
}

func (v *discordVoiceConnection) Speaking(state bool) error {
	if v != nil && v.SpeakingFn != nil {
		return v.SpeakingFn(state)
	}
	return nil
}

func (v *discordVoiceConnection) Disconnect() error {
	if v != nil && v.DisconnectFn != nil {
		return v.DisconnectFn()
	}
	return nil
}
