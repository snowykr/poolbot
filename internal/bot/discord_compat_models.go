package bot

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type legacyInteractionType int
type legacyInteractionResponseType int
type legacyMessageFlags int
type legacyChannelType int

const (
	legacyInteractionApplicationCommand                legacyInteractionType         = 2
	legacyInteractionMessageComponent                  legacyInteractionType         = 3
	legacyInteractionResponseCreateMessageWithSource   legacyInteractionResponseType = 4
	legacyInteractionResponseDeferredMessageWithSource legacyInteractionResponseType = 5
	legacyMessageFlagEphemeral                         legacyMessageFlags            = 1 << 6
)

const (
	legacyPermissionAdministrator  int64 = 1 << 3
	legacyPermissionManageMessages int64 = 1 << 13
	legacyPermissionManageRoles    int64 = 1 << 28
)

const (
	legacyChannelTypeUnknown           legacyChannelType = -1
	legacyChannelTypeGuildText         legacyChannelType = 0
	legacyChannelTypeDM                legacyChannelType = 1
	legacyChannelTypeGuildVoice        legacyChannelType = 2
	legacyChannelTypeGuildPublicThread legacyChannelType = 11
	legacyChannelTypeGuildStageVoice   legacyChannelType = 13
)

const (
	legacyLogDebug         = 1
	legacyLogInformational = 2
	legacyLogWarning       = 3
	legacyLogError         = 4
)

const (
	legacyErrCodeUnknownGuild       = 10004
	legacyErrCodeUnknownMember      = 10007
	legacyErrCodeUnknownMessage     = 10008
	legacyErrCodeUnknownRole        = 10011
	legacyErrCodeMissingAccess      = 50001
	legacyErrCodeMissingPermissions = 50013
)

const legacyMessageTypeDefault = 0

var (
	errLegacyStateNotFound = fmt.Errorf("state cache entry not found")
	legacyEndpointGuilds   = "https://discord.com/api/v10/guilds/"
)

func newLegacyState() *legacyState { return &legacyState{} }

func newLegacySession(_ string) (*legacySession, error) {
	return &legacySession{State: newLegacyState(), Client: http.DefaultClient}, nil
}

type legacySession struct {
	State       *legacyState
	Client      any
	Ratelimiter any
	User        *legacyUser

	OpenFn                      func() error
	CloseFn                     func() error
	ChannelFn                   func(channelID string) (*legacyChannel, error)
	GuildFn                     func(guildID string) (*legacyGuild, error)
	GuildRolesFn                func(guildID string) ([]*legacyRole, error)
	GuildMemberFn               func(guildID, userID string) (*legacyMember, error)
	GuildMemberRoleAddFn        func(guildID, userID, roleID string) error
	GuildMemberRoleRemoveFn     func(guildID, userID, roleID string) error
	ChannelMessagesFn           func(channelID string, limit int, beforeID, afterID, aroundID string) ([]*legacyMessage, error)
	ChannelMessageDeleteFn      func(channelID, messageID string) error
	ChannelMessagesBulkDeleteFn func(channelID string, messageIDs []string) error
	InteractionRespondFn        func(interaction *legacyInteraction, response *legacyInteractionResponse) error
	FollowupMessageCreateFn     func(interaction *legacyInteraction, wait bool, params *legacyWebhookParams) (*legacyMessage, error)
	ChannelVoiceJoinManualFn    func(guildID, channelID string, mute, deaf bool) error
}

func (s *legacySession) Open() error {
	if s != nil && s.OpenFn != nil {
		return s.OpenFn()
	}
	return nil
}

func (s *legacySession) Close() error {
	if s != nil && s.CloseFn != nil {
		return s.CloseFn()
	}
	return nil
}

func (s *legacySession) Channel(channelID string) (*legacyChannel, error) {
	if s != nil && s.ChannelFn != nil {
		return s.ChannelFn(channelID)
	}
	if s != nil && s.State != nil {
		return s.State.Channel(channelID)
	}
	return nil, errLegacyStateNotFound
}

func (s *legacySession) Guild(guildID string) (*legacyGuild, error) {
	if s != nil && s.GuildFn != nil {
		return s.GuildFn(guildID)
	}
	if s != nil && s.State != nil {
		if guild, err := s.State.Guild(guildID); err == nil {
			return guild, nil
		}
	}
	var guild legacyGuild
	if err := s.doJSON(http.MethodGet, legacyEndpointGuilds+guildID, nil, &guild); err != nil {
		return nil, err
	}
	if s.State != nil {
		_ = s.State.GuildAdd(&guild)
	}
	return &guild, nil
}

func (s *legacySession) GuildRoles(guildID string) ([]*legacyRole, error) {
	if s != nil && s.GuildRolesFn != nil {
		return s.GuildRolesFn(guildID)
	}
	if s != nil && s.State != nil {
		if guild, err := s.State.Guild(guildID); err == nil && len(guild.Roles) > 0 {
			return guild.Roles, nil
		}
	}
	var roles []*legacyRole
	if err := s.doJSON(http.MethodGet, legacyEndpointGuilds+guildID+"/roles", nil, &roles); err != nil {
		return nil, err
	}
	if s != nil && s.State != nil {
		guild, err := s.State.Guild(guildID)
		if err != nil {
			guild = &legacyGuild{ID: guildID}
			_ = s.State.GuildAdd(guild)
		}
		guild.Roles = roles
	}
	return roles, nil
}

func (s *legacySession) GuildMember(guildID, userID string) (*legacyMember, error) {
	if s != nil && s.GuildMemberFn != nil {
		return s.GuildMemberFn(guildID, userID)
	}
	if s != nil && s.State != nil {
		if member, err := s.State.Member(guildID, userID); err == nil {
			return member, nil
		}
	}
	var member legacyMember
	if err := s.doJSON(http.MethodGet, legacyEndpointGuilds+guildID+"/members/"+userID, nil, &member); err != nil {
		return nil, err
	}
	if member.GuildID == "" {
		member.GuildID = guildID
	}
	if s.State != nil {
		_ = s.State.MemberAdd(&member)
	}
	return &member, nil
}

func (s *legacySession) GuildMemberRoleAdd(guildID, userID, roleID string) error {
	if s != nil && s.GuildMemberRoleAddFn != nil {
		return s.GuildMemberRoleAddFn(guildID, userID, roleID)
	}
	return s.doJSON(http.MethodPut, legacyEndpointGuilds+guildID+"/members/"+userID+"/roles/"+roleID, nil, nil)
}

func (s *legacySession) GuildMemberRoleRemove(guildID, userID, roleID string) error {
	if s != nil && s.GuildMemberRoleRemoveFn != nil {
		return s.GuildMemberRoleRemoveFn(guildID, userID, roleID)
	}
	return s.doJSON(http.MethodDelete, legacyEndpointGuilds+guildID+"/members/"+userID+"/roles/"+roleID, nil, nil)
}

func (s *legacySession) ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*legacyMessage, error) {
	if s != nil && s.ChannelMessagesFn != nil {
		return s.ChannelMessagesFn(channelID, limit, beforeID, afterID, aroundID)
	}
	return nil, errLegacyStateNotFound
}

func (s *legacySession) ChannelMessageDelete(channelID, messageID string) error {
	if s != nil && s.ChannelMessageDeleteFn != nil {
		return s.ChannelMessageDeleteFn(channelID, messageID)
	}
	return nil
}

func (s *legacySession) ChannelMessagesBulkDelete(channelID string, messageIDs []string) error {
	if s != nil && s.ChannelMessagesBulkDeleteFn != nil {
		return s.ChannelMessagesBulkDeleteFn(channelID, messageIDs)
	}
	return nil
}

func (s *legacySession) InteractionRespond(interaction *legacyInteraction, response *legacyInteractionResponse) error {
	if s != nil && s.InteractionRespondFn != nil {
		return s.InteractionRespondFn(interaction, response)
	}
	return nil
}

func (s *legacySession) FollowupMessageCreate(interaction *legacyInteraction, wait bool, params *legacyWebhookParams) (*legacyMessage, error) {
	if s != nil && s.FollowupMessageCreateFn != nil {
		return s.FollowupMessageCreateFn(interaction, wait, params)
	}
	return nil, nil
}

func (s *legacySession) ChannelVoiceJoinManual(guildID, channelID string, mute, deaf bool) error {
	if s != nil && s.ChannelVoiceJoinManualFn != nil {
		return s.ChannelVoiceJoinManualFn(guildID, channelID, mute, deaf)
	}
	return nil
}

func (s *legacySession) doJSON(method, url string, body any, out any) error {
	if s == nil {
		return fmt.Errorf("discord session is unavailable")
	}
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		return err
	}
	client, _ := s.Client.(*http.Client)
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiMessage := &legacyAPIErrorMessage{}
		_ = json.NewDecoder(resp.Body).Decode(apiMessage)
		return &legacyRESTError{Response: resp, Message: apiMessage}
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

type legacyState struct {
	User     *legacyUser
	Guilds   []*legacyGuild
	Channels []*legacyChannel
	Ready    legacyReady
}

func (s *legacyState) Guild(guildID string) (*legacyGuild, error) {
	if s == nil {
		return nil, errLegacyStateNotFound
	}
	for _, guild := range s.Guilds {
		if guild != nil && guild.ID == guildID {
			return guild, nil
		}
	}
	return nil, errLegacyStateNotFound
}

func (s *legacyState) Member(guildID, userID string) (*legacyMember, error) {
	guild, err := s.Guild(guildID)
	if err != nil {
		return nil, err
	}
	for _, member := range guild.Members {
		if member != nil && member.User != nil && member.User.ID == userID {
			return member, nil
		}
	}
	return nil, errLegacyStateNotFound
}

func (s *legacyState) MemberAdd(member *legacyMember) error {
	if s == nil || member == nil || member.User == nil {
		return errLegacyStateNotFound
	}
	guild, err := s.Guild(member.GuildID)
	if err != nil {
		guild = &legacyGuild{ID: member.GuildID}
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

func (s *legacyState) GuildAdd(guild *legacyGuild) error {
	if s == nil || guild == nil {
		return errLegacyStateNotFound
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

func (s *legacyState) Role(guildID, roleID string) (*legacyRole, error) {
	guild, err := s.Guild(guildID)
	if err != nil {
		return nil, err
	}
	for _, role := range guild.Roles {
		if role != nil && role.ID == roleID {
			return role, nil
		}
	}
	return nil, errLegacyStateNotFound
}

func (s *legacyState) Channel(channelID string) (*legacyChannel, error) {
	if s == nil {
		return nil, errLegacyStateNotFound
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
	return nil, errLegacyStateNotFound
}

func (s *legacyState) UserChannelPermissions(userID, channelID string) (int64, error) {
	channel, err := s.Channel(channelID)
	if err != nil {
		return 0, err
	}
	guild, err := s.Guild(channel.GuildID)
	if err != nil {
		return 0, err
	}
	if guild.OwnerID == userID {
		return legacyPermissionAdministrator, nil
	}
	rolesByID := make(map[string]*legacyRole, len(guild.Roles))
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

type legacyGuild struct {
	ID          string              `json:"id"`
	Name        string              `json:"name"`
	Unavailable bool                `json:"unavailable"`
	OwnerID     string              `json:"owner_id"`
	Roles       []*legacyRole       `json:"roles"`
	Members     []*legacyMember     `json:"members"`
	VoiceStates []*legacyVoiceState `json:"voice_states"`
	Channels    []*legacyChannel    `json:"channels"`
}

// Guild is the SDK-neutral compatibility model for a Discord guild.
type Guild = legacyGuild

type legacyInteraction struct {
	ID            string                `json:"id"`
	AppID         string                `json:"app_id"`
	ApplicationID string                `json:"application_id"`
	Type          legacyInteractionType `json:"type"`
	Data          any                   `json:"data"`
	GuildID       string                `json:"guild_id"`
	ChannelID     string                `json:"channel_id"`
	Member        *legacyMember         `json:"member"`
	User          *legacyUser           `json:"user"`
	Token         string                `json:"token"`
}

// Interaction is the SDK-neutral compatibility model for a Discord interaction.
type Interaction = legacyInteraction

type legacyInteractionCreate struct {
	*Interaction
}

func (i *legacyInteractionCreate) ApplicationCommandData() legacyApplicationCommandData {
	if i == nil || i.Interaction == nil {
		return legacyApplicationCommandData{}
	}
	if data, ok := i.Data.(legacyApplicationCommandData); ok {
		return data
	}
	if data, ok := i.Data.(*legacyApplicationCommandData); ok && data != nil {
		return *data
	}
	return legacyApplicationCommandData{}
}

type legacyInteractionResponse struct {
	Type legacyInteractionResponseType  `json:"type"`
	Data *legacyInteractionResponseData `json:"data,omitempty"`
}

type legacyInteractionResponseData struct {
	Content string                `json:"content,omitempty"`
	Embeds  []*legacyMessageEmbed `json:"embeds,omitempty"`
	Flags   legacyMessageFlags    `json:"flags,omitempty"`
}

type legacyMember struct {
	GuildID     string      `json:"guild_id"`
	User        *legacyUser `json:"user"`
	Nick        string      `json:"nick"`
	Roles       []string    `json:"roles"`
	Permissions int64       `json:"permissions,string,omitempty"`
	Deaf        bool        `json:"deaf"`
	Mute        bool        `json:"mute"`
	Pending     bool        `json:"pending"`
	Flags       int         `json:"flags"`
	JoinedAt    time.Time   `json:"joined_at"`
}

type legacyMessage struct {
	ID              string                     `json:"id"`
	GuildID         string                     `json:"guild_id"`
	ChannelID       string                     `json:"channel_id"`
	Content         string                     `json:"content"`
	Author          *legacyUser                `json:"author"`
	Member          *legacyMember              `json:"member"`
	Type            int                        `json:"type"`
	WebhookID       string                     `json:"webhook_id"`
	Mentions        []*legacyUser              `json:"mentions"`
	MentionRoles    []string                   `json:"mention_roles"`
	MentionChannels []*legacyChannel           `json:"mention_channels"`
	Attachments     []*legacyMessageAttachment `json:"attachments"`
	Embeds          []*legacyMessageEmbed      `json:"embeds"`
	StickerItems    []*legacyStickerItem       `json:"sticker_items"`
	Timestamp       time.Time                  `json:"timestamp"`
}

// Message is the SDK-neutral compatibility model for a Discord message.
type Message = legacyMessage

type legacyMessageCreate struct {
	*Message
}

type legacyMessageEmbed struct {
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	Color       int    `json:"color,omitempty"`
}

type legacyRole struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Color       int    `json:"color"`
	Position    int    `json:"position"`
	Permissions int64  `json:"permissions,string,omitempty"`
	Managed     bool   `json:"managed"`
}

type legacyUser struct {
	ID       string `json:"id"`
	Username string `json:"username"`
	Bot      bool   `json:"bot"`
}

type legacyVoiceState struct {
	GuildID   string        `json:"guild_id"`
	ChannelID string        `json:"channel_id"`
	UserID    string        `json:"user_id"`
	SessionID string        `json:"session_id"`
	Member    *legacyMember `json:"member"`
	Deaf      bool          `json:"deaf"`
	Mute      bool          `json:"mute"`
}

// VoiceState is the SDK-neutral compatibility model for a Discord voice state.
type VoiceState = legacyVoiceState

type legacyWebhookParams struct {
	Content string                `json:"content,omitempty"`
	Embeds  []*legacyMessageEmbed `json:"embeds,omitempty"`
	Flags   legacyMessageFlags    `json:"flags,omitempty"`
}

type legacyApplicationCommandData struct {
	ID       string                                           `json:"id"`
	Name     string                                           `json:"name"`
	Options  []*legacyApplicationCommandDataOption            `json:"options"`
	Resolved *legacyApplicationCommandInteractionDataResolved `json:"resolved"`
}

type legacyApplicationCommandInteractionDataResolved struct {
	Users   map[string]*legacyUser   `json:"users"`
	Members map[string]*legacyMember `json:"members"`
}

type legacyApplicationCommandDataOption struct {
	Type    legacyApplicationCommandOptionType    `json:"type"`
	Name    string                                `json:"name"`
	Value   any                                   `json:"value"`
	Options []*legacyApplicationCommandDataOption `json:"options"`
}

type legacyChannel struct {
	GuildID string            `json:"guild_id"`
	ID      string            `json:"id"`
	Name    string            `json:"name"`
	Type    legacyChannelType `json:"type"`
}

func (c *legacyChannel) Mention() string {
	if c == nil || c.ID == "" {
		return ""
	}
	return "<#" + c.ID + ">"
}

func (c *legacyChannel) IsThread() bool {
	if c == nil {
		return false
	}
	return c.Type == 10 || c.Type == 11 || c.Type == 12
}

type legacyReady struct {
	User   *legacyUser    `json:"user"`
	Guilds []*legacyGuild `json:"guilds"`
}

type legacyResumed struct {
	Trace []string `json:"trace"`
}

type legacyVoiceStateUpdate struct {
	*VoiceState
	BeforeUpdate *legacyVoiceState `json:"before_update"`
}

type legacyVoiceServerUpdate struct {
	GuildID  string `json:"guild_id"`
	Token    string `json:"token"`
	Endpoint string `json:"endpoint"`
}

type legacyGuildCreate struct {
	*Guild
}

type legacyMessageAttachment struct {
	ID       string `json:"id"`
	Filename string `json:"filename"`
}

type legacyStickerItem struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type legacyAPIErrorMessage struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type legacyRESTError struct {
	Response *http.Response         `json:"-"`
	Message  *legacyAPIErrorMessage `json:"message,omitempty"`
}

func (e *legacyRESTError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != nil && strings.TrimSpace(e.Message.Message) != "" {
		return e.Message.Message
	}
	if e.Response != nil {
		if e.Response.Status != "" {
			return e.Response.Status
		}
		if e.Response.StatusCode != 0 {
			return fmt.Sprintf("discord REST status %d", e.Response.StatusCode)
		}
		return e.Response.Status
	}
	return "discord REST error"
}

type legacyApplicationCommandOptionType int

const (
	legacyApplicationCommandOptionSubCommand      legacyApplicationCommandOptionType = 1
	legacyApplicationCommandOptionSubCommandGroup legacyApplicationCommandOptionType = 2
	legacyApplicationCommandOptionString          legacyApplicationCommandOptionType = 3
	legacyApplicationCommandOptionUser            legacyApplicationCommandOptionType = 6
	legacyApplicationCommandOptionChannel         legacyApplicationCommandOptionType = 7
	legacyApplicationCommandOptionRole            legacyApplicationCommandOptionType = 8
)

type legacyApplicationCommand struct {
	ID          string                            `json:"id"`
	Name        string                            `json:"name"`
	Description string                            `json:"description"`
	Options     []*legacyApplicationCommandOption `json:"options"`
}

type legacyApplicationCommandOption struct {
	Type         legacyApplicationCommandOptionType      `json:"type"`
	Name         string                                  `json:"name"`
	Description  string                                  `json:"description"`
	Required     bool                                    `json:"required"`
	Choices      []*legacyApplicationCommandOptionChoice `json:"choices"`
	ChannelTypes []legacyChannelType                     `json:"channel_types"`
	Options      []*legacyApplicationCommandOption       `json:"options"`
}

type legacyApplicationCommandOptionChoice struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

var commands = buildLegacyApplicationCommands(commandDefinitions)

func buildLegacyApplicationCommands(specs []commandSpec) []*legacyApplicationCommand {
	commands := make([]*legacyApplicationCommand, 0, len(specs))
	for _, spec := range specs {
		commands = append(commands, &legacyApplicationCommand{Name: spec.Name, Description: spec.Description, Options: buildLegacyCommandOptions(spec.Options)})
	}
	return commands
}

func buildLegacyCommandOptions(specs []commandOptionSpec) []*legacyApplicationCommandOption {
	options := make([]*legacyApplicationCommandOption, 0, len(specs))
	for _, spec := range specs {
		options = append(options, &legacyApplicationCommandOption{Type: legacyCommandOptionType(spec.Type), Name: spec.Name, Description: spec.Description, Required: spec.Required, Choices: buildLegacyOptionChoices(spec.Choices), ChannelTypes: buildLegacyChannelTypes(spec.ChannelTypes), Options: buildLegacyCommandOptions(spec.Options)})
	}
	return options
}

func buildLegacyOptionChoices(specs []commandOptionChoiceSpec) []*legacyApplicationCommandOptionChoice {
	choices := make([]*legacyApplicationCommandOptionChoice, 0, len(specs))
	for _, spec := range specs {
		choices = append(choices, &legacyApplicationCommandOptionChoice{Name: spec.Name, Value: spec.Value})
	}
	return choices
}

func buildLegacyChannelTypes(specs []commandChannelType) []legacyChannelType {
	channelTypes := make([]legacyChannelType, 0, len(specs))
	for _, spec := range specs {
		switch spec {
		case commandChannelTypeGuildText:
			channelTypes = append(channelTypes, legacyChannelTypeGuildText)
		default:
			panic("unsupported legacy channel type: " + string(spec))
		}
	}
	return channelTypes
}

func legacyCommandOptionType(optionType commandOptionType) legacyApplicationCommandOptionType {
	switch optionType {
	case commandOptionTypeSubCommand:
		return legacyApplicationCommandOptionSubCommand
	case commandOptionTypeSubCommandGroup:
		return legacyApplicationCommandOptionSubCommandGroup
	case commandOptionTypeString:
		return legacyApplicationCommandOptionString
	case commandOptionTypeUser:
		return legacyApplicationCommandOptionUser
	case commandOptionTypeChannel:
		return legacyApplicationCommandOptionChannel
	case commandOptionTypeRole:
		return legacyApplicationCommandOptionRole
	default:
		panic("unsupported legacy command option type: " + string(optionType))
	}
}

type legacyVoiceConnection struct {
	GuildID      string
	ChannelID    string
	OpusSend     chan []byte
	Ready        bool
	SpeakingFn   func(bool) error
	DisconnectFn func() error
}

func (v *legacyVoiceConnection) Speaking(state bool) error {
	if v != nil && v.SpeakingFn != nil {
		return v.SpeakingFn(state)
	}
	return nil
}

func (v *legacyVoiceConnection) Disconnect() error {
	if v != nil && v.DisconnectFn != nil {
		return v.DisconnectFn()
	}
	return nil
}
