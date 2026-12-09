package bot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

var discordEndpointGuilds = "https://discord.com/api/v10/guilds/"

func newDiscordSession(_ string) (*discordSession, error) {
	return &discordSession{State: newDiscordState(), Client: http.DefaultClient}, nil
}

type discordSession struct {
	State       *discordState
	Client      any
	Ratelimiter any
	User        *discordUser

	OpenFn                      func() error
	CloseFn                     func() error
	ChannelFn                   func(channelID string) (*discordChannel, error)
	GuildFn                     func(guildID string) (*discordGuild, error)
	GuildRolesFn                func(guildID string) ([]*discordRole, error)
	GuildMemberFn               func(guildID, userID string) (*discordMember, error)
	GuildMemberRoleAddFn        func(guildID, userID, roleID string) error
	GuildMemberRoleRemoveFn     func(guildID, userID, roleID string) error
	ChannelMessagesFn           func(channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error)
	ChannelMessageFn            func(channelID, messageID string) (*discordMessage, error)
	CreateChannelMessageFn      func(channelID string, spec discordMessageSpec) (*discordMessage, error)
	EditChannelMessageFn        func(channelID, messageID string, spec discordMessageSpec) (*discordMessage, error)
	ClassifyMessageRESTErrorFn  func(error) discordMessageRESTErrorKind
	ChannelMessageDeleteFn      func(channelID, messageID string) error
	ChannelMessagesBulkDeleteFn func(channelID string, messageIDs []string) error
	InteractionRespondFn        func(interaction *discordInteraction, response *discordInteractionResponse) error
	FollowupMessageCreateFn     func(interaction *discordInteraction, wait bool, params *discordWebhookParams) (*discordMessage, error)
	ChannelVoiceJoinManualFn    func(guildID, channelID string, mute, deaf bool) error
}

func (s *discordSession) Open() error {
	if s != nil && s.OpenFn != nil {
		return s.OpenFn()
	}
	return nil
}

func (s *discordSession) Close() error {
	if s != nil && s.CloseFn != nil {
		return s.CloseFn()
	}
	return nil
}

func (s *discordSession) Channel(channelID string) (*discordChannel, error) {
	if s != nil && s.ChannelFn != nil {
		return s.ChannelFn(channelID)
	}
	if s != nil && s.State != nil {
		return s.State.Channel(channelID)
	}
	return nil, errDiscordStateNotFound
}

func (s *discordSession) Guild(guildID string) (*discordGuild, error) {
	if s != nil && s.GuildFn != nil {
		return s.GuildFn(guildID)
	}
	if s != nil && s.State != nil {
		if guild, err := s.State.Guild(guildID); err == nil {
			return guild, nil
		}
	}
	var guild discordGuild
	if err := s.doJSON(http.MethodGet, discordEndpointGuilds+guildID, nil, &guild); err != nil {
		return nil, err
	}
	if s.State != nil {
		_ = s.State.GuildAdd(&guild)
	}
	return &guild, nil
}

func (s *discordSession) GuildRoles(guildID string) ([]*discordRole, error) {
	if s != nil && s.GuildRolesFn != nil {
		return s.GuildRolesFn(guildID)
	}
	if s != nil && s.State != nil {
		if guild, err := s.State.Guild(guildID); err == nil && len(guild.Roles) > 0 {
			return guild.Roles, nil
		}
	}
	var roles []*discordRole
	if err := s.doJSON(http.MethodGet, discordEndpointGuilds+guildID+"/roles", nil, &roles); err != nil {
		return nil, err
	}
	if s != nil && s.State != nil {
		guild, err := s.State.Guild(guildID)
		if err != nil {
			guild = &discordGuild{ID: guildID}
			_ = s.State.GuildAdd(guild)
		}
		guild.Roles = roles
	}
	return roles, nil
}

func (s *discordSession) GuildMember(guildID, userID string) (*discordMember, error) {
	if s != nil && s.GuildMemberFn != nil {
		return s.GuildMemberFn(guildID, userID)
	}
	if s != nil && s.State != nil {
		if member, err := s.State.Member(guildID, userID); err == nil {
			return member, nil
		}
	}
	var member discordMember
	if err := s.doJSON(http.MethodGet, discordEndpointGuilds+guildID+"/members/"+userID, nil, &member); err != nil {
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

func (s *discordSession) GuildMemberRoleAdd(guildID, userID, roleID string) error {
	if s != nil && s.GuildMemberRoleAddFn != nil {
		return s.GuildMemberRoleAddFn(guildID, userID, roleID)
	}
	return s.doJSON(http.MethodPut, discordEndpointGuilds+guildID+"/members/"+userID+"/roles/"+roleID, nil, nil)
}

func (s *discordSession) GuildMemberRoleRemove(guildID, userID, roleID string) error {
	if s != nil && s.GuildMemberRoleRemoveFn != nil {
		return s.GuildMemberRoleRemoveFn(guildID, userID, roleID)
	}
	return s.doJSON(http.MethodDelete, discordEndpointGuilds+guildID+"/members/"+userID+"/roles/"+roleID, nil, nil)
}

func (s *discordSession) ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error) {
	if s != nil && s.ChannelMessagesFn != nil {
		return s.ChannelMessagesFn(channelID, limit, beforeID, afterID, aroundID)
	}
	return nil, errDiscordStateNotFound
}

func (s *discordSession) ChannelMessage(channelID, messageID string) (*discordMessage, error) {
	if s != nil && s.ChannelMessageFn != nil {
		return s.ChannelMessageFn(channelID, messageID)
	}
	return nil, errDiscordStateNotFound
}

func (s *discordSession) CreateChannelMessage(channelID string, spec discordMessageSpec) (*discordMessage, error) {
	if s != nil && s.CreateChannelMessageFn != nil {
		return s.CreateChannelMessageFn(channelID, spec)
	}
	return nil, errDiscordStateNotFound
}

func (s *discordSession) EditChannelMessage(channelID, messageID string, spec discordMessageSpec) (*discordMessage, error) {
	if s != nil && s.EditChannelMessageFn != nil {
		return s.EditChannelMessageFn(channelID, messageID, spec)
	}
	return nil, errDiscordStateNotFound
}

func (s *discordSession) ClassifyMessageRESTError(err error) discordMessageRESTErrorKind {
	if s != nil && s.ClassifyMessageRESTErrorFn != nil {
		return s.ClassifyMessageRESTErrorFn(err)
	}
	return classifyDiscordMessageRESTError(err)
}

func (s *discordSession) ChannelMessageDelete(channelID, messageID string) error {
	if s != nil && s.ChannelMessageDeleteFn != nil {
		return s.ChannelMessageDeleteFn(channelID, messageID)
	}
	return nil
}

func (s *discordSession) ChannelMessagesBulkDelete(channelID string, messageIDs []string) error {
	if s != nil && s.ChannelMessagesBulkDeleteFn != nil {
		return s.ChannelMessagesBulkDeleteFn(channelID, messageIDs)
	}
	return nil
}

func (s *discordSession) ChannelVoiceJoinManual(guildID, channelID string, mute, deaf bool) error {
	if s != nil && s.ChannelVoiceJoinManualFn != nil {
		return s.ChannelVoiceJoinManualFn(guildID, channelID, mute, deaf)
	}
	return nil
}

func (s *discordSession) doJSON(method, url string, body any, out any) error {
	if s == nil {
		return fmt.Errorf("discord test session is unavailable")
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
		apiMessage := &discordAPIErrorMessage{}
		_ = json.NewDecoder(resp.Body).Decode(apiMessage)
		return &discordRESTError{Response: resp, Message: apiMessage}
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

type discordSessionRuntime struct{ session *discordSession }

func newDiscordRuntime(session *discordSession) discordRuntime {
	if session == nil {
		return nil
	}
	return &discordSessionRuntime{session: session}
}

func (r *discordSessionRuntime) SupportsGuildMemberHydration() bool {
	return r != nil && r.session != nil && r.session.Client != nil && r.session.Ratelimiter != nil
}

func (r *discordSessionRuntime) Session() *discordSession {
	if r == nil {
		return nil
	}
	return r.session
}
func (r *discordSessionRuntime) Open(context.Context) error {
	if r == nil || r.session == nil {
		return fmt.Errorf("discord test runtime is unavailable")
	}
	return r.session.Open()
}
func (r *discordSessionRuntime) Close(context.Context) error {
	if r == nil || r.session == nil {
		return nil
	}
	return r.session.Close()
}
func (r *discordSessionRuntime) Channel(channelID string) (*discordChannel, error) {
	return r.session.Channel(channelID)
}
func (r *discordSessionRuntime) Guild(guildID string) (*discordGuild, error) {
	return r.session.Guild(guildID)
}
func (r *discordSessionRuntime) GuildRoles(guildID string) ([]*discordRole, error) {
	return r.session.GuildRoles(guildID)
}
func (r *discordSessionRuntime) GuildMember(guildID, userID string) (*discordMember, error) {
	return r.session.GuildMember(guildID, userID)
}
func (r *discordSessionRuntime) GuildMemberRoleAdd(guildID, userID, roleID string) error {
	return r.session.GuildMemberRoleAdd(guildID, userID, roleID)
}
func (r *discordSessionRuntime) GuildMemberRoleRemove(guildID, userID, roleID string) error {
	return r.session.GuildMemberRoleRemove(guildID, userID, roleID)
}
func (r *discordSessionRuntime) ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error) {
	return r.session.ChannelMessages(channelID, limit, beforeID, afterID, aroundID)
}
func (r *discordSessionRuntime) ChannelMessage(channelID, messageID string) (*discordMessage, error) {
	return r.session.ChannelMessage(channelID, messageID)
}
func (r *discordSessionRuntime) CreateChannelMessage(channelID string, spec discordMessageSpec) (*discordMessage, error) {
	return r.session.CreateChannelMessage(channelID, spec)
}
func (r *discordSessionRuntime) EditChannelMessage(channelID, messageID string, spec discordMessageSpec) (*discordMessage, error) {
	return r.session.EditChannelMessage(channelID, messageID, spec)
}
func (r *discordSessionRuntime) ClassifyMessageRESTError(err error) discordMessageRESTErrorKind {
	return r.session.ClassifyMessageRESTError(err)
}
func (r *discordSessionRuntime) ChannelMessageDelete(channelID, messageID string) error {
	return r.session.ChannelMessageDelete(channelID, messageID)
}
func (r *discordSessionRuntime) ChannelMessagesBulkDelete(channelID string, messageIDs []string) error {
	return r.session.ChannelMessagesBulkDelete(channelID, messageIDs)
}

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

type discordSessionStateCache struct{ session *discordSession }

func newDiscordStateCache(session *discordSession) discordStateCache {
	if session == nil || session.State == nil {
		return nil
	}
	return &discordSessionStateCache{session: session}
}

func (c *discordSessionStateCache) User() *discordUser {
	if c == nil || c.session == nil || c.session.State == nil {
		return nil
	}
	if c.session.State.User != nil {
		return c.session.State.User
	}
	return c.session.State.Ready.User
}
func (c *discordSessionStateCache) Guild(guildID string) (*discordGuild, error) {
	if c == nil || c.session == nil || c.session.State == nil {
		return nil, errDiscordStateNotFound
	}
	return c.session.State.Guild(guildID)
}
func (c *discordSessionStateCache) Member(guildID, userID string) (*discordMember, error) {
	if c == nil || c.session == nil || c.session.State == nil {
		return nil, errDiscordStateNotFound
	}
	return c.session.State.Member(guildID, userID)
}
func (c *discordSessionStateCache) Channel(channelID string) (*discordChannel, error) {
	if c == nil || c.session == nil || c.session.State == nil {
		return nil, errDiscordStateNotFound
	}
	return c.session.State.Channel(channelID)
}

func (c *discordSessionStateCache) State() *discordState {
	if c == nil || c.session == nil {
		return nil
	}
	return c.session.State
}
func (c *discordSessionStateCache) MemberAdd(member *discordMember) error {
	if c == nil || c.session == nil || c.session.State == nil {
		return errDiscordStateNotFound
	}
	return c.session.State.MemberAdd(member)
}
func (c *discordSessionStateCache) Role(guildID, roleID string) (*discordRole, error) {
	if c == nil || c.session == nil || c.session.State == nil {
		return nil, errDiscordStateNotFound
	}
	return c.session.State.Role(guildID, roleID)
}
func (c *discordSessionStateCache) UserChannelPermissions(userID, channelID string) (int64, error) {
	if c == nil || c.session == nil || c.session.State == nil {
		return 0, errDiscordStateNotFound
	}
	return c.session.State.UserChannelPermissions(userID, channelID)
}

func testRuntimeSession(runtime discordRuntime) *discordSession {
	wrapped, _ := runtime.(*discordSessionRuntime)
	if wrapped == nil {
		return nil
	}
	return wrapped.Session()
}

type discordAPIErrorMessage struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type discordRESTError struct {
	Response *http.Response          `json:"-"`
	Message  *discordAPIErrorMessage `json:"message,omitempty"`
}

func (e *discordRESTError) Error() string {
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

const (
	discordApplicationCommandOptionString  discordApplicationCommandOptionType = 3
	discordApplicationCommandOptionUser    discordApplicationCommandOptionType = 6
	discordApplicationCommandOptionChannel discordApplicationCommandOptionType = 7
	discordApplicationCommandOptionRole    discordApplicationCommandOptionType = 8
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
