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
