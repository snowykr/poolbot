package bot

import (
	"context"
	"encoding/json"
	"fmt"

	disgobot "github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/disgovoice"
)

type discordRuntime interface {
	Session() *legacySession
	SupportsGuildMemberHydration() bool
	Open() error
	Close() error
	Channel(channelID string) (*legacyChannel, error)
	Guild(guildID string) (*legacyGuild, error)
	GuildRoles(guildID string) ([]*legacyRole, error)
	GuildMember(guildID, userID string) (*legacyMember, error)
	GuildMemberRoleAdd(guildID, userID, roleID string) error
	GuildMemberRoleRemove(guildID, userID, roleID string) error
	ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*legacyMessage, error)
	ChannelMessageDelete(channelID, messageID string) error
	ChannelMessagesBulkDelete(channelID string, messageIDs []string) error
	InteractionRespond(interaction *legacyInteraction, response *legacyInteractionResponse) error
	FollowupMessageCreate(interaction *legacyInteraction, wait bool, params *legacyWebhookParams) (*legacyMessage, error)
}

type legacyRuntime struct {
	session *legacySession
}

type legacyVoiceGatewaySession struct {
	session *legacySession
}

type disgoRuntime struct {
	client *disgobot.Client
}

type disgoVoiceGatewaySession struct {
	client *disgobot.Client
}

func newLegacyRuntime(session *legacySession) discordRuntime {
	if session == nil {
		return nil
	}
	return &legacyRuntime{session: session}
}

func newDisgoRuntime(client *disgobot.Client) discordRuntime {
	if client == nil {
		return nil
	}
	return &disgoRuntime{client: client}
}

func newDisgoVoiceGatewaySessionFromRuntime(runtime discordRuntime) disgovoice.Session {
	switch r := runtime.(type) {
	case nil:
		return nil
	case *legacyRuntime:
		if r.Session() == nil {
			return nil
		}
		return &legacyVoiceGatewaySession{session: r.Session()}
	case *disgoRuntime:
		if r.client == nil {
			return nil
		}
		return &disgoVoiceGatewaySession{client: r.client}
	default:
		if runtime.Session() == nil {
			return nil
		}
		return &legacyVoiceGatewaySession{session: runtime.Session()}
	}
}

func (s *legacyVoiceGatewaySession) VoiceStateUpdate(guildID, channelID string, mute, deaf bool) error {
	if s == nil || s.session == nil {
		return disgovoice.ErrNilSession
	}
	return s.session.ChannelVoiceJoinManual(guildID, channelID, mute, deaf)
}

func (s *disgoVoiceGatewaySession) VoiceStateUpdate(guildID, channelID string, mute, deaf bool) error {
	if s == nil || s.client == nil {
		return disgovoice.ErrNilSession
	}
	parsedGuildID, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return err
	}
	parsedChannelID, err := parseOptionalDisgoSnowflake(channelID)
	if err != nil {
		return err
	}
	var channelIDPtr *snowflake.ID
	if parsedChannelID != 0 {
		channelIDPtr = &parsedChannelID
	}
	return s.client.UpdateVoiceState(context.Background(), parsedGuildID, channelIDPtr, mute, deaf)
}

func (r *legacyRuntime) Session() *legacySession {
	if r == nil {
		return nil
	}
	return r.session
}

func (r *legacyRuntime) SupportsGuildMemberHydration() bool {
	if r == nil || r.session == nil {
		return false
	}
	return r.session.Client != nil && r.session.Ratelimiter != nil
}

func (r *legacyRuntime) Open() error {
	session, err := r.sessionOrError()
	if err != nil {
		return err
	}
	return session.Open()
}

func (r *legacyRuntime) Close() error {
	session := r.Session()
	if session == nil {
		return nil
	}
	return session.Close()
}

func (r *legacyRuntime) Channel(channelID string) (*legacyChannel, error) {
	session, err := r.sessionOrError()
	if err != nil {
		return nil, err
	}
	return session.Channel(channelID)
}

func (r *legacyRuntime) Guild(guildID string) (*legacyGuild, error) {
	session, err := r.sessionOrError()
	if err != nil {
		return nil, err
	}
	return session.Guild(guildID)
}

func (r *legacyRuntime) GuildRoles(guildID string) ([]*legacyRole, error) {
	session, err := r.sessionOrError()
	if err != nil {
		return nil, err
	}
	return session.GuildRoles(guildID)
}

func (r *legacyRuntime) GuildMember(guildID, userID string) (*legacyMember, error) {
	session, err := r.sessionOrError()
	if err != nil {
		return nil, err
	}
	return session.GuildMember(guildID, userID)
}

func (r *legacyRuntime) GuildMemberRoleAdd(guildID, userID, roleID string) error {
	session, err := r.sessionOrError()
	if err != nil {
		return err
	}
	return session.GuildMemberRoleAdd(guildID, userID, roleID)
}

func (r *legacyRuntime) GuildMemberRoleRemove(guildID, userID, roleID string) error {
	session, err := r.sessionOrError()
	if err != nil {
		return err
	}
	return session.GuildMemberRoleRemove(guildID, userID, roleID)
}

func (r *legacyRuntime) ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*legacyMessage, error) {
	session, err := r.sessionOrError()
	if err != nil {
		return nil, err
	}
	return session.ChannelMessages(channelID, limit, beforeID, afterID, aroundID)
}

func (r *legacyRuntime) ChannelMessageDelete(channelID, messageID string) error {
	session, err := r.sessionOrError()
	if err != nil {
		return err
	}
	return session.ChannelMessageDelete(channelID, messageID)
}

func (r *legacyRuntime) ChannelMessagesBulkDelete(channelID string, messageIDs []string) error {
	session, err := r.sessionOrError()
	if err != nil {
		return err
	}
	return session.ChannelMessagesBulkDelete(channelID, messageIDs)
}

func (r *legacyRuntime) InteractionRespond(interaction *legacyInteraction, response *legacyInteractionResponse) error {
	session, err := r.sessionOrError()
	if err != nil {
		return err
	}
	return session.InteractionRespond(interaction, response)
}

func (r *legacyRuntime) FollowupMessageCreate(interaction *legacyInteraction, wait bool, params *legacyWebhookParams) (*legacyMessage, error) {
	session, err := r.sessionOrError()
	if err != nil {
		return nil, err
	}
	return session.FollowupMessageCreate(interaction, wait, params)
}

func (r *legacyRuntime) sessionOrError() (*legacySession, error) {
	session := r.Session()
	if session == nil {
		return nil, fmt.Errorf("discord session is unavailable")
	}
	return session, nil
}

func (r *disgoRuntime) Session() *legacySession { return nil }

func (r *disgoRuntime) SupportsGuildMemberHydration() bool {
	return r != nil && r.client != nil && r.client.Rest != nil
}

func (r *disgoRuntime) Open() error {
	if r == nil || r.client == nil {
		return fmt.Errorf("disgo client is unavailable")
	}
	if !r.client.HasGateway() {
		return nil
	}
	return r.client.OpenGateway(context.Background())
}

func (r *disgoRuntime) Close() error {
	if r == nil || r.client == nil {
		return nil
	}
	r.client.Close(context.Background())
	return nil
}

func (r *disgoRuntime) Channel(channelID string) (*legacyChannel, error) {
	id, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return nil, err
	}
	if r != nil && r.client != nil && r.client.Caches != nil {
		if channel, ok := r.client.Caches.Channel(id); ok {
			return convertDisgoValue[legacyChannel](channel)
		}
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	channel, err := r.client.Rest.GetChannel(id)
	if err != nil {
		return nil, err
	}
	return convertDisgoValue[legacyChannel](channel)
}

func (r *disgoRuntime) Guild(guildID string) (*legacyGuild, error) {
	id, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	if r != nil && r.client != nil && r.client.Caches != nil {
		if guild, ok := r.client.Caches.Guild(id); ok {
			return convertDisgoValue[legacyGuild](guild)
		}
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	guild, err := r.client.Rest.GetGuild(id, false)
	if err != nil {
		return nil, err
	}
	return convertDisgoValue[legacyGuild](guild.Guild)
}

func (r *disgoRuntime) GuildRoles(guildID string) ([]*legacyRole, error) {
	id, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	if r != nil && r.client != nil && r.client.Caches != nil {
		roles := make([]*legacyRole, 0)
		for role := range r.client.Caches.Roles(id) {
			converted, convErr := convertDisgoValue[legacyRole](role)
			if convErr != nil {
				return nil, convErr
			}
			roles = append(roles, converted)
		}
		if len(roles) > 0 {
			return roles, nil
		}
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	roles, err := r.client.Rest.GetRoles(id)
	if err != nil {
		return nil, err
	}
	return convertDisgoSliceValues[legacyRole](roles)
}

func (r *disgoRuntime) GuildMember(guildID, userID string) (*legacyMember, error) {
	gID, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	uID, err := parseDisgoSnowflake(userID)
	if err != nil {
		return nil, err
	}
	if r != nil && r.client != nil && r.client.Caches != nil {
		if member, ok := r.client.Caches.Member(gID, uID); ok {
			return convertDisgoValue[legacyMember](member)
		}
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	member, err := r.client.Rest.GetMember(gID, uID)
	if err != nil {
		return nil, err
	}
	return convertDisgoValue[legacyMember](member)
}

func (r *disgoRuntime) GuildMemberRoleAdd(guildID, userID, roleID string) error {
	gID, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return err
	}
	uID, err := parseDisgoSnowflake(userID)
	if err != nil {
		return err
	}
	rID, err := parseDisgoSnowflake(roleID)
	if err != nil {
		return err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return fmt.Errorf("disgo rest is unavailable")
	}
	return r.client.Rest.AddMemberRole(gID, uID, rID)
}

func (r *disgoRuntime) GuildMemberRoleRemove(guildID, userID, roleID string) error {
	gID, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return err
	}
	uID, err := parseDisgoSnowflake(userID)
	if err != nil {
		return err
	}
	rID, err := parseDisgoSnowflake(roleID)
	if err != nil {
		return err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return fmt.Errorf("disgo rest is unavailable")
	}
	return r.client.Rest.RemoveMemberRole(gID, uID, rID)
}

func (r *disgoRuntime) ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*legacyMessage, error) {
	cID, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return nil, err
	}
	before, err := parseOptionalDisgoSnowflake(beforeID)
	if err != nil {
		return nil, err
	}
	after, err := parseOptionalDisgoSnowflake(afterID)
	if err != nil {
		return nil, err
	}
	around, err := parseOptionalDisgoSnowflake(aroundID)
	if err != nil {
		return nil, err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	messages, err := r.client.Rest.GetMessages(cID, around, before, after, limit)
	if err != nil {
		return nil, err
	}
	return convertDisgoSliceValues[legacyMessage](messages)
}

func (r *disgoRuntime) ChannelMessageDelete(channelID, messageID string) error {
	cID, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return err
	}
	mID, err := parseDisgoSnowflake(messageID)
	if err != nil {
		return err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return fmt.Errorf("disgo rest is unavailable")
	}
	return r.client.Rest.DeleteMessage(cID, mID)
}

func (r *disgoRuntime) ChannelMessagesBulkDelete(channelID string, messageIDs []string) error {
	cID, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return err
	}
	ids := make([]snowflake.ID, 0, len(messageIDs))
	for _, messageID := range messageIDs {
		id, parseErr := parseDisgoSnowflake(messageID)
		if parseErr != nil {
			return parseErr
		}
		ids = append(ids, id)
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return fmt.Errorf("disgo rest is unavailable")
	}
	return r.client.Rest.BulkDeleteMessages(cID, ids)
}

func (r *disgoRuntime) InteractionRespond(interaction *legacyInteraction, response *legacyInteractionResponse) error {
	return fmt.Errorf("disgo runtime does not support legacy interaction response")
}

func (r *disgoRuntime) FollowupMessageCreate(interaction *legacyInteraction, wait bool, params *legacyWebhookParams) (*legacyMessage, error) {
	return nil, fmt.Errorf("disgo runtime does not support legacy followup creation")
}

func parseDisgoSnowflake(value string) (snowflake.ID, error) {
	id, err := snowflake.Parse(value)
	if err != nil {
		return 0, err
	}
	return id, nil
}

func parseOptionalDisgoSnowflake(value string) (snowflake.ID, error) {
	if value == "" {
		return 0, nil
	}
	return parseDisgoSnowflake(value)
}

func convertDisgoValue[T any](value any) (*T, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var converted T
	if err := json.Unmarshal(raw, &converted); err != nil {
		return nil, err
	}
	return &converted, nil
}

func convertDisgoSliceValues[T any](values any) ([]*T, error) {
	raw, err := json.Marshal(values)
	if err != nil {
		return nil, err
	}
	var converted []*T
	if err := json.Unmarshal(raw, &converted); err != nil {
		return nil, err
	}
	return converted, nil
}
