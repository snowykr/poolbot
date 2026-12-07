package bot

import (
	"context"
	"fmt"

	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/disgovoice"
)

type discordRuntime interface {
	SupportsGuildMemberHydration() bool
	Open(context.Context) error
	Close(context.Context) error
	Channel(channelID string) (*discordChannel, error)
	Guild(guildID string) (*discordGuild, error)
	GuildRoles(guildID string) ([]*discordRole, error)
	GuildMember(guildID, userID string) (*discordMember, error)
	GuildMemberRoleAdd(guildID, userID, roleID string) error
	GuildMemberRoleRemove(guildID, userID, roleID string) error
	ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error)
	ChannelMessage(channelID, messageID string) (*discordMessage, error)
	CreateChannelMessage(channelID string, spec discordMessageSpec) (*discordMessage, error)
	EditChannelMessage(channelID, messageID string, spec discordMessageSpec) (*discordMessage, error)
	ClassifyMessageRESTError(error) discordMessageRESTErrorKind
	ChannelMessageDelete(channelID, messageID string) error
	ChannelMessagesBulkDelete(channelID string, messageIDs []string) error
}

type discordFreshGuildMemberRuntime interface {
	GuildMemberFresh(guildID, userID string) (*discordMember, error)
}

type disgoRuntime struct {
	client *disgobot.Client
}

type disgoVoiceGatewaySession struct {
	client *disgobot.Client
}

func newDisgoRuntime(client *disgobot.Client) discordRuntime {
	if client == nil {
		return nil
	}
	return &disgoRuntime{client: client}
}

func newDisgoVoiceGatewaySessionFromRuntime(runtime discordRuntime) disgovoice.Session {
	r, ok := runtime.(*disgoRuntime)
	if !ok || r == nil || r.client == nil {
		return nil
	}
	return &disgoVoiceGatewaySession{client: r.client}
}

func (s *disgoVoiceGatewaySession) VoiceStateUpdate(ctx context.Context, guildID, channelID string, mute, deaf bool) error {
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
	return s.client.UpdateVoiceState(ctx, parsedGuildID, channelIDPtr, mute, deaf)
}

func (r *disgoRuntime) SupportsGuildMemberHydration() bool {
	return r != nil && r.client != nil && r.client.Rest != nil
}

func (r *disgoRuntime) Open(ctx context.Context) error {
	if r == nil || r.client == nil {
		return fmt.Errorf("disgo client is unavailable")
	}
	if !r.client.HasGateway() {
		return nil
	}
	return r.client.OpenGateway(ctx)
}

func (r *disgoRuntime) Close(ctx context.Context) error {
	if r == nil || r.client == nil {
		return nil
	}
	r.client.Close(ctx)
	return nil
}

func (r *disgoRuntime) Channel(channelID string) (*discordChannel, error) {
	id, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return nil, err
	}
	if r != nil && r.client != nil && r.client.Caches != nil {
		if channel, ok := r.client.Caches.Channel(id); ok {
			return newDiscordChannelFromDisgoChannel(channel), nil
		}
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	channel, err := r.client.Rest.GetChannel(id)
	if err != nil {
		return nil, err
	}
	return newDiscordChannelFromDisgoChannel(channel), nil
}

func (r *disgoRuntime) Guild(guildID string) (*discordGuild, error) {
	id, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	if r != nil && r.client != nil && r.client.Caches != nil {
		if guild, ok := r.client.Caches.Guild(id); ok {
			return disgoGuildSnapshot(r.client, guild), nil
		}
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	guild, err := r.client.Rest.GetGuild(id, false)
	if err != nil {
		return nil, err
	}
	return disgoGuildSnapshot(r.client, disgodiscord.CacheGuild{Guild: guild.Guild}), nil
}

func (r *disgoRuntime) GuildRoles(guildID string) ([]*discordRole, error) {
	id, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	if r != nil && r.client != nil && r.client.Rest != nil {
		roles, err := r.client.Rest.GetRoles(id)
		if err != nil {
			return nil, err
		}
		return newDiscordRolesFromDisgo(roles), nil
	}
	if r != nil && r.client != nil && r.client.Caches != nil {
		roles := make([]*discordRole, 0)
		for role := range r.client.Caches.Roles(id) {
			roles = append(roles, newDiscordRoleFromDisgo(role))
		}
		if len(roles) > 0 {
			return roles, nil
		}
	}
	return nil, fmt.Errorf("disgo rest is unavailable")
}

func (r *disgoRuntime) GuildMember(guildID, userID string) (*discordMember, error) {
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
			return newDiscordMemberFromDisgo(member), nil
		}
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	member, err := r.client.Rest.GetMember(gID, uID)
	if err != nil {
		return nil, err
	}
	return newDiscordMemberFromDisgo(*member), nil
}

// GuildMemberFresh bypasses the local cache and returns Discord's current member state.
func (r *disgoRuntime) GuildMemberFresh(guildID, userID string) (*discordMember, error) {
	gID, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	uID, err := parseDisgoSnowflake(userID)
	if err != nil {
		return nil, err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	member, err := r.client.Rest.GetMember(gID, uID)
	if err != nil {
		return nil, err
	}
	return newDiscordMemberFromDisgo(*member), nil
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

func (r *disgoRuntime) ChannelMessages(channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error) {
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
	return newDiscordMessagesFromDisgo(messages), nil
}

func (r *disgoRuntime) ChannelMessage(channelID, messageID string) (*discordMessage, error) {
	cID, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return nil, err
	}
	mID, err := parseDisgoSnowflake(messageID)
	if err != nil {
		return nil, err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	message, err := r.client.Rest.GetMessage(cID, mID)
	if err != nil {
		return nil, err
	}
	return newDiscordMessageFromDisgo(*message), nil
}

func (r *disgoRuntime) CreateChannelMessage(channelID string, spec discordMessageSpec) (*discordMessage, error) {
	cID, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return nil, err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	message, err := r.client.Rest.CreateMessage(cID, spec.disgoMessageCreate())
	if err != nil {
		return nil, err
	}
	return newDiscordMessageFromDisgo(*message), nil
}

func (r *disgoRuntime) EditChannelMessage(channelID, messageID string, spec discordMessageSpec) (*discordMessage, error) {
	cID, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return nil, err
	}
	mID, err := parseDisgoSnowflake(messageID)
	if err != nil {
		return nil, err
	}
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, fmt.Errorf("disgo rest is unavailable")
	}
	message, err := r.client.Rest.UpdateMessage(cID, mID, spec.disgoMessageUpdate())
	if err != nil {
		return nil, err
	}
	return newDiscordMessageFromDisgo(*message), nil
}

func (r *disgoRuntime) ClassifyMessageRESTError(err error) discordMessageRESTErrorKind {
	return classifyDiscordMessageRESTError(err)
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
