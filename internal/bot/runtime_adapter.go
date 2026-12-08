package bot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"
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

type discordContextChannelRuntime interface {
	channelWithContext(ctx context.Context, channelID string) (*discordChannel, error)
}

type discordFreshGuildMemberRuntime interface {
	GuildMemberFresh(guildID, userID string) (*discordMember, error)
}

type discordFreshCleanupPermissionsRuntime interface {
	FreshCleanupReactivationPermissions(ctx context.Context, guildID, channelID, memberID string, memberRoleIDs []string) (botPermissions int64, memberHasNamedCleanupRole bool, err error)
}

type discordGuardedCleanupMessageRuntime interface {
	channelMessagesWithDispatch(dispatch *cleanupMessageDispatch, channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error)
	channelMessageDeleteWithDispatch(dispatch *cleanupMessageDispatch, channelID, messageID string) error
	channelMessagesBulkDeleteWithDispatch(dispatch *cleanupMessageDispatch, channelID string, messageIDs []string) error
}

func (d *cleanupMessageDispatch) sendREST(send func(...disgorest.RequestOpt) error) error {
	if d == nil {
		return send()
	}
	var rejected error
	err := send(disgorest.WithCtx(d.ctx), disgorest.WithCheck(func() bool {
		// disgo runs this after rate-limit waiting, including on each internal retry.
		rejected = d.validate()
		return rejected == nil
	}))
	if rejected != nil {
		return rejected
	}
	return err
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
	return r.channel(channelID)
}

func (r *disgoRuntime) channelWithContext(ctx context.Context, channelID string) (*discordChannel, error) {
	return r.channel(channelID, disgorest.WithCtx(ctx))
}

func (r *disgoRuntime) channel(channelID string, opts ...disgorest.RequestOpt) (*discordChannel, error) {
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
	channel, err := r.client.Rest.GetChannel(id, opts...)
	if err != nil {
		return nil, err
	}
	return newDiscordChannelFromDisgoChannel(channel), nil
}

func isExactDiscordChannelGone(err error) bool {
	var apiErr *disgorest.Error
	return errors.As(err, &apiErr) && apiErr != nil && apiErr.Code == disgorest.JSONErrorCodeUnknownChannel &&
		apiErr.Response != nil && apiErr.Response.StatusCode == http.StatusNotFound
}

func isDiscordNonGuildChannel(channel *discordChannel) bool {
	kind := disgodiscord.ChannelType(channel.Type)
	return channel.GuildID == "" && (kind == disgodiscord.ChannelTypeDM || kind == disgodiscord.ChannelTypeGroupDM)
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

// FreshCleanupReactivationPermissions reads permission inputs directly from Discord.
// Only the authenticated session's self identity is read from the live cache.
func (r *disgoRuntime) FreshCleanupReactivationPermissions(ctx context.Context, guildID, channelID, memberID string, memberRoleIDs []string) (botPermissions int64, memberHasNamedCleanupRole bool, err error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if _, ok := ctx.Deadline(); !ok {
		return 0, false, fmt.Errorf("fresh cleanup permissions require a context deadline")
	}
	if r == nil || r.client == nil || r.client.Rest == nil || r.client.Caches == nil {
		return 0, false, fmt.Errorf("disgo session is unavailable")
	}
	self, ok := r.client.Caches.SelfUser()
	if !ok || self.ID == 0 || !self.Bot {
		return 0, false, fmt.Errorf("authenticated Discord bot identity is unavailable")
	}
	gID, err := parseDisgoSnowflake(guildID)
	if err != nil || gID == 0 {
		return 0, false, fmt.Errorf("invalid guild ID for fresh cleanup permissions")
	}
	cID, err := parseDisgoSnowflake(channelID)
	if err != nil || cID == 0 {
		return 0, false, fmt.Errorf("invalid channel ID for fresh cleanup permissions")
	}
	var callerID snowflake.ID
	if memberID != "" {
		callerID, err = parseDisgoSnowflake(memberID)
		if err != nil || callerID == 0 {
			return 0, false, fmt.Errorf("invalid caller ID for fresh cleanup permissions")
		}
	} else if len(memberRoleIDs) != 0 {
		return 0, false, fmt.Errorf("caller ID is required to verify named cleanup roles")
	}
	snapshotRoles := make(map[snowflake.ID]struct{}, len(memberRoleIDs))
	for _, roleID := range memberRoleIDs {
		id, err := parseDisgoSnowflake(roleID)
		if err != nil || id == 0 || id == gID {
			return 0, false, fmt.Errorf("invalid caller role ID for fresh cleanup permissions")
		}
		snapshotRoles[id] = struct{}{}
	}

	rest := r.client.Rest
	opts := disgorest.WithCtx(ctx)
	// The disgo calculator uses its caches for guild ownership and role permissions.
	// Populate a throwaway instance, never the client's event-driven caches.
	proof := disgocache.New(disgocache.WithCaches(disgocache.FlagGuilds, disgocache.FlagRoles))
	if callerID != 0 {
		// Reject an unverified caller before fetching evidence about the bot.
		if err := loadFreshCleanupRoles(rest, opts, proof, gID); err != nil {
			return 0, false, err
		}
		caller, err := freshCleanupMember(rest, opts, proof, gID, callerID)
		if err != nil {
			return 0, false, err
		}
		for _, roleID := range caller.RoleIDs {
			if _, ok := snapshotRoles[roleID]; !ok {
				continue
			}
			role, _ := proof.Role(gID, roleID) // All member roles were validated.
			for _, required := range deleteCommandRoleNames {
				if strings.EqualFold(role.Name, required) {
					memberHasNamedCleanupRole = true
					break
				}
			}
			if memberHasNamedCleanupRole {
				break
			}
		}
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		if !memberHasNamedCleanupRole {
			return 0, false, nil
		}
	}

	channel, err := freshCleanupTextChannel(rest, opts, gID, cID)
	if err != nil {
		return 0, false, err
	}
	guild, err := rest.GetGuild(gID, false, opts)
	if err != nil {
		return 0, false, fmt.Errorf("fetch cleanup guild: %w", err)
	}
	if guild == nil || guild.ID != gID || guild.OwnerID == 0 {
		return 0, false, fmt.Errorf("invalid cleanup guild returned by Discord")
	}
	proof.AddGuild(disgodiscord.CacheGuild{Guild: guild.Guild})
	if callerID == 0 {
		if err := loadFreshCleanupRoles(rest, opts, proof, gID); err != nil {
			return 0, false, err
		}
	}
	botMember, err := freshCleanupMember(rest, opts, proof, gID, self.ID)
	if err != nil {
		return 0, false, err
	}
	if !botMember.User.Bot {
		return 0, false, fmt.Errorf("non-bot member returned for the authenticated bot")
	}
	permissions := proof.MemberPermissionsInChannel(channel, botMember)
	// Administrator is a guild permission, not a channel overwrite grant.
	if permissions.Has(disgodiscord.PermissionAdministrator) && !proof.MemberPermissions(botMember).Has(disgodiscord.PermissionAdministrator) {
		permissions = permissions.Remove(disgodiscord.PermissionAdministrator)
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	return int64(permissions), memberHasNamedCleanupRole, nil
}

func loadFreshCleanupRoles(rest disgorest.Client, opts disgorest.RequestOpt, proof disgocache.RoleCache, guildID snowflake.ID) error {
	var roles []struct {
		ID          snowflake.ID              `json:"id"`
		GuildID     *snowflake.ID             `json:"guild_id"`
		Name        string                    `json:"name"`
		Permissions *disgodiscord.Permissions `json:"permissions"`
	}
	// GetRoles and GetMember fill GuildID from the request, hiding conflicting
	// values. Keep the route's guild scope and validate any explicit wire ID.
	if err := rest.Do(disgorest.GetRoles.Compile(nil, guildID), nil, &roles, opts); err != nil {
		return fmt.Errorf("fetch cleanup guild roles: %w", err)
	}
	for _, role := range roles {
		if role.ID == 0 || (role.GuildID != nil && *role.GuildID != guildID) || role.Permissions == nil || *role.Permissions < 0 || role.Name == "" {
			return fmt.Errorf("invalid cleanup guild role returned by Discord")
		}
		if _, duplicate := proof.Role(guildID, role.ID); duplicate {
			return fmt.Errorf("duplicate cleanup guild roles returned by Discord")
		}
		proof.AddRole(disgodiscord.Role{ID: role.ID, GuildID: guildID, Name: role.Name, Permissions: *role.Permissions})
	}
	if _, ok := proof.Role(guildID, guildID); !ok {
		return fmt.Errorf("missing everyone role in Discord cleanup guild response")
	}
	return nil
}

func freshCleanupTextChannel(rest disgorest.Client, opts disgorest.RequestOpt, guildID, channelID snowflake.ID) (disgodiscord.GuildTextChannel, error) {
	var channel disgodiscord.GuildTextChannel
	var raw json.RawMessage
	if err := rest.Do(disgorest.GetChannel.Compile(nil, channelID), nil, &raw, opts); err != nil {
		return channel, fmt.Errorf("fetch cleanup channel: %w", err)
	}
	// Disgo's typed unmarshal treats omitted type as text and omitted masks as
	// zero. Check presence before asking it to calculate permissions.
	var response struct {
		Type       *disgodiscord.ChannelType `json:"type"`
		Overwrites []struct {
			ID    snowflake.ID                          `json:"id"`
			Type  *disgodiscord.PermissionOverwriteType `json:"type"`
			Allow *disgodiscord.Permissions             `json:"allow"`
			Deny  *disgodiscord.Permissions             `json:"deny"`
		} `json:"permission_overwrites"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return channel, fmt.Errorf("decode cleanup channel: %w", err)
	}
	if response.Type == nil || *response.Type != disgodiscord.ChannelTypeGuildText || response.Overwrites == nil {
		return channel, fmt.Errorf("incomplete cleanup text channel returned by Discord")
	}
	seen := make(map[snowflake.ID]struct{}, len(response.Overwrites))
	for _, overwrite := range response.Overwrites {
		if overwrite.ID == 0 || overwrite.Type == nil || (*overwrite.Type != disgodiscord.PermissionOverwriteTypeRole && *overwrite.Type != disgodiscord.PermissionOverwriteTypeMember) ||
			overwrite.Allow == nil || overwrite.Deny == nil || *overwrite.Allow < 0 || *overwrite.Deny < 0 {
			return channel, fmt.Errorf("invalid cleanup channel overwrite returned by Discord")
		}
		if _, duplicate := seen[overwrite.ID]; duplicate {
			return channel, fmt.Errorf("duplicate cleanup channel overwrites returned by Discord")
		}
		seen[overwrite.ID] = struct{}{}
	}
	if err := channel.UnmarshalJSON(raw); err != nil {
		return channel, fmt.Errorf("decode cleanup text channel: %w", err)
	}
	if channel.GuildID() != guildID || channel.ID() != channelID {
		return channel, fmt.Errorf("mismatched cleanup channel or guild returned by Discord")
	}
	return channel, nil
}

func freshCleanupMember(rest disgorest.Client, opts disgorest.RequestOpt, roles disgocache.RoleCache, guildID, userID snowflake.ID) (disgodiscord.Member, error) {
	var response struct {
		disgodiscord.Member
		GuildID *snowflake.ID `json:"guild_id"`
	}
	if err := rest.Do(disgorest.GetMember.Compile(nil, guildID, userID), nil, &response, opts); err != nil {
		return disgodiscord.Member{}, fmt.Errorf("fetch cleanup guild member %s: %w", userID, err)
	}
	member := response.Member
	if member.User.ID != userID || (response.GuildID != nil && *response.GuildID != guildID) || member.RoleIDs == nil {
		return disgodiscord.Member{}, fmt.Errorf("incomplete or mismatched cleanup guild member returned by Discord")
	}
	for _, roleID := range member.RoleIDs {
		if _, ok := roles.Role(guildID, roleID); !ok {
			return disgodiscord.Member{}, fmt.Errorf("missing member role in Discord cleanup guild response")
		}
	}
	member.GuildID = guildID
	return member, nil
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
	return r.channelMessagesWithDispatch(nil, channelID, limit, beforeID, afterID, aroundID)
}

func (r *disgoRuntime) channelMessagesWithDispatch(dispatch *cleanupMessageDispatch, channelID string, limit int, beforeID, afterID, aroundID string) ([]*discordMessage, error) {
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
	var messages []disgodiscord.Message
	err = dispatch.sendREST(func(opts ...disgorest.RequestOpt) error {
		var err error
		messages, err = r.client.Rest.GetMessages(cID, around, before, after, limit, opts...)
		return err
	})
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
	return r.channelMessageDeleteWithDispatch(nil, channelID, messageID)
}

func (r *disgoRuntime) channelMessageDeleteWithDispatch(dispatch *cleanupMessageDispatch, channelID, messageID string) error {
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
	return dispatch.sendREST(func(opts ...disgorest.RequestOpt) error {
		return r.client.Rest.DeleteMessage(cID, mID, opts...)
	})
}

func (r *disgoRuntime) ChannelMessagesBulkDelete(channelID string, messageIDs []string) error {
	return r.channelMessagesBulkDeleteWithDispatch(nil, channelID, messageIDs)
}

func (r *disgoRuntime) channelMessagesBulkDeleteWithDispatch(dispatch *cleanupMessageDispatch, channelID string, messageIDs []string) error {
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
	return dispatch.sendREST(func(opts ...disgorest.RequestOpt) error {
		return r.client.Rest.BulkDeleteMessages(cID, ids, opts...)
	})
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
