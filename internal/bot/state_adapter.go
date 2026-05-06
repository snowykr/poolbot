package bot

import (
	"fmt"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/snowflake/v2"
)

type discordStateCache interface {
	State() *legacyState
	User() *legacyUser
	Guild(guildID string) (*legacyGuild, error)
	Member(guildID, userID string) (*legacyMember, error)
	MemberAdd(member *legacyMember) error
	Role(guildID, roleID string) (*legacyRole, error)
	Channel(channelID string) (*legacyChannel, error)
	UserChannelPermissions(userID, channelID string) (int64, error)
}

type legacyStateCache struct {
	session *legacySession
}

type disgoStateCache struct {
	client *disgobot.Client
}

func newLegacyStateCache(session *legacySession) discordStateCache {
	if session == nil {
		return nil
	}
	return &legacyStateCache{session: session}
}

func newDisgoStateCache(client *disgobot.Client) discordStateCache {
	if client == nil {
		return nil
	}
	return &disgoStateCache{client: client}
}

func (c *legacyStateCache) State() *legacyState {
	if c == nil || c.session == nil {
		return nil
	}
	return c.session.State
}

func (c *legacyStateCache) User() *legacyUser {
	state := c.State()
	if state == nil {
		return nil
	}
	if state.User == nil && state.Ready.User != nil {
		state.User = state.Ready.User
	}
	return state.User
}

func (c *legacyStateCache) Guild(guildID string) (*legacyGuild, error) {
	state, err := c.stateOrError()
	if err != nil {
		return nil, err
	}
	return state.Guild(guildID)
}

func (c *legacyStateCache) Member(guildID, userID string) (*legacyMember, error) {
	state, err := c.stateOrError()
	if err != nil {
		return nil, err
	}
	return state.Member(guildID, userID)
}

func (c *legacyStateCache) MemberAdd(member *legacyMember) error {
	state, err := c.stateOrError()
	if err != nil {
		return err
	}
	return state.MemberAdd(member)
}

func (c *legacyStateCache) Role(guildID, roleID string) (*legacyRole, error) {
	state, err := c.stateOrError()
	if err != nil {
		return nil, err
	}
	return state.Role(guildID, roleID)
}

func (c *legacyStateCache) Channel(channelID string) (*legacyChannel, error) {
	state, err := c.stateOrError()
	if err != nil {
		return nil, err
	}
	return state.Channel(channelID)
}

func (c *legacyStateCache) UserChannelPermissions(userID, channelID string) (int64, error) {
	state, err := c.stateOrError()
	if err != nil {
		return 0, err
	}
	return state.UserChannelPermissions(userID, channelID)
}

func (c *legacyStateCache) stateOrError() (*legacyState, error) {
	state := c.State()
	if state == nil {
		return nil, fmt.Errorf("discord state is unavailable")
	}
	return state, nil
}

func (c *disgoStateCache) State() *legacyState { return nil }

func (c *disgoStateCache) User() *legacyUser {
	if c == nil || c.client == nil {
		return nil
	}
	if c.client.Caches != nil {
		user, ok := c.client.Caches.SelfUser()
		if ok {
			converted, err := convertDisgoValue[legacyUser](user)
			if err == nil {
				return converted
			}
		}
	}
	if c.client.ApplicationID != 0 {
		return &legacyUser{ID: c.client.ApplicationID.String(), Bot: true}
	}
	return nil
}

func (c *disgoStateCache) Guild(guildID string) (*legacyGuild, error) {
	id, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	if c != nil && c.client != nil && c.client.Caches != nil {
		if guild, ok := c.client.Caches.Guild(id); ok {
			return disgoGuildSnapshot(c.client, guild)
		}
	}
	if c == nil || c.client == nil || c.client.Rest == nil {
		return nil, fmt.Errorf("disgo guild cache miss")
	}
	guild, err := c.client.Rest.GetGuild(id, false)
	if err != nil {
		return nil, err
	}
	if c.client.Caches != nil && c.client.Caches.CacheFlags().Has(disgocache.FlagGuilds) {
		c.client.Caches.AddGuild(guild.Guild)
	}
	return disgoGuildSnapshot(c.client, guild.Guild)
}

func disgoGuildSnapshot(client *disgobot.Client, guild disgodiscord.Guild) (*legacyGuild, error) {
	converted, err := convertDisgoValue[legacyGuild](guild)
	if err != nil {
		return nil, err
	}
	if client == nil || client.Caches == nil || guild.ID == 0 {
		return converted, nil
	}
	flags := client.Caches.CacheFlags()
	if flags.Has(disgocache.FlagMembers) {
		members := make([]disgodiscord.Member, 0, client.Caches.MembersLen(guild.ID))
		for member := range client.Caches.Members(guild.ID) {
			members = append(members, member)
		}
		convertedMembers, err := convertDisgoSliceValues[legacyMember](members)
		if err != nil {
			return nil, err
		}
		converted.Members = convertedMembers
	}
	if flags.Has(disgocache.FlagRoles) {
		roles := make([]disgodiscord.Role, 0, client.Caches.RolesLen(guild.ID))
		for role := range client.Caches.Roles(guild.ID) {
			roles = append(roles, role)
		}
		convertedRoles, err := convertDisgoSliceValues[legacyRole](roles)
		if err != nil {
			return nil, err
		}
		converted.Roles = convertedRoles
	}
	if flags.Has(disgocache.FlagChannels) {
		channels := make([]disgodiscord.GuildChannel, 0, client.Caches.ChannelsLen())
		for channel := range client.Caches.ChannelsForGuild(guild.ID) {
			channels = append(channels, channel)
		}
		convertedChannels, err := convertDisgoSliceValues[legacyChannel](channels)
		if err != nil {
			return nil, err
		}
		converted.Channels = convertedChannels
	}
	if flags.Has(disgocache.FlagVoiceStates) {
		voiceStates := make([]disgodiscord.VoiceState, 0, client.Caches.VoiceStatesLen(guild.ID))
		for voiceState := range client.Caches.VoiceStates(guild.ID) {
			voiceStates = append(voiceStates, voiceState)
		}
		convertedVoiceStates, err := convertDisgoSliceValues[legacyVoiceState](voiceStates)
		if err != nil {
			return nil, err
		}
		converted.VoiceStates = convertedVoiceStates
	}
	return converted, nil
}

func (c *disgoStateCache) Member(guildID, userID string) (*legacyMember, error) {
	gID, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	uID, err := parseDisgoSnowflake(userID)
	if err != nil {
		return nil, err
	}
	if c != nil && c.client != nil && c.client.Caches != nil {
		if member, ok := c.client.Caches.Member(gID, uID); ok {
			return convertDisgoValue[legacyMember](member)
		}
	}
	if c == nil || c.client == nil || c.client.Rest == nil {
		return nil, fmt.Errorf("disgo member cache miss")
	}
	member, err := c.client.Rest.GetMember(gID, uID)
	if err != nil {
		return nil, err
	}
	if c.client.Caches != nil && c.client.Caches.CacheFlags().Has(disgocache.FlagMembers) {
		c.client.Caches.AddMember(*member)
	}
	return convertDisgoValue[legacyMember](member)
}

func (c *disgoStateCache) MemberAdd(member *legacyMember) error {
	if member == nil {
		return nil
	}
	if c == nil || c.client == nil || c.client.Caches == nil {
		return fmt.Errorf("disgo caches unavailable")
	}
	if c.client.Caches.CacheFlags().Missing(disgocache.FlagMembers) {
		return nil
	}
	if member.User == nil {
		return fmt.Errorf("discord member user is unavailable")
	}
	guildID, err := parseDisgoSnowflake(member.GuildID)
	if err != nil {
		return err
	}
	userID, err := parseDisgoSnowflake(member.User.ID)
	if err != nil {
		return err
	}
	roleIDs := make([]snowflake.ID, 0, len(member.Roles))
	for _, roleID := range member.Roles {
		parsedRoleID, parseErr := parseDisgoSnowflake(roleID)
		if parseErr != nil {
			return parseErr
		}
		roleIDs = append(roleIDs, parsedRoleID)
	}
	converted := disgodiscord.Member{
		GuildID: guildID,
		User: disgodiscord.User{
			ID:       userID,
			Username: member.User.Username,
			Bot:      member.User.Bot,
		},
		RoleIDs: roleIDs,
		Deaf:    member.Deaf,
		Mute:    member.Mute,
		Pending: member.Pending,
		Flags:   disgodiscord.MemberFlags(member.Flags),
	}
	if member.Nick != "" {
		nick := member.Nick
		converted.Nick = &nick
	}
	if !member.JoinedAt.IsZero() {
		joinedAt := member.JoinedAt
		converted.JoinedAt = &joinedAt
	}
	c.client.Caches.AddMember(converted)
	return nil
}

func (c *disgoStateCache) Role(guildID, roleID string) (*legacyRole, error) {
	gID, err := parseDisgoSnowflake(guildID)
	if err != nil {
		return nil, err
	}
	rID, err := parseDisgoSnowflake(roleID)
	if err != nil {
		return nil, err
	}
	if c != nil && c.client != nil && c.client.Caches != nil {
		if role, ok := c.client.Caches.Role(gID, rID); ok {
			return convertDisgoValue[legacyRole](role)
		}
	}
	if c == nil || c.client == nil || c.client.Rest == nil {
		return nil, fmt.Errorf("disgo role cache miss")
	}
	roles, err := c.client.Rest.GetRoles(gID)
	if err != nil {
		return nil, err
	}
	for _, role := range roles {
		if c.client.Caches != nil && c.client.Caches.CacheFlags().Has(disgocache.FlagRoles) {
			c.client.Caches.AddRole(role)
		}
		if role.ID == rID {
			return convertDisgoValue[legacyRole](role)
		}
	}
	return nil, fmt.Errorf("disgo role cache miss")
}

func (c *disgoStateCache) Channel(channelID string) (*legacyChannel, error) {
	id, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return nil, err
	}
	if c != nil && c.client != nil && c.client.Caches != nil {
		if channel, ok := c.client.Caches.Channel(id); ok {
			return convertDisgoValue[legacyChannel](channel)
		}
	}
	if c == nil || c.client == nil || c.client.Rest == nil {
		return nil, fmt.Errorf("disgo channel cache miss")
	}
	channel, err := c.client.Rest.GetChannel(id)
	if err != nil {
		return nil, err
	}
	if guildChannel, ok := channel.(disgodiscord.GuildChannel); ok && c.client.Caches != nil && c.client.Caches.CacheFlags().Has(disgocache.FlagChannels) {
		c.client.Caches.AddChannel(guildChannel)
	}
	return convertDisgoValue[legacyChannel](channel)
}

func (c *disgoStateCache) UserChannelPermissions(userID, channelID string) (int64, error) {
	if c == nil || c.client == nil || c.client.Caches == nil {
		return 0, fmt.Errorf("disgo caches unavailable")
	}
	uID, err := parseDisgoSnowflake(userID)
	if err != nil {
		return 0, err
	}
	chID, err := parseDisgoSnowflake(channelID)
	if err != nil {
		return 0, err
	}
	channel, ok := c.client.Caches.Channel(chID)
	if !ok {
		if _, err := c.Channel(channelID); err != nil {
			return 0, err
		}
		channel, ok = c.client.Caches.Channel(chID)
		if !ok {
			return 0, fmt.Errorf("disgo channel cache miss")
		}
	}
	guildID := channel.GuildID()
	member, ok := c.client.Caches.Member(guildID, uID)
	if !ok {
		if _, err := c.Member(guildID.String(), userID); err != nil {
			return 0, err
		}
		member, ok = c.client.Caches.Member(guildID, uID)
		if !ok {
			return 0, fmt.Errorf("disgo member cache miss")
		}
	}
	if _, ok := c.client.Caches.Guild(guildID); !ok {
		if _, err := c.Guild(guildID.String()); err != nil {
			return 0, err
		}
		if _, ok := c.client.Caches.Guild(guildID); !ok {
			return 0, fmt.Errorf("disgo guild cache miss")
		}
	}
	if _, ok := c.client.Caches.Role(guildID, guildID); !ok {
		if _, err := c.Role(guildID.String(), guildID.String()); err != nil {
			return 0, err
		}
		if _, ok := c.client.Caches.Role(guildID, guildID); !ok {
			return 0, fmt.Errorf("disgo role cache miss")
		}
	}
	for _, roleID := range member.RoleIDs {
		if _, ok := c.client.Caches.Role(guildID, roleID); ok {
			continue
		}
		if _, err := c.Role(guildID.String(), roleID.String()); err != nil {
			return 0, err
		}
		if _, ok := c.client.Caches.Role(guildID, roleID); !ok {
			return 0, fmt.Errorf("disgo role cache miss")
		}
	}
	return int64(c.client.Caches.MemberPermissionsInChannel(channel, member)), nil
}
