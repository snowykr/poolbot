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
)
