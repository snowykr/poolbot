package models

import (
	"time"
)

const (
	// TTSRoleGrantStatePending marks a bot-owned grant that has not yet been durably confirmed as tracked.
	TTSRoleGrantStatePending = "pending"
	// TTSRoleGrantStateTracked marks a bot-owned grant that is durably tracked and eligible for cleanup.
	TTSRoleGrantStateTracked = "tracked"
	// TTSRoleGrantStateIntentOnly marks a recorded pre-add intent that does not own the role.
	TTSRoleGrantStateIntentOnly = "intent_only"
	// TTSRoleGrantStateUnconfirmed marks an ambiguous grant whose ownership is unknown.
	TTSRoleGrantStateUnconfirmed = "unconfirmed"
	// TTSRoleGrantStateAppliedUnconfirmed marks an applied but unresolved add that does not own the role.
	TTSRoleGrantStateAppliedUnconfirmed = "applied_unconfirmed"
)

// TTSChannel stores the persisted guild-scoped TTS access configuration.
// Repository reads return its timestamps in UTC.
type TTSChannel struct {
	ID                int64     `db:"id"`
	GuildID           string    `db:"guild_id"`
	ChannelID         *string   `db:"channel_id"`
	ExternalBotUserID *string   `db:"external_tts_bot_user_id"`
	ChatRoleID        *string   `db:"chat_role_id"`
	ConfigGeneration  int64     `db:"config_generation"`
	Enabled           bool      `db:"enabled"`
	CreatedAt         time.Time `db:"created_at"`
	UpdatedAt         time.Time `db:"updated_at"`
}

// TTSChannelConfig stores runtime input for TTS channel configuration.
type TTSChannelConfig struct {
	GuildID           string
	ChannelID         *string
	ExternalBotUserID *string
	ChatRoleID        *string
	ConfigGeneration  int64
	Enabled           bool
}

// MusicChannel stores the persisted guild-scoped music text-channel configuration.
type MusicChannel struct {
	ID               int64      `db:"id"`
	GuildID          string     `db:"guild_id"`
	ChannelID        *string    `db:"channel_id"`
	PanelMessageID   *string    `db:"panel_message_id"`
	PanelRepostAfter *time.Time `db:"panel_repost_after"`
	ConfigGeneration int64      `db:"config_generation"`
	Enabled          bool       `db:"enabled"`
	CreatedAt        time.Time  `db:"created_at"`
	UpdatedAt        time.Time  `db:"updated_at"`
}

// MusicChannelConfig stores runtime input for music channel configuration.
type MusicChannelConfig struct {
	GuildID          string
	ChannelID        *string
	PanelMessageID   *string
	PanelRepostAfter *time.Time
	ConfigGeneration int64
	Enabled          bool
}

// TTSRoleGrant stores a bot-managed chat-role grant owned by the TTS access system.
type TTSRoleGrant struct {
	GuildID   string    `db:"guild_id"`
	UserID    string    `db:"user_id"`
	RoleID    string    `db:"role_id"`
	State     string    `db:"state"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

// TTSRoleGrantRecovery is the fallback ownership marker kept when the role-grant row could not be written.
type TTSRoleGrantRecovery struct {
	GuildID   string    `db:"guild_id"`
	UserID    string    `db:"user_id"`
	RoleID    string    `db:"role_id"`
	State     string    `db:"state"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

// TTSRoleGrantReceipt is the last-resort ownership marker kept when the recovery row could not be written either.
type TTSRoleGrantReceipt struct {
	GuildID   string    `db:"guild_id"`
	UserID    string    `db:"user_id"`
	RoleID    string    `db:"role_id"`
	State     string    `db:"state"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

// TTSUserVoice stores the database model for a user's TTS voice selection.
// Repository reads return its timestamps in UTC.
type TTSUserVoice struct {
	ID        int64     `db:"id"`
	UserID    string    `db:"user_id"`
	GuildID   string    `db:"guild_id"`
	VoiceKey  string    `db:"voice_key"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}
