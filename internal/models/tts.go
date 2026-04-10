package models

import (
	"time"
)

const (
	// TTSRoleGrantStatePending marks a bot-owned grant that has not yet been durably confirmed as tracked.
	TTSRoleGrantStatePending = "pending"
	// TTSRoleGrantStateTracked marks a bot-owned grant that is durably tracked and eligible for cleanup.
	TTSRoleGrantStateTracked = "tracked"
	// TTSRoleGrantStateUnconfirmed marks an ambiguous grant whose ownership must not be inferred from passive role presence.
	TTSRoleGrantStateUnconfirmed = "unconfirmed"
)

// TTSChannel stores the persisted guild-scoped TTS access configuration.
type TTSChannel struct {
	ID                int64     `db:"id"`
	GuildID           string    `db:"guild_id"`
	ChannelID         *string   `db:"channel_id"`
	ExternalBotUserID *string   `db:"external_tts_bot_user_id"`
	ChatRoleID        *string   `db:"chat_role_id"`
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
	Enabled           bool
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

// TTSUserVoice stores the database model for a user's TTS voice selection.
type TTSUserVoice struct {
	ID        int64     `db:"id"`
	UserID    string    `db:"user_id"`
	GuildID   string    `db:"guild_id"`
	Voice     string    `db:"voice"` // male1, male2, female1, female2
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}
