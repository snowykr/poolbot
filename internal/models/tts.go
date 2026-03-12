package models

import (
	"time"
)

// TTSChannel stores the database model for a TTS-enabled channel.
type TTSChannel struct {
	ID        int64     `db:"id"`
	GuildID   string    `db:"guild_id"`
	ChannelID string    `db:"channel_id"`
	Enabled   bool      `db:"enabled"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

// TTSChannelConfig stores runtime input for TTS channel configuration.
type TTSChannelConfig struct {
	GuildID   string
	ChannelID string
	Enabled   bool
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
