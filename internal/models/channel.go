package models

import (
	"time"
)

// Channel stores a persisted channel cleanup configuration.
type Channel struct {
	ID           int64      `db:"id"`
	GuildID      string     `db:"guild_id"`
	ChannelID    string     `db:"channel_id"`
	Enabled      bool       `db:"enabled"`
	Option       string     `db:"option"`
	Interval     int        `db:"interval"`
	LastActivity *time.Time `db:"last_activity"`
	CreatedAt    time.Time  `db:"created_at"`
	UpdatedAt    time.Time  `db:"updated_at"`
}

// ChannelConfig stores runtime input used to configure channel cleanup.
type ChannelConfig struct {
	GuildID      string
	ChannelID    string
	Enabled      bool
	Option       string
	Interval     int
	LastActivity *time.Time
}
