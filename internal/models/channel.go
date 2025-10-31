package models

import (
	"time"
)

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

type ChannelConfig struct {
	GuildID      string
	ChannelID    string
	Enabled      bool
	Option       string
	Interval     int
	LastActivity *time.Time
}
