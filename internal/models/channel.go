package models

import (
	"time"
)

const (
	// Cleanup modes
	CleanupModeBatch     = "batch"      // Delete only the most recent N messages per cleanup cycle
	CleanupModeFull      = "full"       // Delete ALL messages in the channel
	CleanupModeTimeBased = "time-based" // Delete messages from the last N hours

	// Discord API constraints
	MaxBatchSize = 100 // Maximum number of messages that can be bulk deleted per Discord API call
)

type Channel struct {
	ID              int64      `db:"id"`
	GuildID         string     `db:"guild_id"`
	ChannelID       string     `db:"channel_id"`
	Enabled         bool       `db:"enabled"`
	Option          string     `db:"option"`
	Interval        int        `db:"interval"`
	LastActivity    *time.Time `db:"last_activity"`
	CleanupMode     string     `db:"cleanup_mode"`
	BatchSize       int        `db:"batch_size"`
	TimeWindowHours *int       `db:"time_window_hours"`
	CreatedAt       time.Time  `db:"created_at"`
	UpdatedAt       time.Time  `db:"updated_at"`
}

type ChannelConfig struct {
	GuildID         string
	ChannelID       string
	Enabled         bool
	Option          string
	Interval        int
	LastActivity    *time.Time
	CleanupMode     string
	BatchSize       int
	TimeWindowHours *int
}
