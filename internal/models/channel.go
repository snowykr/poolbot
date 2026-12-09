package models

import (
	"time"
)

// TimerCleanupMinimumIntervalSeconds is the minimum supported timer cleanup TTL in seconds.
const TimerCleanupMinimumIntervalSeconds = 60

// TimerCleanupMaximumIntervalSeconds is the maximum supported timer cleanup TTL in seconds.
const TimerCleanupMaximumIntervalSeconds = 600

// CleanupPermissionDenialLimit is the number of committed denial rounds before suspension.
const CleanupPermissionDenialLimit = 3

// Channel stores a persisted channel cleanup configuration, including any permission hold.
type Channel struct {
	ID                    int64      `db:"id"`
	GuildID               string     `db:"guild_id"`
	ChannelID             string     `db:"channel_id"`
	Enabled               bool       `db:"enabled"`
	Option                string     `db:"option"`
	Interval              int        `db:"interval"`
	ConfigGeneration      int64      `db:"config_generation"`
	PolicyRevision        int64      `db:"policy_revision"`
	DeniedAttempts        int        `db:"denied_attempts"`
	DeniedRetryAt         *time.Time `db:"denied_retry_at"`
	PermissionSuspendedAt *time.Time `db:"permission_suspended_at"`
	LastActivity          *time.Time `db:"last_activity"`
	CreatedAt             time.Time  `db:"created_at"`
	UpdatedAt             time.Time  `db:"updated_at"`
}

// ChannelConfig stores runtime input used to configure channel cleanup.
type ChannelConfig struct {
	GuildID          string
	ChannelID        string
	Enabled          bool
	Option           string
	Interval         int
	ConfigGeneration *int64
	LastActivity     *time.Time
}

// InactiveRearmDecision is the scheduling metadata returned by an inactive-mode activity update.
type InactiveRearmDecision struct {
	Option           string
	Interval         int
	ConfigGeneration int64
}
