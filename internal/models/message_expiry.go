package models

import "time"

const (
	// MessageExpirySourceUserMessage marks expiry rows created from regular user messages.
	MessageExpirySourceUserMessage = "user_message"
	// MessageExpirySourceBotFollowup marks expiry rows created from bot follow-up messages.
	MessageExpirySourceBotFollowup = "bot_followup"
	// MessageExpirySourceMusicURLNotice marks transient channel notices created by raw music URL ingress.
	MessageExpirySourceMusicURLNotice = "music_url_notice"

	// MessageExpiryStatePending means the expiry is queued and claimable when due.
	MessageExpiryStatePending = "pending"
	// MessageExpiryStateLeased means the expiry is currently leased by a worker.
	MessageExpiryStateLeased = "leased"
	// MessageExpiryStateDeleting means the expiry has been authorized for delete and is awaiting finalization.
	MessageExpiryStateDeleting = "deleting"
	// MessageExpiryStateFailed means the expiry hit a permanent failure and stopped retrying.
	MessageExpiryStateFailed = "failed"
)

// MessageExpiry stores the per-message exact deletion schedule and worker lease state.
type MessageExpiry struct {
	ID               int64      `db:"id"`
	GuildID          string     `db:"guild_id"`
	ChannelID        string     `db:"channel_id"`
	MessageID        string     `db:"message_id"`
	Source           string     `db:"source"`
	CreatedAt        time.Time  `db:"created_at"`
	ExpiresAt        time.Time  `db:"expires_at"`
	AvailableAt      time.Time  `db:"available_at"`
	ConfigGeneration int64      `db:"config_generation"`
	Attempts         int        `db:"attempts"`
	State            string     `db:"state"`
	LeaseToken       *string    `db:"lease_token"`
	LeaseUntil       *time.Time `db:"lease_until"`
	WorkerID         *string    `db:"worker_id"`
	LastError        *string    `db:"last_error"`
	InsertedAt       time.Time  `db:"inserted_at"`
	UpdatedAt        time.Time  `db:"updated_at"`
}
