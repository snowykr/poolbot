package bot

import "time"

const (
	// MessageFetchBatchSize is the number of messages to fetch per API call.
	MessageFetchBatchSize = 100
	// MessageDeleteBatchSize is the maximum number of messages to delete in one batch.
	MessageDeleteBatchSize = 100
	// ExpiryBatchingMaxDelay is the maximum wait before releasing not-yet-due expiry claims.
	ExpiryBatchingMaxDelay = 250 * time.Millisecond
	// ExpiryRetryInitialDelay is the base retry delay for expiry queue retries.
	ExpiryRetryInitialDelay = 1 * time.Second
	// ExpiryRetryMaxDelay is the maximum retry delay for expiry queue retries.
	ExpiryRetryMaxDelay = 30 * time.Second
	// SingleDeleteSleep is the delay between individual message deletions.
	SingleDeleteSleep = 100 * time.Millisecond
	// PageSleep is the delay between pagination requests.
	PageSleep = 1 * time.Second

	// MaxDiscordRetries is the maximum number of retries for Discord API calls.
	MaxDiscordRetries = 1
	// RetryDelay is the delay before retrying failed Discord API calls.
	RetryDelay = 100 * time.Millisecond
)
