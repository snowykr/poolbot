package bot

import "time"

const (
	// Message fetching and deletion constants
	MessageFetchBatchSize = 100                    // Number of messages to fetch per API call
	SingleDeleteSleep     = 100 * time.Millisecond // Delay between individual message deletions
	PageSleep             = 1 * time.Second        // Delay between pagination requests

	// Retry configuration
	MaxDiscordRetries = 1                      // Maximum number of retries for Discord API calls
	RetryDelay        = 100 * time.Millisecond // Delay before retrying failed Discord API calls
)
