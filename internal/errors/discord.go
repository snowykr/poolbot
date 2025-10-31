package errors

import (
	"encoding/json"
	"fmt"
	"time"
)

// DiscordAPIError represents errors that occur during Discord API operations
type DiscordAPIError struct {
	Code      ErrorCode              `json:"code"`
	Message   string                 `json:"message"`
	Cause     error                  `json:"-"`
	Category  ErrorCategory          `json:"category"`
	Timestamp time.Time              `json:"timestamp"`
	Context   map[string]interface{} `json:"context,omitempty"`
	// Discord-specific fields
	ChannelID   string `json:"channel_id,omitempty"`
	GuildID     string `json:"guild_id,omitempty"`
	MessageID   string `json:"message_id,omitempty"`
	Endpoint    string `json:"endpoint,omitempty"`
	HTTPStatus  int    `json:"http_status,omitempty"`
	RetryAfter  int    `json:"retry_after,omitempty"` // seconds
}

// Error implements the error interface
func (e *DiscordAPIError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap implements error unwrapping for Go 1.13+
func (e *DiscordAPIError) Unwrap() error {
	return e.Cause
}

// MarshalJSON implements JSON marshaling for structured logging
func (e *DiscordAPIError) MarshalJSON() ([]byte, error) {
	type Alias DiscordAPIError
	aux := &struct {
		*Alias
		CauseString string `json:"cause,omitempty"`
	}{
		Alias: (*Alias)(e),
	}
	if e.Cause != nil {
		aux.CauseString = e.Cause.Error()
	}
	return json.Marshal(aux)
}

// NewDiscordRateLimitError creates a new Discord rate limit error
func NewDiscordRateLimitError(retryAfter int, endpoint string) *DiscordAPIError {
	return &DiscordAPIError{
		Code:       ErrDiscordRateLimit,
		Message:    "Discord API rate limit exceeded",
		Cause:      nil,
		Category:   CategoryTransient,
		Timestamp:  time.Now().UTC(),
		Endpoint:   endpoint,
		RetryAfter: retryAfter,
		HTTPStatus: 429,
	}
}

// NewDiscordPermissionError creates a new Discord permission error
func NewDiscordPermissionError(operation string, channelID string) *DiscordAPIError {
	return &DiscordAPIError{
		Code:      ErrDiscordPermission,
		Message:   "Insufficient permissions for Discord operation",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		ChannelID: channelID,
		Context: map[string]interface{}{
			"operation": operation,
		},
	}
}

// NewDiscordNetworkError creates a new Discord network error
func NewDiscordNetworkError(cause error, endpoint string) *DiscordAPIError {
	return &DiscordAPIError{
		Code:      ErrDiscordNetwork,
		Message:   "Network error while communicating with Discord API",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		Endpoint:  endpoint,
	}
}

// NewDiscordInvalidTokenError creates a new Discord invalid token error
func NewDiscordInvalidTokenError(cause error) *DiscordAPIError {
	return &DiscordAPIError{
		Code:      ErrDiscordInvalidToken,
		Message:   "Invalid Discord bot token",
		Cause:     cause,
		Category:  CategoryCritical,
		Timestamp: time.Now().UTC(),
	}
}

// NewDiscordChannelNotFoundError creates a new Discord channel not found error
func NewDiscordChannelNotFoundError(channelID string) *DiscordAPIError {
	return &DiscordAPIError{
		Code:      ErrDiscordChannelNotFound,
		Message:   "Discord channel not found",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		ChannelID: channelID,
	}
}

// NewDiscordMessageFetchError creates a new Discord message fetch error
func NewDiscordMessageFetchError(cause error, channelID string) *DiscordAPIError {
	return &DiscordAPIError{
		Code:      ErrDiscordMessageFetch,
		Message:   "Failed to fetch messages from Discord channel",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		ChannelID: channelID,
	}
}

// NewDiscordMessageDeleteError creates a new Discord message delete error
func NewDiscordMessageDeleteError(cause error, channelID, messageID string) *DiscordAPIError {
	return &DiscordAPIError{
		Code:      ErrDiscordMessageDelete,
		Message:   "Failed to delete message from Discord channel",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		ChannelID: channelID,
		MessageID: messageID,
	}
}

// NewDiscordSessionOpenError creates a new Discord session open error
func NewDiscordSessionOpenError(cause error) *DiscordAPIError {
	return &DiscordAPIError{
		Code:      ErrDiscordSessionOpen,
		Message:   "Failed to open Discord session",
		Cause:     cause,
		Category:  CategoryCritical,
		Timestamp: time.Now().UTC(),
	}
}
