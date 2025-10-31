package errors

import (
	"encoding/json"
	"fmt"
	"time"
)

// ErrorCode represents a unique error identifier
type ErrorCode string

// Error categories and codes
const (
	// Database error codes
	ErrDatabaseConnection   ErrorCode = "DB_CONNECTION"
	ErrDatabaseTransaction  ErrorCode = "DB_TRANSACTION"
	ErrDatabaseQuery        ErrorCode = "DB_QUERY"
	ErrDatabaseMigration    ErrorCode = "DB_MIGRATION"
	ErrDatabaseNotFound     ErrorCode = "DB_NOT_FOUND"
	ErrDatabaseConstraint   ErrorCode = "DB_CONSTRAINT"

	// Discord API error codes
	ErrDiscordRateLimit     ErrorCode = "DISCORD_RATE_LIMIT"
	ErrDiscordPermission    ErrorCode = "DISCORD_PERMISSION"
	ErrDiscordNetwork       ErrorCode = "DISCORD_NETWORK"
	ErrDiscordInvalidToken  ErrorCode = "DISCORD_INVALID_TOKEN"
	ErrDiscordChannelNotFound ErrorCode = "DISCORD_CHANNEL_NOT_FOUND"
	ErrDiscordMessageFetch  ErrorCode = "DISCORD_MESSAGE_FETCH"
	ErrDiscordMessageDelete ErrorCode = "DISCORD_MESSAGE_DELETE"
	ErrDiscordSessionOpen   ErrorCode = "DISCORD_SESSION_OPEN"

	// Config error codes
	ErrConfigInvalid        ErrorCode = "CONFIG_INVALID"
	ErrConfigMissing        ErrorCode = "CONFIG_MISSING"
	ErrConfigParse          ErrorCode = "CONFIG_PARSE"
	ErrConfigTimezone       ErrorCode = "CONFIG_TIMEZONE"

	// Task error codes
	ErrTaskAlreadyRunning   ErrorCode = "TASK_ALREADY_RUNNING"
	ErrTaskNotFound         ErrorCode = "TASK_NOT_FOUND"
	ErrTaskCancelled        ErrorCode = "TASK_CANCELLED"
	ErrTaskFailed           ErrorCode = "TASK_FAILED"
	ErrTaskStartFailed      ErrorCode = "TASK_START_FAILED"
	ErrTaskStopFailed       ErrorCode = "TASK_STOP_FAILED"

	// Validation error codes
	ErrInvalidInterval      ErrorCode = "INVALID_INTERVAL"
	ErrInvalidChannelID     ErrorCode = "INVALID_CHANNEL_ID"
	ErrInvalidGuildID       ErrorCode = "INVALID_GUILD_ID"
	ErrInvalidDuration      ErrorCode = "INVALID_DURATION"
	ErrInvalidInput         ErrorCode = "INVALID_INPUT"
)

// ErrorCategory represents the classification of an error
type ErrorCategory int

const (
	// CategoryTransient represents temporary errors that may succeed on retry
	CategoryTransient ErrorCategory = iota
	// CategoryPermanent represents errors that will not succeed on retry
	CategoryPermanent
	// CategoryCritical represents errors requiring immediate attention
	CategoryCritical
)

// BaseError provides common fields for all error types
type BaseError struct {
	Code      ErrorCode              `json:"code"`
	Message   string                 `json:"message"`
	Cause     error                  `json:"-"`
	Category  ErrorCategory          `json:"category"`
	Timestamp time.Time              `json:"timestamp"`
	Context   map[string]interface{} `json:"context,omitempty"`
}

// Error implements the error interface
func (e *BaseError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap implements error unwrapping for Go 1.13+
func (e *BaseError) Unwrap() error {
	return e.Cause
}

// MarshalJSON implements JSON marshaling for structured logging
func (e *BaseError) MarshalJSON() ([]byte, error) {
	type Alias BaseError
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

// IsTransient checks if an error is transient (retryable)
func IsTransient(err error) bool {
	if err == nil {
		return false
	}

	// Check if it's one of our custom error types
	if baseErr, ok := err.(*BaseError); ok {
		return baseErr.Category == CategoryTransient
	}

	if dbErr, ok := err.(*DatabaseError); ok {
		return dbErr.Category == CategoryTransient
	}

	if discordErr, ok := err.(*DiscordAPIError); ok {
		return discordErr.Category == CategoryTransient
	}

	if taskErr, ok := err.(*TaskError); ok {
		return taskErr.Category == CategoryTransient
	}

	if configErr, ok := err.(*ConfigError); ok {
		return configErr.Category == CategoryTransient
	}

	if valErr, ok := err.(*ValidationError); ok {
		return valErr.Category == CategoryTransient
	}

	return false
}

// IsCritical checks if an error is critical and requires immediate attention
func IsCritical(err error) bool {
	if err == nil {
		return false
	}

	// Check if it's one of our custom error types
	if baseErr, ok := err.(*BaseError); ok {
		return baseErr.Category == CategoryCritical
	}

	if dbErr, ok := err.(*DatabaseError); ok {
		return dbErr.Category == CategoryCritical
	}

	if discordErr, ok := err.(*DiscordAPIError); ok {
		return discordErr.Category == CategoryCritical
	}

	if taskErr, ok := err.(*TaskError); ok {
		return taskErr.Category == CategoryCritical
	}

	if configErr, ok := err.(*ConfigError); ok {
		return configErr.Category == CategoryCritical
	}

	if valErr, ok := err.(*ValidationError); ok {
		return valErr.Category == CategoryCritical
	}

	return false
}

// WithContext adds contextual information to an error
func WithContext(err error, key string, value interface{}) error {
	if err == nil {
		return nil
	}

	// Try to add context to our custom error types
	if baseErr, ok := err.(*BaseError); ok {
		if baseErr.Context == nil {
			baseErr.Context = make(map[string]interface{})
		}
		baseErr.Context[key] = value
		return baseErr
	}

	if dbErr, ok := err.(*DatabaseError); ok {
		if dbErr.Context == nil {
			dbErr.Context = make(map[string]interface{})
		}
		dbErr.Context[key] = value
		return dbErr
	}

	if discordErr, ok := err.(*DiscordAPIError); ok {
		if discordErr.Context == nil {
			discordErr.Context = make(map[string]interface{})
		}
		discordErr.Context[key] = value
		return discordErr
	}

	if taskErr, ok := err.(*TaskError); ok {
		if taskErr.Context == nil {
			taskErr.Context = make(map[string]interface{})
		}
		taskErr.Context[key] = value
		return taskErr
	}

	if configErr, ok := err.(*ConfigError); ok {
		if configErr.Context == nil {
			configErr.Context = make(map[string]interface{})
		}
		configErr.Context[key] = value
		return configErr
	}

	if valErr, ok := err.(*ValidationError); ok {
		if valErr.Context == nil {
			valErr.Context = make(map[string]interface{})
		}
		valErr.Context[key] = value
		return valErr
	}

	// For non-custom errors, wrap in a BaseError with context
	return &BaseError{
		Code:      "UNKNOWN",
		Message:   err.Error(),
		Cause:     err,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Context: map[string]interface{}{
			key: value,
		},
	}
}
