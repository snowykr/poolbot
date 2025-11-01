package errors

import (
	"encoding/json"
	"fmt"
	"time"
)

// ValidationError represents errors that occur during input validation
type ValidationError struct {
	Code      ErrorCode              `json:"code"`
	Message   string                 `json:"message"`
	Cause     error                  `json:"-"`
	Category  ErrorCategory          `json:"category"`
	Timestamp time.Time              `json:"timestamp"`
	Context   map[string]interface{} `json:"context,omitempty"`
	// Validation-specific fields
	Field    string      `json:"field,omitempty"`
	Value    interface{} `json:"value,omitempty"`
	Expected string      `json:"expected,omitempty"`
}

// Error implements the error interface
func (e *ValidationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap implements error unwrapping for Go 1.13+
func (e *ValidationError) Unwrap() error {
	return e.Cause
}

// MarshalJSON implements JSON marshaling for structured logging
func (e *ValidationError) MarshalJSON() ([]byte, error) {
	type Alias ValidationError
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

// NewInvalidIntervalError creates a new invalid interval error
func NewInvalidIntervalError(interval int, expected string) *ValidationError {
	return &ValidationError{
		Code:      ErrInvalidInterval,
		Message:   "Invalid cleanup interval",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Field:     "interval",
		Value:     interval,
		Expected:  expected,
	}
}

// NewInvalidChannelIDError creates a new invalid channel ID error
func NewInvalidChannelIDError(channelID string) *ValidationError {
	return &ValidationError{
		Code:      ErrInvalidChannelID,
		Message:   "Invalid Discord channel ID",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Field:     "channel_id",
		Value:     channelID,
		Expected:  "valid Discord snowflake ID",
	}
}

// NewInvalidGuildIDError creates a new invalid guild ID error
func NewInvalidGuildIDError(guildID string) *ValidationError {
	return &ValidationError{
		Code:      ErrInvalidGuildID,
		Message:   "Invalid Discord guild ID",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Field:     "guild_id",
		Value:     guildID,
		Expected:  "valid Discord snowflake ID",
	}
}

// NewInvalidDurationError creates a new invalid duration error
func NewInvalidDurationError(duration string, expected string) *ValidationError {
	return &ValidationError{
		Code:      ErrInvalidDuration,
		Message:   "Invalid duration format",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Field:     "duration",
		Value:     duration,
		Expected:  expected,
	}
}

// NewInvalidInputError creates a new generic invalid input error
func NewInvalidInputError(field string, value interface{}, expected string) *ValidationError {
	return &ValidationError{
		Code:      ErrInvalidInput,
		Message:   "Invalid input provided",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Field:     field,
		Value:     value,
		Expected:  expected,
	}
}
