package errors

import (
	"encoding/json"
	"fmt"
	"time"
)

// ConfigError represents errors that occur during configuration operations
type ConfigError struct {
	Code      ErrorCode              `json:"code"`
	Message   string                 `json:"message"`
	Cause     error                  `json:"-"`
	Category  ErrorCategory          `json:"category"`
	Timestamp time.Time              `json:"timestamp"`
	Context   map[string]interface{} `json:"context,omitempty"`
	// Config-specific fields
	Field string `json:"field,omitempty"`
	Value string `json:"value,omitempty"`
}

// Error implements the error interface
func (e *ConfigError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap implements error unwrapping for Go 1.13+
func (e *ConfigError) Unwrap() error {
	return e.Cause
}

// MarshalJSON implements JSON marshaling for structured logging
func (e *ConfigError) MarshalJSON() ([]byte, error) {
	type Alias ConfigError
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

// NewConfigInvalidError creates a new invalid configuration error
func NewConfigInvalidError(field, value string, reason error) *ConfigError {
	return &ConfigError{
		Code:      ErrConfigInvalid,
		Message:   "Invalid configuration value",
		Cause:     reason,
		Category:  CategoryCritical,
		Timestamp: time.Now().UTC(),
		Field:     field,
		Value:     value,
	}
}

// NewConfigMissingError creates a new missing configuration error
func NewConfigMissingError(field string) *ConfigError {
	return &ConfigError{
		Code:      ErrConfigMissing,
		Message:   "Required configuration field is missing",
		Cause:     nil,
		Category:  CategoryCritical,
		Timestamp: time.Now().UTC(),
		Field:     field,
	}
}

// NewConfigParseError creates a new configuration parsing error
func NewConfigParseError(cause error, source string) *ConfigError {
	return &ConfigError{
		Code:      ErrConfigParse,
		Message:   "Failed to parse configuration",
		Cause:     cause,
		Category:  CategoryCritical,
		Timestamp: time.Now().UTC(),
		Context: map[string]interface{}{
			"source": source,
		},
	}
}

// NewConfigTimezoneError creates a new timezone configuration error
func NewConfigTimezoneError(cause error, timezone string) *ConfigError {
	return &ConfigError{
		Code:      ErrConfigTimezone,
		Message:   "Failed to load timezone configuration",
		Cause:     cause,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Field:     "timezone",
		Value:     timezone,
	}
}
