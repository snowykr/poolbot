package errors

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestBaseError(t *testing.T) {
	t.Run("Error with cause", func(t *testing.T) {
		cause := errors.New("underlying error")
		err := &BaseError{
			Code:     "TEST_ERROR",
			Message:  "test error message",
			Cause:    cause,
			Category: CategoryTransient,
		}

		expectedMsg := "[TEST_ERROR] test error message: underlying error"
		if err.Error() != expectedMsg {
			t.Errorf("Expected error message %q, got %q", expectedMsg, err.Error())
		}
	})

	t.Run("Error without cause", func(t *testing.T) {
		err := &BaseError{
			Code:     "TEST_ERROR",
			Message:  "test error message",
			Category: CategoryPermanent,
		}

		expectedMsg := "[TEST_ERROR] test error message"
		if err.Error() != expectedMsg {
			t.Errorf("Expected error message %q, got %q", expectedMsg, err.Error())
		}
	})

	t.Run("Unwrap error", func(t *testing.T) {
		cause := errors.New("underlying error")
		err := &BaseError{
			Code:    "TEST_ERROR",
			Message: "test error message",
			Cause:   cause,
		}

		unwrapped := err.Unwrap()
		if unwrapped != cause {
			t.Errorf("Expected unwrapped error to be %v, got %v", cause, unwrapped)
		}
	})

	t.Run("JSON marshaling", func(t *testing.T) {
		cause := errors.New("underlying error")
		err := &BaseError{
			Code:     "TEST_ERROR",
			Message:  "test error message",
			Cause:    cause,
			Category: CategoryCritical,
		}

		data, marshalErr := json.Marshal(err)
		if marshalErr != nil {
			t.Fatalf("Failed to marshal error: %v", marshalErr)
		}

		var result map[string]interface{}
		if unmarshalErr := json.Unmarshal(data, &result); unmarshalErr != nil {
			t.Fatalf("Failed to unmarshal error: %v", unmarshalErr)
		}

		if result["code"] != "TEST_ERROR" {
			t.Errorf("Expected code TEST_ERROR, got %v", result["code"])
		}
		if result["message"] != "test error message" {
			t.Errorf("Expected message 'test error message', got %v", result["message"])
		}
		if result["cause"] != "underlying error" {
			t.Errorf("Expected cause 'underlying error', got %v", result["cause"])
		}
	})
}

func TestIsTransient(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "nil error",
			err:      nil,
			expected: false,
		},
		{
			name: "transient BaseError",
			err: &BaseError{
				Category: CategoryTransient,
			},
			expected: true,
		},
		{
			name: "permanent BaseError",
			err: &BaseError{
				Category: CategoryPermanent,
			},
			expected: false,
		},
		{
			name:     "transient DatabaseError",
			err:      NewDatabaseTransactionError(errors.New("test"), "insert"),
			expected: true,
		},
		{
			name:     "permanent DatabaseError",
			err:      NewDatabaseNotFoundError("channels", "123"),
			expected: false,
		},
		{
			name:     "transient DiscordAPIError",
			err:      NewDiscordRateLimitError(30, "/api/channels"),
			expected: true,
		},
		{
			name:     "permanent DiscordAPIError",
			err:      NewDiscordPermissionError("delete_messages", "123"),
			expected: false,
		},
		{
			name:     "standard error",
			err:      errors.New("standard error"),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsTransient(tt.err)
			if result != tt.expected {
				t.Errorf("Expected IsTransient to return %v, got %v", tt.expected, result)
			}
		})
	}
}

func TestIsCritical(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "nil error",
			err:      nil,
			expected: false,
		},
		{
			name: "critical BaseError",
			err: &BaseError{
				Category: CategoryCritical,
			},
			expected: true,
		},
		{
			name: "transient BaseError",
			err: &BaseError{
				Category: CategoryTransient,
			},
			expected: false,
		},
		{
			name:     "critical DatabaseError",
			err:      NewDatabaseConnectionError(errors.New("test"), "postgres://poolbot@localhost:5432/poolbot"),
			expected: true,
		},
		{
			name:     "critical DiscordAPIError",
			err:      NewDiscordInvalidTokenError(errors.New("test")),
			expected: true,
		},
		{
			name:     "critical ConfigError",
			err:      NewConfigMissingError("discord_token"),
			expected: true,
		},
		{
			name:     "standard error",
			err:      errors.New("standard error"),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsCritical(tt.err)
			if result != tt.expected {
				t.Errorf("Expected IsCritical to return %v, got %v", tt.expected, result)
			}
		})
	}
}

func TestWithContext(t *testing.T) {
	t.Run("add context to BaseError", func(t *testing.T) {
		err := &BaseError{
			Code:    "TEST_ERROR",
			Message: "test error",
		}

		err = WithContext(err, "user_id", "12345").(*BaseError)
		if err.Context["user_id"] != "12345" {
			t.Errorf("Expected context user_id to be '12345', got %v", err.Context["user_id"])
		}
	})

	t.Run("add context to DatabaseError", func(t *testing.T) {
		err := NewDatabaseQueryError(errors.New("test"), "SELECT * FROM channels")
		err = WithContext(err, "channel_id", "98765").(*DatabaseError)

		if err.Context["channel_id"] != "98765" {
			t.Errorf("Expected context channel_id to be '98765', got %v", err.Context["channel_id"])
		}
	})

	t.Run("add context to standard error", func(t *testing.T) {
		standardErr := errors.New("standard error")
		err := WithContext(standardErr, "key", "value")

		baseErr, ok := err.(*BaseError)
		if !ok {
			t.Fatal("Expected error to be wrapped in BaseError")
		}

		if baseErr.Context["key"] != "value" {
			t.Errorf("Expected context key to be 'value', got %v", baseErr.Context["key"])
		}
	})

	t.Run("add context to nil error", func(t *testing.T) {
		err := WithContext(nil, "key", "value")
		if err != nil {
			t.Errorf("Expected nil error, got %v", err)
		}
	})
}
