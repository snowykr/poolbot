package errors

import (
	"testing"
)

func TestValidationError(t *testing.T) {
	t.Run("NewInvalidIntervalError", func(t *testing.T) {
		err := NewInvalidIntervalError(0, "must be greater than 0")

		if err.Code != ErrInvalidInterval {
			t.Errorf("Expected code %s, got %s", ErrInvalidInterval, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.Field != "interval" {
			t.Errorf("Expected field 'interval', got %s", err.Field)
		}
		if err.Value != 0 {
			t.Errorf("Expected value 0, got %v", err.Value)
		}
		if err.Expected != "must be greater than 0" {
			t.Errorf("Expected 'must be greater than 0', got %s", err.Expected)
		}
	})

	t.Run("NewInvalidChannelIDError", func(t *testing.T) {
		err := NewInvalidChannelIDError("invalid-id")

		if err.Code != ErrInvalidChannelID {
			t.Errorf("Expected code %s, got %s", ErrInvalidChannelID, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.Field != "channel_id" {
			t.Errorf("Expected field 'channel_id', got %s", err.Field)
		}
		if err.Value != "invalid-id" {
			t.Errorf("Expected value 'invalid-id', got %v", err.Value)
		}
	})

	t.Run("NewInvalidGuildIDError", func(t *testing.T) {
		err := NewInvalidGuildIDError("")

		if err.Code != ErrInvalidGuildID {
			t.Errorf("Expected code %s, got %s", ErrInvalidGuildID, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.Field != "guild_id" {
			t.Errorf("Expected field 'guild_id', got %s", err.Field)
		}
	})

	t.Run("NewInvalidDurationError", func(t *testing.T) {
		err := NewInvalidDurationError("invalid", "e.g., 5m, 1h, 24h")

		if err.Code != ErrInvalidDuration {
			t.Errorf("Expected code %s, got %s", ErrInvalidDuration, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.Field != "duration" {
			t.Errorf("Expected field 'duration', got %s", err.Field)
		}
		if err.Value != "invalid" {
			t.Errorf("Expected value 'invalid', got %v", err.Value)
		}
		if err.Expected != "e.g., 5m, 1h, 24h" {
			t.Errorf("Expected expected format, got %s", err.Expected)
		}
	})

	t.Run("NewInvalidInputError", func(t *testing.T) {
		err := NewInvalidInputError("username", 123, "string")

		if err.Code != ErrInvalidInput {
			t.Errorf("Expected code %s, got %s", ErrInvalidInput, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.Field != "username" {
			t.Errorf("Expected field 'username', got %s", err.Field)
		}
		if err.Value != 123 {
			t.Errorf("Expected value 123, got %v", err.Value)
		}
		if err.Expected != "string" {
			t.Errorf("Expected 'string', got %s", err.Expected)
		}
	})
}
