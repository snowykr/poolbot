package errors

import (
	"errors"
	"testing"
)

func TestDiscordAPIError(t *testing.T) {
	t.Run("NewDiscordRateLimitError", func(t *testing.T) {
		err := NewDiscordRateLimitError(30, "/api/channels/123/messages")

		if err.Code != ErrDiscordRateLimit {
			t.Errorf("Expected code %s, got %s", ErrDiscordRateLimit, err.Code)
		}
		if err.Category != CategoryTransient {
			t.Errorf("Expected category Transient, got %v", err.Category)
		}
		if err.RetryAfter != 30 {
			t.Errorf("Expected retry_after 30, got %d", err.RetryAfter)
		}
		if err.Endpoint != "/api/channels/123/messages" {
			t.Errorf("Expected endpoint, got %s", err.Endpoint)
		}
		if err.HTTPStatus != 429 {
			t.Errorf("Expected HTTP status 429, got %d", err.HTTPStatus)
		}
	})

	t.Run("NewDiscordPermissionError", func(t *testing.T) {
		err := NewDiscordPermissionError("delete_messages", "channel-123")

		if err.Code != ErrDiscordPermission {
			t.Errorf("Expected code %s, got %s", ErrDiscordPermission, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.ChannelID != "channel-123" {
			t.Errorf("Expected channel_id, got %s", err.ChannelID)
		}
		if err.Context["operation"] != "delete_messages" {
			t.Errorf("Expected operation context, got %v", err.Context["operation"])
		}
	})

	t.Run("NewDiscordNetworkError", func(t *testing.T) {
		cause := errors.New("connection timeout")
		err := NewDiscordNetworkError(cause, "/api/gateway")

		if err.Code != ErrDiscordNetwork {
			t.Errorf("Expected code %s, got %s", ErrDiscordNetwork, err.Code)
		}
		if err.Category != CategoryTransient {
			t.Errorf("Expected category Transient, got %v", err.Category)
		}
		if err.Unwrap() != cause {
			t.Errorf("Expected cause %v, got %v", cause, err.Unwrap())
		}
		if err.Endpoint != "/api/gateway" {
			t.Errorf("Expected endpoint, got %s", err.Endpoint)
		}
	})

	t.Run("NewDiscordInvalidTokenError", func(t *testing.T) {
		cause := errors.New("401 unauthorized")
		err := NewDiscordInvalidTokenError(cause)

		if err.Code != ErrDiscordInvalidToken {
			t.Errorf("Expected code %s, got %s", ErrDiscordInvalidToken, err.Code)
		}
		if err.Category != CategoryCritical {
			t.Errorf("Expected category Critical, got %v", err.Category)
		}
		if err.Unwrap() != cause {
			t.Errorf("Expected cause %v, got %v", cause, err.Unwrap())
		}
	})

	t.Run("NewDiscordChannelNotFoundError", func(t *testing.T) {
		err := NewDiscordChannelNotFoundError("channel-456")

		if err.Code != ErrDiscordChannelNotFound {
			t.Errorf("Expected code %s, got %s", ErrDiscordChannelNotFound, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.ChannelID != "channel-456" {
			t.Errorf("Expected channel_id, got %s", err.ChannelID)
		}
	})

	t.Run("NewDiscordMessageFetchError", func(t *testing.T) {
		cause := errors.New("fetch failed")
		err := NewDiscordMessageFetchError(cause, "channel-789")

		if err.Code != ErrDiscordMessageFetch {
			t.Errorf("Expected code %s, got %s", ErrDiscordMessageFetch, err.Code)
		}
		if err.Category != CategoryTransient {
			t.Errorf("Expected category Transient, got %v", err.Category)
		}
		if err.ChannelID != "channel-789" {
			t.Errorf("Expected channel_id, got %s", err.ChannelID)
		}
	})

	t.Run("NewDiscordMessageDeleteError", func(t *testing.T) {
		cause := errors.New("delete failed")
		err := NewDiscordMessageDeleteError(cause, "channel-111", "message-222")

		if err.Code != ErrDiscordMessageDelete {
			t.Errorf("Expected code %s, got %s", ErrDiscordMessageDelete, err.Code)
		}
		if err.Category != CategoryTransient {
			t.Errorf("Expected category Transient, got %v", err.Category)
		}
		if err.ChannelID != "channel-111" {
			t.Errorf("Expected channel_id, got %s", err.ChannelID)
		}
		if err.MessageID != "message-222" {
			t.Errorf("Expected message_id, got %s", err.MessageID)
		}
	})

	t.Run("NewDiscordSessionOpenError", func(t *testing.T) {
		cause := errors.New("websocket connection failed")
		err := NewDiscordSessionOpenError(cause)

		if err.Code != ErrDiscordSessionOpen {
			t.Errorf("Expected code %s, got %s", ErrDiscordSessionOpen, err.Code)
		}
		if err.Category != CategoryCritical {
			t.Errorf("Expected category Critical, got %v", err.Category)
		}
		if err.Unwrap() != cause {
			t.Errorf("Expected cause %v, got %v", cause, err.Unwrap())
		}
	})
}
