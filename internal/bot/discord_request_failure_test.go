package bot

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	disgorest "github.com/disgoorg/disgo/rest"
)

func disgoRESTError(statusCode, code int, message string) *disgorest.Error {
	return &disgorest.Error{
		Response: &http.Response{
			StatusCode: statusCode,
			Status:     fmt.Sprintf("%d %s", statusCode, http.StatusText(statusCode)),
			Header:     http.Header{},
		},
		Code:    disgorest.JSONErrorCode(code),
		Message: message,
	}
}

func disgoRateLimitError(retryAfterSeconds string) *disgorest.Error {
	err := disgoRESTError(http.StatusTooManyRequests, 0, "")
	err.Response.Header.Set("Retry-After", retryAfterSeconds)
	return err
}

func TestClassifyDiscordRequestFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want discordRequestFailure
	}{
		{name: "unknown channel", err: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel"), want: discordRequestFailureChannelGone},
		{name: "not found without a discord code", err: disgoRESTError(http.StatusNotFound, 0, ""), want: discordRequestFailureChannelGone},
		{name: "missing access", err: disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access"), want: discordRequestFailureAccessDenied},
		{name: "missing permissions", err: disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions"), want: discordRequestFailureAccessDenied},
		{name: "forbidden without a discord code", err: disgoRESTError(http.StatusForbidden, 0, ""), want: discordRequestFailureAccessDenied},
		{name: "unknown message is not a channel failure", err: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMessage, "Unknown Message"), want: discordRequestFailureMessageGone},
		{name: "not found with another discord code is not a channel failure", err: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMember, "Unknown Member"), want: discordRequestFailureRejected},
		{name: "forbidden with another discord code is not a channel failure", err: disgoRESTError(http.StatusForbidden, 50021, "Cannot execute action on a system message"), want: discordRequestFailureRejected},
		{name: "message too old to bulk delete", err: disgoRESTError(http.StatusBadRequest, int(disgorest.JSONErrorCodeMessageTooOldToBulkDelete), "too old"), want: discordRequestFailureRejected},
		{name: "rate limited", err: disgoRateLimitError("1"), want: discordRequestFailureRetryable},
		{name: "rate limited with a discord code", err: disgoRESTError(http.StatusTooManyRequests, 20028, "channel write rate limit"), want: discordRequestFailureRetryable},
		{name: "server error", err: disgoRESTError(http.StatusBadGateway, 0, ""), want: discordRequestFailureRetryable},
		{name: "transport error", err: fmt.Errorf("request failed: %w", context.DeadlineExceeded), want: discordRequestFailureRetryable},
		{name: "wrapped disgo error", err: fmt.Errorf("failed to fetch messages: %w", disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")), want: discordRequestFailureAccessDenied},
		{name: "legacy rest error shape", err: terminalChannelLookupError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions"), want: discordRequestFailureAccessDenied},
		{name: "no error detail", err: nil, want: discordRequestFailureRetryable},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := classifyDiscordRequestFailure(test.err)
			if got != test.want {
				t.Fatalf("classifyDiscordRequestFailure = %d, want %d", got, test.want)
			}
			wantChannelUnusable := test.want == discordRequestFailureChannelGone || test.want == discordRequestFailureAccessDenied
			if got.channelUnusable() != wantChannelUnusable {
				t.Fatalf("channelUnusable = %v, want %v", got.channelUnusable(), wantChannelUnusable)
			}
			if isTerminalChannelLookupError(test.err) != (test.want == discordRequestFailureChannelGone) {
				t.Fatalf("isTerminalChannelLookupError = %v, want only a missing channel to retire configs", isTerminalChannelLookupError(test.err))
			}
		})
	}
}
