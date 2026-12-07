package bot

import (
	"context"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

func TestExecuteImmediateCleanupReportsCompletionWhenLastPageFinishedAsShutdownBegan(t *testing.T) {
	const shortPageSize = 5

	tests := []struct {
		name    string
		install func(b *Bot, cancel context.CancelFunc)
	}{
		{
			name: "bulk delete removed the whole last page",
			install: func(b *Bot, cancel context.CancelFunc) {
				b.bulkDeleteMessagesFn = func(string, []string) error {
					cancel()
					return nil
				}
			},
		},
		{
			name: "fallback deleted every message on the last page",
			install: func(b *Bot, cancel context.CancelFunc) {
				b.bulkDeleteMessagesFn = func(string, []string) error { return disgoRESTError(http.StatusBadRequest, 50035, "Invalid Form Body") }
				singleDeletes := 0
				b.deleteSingleMessageFn = func(string, string) error {
					singleDeletes++
					if singleDeletes == shortPageSize {
						cancel()
					}
					return nil
				}
			},
		},
		{
			name: "delete seam reported the whole last page deleted",
			install: func(b *Bot, cancel context.CancelFunc) {
				b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
					cancel()
					return len(messageIDs)
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				now := time.Date(2026, time.December, 7, 0, 0, 0, 0, time.UTC)
				b := newTestBot()
				b.cleanupNowFn = func() time.Time { return now }
				channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
				b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
					return immediateCleanupTestPageAt(shortPageSize, now), nil
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				test.install(b, cancel)

				deleted, err := b.executeImmediateCleanupTarget(ctx, channel, nil)

				if err != nil {
					t.Fatalf("error = %v, want a completed purge", err)
				}
				if deleted != shortPageSize {
					t.Fatalf("deleted = %d, want %d", deleted, shortPageSize)
				}
			})
		})
	}
}
