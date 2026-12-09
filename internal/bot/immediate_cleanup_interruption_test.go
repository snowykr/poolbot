package bot

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func immediateCleanupTestPage(size int) []*discordMessage {
	return immediateCleanupTestPageAt(size, time.Now().UTC())
}

func immediateCleanupTestPageAt(size int, now time.Time) []*discordMessage {
	page := make([]*discordMessage, size)
	for index := range page {
		page[index] = &discordMessage{ID: snowflakeID(now.Add(-time.Duration(index+1) * time.Second))}
	}
	return page
}

func TestExecuteImmediateCleanupReportsInterruptionAfterPartialPageDelete(t *testing.T) {
	const shortPageSize = 5
	errBulkDeleteRejected := disgoRESTError(http.StatusBadRequest, 50035, "Invalid Form Body")

	tests := []struct {
		name              string
		install           func(b *Bot, cancel context.CancelFunc, singleDeletes *atomic.Int32)
		wantSingleDeletes int32
	}{
		{
			name: "cancelled inside the bulk-delete fallback",
			install: func(b *Bot, cancel context.CancelFunc, singleDeletes *atomic.Int32) {
				b.bulkDeleteMessagesFn = func(string, []string) error { return errBulkDeleteRejected }
				b.deleteSingleMessageFn = func(string, string) error {
					singleDeletes.Add(1)
					cancel()
					return nil
				}
			},
			wantSingleDeletes: 1,
		},
		{
			name: "cancelled while a short page is being deleted",
			install: func(b *Bot, cancel context.CancelFunc, _ *atomic.Int32) {
				b.deleteChannelMessagesFn = func(string, []string) int {
					cancel()
					return 1
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				return immediateCleanupTestPage(shortPageSize), nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var singleDeletes atomic.Int32
			test.install(b, cancel, &singleDeletes)

			deleted, err := b.executeImmediateCleanupTarget(ctx, channel, nil)

			if deleted != 1 {
				t.Fatalf("deleted = %d, want 1 of %d", deleted, shortPageSize)
			}
			if !errors.Is(err, errImmediateCleanupInterrupted) || !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want interruption wrapping context.Canceled", err)
			}
			if got := singleDeletes.Load(); got != test.wantSingleDeletes {
				t.Fatalf("single deletes = %d, want %d", got, test.wantSingleDeletes)
			}
		})
	}
}

func TestExecuteImmediateCleanupClassifiesBulkFailureAfterSuccessfulPage(t *testing.T) {
	for _, cancelDuringDelete := range []bool{true, false} {
		name := "active context reports generic failure"
		if cancelDuringDelete {
			name = "cancelled context reports interruption"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			now := time.Date(2026, time.December, 7, 0, 0, 0, 0, time.UTC)
			b.cleanupNowFn = func() time.Time { return now }
			channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
			pages := [][]*discordMessage{
				immediateCleanupTestPageAt(MessageFetchBatchSize, now),
				immediateCleanupTestPageAt(5, now.Add(-time.Duration(MessageFetchBatchSize)*time.Second)),
			}
			fetches := 0
			b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
				if channelID != channel.ID {
					t.Fatalf("fetch channel = %q, want %q", channelID, channel.ID)
				}
				if fetches >= len(pages) {
					t.Fatal("purge fetched another page after the failed delete")
				}
				wantBeforeID := ""
				if fetches > 0 {
					previous := pages[fetches-1]
					wantBeforeID = previous[len(previous)-1].ID
				}
				if beforeID != wantBeforeID {
					t.Fatalf("fetch cursor = %q, want %q", beforeID, wantBeforeID)
				}
				page := pages[fetches]
				fetches++
				return page, nil
			}
			waits := 0
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				if delay != PageSleep {
					t.Fatalf("cleanup delay = %s, want %s", delay, PageSleep)
				}
				waits++
				return ctx.Err() == nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			bulkErr := disgoRESTError(http.StatusBadGateway, 0, "")
			bulkDeletes := 0
			b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
				if bulkDeletes >= len(pages) {
					t.Fatal("purge issued another bulk delete after the failed delete")
				}
				page := pages[bulkDeletes]
				if channelID != channel.ID || len(messageIDs) != len(page) {
					t.Fatalf("bulk delete channel/count = %q/%d, want %q/%d", channelID, len(messageIDs), channel.ID, len(page))
				}
				for i, messageID := range messageIDs {
					if messageID != page[i].ID {
						t.Fatalf("bulk delete message %d = %q, want %q", i, messageID, page[i].ID)
					}
				}
				bulkDeletes++
				if bulkDeletes == 1 {
					return nil
				}
				if cancelDuringDelete {
					cancel()
				}
				return bulkErr
			}
			b.deleteSingleMessageFn = func(string, string) error {
				t.Fatal("retryable bulk failure must not fall back to single deletes")
				return nil
			}

			deleted, err := b.executeImmediateCleanupTarget(ctx, channel, nil)

			if deleted != MessageFetchBatchSize {
				t.Fatalf("deleted = %d, want %d from the successful page", deleted, MessageFetchBatchSize)
			}
			if !errors.Is(err, bulkErr) {
				t.Fatalf("error = %v, want underlying bulk error %v", err, bulkErr)
			}
			if errors.Is(err, errImmediateCleanupInterrupted) != cancelDuringDelete || errors.Is(err, context.Canceled) != cancelDuringDelete {
				t.Fatalf("error = %v, want interrupted/cancelled classification %t", err, cancelDuringDelete)
			}
			if !cancelDuringDelete && !strings.HasPrefix(err.Error(), "failed to delete messages:") {
				t.Fatalf("error = %v, want generic delete failure", err)
			}
			if fetches != 2 || bulkDeletes != 2 || waits != 1 {
				t.Fatalf("fetches/bulk deletes/page waits = %d/%d/%d, want 2/2/1", fetches, bulkDeletes, waits)
			}
		})
	}
}

func TestInterruptedImmediateCleanupFollowUpDoesNotClaimCompletion(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	followUps := captureImmediateCleanupFollowUps(b)
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return immediateCleanupTestPage(5), nil
	}
	b.bulkDeleteMessagesFn = func(string, []string) error { return disgoRESTError(http.StatusBadRequest, 50035, "Invalid Form Body") }
	deleteStarted := make(chan struct{}, 8)
	b.deleteSingleMessageFn = func(string, string) error {
		deleteStarted <- struct{}{}
		<-b.backgroundContext().Done()
		return nil
	}

	requireReturnsWhileWorkIsBlocked(t, "immediate cleanup handler", func() {
		b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	})
	requireSignal(t, deleteStarted, "purge to start deleting")

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		b.Stop()
	}()
	requireSignal(t, stopped, "Stop to return after interrupting the purge")

	followUp := requireImmediateCleanupFollowUp(t, followUps)
	if strings.Contains(followUp.title, "청소 완료") || strings.Contains(followUp.description, "모든 메시지") {
		t.Fatalf("interrupted purge follow-up claims completion: %+v", followUp)
	}
	want := immediateCleanupFollowUp{title: immediateCleanupInterruptedTitle, description: fmt.Sprintf(immediateCleanupInterruptedMessage, 1)}
	if followUp != want {
		t.Fatalf("interrupted purge follow-up = %+v, want %+v", followUp, want)
	}
}

func TestImmediateCleanupRefusedDuringShutdownAnswersDeferredAck(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	followUps := captureImmediateCleanupFollowUps(b)
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Error("purge must not start after shutdown began")
		return nil, nil
	}
	b.Stop()

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")

	select {
	case followUp := <-followUps:
		if followUp.title != "❌ 오류 발생" || followUp.description != immediateCleanupShutdownMessage {
			t.Fatalf("shutdown refusal follow-up = %+v, want the shutdown notice", followUp)
		}
	default:
		t.Fatal("deferred acknowledgement was left unanswered after the purge was refused")
	}
	release, reserved := b.immediateCleanups.reserve(channel.ID)
	if !reserved {
		t.Fatal("refused purge kept its channel reservation")
	}
	release()
}
