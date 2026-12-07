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
