package bot

import (
	"context"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"
)

func fullBotOnlyPage(newest time.Time) []*discordMessage {
	page := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		page = append(page, &discordMessage{ID: snowflakeID(newest.Add(-time.Duration(i) * time.Second)), Author: &discordUser{ID: "bot-2", Bot: true}})
	}
	return page
}

type pagedChannelHistory struct {
	mu      sync.Mutex
	cursors []string
	pageFor func(fetchIndex int, beforeID string) ([]*discordMessage, error)
}

func (h *pagedChannelHistory) fetch(_, beforeID string) ([]*discordMessage, error) {
	h.mu.Lock()
	fetchIndex := len(h.cursors)
	h.cursors = append(h.cursors, beforeID)
	h.mu.Unlock()

	return h.pageFor(fetchIndex, beforeID)
}

func (h *pagedChannelHistory) fetchedCursors() []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]string(nil), h.cursors...)
}

func passPagePacingAndHoldBackoff(backoffs chan<- time.Duration) func(context.Context, time.Duration) bool {
	return func(ctx context.Context, delay time.Duration) bool {
		if delay == PageSleep {
			return ctx.Err() == nil
		}
		select {
		case backoffs <- delay:
		default:
		}
		<-ctx.Done()
		return false
	}
}

func TestInactiveStartupRestoreAdoptsHumanActivityBehindAFullPageOfBotMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	yesterdayNoon := now.Add(-24*time.Hour + time.Minute)
	downtimeMessageAt := now.Add(-4 * time.Minute)
	firstPage := fullBotOnlyPage(now.Add(-time.Second))
	secondPage := []*discordMessage{
		{ID: snowflakeID(downtimeMessageAt), Author: &discordUser{ID: "user-1"}},
		{ID: snowflakeID(downtimeMessageAt.Add(-time.Second)), Author: &discordUser{ID: "bot-2", Bot: true}},
	}

	tests := []struct {
		name         string
		lastActivity *time.Time
	}{
		{name: "armed row", lastActivity: &yesterdayNoon},
		{name: "suspended row"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, day, test.lastActivity, nil, nil)
			b := harness.bot
			history := &pagedChannelHistory{pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
				if fetchIndex == 0 {
					return firstPage, nil
				}
				return secondPage, nil
			}}
			b.fetchChannelMessagesPageFn = history.fetch
			b.cleanupWaitFn = passPagePacingAndHoldBackoff(make(chan time.Duration, 1))

			harness.loadPersistentDataWithoutWaitingForDiscord(t)

			select {
			case armed := <-harness.armed:
				if !armed.armedAt.Equal(downtimeMessageAt) {
					t.Fatalf("runtime armed at %v, want the human message at %v", armed.armedAt, downtimeMessageAt)
				}
				if want := 24*time.Hour - 4*time.Minute; armed.delay != want {
					t.Fatalf("purge delay = %v, want %v", armed.delay, want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expected the inactive runtime to be armed from the human message on the second page")
			}

			wantCursors := []string{"", firstPage[len(firstPage)-1].ID}
			if cursors := history.fetchedCursors(); !reflect.DeepEqual(cursors[:min(len(cursors), 2)], wantCursors) {
				t.Fatalf("fetch cursors = %v, want them to start with %v", cursors, wantCursors)
			}
		})
	}
}

func TestInactiveStartupRestoreStopsPagingAtThePersistedActivityBoundary(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	lastActivity := now.Add(-150 * time.Second)
	firstPage := fullBotOnlyPage(now.Add(-time.Second))
	secondPage := fullBotOnlyPage(now.Add(-101 * time.Second))

	harness := newInactiveRestoreHarness(t, now, day, &lastActivity, nil, nil)
	b := harness.bot
	history := &pagedChannelHistory{pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
		switch fetchIndex {
		case 0:
			return firstPage, nil
		case 1:
			return secondPage, nil
		default:
			t.Errorf("fetch %d went past the persisted activity boundary", fetchIndex)
			return nil, nil
		}
	}}
	b.fetchChannelMessagesPageFn = history.fetch
	b.cleanupWaitFn = passPagePacingAndHoldBackoff(make(chan time.Duration, 1))

	harness.loadPersistentDataWithoutWaitingForDiscord(t)

	select {
	case armed := <-harness.armed:
		if !armed.armedAt.Equal(lastActivity) {
			t.Fatalf("runtime armed at %v, want the persisted activity %v", armed.armedAt, lastActivity)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the inactive runtime to be armed once paging reached the persisted activity")
	}

	wantCursors := []string{"", firstPage[len(firstPage)-1].ID}
	if cursors := history.fetchedCursors(); !reflect.DeepEqual(cursors, wantCursors) {
		t.Fatalf("fetch cursors = %v, want %v", cursors, wantCursors)
	}
}

func TestInactiveStartupRestoreDoesNotArmWhenPagingCannotVerifyActivity(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	overdue := now.Add(-48 * time.Hour)

	tests := []struct {
		name        string
		pageFor     func(fetchIndex int, beforeID string) ([]*discordMessage, error)
		wantFetches int
	}{
		{
			name: "a later page fails to load",
			pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
				if fetchIndex == 0 {
					return fullBotOnlyPage(now.Add(-time.Second)), nil
				}
				return nil, disgoRESTError(http.StatusBadGateway, 0, "")
			},
			wantFetches: 2,
		},
		{
			name: "a full page holds no usable message IDs",
			pageFor: func(int, string) ([]*discordMessage, error) {
				page := make([]*discordMessage, MessageFetchBatchSize)
				for i := range page {
					page[i] = &discordMessage{Author: &discordUser{ID: "bot-2", Bot: true}}
				}
				return page, nil
			},
			wantFetches: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, 24*60*60, &overdue, nil, nil)
			b := harness.bot
			history := &pagedChannelHistory{pageFor: test.pageFor}
			b.fetchChannelMessagesPageFn = history.fetch
			backoffs := make(chan time.Duration, 1)
			b.cleanupWaitFn = passPagePacingAndHoldBackoff(backoffs)

			harness.loadPersistentDataWithoutWaitingForDiscord(t)

			select {
			case delay := <-backoffs:
				if want := computeTimerRetryDelay(0); delay != want {
					t.Fatalf("backoff = %v, want %v", delay, want)
				}
			case armed := <-harness.armed:
				t.Fatalf("expected no purge to be armed from unverified activity, got %+v", armed)
			case <-time.After(2 * time.Second):
				t.Fatal("expected the downtime check to back off")
			}

			if fetches := len(history.fetchedCursors()); fetches != test.wantFetches {
				t.Fatalf("page fetches = %d, want %d", fetches, test.wantFetches)
			}
			if b.currentCleanupTask("guild-1:channel-1") == nil {
				t.Fatal("expected the restored runtime to stay registered while the downtime check retries")
			}
			if persisted := harness.persisted.snapshot(); !persisted.LastActivity.Equal(overdue) {
				t.Fatalf("persisted last_activity = %v, want it kept at %v", persisted.LastActivity, overdue)
			}
		})
	}
}

func TestInactiveStartupRestorePagesPastTheVerificationCapForAnArmedRow(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	const pageSpan = MessageFetchBatchSize * time.Second
	botOnlyPagesNewerThanActivity := inactiveDowntimeVerificationMaxPages + 2
	lastActivity := now.Add(-time.Duration(botOnlyPagesNewerThanActivity)*pageSpan - pageSpan/2)
	humanBeyondCapAt := now.Add(-time.Duration(inactiveDowntimeVerificationMaxPages+1)*pageSpan - time.Second)
	botOnlyPage := func(fetchIndex int) []*discordMessage {
		return fullBotOnlyPage(now.Add(-time.Duration(fetchIndex)*pageSpan - time.Second))
	}

	tests := []struct {
		name        string
		pageFor     func(fetchIndex int, beforeID string) ([]*discordMessage, error)
		wantArmedAt time.Time
		wantFetches int
	}{
		{
			name: "bot-only pages all the way back to the persisted activity",
			pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
				return botOnlyPage(fetchIndex), nil
			},
			wantArmedAt: lastActivity,
			wantFetches: botOnlyPagesNewerThanActivity + 1,
		},
		{
			name: "a human message on a page beyond the cap",
			pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
				page := botOnlyPage(fetchIndex)
				if fetchIndex == inactiveDowntimeVerificationMaxPages+1 {
					page[0] = &discordMessage{ID: snowflakeID(humanBeyondCapAt), Author: &discordUser{ID: "user-1"}}
				}
				return page, nil
			},
			wantArmedAt: humanBeyondCapAt,
			wantFetches: inactiveDowntimeVerificationMaxPages + 2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, day, &lastActivity, nil, nil)
			b := harness.bot
			history := &pagedChannelHistory{pageFor: test.pageFor}
			b.fetchChannelMessagesPageFn = history.fetch
			backoffs := make(chan time.Duration, 1)
			b.cleanupWaitFn = passPagePacingAndHoldBackoff(backoffs)

			harness.loadPersistentDataWithoutWaitingForDiscord(t)

			select {
			case armed := <-harness.armed:
				if !armed.armedAt.Equal(test.wantArmedAt) {
					t.Fatalf("runtime armed at %v, want %v", armed.armedAt, test.wantArmedAt)
				}
				select {
				case delay := <-backoffs:
					t.Fatalf("expected only page pacing before arming, got a backoff of %v", delay)
				default:
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("expected the inactive runtime to be armed after paging past the cap, got %d fetches", len(history.fetchedCursors()))
			}

			if fetches := len(history.fetchedCursors()); fetches != test.wantFetches {
				t.Fatalf("page fetches = %d, want %d", fetches, test.wantFetches)
			}
		})
	}
}

func TestSuspendedInactiveRestoreStaysSuspendedWhenNoHumanActivityIsFound(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))

	tests := []struct {
		name        string
		pageFor     func(fetchIndex int, beforeID string) ([]*discordMessage, error)
		wantFetches int
	}{
		{
			name: "the channel is exhausted with only bot messages",
			pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
				if fetchIndex == 0 {
					return fullBotOnlyPage(now.Add(-time.Second)), nil
				}
				return fullBotOnlyPage(now.Add(-101 * time.Second))[:3], nil
			},
			wantFetches: 2,
		},
		{
			name: "every page up to the cap holds only bot messages",
			pageFor: func(fetchIndex int, _ string) ([]*discordMessage, error) {
				return fullBotOnlyPage(now.Add(-time.Duration(fetchIndex*MessageFetchBatchSize+1) * time.Second)), nil
			},
			wantFetches: inactiveDowntimeVerificationMaxPages,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, 24*60*60, nil, nil, nil)
			b := harness.bot
			history := &pagedChannelHistory{pageFor: test.pageFor}
			b.fetchChannelMessagesPageFn = history.fetch
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				if delay != PageSleep {
					t.Errorf("expected a suspended row without human activity not to be retried, got a wait of %v", delay)
					return false
				}
				return ctx.Err() == nil
			}

			b.armSuspendedInactiveCleanupFromMissedActivity(context.Background(), "guild-1", "channel-1", 24*60*60, 3)

			if fetches := len(history.fetchedCursors()); fetches != test.wantFetches {
				t.Fatalf("page fetches = %d, want %d", fetches, test.wantFetches)
			}
			if persisted := harness.persisted.snapshot(); persisted.LastActivity != nil {
				t.Fatalf("persisted last_activity = %v, want the row to stay suspended", persisted.LastActivity)
			}
			if b.currentCleanupTask("guild-1:channel-1") != nil {
				t.Fatal("expected no runtime to be armed for a suspended row without human activity")
			}
		})
	}
}
