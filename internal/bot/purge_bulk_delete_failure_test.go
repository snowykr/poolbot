package bot

import (
	"context"
	stdErrors "errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestInactivePurgeDoesNotFallBackToSinglesWhenBulkDeleteReportsAnUnusableChannel(t *testing.T) {
	tests := []struct {
		name        string
		bulkErr     error
		wantRetired int32
		wantRecheck bool
	}{
		{
			name:        "missing access keeps the config and schedules a recheck",
			bulkErr:     disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access"),
			wantRecheck: true,
		},
		{
			name:        "unknown channel retires the config",
			bulkErr:     disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel"),
			wantRetired: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness, _, _ := newInactivePurgePermissionHarness(t)
			b := harness.bot
			firstID := snowflakeID(harness.armedAt.Add(time.Minute))
			secondID := snowflakeID(harness.armedAt)
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				return []*discordMessage{{ID: firstID}, {ID: secondID}}, nil
			}
			recorded := recordMessageDeletes(b, test.bulkErr, map[string]error{firstID: test.bulkErr, secondID: test.bulkErr})
			var retired atomic.Int32
			b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
				retired.Add(1)
				return true, nil
			}
			rechecks := make(chan time.Duration, 1)
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				rechecks <- delay
				<-ctx.Done()
				return false
			}

			harness.start(t)

			select {
			case <-harness.runtimeEnded:
				if test.wantRecheck {
					t.Fatal("expected the runtime to keep rechecking the denied channel")
				}
			case delay := <-rechecks:
				if !test.wantRecheck {
					t.Fatalf("expected the runtime to settle without a recheck, got a wait of %v", delay)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expected the runtime to settle or schedule a recheck after the bulk delete failure")
			}

			if len(recorded.bulk) != 1 {
				t.Fatalf("bulk delete calls = %v, want one", recorded.bulk)
			}
			if len(recorded.singles) != 0 {
				t.Fatalf("single delete calls = %v, want none", recorded.singles)
			}
			if got := retired.Load(); got != test.wantRetired {
				t.Fatalf("config retirements = %d, want %d", got, test.wantRetired)
			}
			if harness.runtimeRegistered() != test.wantRecheck {
				t.Fatalf("runtime registered = %v, want %v", harness.runtimeRegistered(), test.wantRecheck)
			}
		})
	}
}

func TestInactivePurgeKeepsBackingOffWhileBulkDeleteIsRetryable(t *testing.T) {
	harness := newInactivePurgeHarness(t)
	b := harness.bot
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return []*discordMessage{{ID: snowflakeID(harness.armedAt.Add(time.Minute))}, {ID: snowflakeID(harness.armedAt)}}, nil
	}
	b.bulkDeleteMessagesFn = func(string, []string) error {
		return disgoRESTError(http.StatusBadGateway, 0, "")
	}
	var singles atomic.Int32
	b.deleteSingleMessageFn = func(string, string) error {
		singles.Add(1)
		return disgoRESTError(http.StatusBadGateway, 0, "")
	}

	harness.start(t)

	const observedRetries = inactivePartialDeleteMaxRetries + 3
	for attempt := 0; attempt < observedRetries; attempt++ {
		select {
		case delay := <-harness.retryDelays:
			if want := computeTimerRetryDelay(attempt); delay != want {
				t.Fatalf("retry %d delay = %v, want %v", attempt, delay, want)
			}
		case <-harness.runtimeEnded:
			t.Fatalf("expected the runtime to keep retrying a retryable bulk delete failure, stopped after %d retries", attempt)
		case <-time.After(2 * time.Second):
			t.Fatalf("expected retry %d to be scheduled", attempt)
		}
	}

	if !harness.runtimeRegistered() {
		t.Fatal("expected the runtime to stay registered while it retries")
	}
	if got := singles.Load(); got != 0 {
		t.Fatalf("single delete calls = %d, want none", got)
	}
}

func TestImmediateCleanupStopsAndReportsBulkDeleteFailure(t *testing.T) {
	tests := []struct {
		name    string
		bulkErr error
	}{
		{name: "missing access", bulkErr: disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")},
		{name: "unknown channel", bulkErr: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")},
		{name: "server error", bulkErr: disgoRESTError(http.StatusBadGateway, 0, "")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			now := time.Now().UTC()
			page := make([]*discordMessage, 0, MessageFetchBatchSize)
			for i := 0; i < MessageFetchBatchSize; i++ {
				page = append(page, &discordMessage{ID: snowflakeID(now.Add(-time.Duration(i+1) * time.Second))})
			}
			fetches := 0
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches++
				if fetches > 1 {
					return nil, nil
				}
				return page, nil
			}
			recorded := recordMessageDeletes(b, test.bulkErr, nil)

			deleted, err := b.executeImmediateCleanupTarget(context.Background(), cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"}, nil)

			if !stdErrors.Is(err, test.bulkErr) {
				t.Fatalf("executeImmediateCleanupTarget error = %v, want it to wrap %v", err, test.bulkErr)
			}
			if deleted != 0 {
				t.Fatalf("deleted = %d, want 0", deleted)
			}
			if fetches != 1 {
				t.Fatalf("page fetches = %d, want 1", fetches)
			}
			if len(recorded.bulk) != 1 {
				t.Fatalf("bulk delete calls = %d, want 1", len(recorded.bulk))
			}
			if len(recorded.singles) != 0 {
				t.Fatalf("single delete calls = %d, want none", len(recorded.singles))
			}
		})
	}
}
