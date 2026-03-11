package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
)

const discordEpochMillis = 1420070400000

func TestRunPeriodicPurgeContinuesPastPostCutoffPage(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	newerTime := cutoff.Add(2 * time.Second)
	olderTime := cutoff.Add(-2 * time.Second)

	firstPage := make([]*discordgo.Message, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		firstPage = append(firstPage, &discordgo.Message{ID: snowflakeID(newerTime.Add(time.Duration(i) * time.Millisecond))})
	}

	secondPage := []*discordgo.Message{
		{ID: snowflakeID(olderTime)},
		{ID: snowflakeID(olderTime.Add(-time.Second))},
	}

	fetchCalls := 0
	var deletedIDs []string

	deleted, err := runPeriodicPurge(
		func(beforeID string) ([]*discordgo.Message, error) {
			fetchCalls++
			switch fetchCalls {
			case 1:
				if beforeID != "" {
					return nil, fmt.Errorf("expected empty beforeID on first fetch")
				}
				return firstPage, nil
			case 2:
				if beforeID != firstPage[len(firstPage)-1].ID {
					return nil, fmt.Errorf("unexpected beforeID: %s", beforeID)
				}
				return secondPage, nil
			default:
				return nil, fmt.Errorf("unexpected fetch call %d", fetchCalls)
			}
		},
		func(messageIDs []string) int {
			deletedIDs = append(deletedIDs, messageIDs...)
			return len(messageIDs)
		},
		func() (bool, error) { return true, nil },
		cutoff,
		func(time.Duration) {},
	)
	if err != nil {
		t.Fatalf("runPeriodicPurge returned error: %v", err)
	}
	if deleted != len(secondPage) {
		t.Fatalf("expected %d deletions, got %d", len(secondPage), deleted)
	}
	if fetchCalls != 2 {
		t.Fatalf("expected 2 fetch calls, got %d", fetchCalls)
	}
	if len(deletedIDs) != len(secondPage) {
		t.Fatalf("expected %d deleted IDs, got %d", len(secondPage), len(deletedIDs))
	}
	for i, msg := range secondPage {
		if deletedIDs[i] != msg.ID {
			t.Fatalf("expected deleted ID %s at index %d, got %s", msg.ID, i, deletedIDs[i])
		}
	}
}

func TestRunPeriodicPurgeStopsOnPartialDelete(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	page := []*discordgo.Message{
		{ID: snowflakeID(cutoff.Add(-time.Second))},
		{ID: snowflakeID(cutoff.Add(-2 * time.Second))},
	}

	fetchCalls := 0
	deleted, err := runPeriodicPurge(
		func(beforeID string) ([]*discordgo.Message, error) {
			fetchCalls++
			if beforeID != "" {
				return nil, fmt.Errorf("unexpected beforeID: %s", beforeID)
			}
			return page, nil
		},
		func(messageIDs []string) int {
			if len(messageIDs) != len(page) {
				t.Fatalf("expected %d message IDs, got %d", len(page), len(messageIDs))
			}
			return len(messageIDs) - 1
		},
		func() (bool, error) { return true, nil },
		cutoff,
		func(time.Duration) {},
	)
	if err == nil {
		t.Fatal("expected partial delete error, got nil")
	}
	if !stdErrors.Is(err, errPartialDelete) {
		t.Fatalf("expected partial delete sentinel error, got %v", err)
	}
	if deleted != len(page)-1 {
		t.Fatalf("expected %d reported deletions, got %d", len(page)-1, deleted)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 fetch call, got %d", fetchCalls)
	}
}

func TestRunPeriodicPurgeDeletesEligibleBacklogAcrossMultiplePages(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	firstPage := make([]*discordgo.Message, 0, MessageFetchBatchSize)
	secondPage := make([]*discordgo.Message, 0, 50)

	for i := 0; i < MessageFetchBatchSize; i++ {
		firstPage = append(firstPage, &discordgo.Message{ID: snowflakeID(cutoff.Add(-time.Duration(i+1) * time.Second))})
	}
	for i := 0; i < 50; i++ {
		secondPage = append(secondPage, &discordgo.Message{ID: snowflakeID(cutoff.Add(-time.Duration(i+101) * time.Second))})
	}

	fetchCalls := 0
	deleteCalls := 0
	deleted, err := runPeriodicPurge(
		func(beforeID string) ([]*discordgo.Message, error) {
			fetchCalls++
			switch fetchCalls {
			case 1:
				if beforeID != "" {
					return nil, fmt.Errorf("expected empty beforeID on first fetch")
				}
				return firstPage, nil
			case 2:
				if beforeID != firstPage[len(firstPage)-1].ID {
					return nil, fmt.Errorf("unexpected beforeID: %s", beforeID)
				}
				return secondPage, nil
			default:
				return nil, fmt.Errorf("unexpected fetch call %d", fetchCalls)
			}
		},
		func(messageIDs []string) int {
			deleteCalls++
			return len(messageIDs)
		},
		func() (bool, error) { return true, nil },
		cutoff,
		func(time.Duration) {},
	)
	if err != nil {
		t.Fatalf("runPeriodicPurge returned error: %v", err)
	}
	if deleted != 150 {
		t.Fatalf("expected 150 deletions, got %d", deleted)
	}
	if fetchCalls != 2 {
		t.Fatalf("expected 2 fetch calls, got %d", fetchCalls)
	}
	if deleteCalls != 2 {
		t.Fatalf("expected 2 delete calls, got %d", deleteCalls)
	}
}

func TestRunPeriodicPurgeStopsWhenRunIsCancelledBetweenPages(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	firstPage := make([]*discordgo.Message, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		firstPage = append(firstPage, &discordgo.Message{ID: snowflakeID(cutoff.Add(-time.Duration(i+1) * time.Second))})
	}

	fetchCalls := 0
	continueChecks := 0

	deleted, err := runPeriodicPurge(
		func(beforeID string) ([]*discordgo.Message, error) {
			fetchCalls++
			if fetchCalls > 1 {
				return nil, fmt.Errorf("unexpected fetch call %d", fetchCalls)
			}
			return firstPage, nil
		},
		func(messageIDs []string) int {
			return len(messageIDs)
		},
		func() (bool, error) {
			continueChecks++
			return continueChecks < 3, nil
		},
		cutoff,
		func(time.Duration) {},
	)
	if err != nil {
		t.Fatalf("runPeriodicPurge returned error: %v", err)
	}
	if deleted != len(firstPage) {
		t.Fatalf("expected %d deletions, got %d", len(firstPage), deleted)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 fetch call, got %d", fetchCalls)
	}
}

func TestFilterMessageIDsBeforeCutoff(t *testing.T) {
	cutoff := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	older := snowflakeID(cutoff.Add(-time.Second))
	equal := snowflakeID(cutoff)
	newer := snowflakeID(cutoff.Add(time.Second))
	invalid := "not-a-snowflake"

	ids := filterMessageIDsBeforeCutoff([]*discordgo.Message{
		{ID: older},
		{ID: equal},
		{ID: newer},
		{ID: invalid},
	}, cutoff)

	if len(ids) != 1 {
		t.Fatalf("expected 1 ID, got %d", len(ids))
	}
	if ids[0] != older {
		t.Fatalf("unexpected filtered IDs: %v", ids)
	}
}

func TestFilterMessageIDsBeforeCutoffExcludesSameMillisecondMessages(t *testing.T) {
	start := time.Date(2026, time.March, 11, 16, 0, 0, 123456789, time.UTC)
	cutoff := start.Truncate(time.Millisecond)
	beforeSameMillisecond := snowflakeID(time.Date(2026, time.March, 11, 16, 0, 0, 123100000, time.UTC))
	afterSameMillisecond := snowflakeID(time.Date(2026, time.March, 11, 16, 0, 0, 123900000, time.UTC))
	older := snowflakeID(time.Date(2026, time.March, 11, 16, 0, 0, 122999000, time.UTC))

	ids := filterMessageIDsBeforeCutoff([]*discordgo.Message{
		{ID: beforeSameMillisecond},
		{ID: afterSameMillisecond},
		{ID: older},
	}, cutoff)

	if len(ids) != 1 || ids[0] != older {
		t.Fatalf("expected only older message to remain eligible, got %v", ids)
	}
}

func TestRunPeriodicPurgePropagatesContinueErrors(t *testing.T) {
	expectedErr := fmt.Errorf("db read failed")

	deleted, err := runPeriodicPurge(
		func(beforeID string) ([]*discordgo.Message, error) {
			return nil, fmt.Errorf("fetch should not be called")
		},
		func(messageIDs []string) int {
			return len(messageIDs)
		},
		func() (bool, error) {
			return false, expectedErr
		},
		time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC),
		func(time.Duration) {},
	)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err.Error() != expectedErr.Error() {
		t.Fatalf("expected error %q, got %q", expectedErr.Error(), err.Error())
	}
	if deleted != 0 {
		t.Fatalf("expected 0 deletions, got %d", deleted)
	}
}

func TestTimestampsEqualNormalizesPrecision(t *testing.T) {
	t1 := time.Date(2026, time.March, 11, 16, 0, 0, 123456789, time.UTC)
	t2 := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)

	if !timestampsEqual(&t1, &t2) {
		t.Fatal("expected timestampsEqual to treat DB-truncated precision as equal")
	}
}

func TestWaitForCleanupRetry(t *testing.T) {
	t.Run("returns true after delay", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		if !waitForCleanupRetry(ctx, time.Millisecond) {
			t.Fatal("expected retry wait to complete")
		}
	})

	t.Run("returns false when cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if waitForCleanupRetry(ctx, time.Second) {
			t.Fatal("expected retry wait to stop on cancellation")
		}
	})
}

func snowflakeID(ts time.Time) string {
	unixMillis := ts.UTC().UnixMilli()
	return fmt.Sprintf("%d", (unixMillis-discordEpochMillis)<<22)
}
