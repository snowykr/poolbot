package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	disgorest "github.com/disgoorg/disgo/rest"
	"poolbot/internal/models"
)

type recordedMessageDeletes struct {
	bulk    [][]string
	singles []string
}

func recordMessageDeletes(b *Bot, bulkErr error, singleErrs map[string]error) *recordedMessageDeletes {
	recorded := &recordedMessageDeletes{}
	b.bulkDeleteMessagesFn = func(_ string, messageIDs []string) error {
		recorded.bulk = append(recorded.bulk, append([]string(nil), messageIDs...))
		return bulkErr
	}
	b.deleteSingleMessageFn = func(_ string, messageID string) error {
		recorded.singles = append(recorded.singles, messageID)
		return singleErrs[messageID]
	}
	return recorded
}

func messageDeleteOutcomes(results []messageDeleteResult) map[string]messageDeleteOutcome {
	outcomes := make(map[string]messageDeleteOutcome, len(results))
	for _, result := range results {
		outcomes[result.messageID] = result.outcome
	}
	return outcomes
}

func TestMessageDeleteExecutorPartitionsMessagesByBulkDeleteAge(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	recentA := snowflakeID(now.Add(-time.Minute))
	recentB := snowflakeID(now.Add(-13 * 24 * time.Hour))
	recentC := snowflakeID(now.Add(-2 * time.Minute))
	insideSafetyMargin := snowflakeID(now.Add(-14*24*time.Hour + 30*time.Second))
	oldA := snowflakeID(now.Add(-15 * 24 * time.Hour))
	oldB := snowflakeID(now.Add(-400 * 24 * time.Hour))

	manyRecent := make([]string, 0, MessageDeleteBatchSize+50)
	for i := 0; i < MessageDeleteBatchSize+50; i++ {
		manyRecent = append(manyRecent, snowflakeID(now.Add(-time.Duration(i+1)*time.Second)))
	}

	tests := []struct {
		name        string
		messageIDs  []string
		wantBulk    [][]string
		wantSingles []string
	}{
		{
			name:       "recent messages use one bulk call",
			messageIDs: []string{recentA, recentB, recentC},
			wantBulk:   [][]string{{recentA, recentB, recentC}},
		},
		{
			name:        "old messages skip bulk and are deleted individually",
			messageIDs:  []string{oldA, oldB},
			wantSingles: []string{oldA, oldB},
		},
		{
			name:        "mixed batch bulk deletes recent messages before old singles",
			messageIDs:  []string{oldA, recentA, oldB, recentB},
			wantBulk:    [][]string{{recentA, recentB}},
			wantSingles: []string{oldA, oldB},
		},
		{
			name:        "message inside the fourteen day safety margin is deleted individually",
			messageIDs:  []string{recentA, recentB, insideSafetyMargin},
			wantBulk:    [][]string{{recentA, recentB}},
			wantSingles: []string{insideSafetyMargin},
		},
		{
			name:        "single recent message uses single delete",
			messageIDs:  []string{recentA, oldA},
			wantSingles: []string{recentA, oldA},
		},
		{
			name:        "message whose age cannot be read from its id is deleted individually",
			messageIDs:  []string{recentA, "not-a-snowflake", recentB},
			wantBulk:    [][]string{{recentA, recentB}},
			wantSingles: []string{"not-a-snowflake"},
		},
		{
			name:       "recent messages are chunked to the bulk delete limit",
			messageIDs: manyRecent,
			wantBulk:   [][]string{manyRecent[:MessageDeleteBatchSize], manyRecent[MessageDeleteBatchSize:]},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			recorded := recordMessageDeletes(b, nil, nil)

			results := b.deleteMessagesDetailedTarget(cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"}, test.messageIDs)

			if !reflect.DeepEqual(recorded.bulk, test.wantBulk) {
				t.Fatalf("bulk delete calls = %v, want %v", recorded.bulk, test.wantBulk)
			}
			if !reflect.DeepEqual(recorded.singles, test.wantSingles) {
				t.Fatalf("single delete calls = %v, want %v", recorded.singles, test.wantSingles)
			}
			outcomes := messageDeleteOutcomes(results)
			if len(outcomes) != len(test.messageIDs) {
				t.Fatalf("got results for %d messages, want %d", len(outcomes), len(test.messageIDs))
			}
			for _, messageID := range test.messageIDs {
				if outcomes[messageID] != messageDeleteOutcomeDeleted {
					t.Fatalf("message %s outcome = %q, want %q", messageID, outcomes[messageID], messageDeleteOutcomeDeleted)
				}
			}
		})
	}
}

func TestMessageDeleteExecutorClassifiesBulkErrorBeforeFallingBackToSingles(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	first := snowflakeID(now.Add(-3 * time.Minute))
	second := snowflakeID(now.Add(-2 * time.Minute))
	third := snowflakeID(now.Add(-time.Minute))
	messageIDs := []string{first, second, third}

	allWith := func(outcome messageDeleteOutcome) map[string]messageDeleteOutcome {
		return map[string]messageDeleteOutcome{first: outcome, second: outcome, third: outcome}
	}

	tests := []struct {
		name           string
		bulkErr        error
		singleErrs     map[string]error
		wantSingles    []string
		wantOutcomes   map[string]messageDeleteOutcome
		wantRetryDelay time.Duration
	}{
		{
			name:         "unknown channel fails the batch without singles",
			bulkErr:      disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel"),
			wantOutcomes: allWith(messageDeleteOutcomeFailed),
		},
		{
			name:         "missing access fails the batch without singles",
			bulkErr:      disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access"),
			wantOutcomes: allWith(messageDeleteOutcomeFailed),
		},
		{
			name:         "forbidden without a discord code fails the batch without singles",
			bulkErr:      disgoRESTError(http.StatusForbidden, 0, ""),
			wantOutcomes: allWith(messageDeleteOutcomeFailed),
		},
		{
			name:         "not found without a discord code fails the batch without singles",
			bulkErr:      disgoRESTError(http.StatusNotFound, 0, ""),
			wantOutcomes: allWith(messageDeleteOutcomeFailed),
		},
		{
			name:           "rate limit returns the batch for retry after the advertised delay",
			bulkErr:        disgoRateLimitError("2.5"),
			wantOutcomes:   allWith(messageDeleteOutcomeRetry),
			wantRetryDelay: 2500 * time.Millisecond,
		},
		{
			name:         "server error returns the batch for retry without singles",
			bulkErr:      disgoRESTError(http.StatusBadGateway, 0, ""),
			wantOutcomes: allWith(messageDeleteOutcomeRetry),
		},
		{
			name:         "transport error returns the batch for retry without singles",
			bulkErr:      fmt.Errorf("delete request failed: %w", context.DeadlineExceeded),
			wantOutcomes: allWith(messageDeleteOutcomeRetry),
		},
		{
			name:         "message too old for bulk delete falls back to singles",
			bulkErr:      disgoRESTError(http.StatusBadRequest, int(disgorest.JSONErrorCodeMessageTooOldToBulkDelete), "You can only bulk delete messages that are under 14 days old."),
			wantSingles:  messageIDs,
			wantOutcomes: allWith(messageDeleteOutcomeDeleted),
		},
		{
			name:         "invalid bulk request falls back to singles and keeps per message outcomes",
			bulkErr:      disgoRESTError(http.StatusBadRequest, 50035, "Invalid Form Body"),
			singleErrs:   map[string]error{second: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMessage, "Unknown Message")},
			wantSingles:  messageIDs,
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeDeleted, second: messageDeleteOutcomeUnknown, third: messageDeleteOutcomeDeleted},
		},
		{
			name:         "missing bulk permission still deletes the bot's own messages individually",
			bulkErr:      disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions"),
			wantSingles:  messageIDs,
			wantOutcomes: allWith(messageDeleteOutcomeDeleted),
		},
		{
			name:         "missing permission on the first single stops the remaining singles",
			bulkErr:      disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions"),
			singleErrs:   map[string]error{first: disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions")},
			wantSingles:  []string{first},
			wantOutcomes: allWith(messageDeleteOutcomeFailed),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			recorded := recordMessageDeletes(b, test.bulkErr, test.singleErrs)

			results := b.deleteMessagesDetailedTarget(cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"}, messageIDs)

			if len(recorded.bulk) != 1 {
				t.Fatalf("bulk delete calls = %d, want 1", len(recorded.bulk))
			}
			if !reflect.DeepEqual(recorded.singles, test.wantSingles) {
				t.Fatalf("single delete calls = %v, want %v", recorded.singles, test.wantSingles)
			}
			if outcomes := messageDeleteOutcomes(results); !reflect.DeepEqual(outcomes, test.wantOutcomes) {
				t.Fatalf("outcomes = %v, want %v", outcomes, test.wantOutcomes)
			}
			for _, result := range results {
				if result.outcome == messageDeleteOutcomeRetry && result.retryDelay != test.wantRetryDelay {
					t.Fatalf("message %s retry delay = %v, want %v", result.messageID, result.retryDelay, test.wantRetryDelay)
				}
				if (result.outcome == messageDeleteOutcomeRetry || result.outcome == messageDeleteOutcomeFailed) && !stdErrors.Is(result.err, test.bulkErr) && test.singleErrs == nil {
					t.Fatalf("message %s error = %v, want it to wrap the bulk error %v", result.messageID, result.err, test.bulkErr)
				}
			}
		})
	}
}

func TestMessageDeleteExecutorStopsOldMessageSinglesAfterChannelLevelFailure(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	first := snowflakeID(now.Add(-20 * 24 * time.Hour))
	second := snowflakeID(now.Add(-21 * 24 * time.Hour))
	third := snowflakeID(now.Add(-22 * 24 * time.Hour))
	messageIDs := []string{first, second, third}

	tests := []struct {
		name         string
		singleErrs   map[string]error
		wantSingles  []string
		wantOutcomes map[string]messageDeleteOutcome
	}{
		{
			name:         "missing access on the first single fails the rest without requests",
			singleErrs:   map[string]error{first: disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")},
			wantSingles:  []string{first},
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeFailed, second: messageDeleteOutcomeFailed, third: messageDeleteOutcomeFailed},
		},
		{
			name:         "unknown channel after a successful single fails the rest without requests",
			singleErrs:   map[string]error{second: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")},
			wantSingles:  []string{first, second},
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeDeleted, second: messageDeleteOutcomeFailed, third: messageDeleteOutcomeFailed},
		},
		{
			name:         "not found without a discord code only fails that message",
			singleErrs:   map[string]error{first: disgoRESTError(http.StatusNotFound, 0, "")},
			wantSingles:  messageIDs,
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeFailed, second: messageDeleteOutcomeDeleted, third: messageDeleteOutcomeDeleted},
		},
		{
			name:         "retryable single failure keeps deleting the remaining messages",
			singleErrs:   map[string]error{first: disgoRESTError(http.StatusInternalServerError, 0, "")},
			wantSingles:  messageIDs,
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeRetry, second: messageDeleteOutcomeDeleted, third: messageDeleteOutcomeDeleted},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			recorded := recordMessageDeletes(b, nil, test.singleErrs)

			results := b.deleteMessagesDetailedTarget(cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"}, messageIDs)

			if len(recorded.bulk) != 0 {
				t.Fatalf("bulk delete calls = %v, want none for messages older than fourteen days", recorded.bulk)
			}
			if !reflect.DeepEqual(recorded.singles, test.wantSingles) {
				t.Fatalf("single delete calls = %v, want %v", recorded.singles, test.wantSingles)
			}
			if outcomes := messageDeleteOutcomes(results); !reflect.DeepEqual(outcomes, test.wantOutcomes) {
				t.Fatalf("outcomes = %v, want %v", outcomes, test.wantOutcomes)
			}
		})
	}
}

func TestExpiryWorkerKeepsLeaseContractForClassifiedBulkErrors(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	firstID := snowflakeID(now.Add(-3 * time.Minute))
	secondID := snowflakeID(now.Add(-2 * time.Minute))

	tests := []struct {
		name           string
		bulkErr        error
		wantReleased   []int64
		wantRetryDelay time.Duration
		wantFailed     []int64
	}{
		{
			name:           "retryable bulk error releases both rows with the advertised delay",
			bulkErr:        disgoRateLimitError("4"),
			wantReleased:   []int64{1, 2},
			wantRetryDelay: 4 * time.Second,
		},
		{
			name:       "channel level bulk error marks both rows failed",
			bulkErr:    disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access"),
			wantFailed: []int64{1, 2},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			leaseToken := "lease-a"
			claimed := []*models.MessageExpiry{
				{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: firstID, ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
				{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: secondID, ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken},
			}
			recorded := recordMessageDeletes(b, test.bulkErr, nil)

			var released, failed []int64
			var releaseDelay time.Duration
			b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, retryDelay time.Duration, _ string) (int64, error) {
				for _, row := range rows {
					released = append(released, row.ID)
				}
				releaseDelay = retryDelay
				return int64(len(rows)), nil
			}
			b.markClaimedMessageExpiriesFailedFn = func(_ context.Context, rows []*models.MessageExpiry, _ string) (int64, error) {
				for _, row := range rows {
					failed = append(failed, row.ID)
				}
				return int64(len(rows)), nil
			}
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				t.Fatalf("expected no finalized rows after a failed bulk delete, got %d", len(rows))
				return 0, nil
			}

			if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
				t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
			}

			if len(recorded.singles) != 0 {
				t.Fatalf("single delete calls = %v, want none", recorded.singles)
			}
			if !reflect.DeepEqual(released, test.wantReleased) {
				t.Fatalf("released rows = %v, want %v", released, test.wantReleased)
			}
			if len(released) > 0 && releaseDelay != test.wantRetryDelay {
				t.Fatalf("release delay = %v, want %v", releaseDelay, test.wantRetryDelay)
			}
			if !reflect.DeepEqual(failed, test.wantFailed) {
				t.Fatalf("failed rows = %v, want %v", failed, test.wantFailed)
			}
		})
	}
}

func TestExpiryWorkerSettlesEachRowByItsOwnResultInAMixedAgeBatch(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	oldID := snowflakeID(now.Add(-30 * 24 * time.Hour))
	recentA := snowflakeID(now.Add(-3 * time.Minute))
	recentB := snowflakeID(now.Add(-2 * time.Minute))

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: oldID, ExpiresAt: now.Add(-3 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: recentA, ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 3, GuildID: "guild-1", ChannelID: "channel-1", MessageID: recentB, ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken},
	}
	recorded := recordMessageDeletes(b, nil, map[string]error{oldID: disgoRESTError(http.StatusBadGateway, 0, "")})

	var released, finalized []int64
	b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, _ time.Duration, _ string) (int64, error) {
		for _, row := range rows {
			released = append(released, row.ID)
		}
		return int64(len(rows)), nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(_ context.Context, rows []*models.MessageExpiry, _ string) (int64, error) {
		t.Fatalf("expected no rows to be marked failed, got %d", len(rows))
		return 0, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		for _, row := range rows {
			finalized = append(finalized, row.ID)
		}
		return int64(len(rows)), nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}

	if want := [][]string{{recentA, recentB}}; !reflect.DeepEqual(recorded.bulk, want) {
		t.Fatalf("bulk delete calls = %v, want %v", recorded.bulk, want)
	}
	if want := []string{oldID}; !reflect.DeepEqual(recorded.singles, want) {
		t.Fatalf("single delete calls = %v, want %v", recorded.singles, want)
	}
	if want := []int64{1}; !reflect.DeepEqual(released, want) {
		t.Fatalf("released rows = %v, want %v", released, want)
	}
	if want := []int64{2, 3}; !reflect.DeepEqual(finalized, want) {
		t.Fatalf("finalized rows = %v, want %v", finalized, want)
	}
}

func TestOverdueTimerBackfillRoutesDeletesThroughTheSharedExecutor(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	config := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 7}
	recentA := snowflakeID(now.Add(-11 * time.Minute))
	recentB := snowflakeID(now.Add(-12 * time.Minute))
	oldA := snowflakeID(now.Add(-30 * 24 * time.Hour))
	messages := []*discordMessage{{ID: recentA}, {ID: recentB}, {ID: oldA}}

	tests := []struct {
		name        string
		bulkErr     error
		wantBulk    [][]string
		wantSingles []string
		wantErrIs   error
	}{
		{
			name:        "recent overdue messages are bulk deleted and old ones individually",
			wantBulk:    [][]string{{recentA, recentB}},
			wantSingles: []string{oldA},
		},
		{
			name:      "channel level bulk error fails the page without singles and stays classifiable",
			bulkErr:   disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access"),
			wantBulk:  [][]string{{recentA, recentB}},
			wantErrIs: disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access"),
		},
		{
			name:     "retryable bulk error fails the page without singles",
			bulkErr:  disgoRESTError(http.StatusServiceUnavailable, 0, ""),
			wantBulk: [][]string{{recentA, recentB}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				current := *config
				return &current, nil
			}
			recorded := recordMessageDeletes(b, test.bulkErr, nil)

			err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, recentA, config.Interval, config.ConfigGeneration)

			if !reflect.DeepEqual(recorded.bulk, test.wantBulk) {
				t.Fatalf("bulk delete calls = %v, want %v", recorded.bulk, test.wantBulk)
			}
			if !reflect.DeepEqual(recorded.singles, test.wantSingles) {
				t.Fatalf("single delete calls = %v, want %v", recorded.singles, test.wantSingles)
			}
			if test.bulkErr == nil {
				if err != nil {
					t.Fatalf("deleteOverdueTimerMessagesForConfigTarget returned error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected a failed bulk delete to fail the overdue page")
			}
			if test.wantErrIs != nil && !stdErrors.Is(err, test.wantErrIs) {
				t.Fatalf("error = %v, want it to wrap %v", err, test.wantErrIs)
			}
		})
	}
}

func TestTimerQueueRecoveryRetiresConfigWhenOverdueBulkDeleteReportsUnknownChannel(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))

	b := newTestBot()
	t.Cleanup(b.Stop)
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return enabledTimerConfig(guildID, channelID), nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return []*discordMessage{
			{ID: snowflakeID(now.Add(-11 * time.Minute))},
			{ID: snowflakeID(now.Add(-12 * time.Minute))},
		}, nil
	}
	recorded := recordMessageDeletes(b, disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel"), nil)
	retired := 0
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, interval int, generation int64) (bool, error) {
		retired++
		if guildID != "guild-1" || channelID != "channel-1" || interval != 600 || generation != 4 {
			t.Errorf("unexpected retirement snapshot %s/%s interval=%d generation=%d", guildID, channelID, interval, generation)
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Error("an unknown channel must not be retried")
		return false
	}

	b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retired != 1 {
		t.Fatalf("config retirements = %d, want 1", retired)
	}
	if len(recorded.singles) != 0 {
		t.Fatalf("single delete calls = %v, want none after an unknown channel bulk error", recorded.singles)
	}
}
