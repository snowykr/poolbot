package bot

import (
	"context"
	stdErrors "errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"poolbot/internal/models"
)

func missingPermissionsError() error {
	return disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions")
}

func TestExpiryWorkerDeletesBotNoticeAfterUserMessageDeleteLacksPermission(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	userMessageID := snowflakeID(now.Add(-3 * time.Minute))
	noticeID := snowflakeID(now.Add(-2 * time.Minute))

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		return rows, nil
	}
	leaseToken := "lease-a"
	policy := enabledTimerConfig("guild-1", "channel-1")
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return policy, nil }
	b.recordCleanupPermissionDenialFn = func(_ context.Context, _, _ string, _ int64, _ int, retryAt time.Time) (*models.Channel, error) {
		updated := *policy
		updated.DeniedAttempts = 1
		updated.DeniedRetryAt = &retryAt
		return &updated, nil
	}
	due := now.Add(-2 * time.Second)
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: userMessageID, Source: models.MessageExpirySourceUserMessage, CreatedAt: due.Add(-10 * time.Minute), ExpiresAt: due, ConfigGeneration: 4, Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: noticeID, Source: models.MessageExpirySourceMusicURLNotice, ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken},
	}
	recorded := recordMessageDeletes(b, missingPermissionsError(), map[string]error{userMessageID: missingPermissionsError()})

	var released, finalized []int64
	b.markClaimedMessageExpiriesFailedFn = func(_ context.Context, rows []*models.MessageExpiry, _ string) (int64, error) {
		t.Fatalf("expected no permanently failed rows, got %d", len(rows))
		return 0, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		for _, row := range rows {
			finalized = append(finalized, row.ID)
		}
		return int64(len(rows)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, _ time.Duration, _ string) (int64, error) {
		for _, row := range rows {
			released = append(released, row.ID)
		}
		return int64(len(rows)), nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}

	if want := []string{userMessageID, noticeID}; !reflect.DeepEqual(recorded.singles, want) {
		t.Fatalf("single delete calls = %v, want %v", recorded.singles, want)
	}
	if want := []int64{1}; !reflect.DeepEqual(released, want) {
		t.Fatalf("released rows = %v, want %v", released, want)
	}
	if want := []int64{2}; !reflect.DeepEqual(finalized, want) {
		t.Fatalf("finalized rows = %v, want %v", finalized, want)
	}
}

func TestMessageDeleteExecutorGivesEveryRowItsOwnAttemptUnlessTheChannelIsUnusable(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	first := snowflakeID(now.Add(-3 * time.Minute))
	second := snowflakeID(now.Add(-2 * time.Minute))
	third := snowflakeID(now.Add(-time.Minute))
	messageIDs := []string{first, second, third}

	tests := []struct {
		name         string
		bulkErr      error
		singleErrs   map[string]error
		wantOutcomes map[string]messageDeleteOutcome
	}{
		{
			name:         "missing permissions on one single does not settle the others",
			bulkErr:      missingPermissionsError(),
			singleErrs:   map[string]error{first: missingPermissionsError()},
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeFailed, second: messageDeleteOutcomeDeleted, third: messageDeleteOutcomeDeleted},
		},
		{
			name:         "forbidden bulk response without a discord code falls back to singles",
			bulkErr:      disgoRESTError(http.StatusForbidden, 0, ""),
			singleErrs:   map[string]error{second: disgoRESTError(http.StatusForbidden, 0, "")},
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeDeleted, second: messageDeleteOutcomeFailed, third: messageDeleteOutcomeDeleted},
		},
		{
			name:         "not found bulk response without a discord code falls back to singles",
			bulkErr:      disgoRESTError(http.StatusNotFound, 0, ""),
			wantOutcomes: map[string]messageDeleteOutcome{first: messageDeleteOutcomeDeleted, second: messageDeleteOutcomeDeleted, third: messageDeleteOutcomeDeleted},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			recorded := recordMessageDeletes(b, test.bulkErr, test.singleErrs)

			results := b.deleteMessagesDetailedTarget(cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"}, messageIDs)

			if !reflect.DeepEqual(recorded.singles, messageIDs) {
				t.Fatalf("single delete calls = %v, want %v", recorded.singles, messageIDs)
			}
			if outcomes := messageDeleteOutcomes(results); !reflect.DeepEqual(outcomes, test.wantOutcomes) {
				t.Fatalf("outcomes = %v, want %v", outcomes, test.wantOutcomes)
			}
		})
	}
}

func TestMessageDeleteExecutorReportsUnattemptedRowsForRetryWhenACallerStopsOnMissingPermissions(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	first := snowflakeID(now.Add(-3 * time.Minute))
	second := snowflakeID(now.Add(-2 * time.Minute))
	third := snowflakeID(now.Add(-time.Minute))

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	singleErr := missingPermissionsError()
	recorded := recordMessageDeletes(b, missingPermissionsError(), map[string]error{first: singleErr})

	report, err := b.executeMessageDeletes(
		cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"},
		[]string{first, second, third},
		singleMessageDeletePolicy{needsManageMessages: func(string) bool { return true }},
	)
	if err != nil {
		t.Fatalf("executeMessageDeletes returned error: %v", err)
	}

	if want := []string{first}; !reflect.DeepEqual(recorded.singles, want) {
		t.Fatalf("single delete calls = %v, want %v", recorded.singles, want)
	}
	wantOutcomes := map[string]messageDeleteOutcome{first: messageDeleteOutcomeFailed, second: messageDeleteOutcomeRetry, third: messageDeleteOutcomeRetry}
	if outcomes := messageDeleteOutcomes(report.results); !reflect.DeepEqual(outcomes, wantOutcomes) {
		t.Fatalf("outcomes = %v, want %v", outcomes, wantOutcomes)
	}
	if !stdErrors.Is(report.channelErr, singleErr) {
		t.Fatalf("channel error = %v, want it to wrap %v", report.channelErr, singleErr)
	}
}

func TestInactivePurgeBacksOffAfterOneSingleWhenMessageDeletesLackPermission(t *testing.T) {
	harness, _, _ := newInactivePurgePermissionHarness(t)
	b := harness.bot
	firstID := snowflakeID(harness.armedAt.Add(time.Minute))
	secondID := snowflakeID(harness.armedAt)
	b.rememberReadyBotUserID("bot-1")
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return []*discordMessage{{ID: firstID, Author: &discordUser{ID: "user-1"}}, {ID: secondID, Author: &discordUser{ID: "user-2"}}}, nil
	}
	recorded := recordMessageDeletes(b, missingPermissionsError(), map[string]error{firstID: missingPermissionsError(), secondID: missingPermissionsError()})
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		t.Error("a permission error must not retire the persisted config")
		return false, nil
	}
	backoffs := make(chan time.Duration, 1)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		backoffs <- delay
		<-ctx.Done()
		return false
	}

	harness.start(t)

	select {
	case delay := <-backoffs:
		if want := computeTimerRetryDelay(0); delay != want {
			t.Fatalf("backoff = %v, want %v", delay, want)
		}
	case <-harness.runtimeEnded:
		t.Fatal("expected the runtime to keep rechecking after the permission error")
	case <-time.After(2 * time.Second):
		t.Fatal("expected the runtime to back off after the permission error")
	}

	if want := []string{firstID}; !reflect.DeepEqual(recorded.singles, want) {
		t.Fatalf("single delete calls = %v, want %v", recorded.singles, want)
	}
	if !harness.runtimeRegistered() {
		t.Fatal("expected the runtime to stay registered while it rechecks")
	}
}

func TestTimerQueueRecoveryRetriesAfterBackoffWhenOverdueDeletesLackPermission(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	firstID := snowflakeID(now.Add(-11 * time.Minute))
	secondID := snowflakeID(now.Add(-12 * time.Minute))

	b := newTestBot()
	t.Cleanup(b.Stop)
	b.cleanupNowFn = func() time.Time { return now }
	policy := enabledTimerConfig("guild-1", "channel-1")
	policy.PolicyRevision = 7
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		snapshot := *policy
		return &snapshot, nil
	}
	writes, fetches := 0, 0
	b.recordCleanupPermissionDenialFn = func(_ context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
		writes++
		if guildID != policy.GuildID || channelID != policy.ChannelID || revision != policy.PolicyRevision || attempts != 0 || !retryAt.Equal(now.Add(computeTimerRetryDelay(0))) {
			t.Fatalf("unexpected denial: %s/%s revision=%d attempts=%d retryAt=%v", guildID, channelID, revision, attempts, retryAt)
		}
		policy.DeniedAttempts++
		policy.DeniedRetryAt = &retryAt
		snapshot := *policy
		return &snapshot, nil
	}
	b.rememberReadyBotUserID("bot-1")
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches++
		return []*discordMessage{{ID: firstID, Author: &discordUser{ID: "user-1"}}, {ID: secondID, Author: &discordUser{ID: "user-2"}}}, nil
	}
	recorded := recordMessageDeletes(b, missingPermissionsError(), map[string]error{firstID: missingPermissionsError(), secondID: missingPermissionsError()})
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(string, string, int, int64) (bool, error) {
		t.Error("a permission error must not retire the persisted timer config")
		return false, nil
	}

	outcome := b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if outcome != timerQueueRecoveryRetryAfterBackoff {
		t.Fatalf("recovery outcome = %v, want a recheck after backoff", outcome)
	}
	if outcome := b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1"); outcome != timerQueueRecoveryRetryAfterBackoff || writes != 1 || fetches != 1 {
		t.Fatalf("persisted retry hold: outcome=%v writes=%d fetches=%d, want retry with no further Discord call or write", outcome, writes, fetches)
	}
	if want := []string{firstID}; !reflect.DeepEqual(recorded.singles, want) {
		t.Fatalf("single delete calls = %v, want %v", recorded.singles, want)
	}
}
