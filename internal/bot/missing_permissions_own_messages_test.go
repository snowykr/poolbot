package bot

import (
	"context"
	stdErrors "errors"
	"reflect"
	"testing"
	"time"

	"poolbot/internal/models"
)

const ownBotUserID = "bot-1"

type mixedAuthorBatch struct {
	firstUserID  string
	ownID        string
	secondUserID string
	messages     []*discordMessage
}

func newMixedAuthorBatch(newest time.Time) mixedAuthorBatch {
	batch := mixedAuthorBatch{
		firstUserID:  snowflakeID(newest),
		ownID:        snowflakeID(newest.Add(-time.Second)),
		secondUserID: snowflakeID(newest.Add(-2 * time.Second)),
	}
	batch.messages = []*discordMessage{
		{ID: batch.firstUserID, Author: &discordUser{ID: "user-1"}},
		{ID: batch.ownID, Author: &discordUser{ID: ownBotUserID, Bot: true}},
		{ID: batch.secondUserID, Author: &discordUser{ID: "user-2"}},
	}
	return batch
}

func (m mixedAuthorBatch) recordDeletesWithoutManageMessages(b *Bot) *recordedMessageDeletes {
	b.rememberReadyBotUserID(ownBotUserID)
	return recordMessageDeletes(b, missingPermissionsError(), map[string]error{
		m.firstUserID:  missingPermissionsError(),
		m.secondUserID: missingPermissionsError(),
	})
}

func (m mixedAuthorBatch) assertOnlyOwnMessageWasTriedAfterTheDenial(t *testing.T, recorded *recordedMessageDeletes) {
	t.Helper()

	if want := []string{m.firstUserID, m.ownID}; !reflect.DeepEqual(recorded.singles, want) {
		t.Fatalf("single delete calls = %v, want the denied user message then the bot's own message %v", recorded.singles, want)
	}
	if len(recorded.bulk) != 1 {
		t.Fatalf("bulk delete calls = %d, want 1", len(recorded.bulk))
	}
}

func TestInactivePurgeStillDeletesItsOwnMessageWithoutManageMessages(t *testing.T) {
	harness, _, _ := newInactivePurgePermissionHarness(t)
	b := harness.bot
	batch := newMixedAuthorBatch(harness.armedAt)
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return batch.messages, nil
	}
	recorded := batch.recordDeletesWithoutManageMessages(b)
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
	batch.assertOnlyOwnMessageWasTriedAfterTheDenial(t, recorded)
}

func TestOverdueTimerBackfillStillDeletesItsOwnMessageWithoutManageMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	batch := newMixedAuthorBatch(now.Add(-11 * time.Minute))

	b := newTestBot()
	t.Cleanup(b.Stop)
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return enabledTimerConfig(guildID, channelID), nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return batch.messages, nil
	}
	recorded := batch.recordDeletesWithoutManageMessages(b)
	writes := 0
	b.recordCleanupPermissionDenialFn = func(_ context.Context, guildID, channelID string, _ int64, observed int, retryAt time.Time) (*models.Channel, error) {
		batch.assertOnlyOwnMessageWasTriedAfterTheDenial(t, recorded)
		writes++
		if observed != 0 || !retryAt.Equal(now.Add(computeTimerRetryDelay(0))) {
			t.Fatalf("unexpected first denial: attempts=%d retryAt=%v", observed, retryAt)
		}
		updated := enabledTimerConfig(guildID, channelID)
		updated.DeniedAttempts = 1
		updated.DeniedRetryAt = &retryAt
		return updated, nil
	}

	outcome := b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if outcome != timerQueueRecoveryRetryAfterBackoff {
		t.Fatalf("recovery outcome = %v, want a recheck after backoff", outcome)
	}
	if writes != 1 {
		t.Fatalf("denial writes = %d, want one after own-message deletion", writes)
	}
}

func TestImmediateCleanupStillDeletesItsOwnMessageWithoutManageMessages(t *testing.T) {
	batch := newMixedAuthorBatch(time.Now().UTC().Add(-time.Minute))
	b := newTestBot()
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return batch.messages, nil
	}
	recorded := batch.recordDeletesWithoutManageMessages(b)

	deleted, err := b.executeImmediateCleanupTarget(context.Background(), cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"}, nil)

	if !isDiscordRESTErrorCode(err, discordErrCodeMissingPermissions) {
		t.Fatalf("executeImmediateCleanupTarget error = %v, want it to report the missing permission", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want the bot's own message", deleted)
	}
	batch.assertOnlyOwnMessageWasTriedAfterTheDenial(t, recorded)
}

func TestMessageDeleteExecutorAfterMissingPermissionsAttemptsOnlyMessagesThatMightNotNeedIt(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	deniedUser := snowflakeID(now.Add(-5 * time.Minute))
	own := snowflakeID(now.Add(-4 * time.Minute))
	otherUser := snowflakeID(now.Add(-3 * time.Minute))
	unknownAuthor := snowflakeID(now.Add(-2 * time.Minute))
	lastUser := snowflakeID(now.Add(-time.Minute))

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.rememberReadyBotUserID(ownBotUserID)
	deniedErr := missingPermissionsError()
	recorded := recordMessageDeletes(b, missingPermissionsError(), map[string]error{deniedUser: deniedErr, unknownAuthor: missingPermissionsError()})
	revalidated := []string{}

	report, err := b.executeMessageDeletes(
		cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"},
		[]string{deniedUser, own, otherUser, unknownAuthor, lastUser},
		singleMessageDeletePolicy{
			continueBefore: func(messageID string) (bool, error) {
				revalidated = append(revalidated, messageID)
				return true, nil
			},
			stopAfterFailure:    true,
			needsManageMessages: b.messagesAuthoredByOthers(messageAuthors{deniedUser: "user-1", own: ownBotUserID, otherUser: "user-2", lastUser: "user-3"}),
		},
	)
	if err != nil {
		t.Fatalf("executeMessageDeletes returned error: %v", err)
	}

	wantAttempted := []string{deniedUser, own, unknownAuthor}
	if !reflect.DeepEqual(recorded.singles, wantAttempted) {
		t.Fatalf("single delete calls = %v, want %v", recorded.singles, wantAttempted)
	}
	if !reflect.DeepEqual(revalidated, wantAttempted) {
		t.Fatalf("revalidated before = %v, want only the attempted messages %v", revalidated, wantAttempted)
	}
	wantOutcomes := map[string]messageDeleteOutcome{
		deniedUser:    messageDeleteOutcomeFailed,
		own:           messageDeleteOutcomeDeleted,
		otherUser:     messageDeleteOutcomeRetry,
		unknownAuthor: messageDeleteOutcomeFailed,
		lastUser:      messageDeleteOutcomeRetry,
	}
	if outcomes := messageDeleteOutcomes(report.results); !reflect.DeepEqual(outcomes, wantOutcomes) {
		t.Fatalf("outcomes = %v, want %v", outcomes, wantOutcomes)
	}
	if !stdErrors.Is(report.channelErr, deniedErr) {
		t.Fatalf("batch error = %v, want the first missing-permissions error", report.channelErr)
	}
}
