package bot

import (
	"context"
	"net/http"
	"testing"
	"time"

	"poolbot/internal/models"
)

type timerAccessResumeHarness struct {
	bot      *Bot
	now      time.Time
	fetchErr error
	launches int
}

func newTimerAccessResumeHarness(t *testing.T) *timerAccessResumeHarness {
	t.Helper()

	harness := &timerAccessResumeHarness{
		bot: newTestBot(),
		now: normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)),
	}
	b := harness.bot
	t.Cleanup(b.Stop)
	b.cleanupNowFn = func() time.Time { return harness.now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return enabledTimerConfig(guildID, channelID), nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, harness.fetchErr
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		return true, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Errorf("unexpected recovery launch for %s/%s", guildID, channelID)
		}
		harness.launches++
	}

	return harness
}

func (h *timerAccessResumeHarness) recover() {
	h.bot.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")
}

func (h *timerAccessResumeHarness) receiveMessageAfter(elapsed time.Duration) {
	h.now = h.now.Add(elapsed)
	h.bot.handleMessageCreateActivityHandle(&messageCreateHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		messageID: snowflakeID(h.now),
		authorID:  "user-1",
	})
}

func (h *timerAccessResumeHarness) expectLaunches(t *testing.T, want int, when string) {
	t.Helper()

	if h.launches != want {
		t.Fatalf("recovery launches %s = %d, want %d", when, h.launches, want)
	}
}

func TestTimerQueueRecoveryResumesFromAReceivedMessageAfterAccessSuspension(t *testing.T) {
	harness := newTimerAccessResumeHarness(t)

	harness.receiveMessageAfter(time.Second)
	harness.expectLaunches(t, 0, "without a suspension")

	harness.fetchErr = disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")
	harness.recover()

	harness.receiveMessageAfter(computeTimerRetryDelay(0) - time.Second)
	harness.expectLaunches(t, 0, "before the first resume delay elapsed")

	harness.receiveMessageAfter(time.Second)
	harness.expectLaunches(t, 1, "after the first resume delay elapsed")

	harness.receiveMessageAfter(time.Hour)
	harness.expectLaunches(t, 1, "for a second message of the same suspension")

	harness.recover()

	harness.receiveMessageAfter(computeTimerRetryDelay(1) - time.Second)
	harness.expectLaunches(t, 1, "before the grown resume delay elapsed")

	harness.receiveMessageAfter(time.Second)
	harness.expectLaunches(t, 2, "after the grown resume delay elapsed")

	harness.fetchErr = nil
	harness.recover()

	harness.receiveMessageAfter(time.Hour)
	harness.expectLaunches(t, 2, "after a recovery succeeded")
}
