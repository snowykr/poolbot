package bot

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

type inactivePurgeHarness struct {
	bot          *Bot
	channel      cleanupChannelTarget
	armedAt      time.Time
	runtimeEnded chan struct{}
	retryDelays  chan time.Duration
}

func newInactivePurgeHarness(t *testing.T) *inactivePurgeHarness {
	t.Helper()

	harness := &inactivePurgeHarness{
		bot:          newTestBot(),
		channel:      cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "inactive-room"},
		armedAt:      normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute)),
		runtimeEnded: make(chan struct{}),
		retryDelays:  make(chan time.Duration, 64),
	}
	b := harness.bot
	t.Cleanup(b.Stop)

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &harness.armedAt}, nil
	}
	b.afterConditionalCleanupTaskSetFn = func(_ string, task *CleanupTask) {
		cancel := task.cancel
		var ended atomic.Bool
		task.cancel = func() {
			cancel()
			if ended.CompareAndSwap(false, true) {
				close(harness.runtimeEnded)
			}
		}
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case harness.retryDelays <- delay:
		case <-ctx.Done():
			return false
		}
		return ctx.Err() == nil
	}

	return harness
}

func (h *inactivePurgeHarness) start(t *testing.T) {
	t.Helper()

	if err := h.bot.startInactiveCleanupRuntimeWithGenerationHintTarget(h.channel, 300, &h.armedAt, nil, defaultTimerGeneration); err != nil {
		t.Fatalf("startInactiveCleanupRuntimeWithGenerationHintTarget returned error: %v", err)
	}
}

func (h *inactivePurgeHarness) runtimeRegistered() bool {
	return h.bot.currentCleanupTask(h.channel.taskKey()) != nil
}

func TestInactivePurgeSuspendsRuntimeAndKeepsConfigWhenChannelAccessIsDenied(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")},
		{name: "missing permissions", err: disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions")},
		{name: "forbidden without a discord code", err: disgoRESTError(http.StatusForbidden, 0, "")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactivePurgeHarness(t)
			b := harness.bot
			var fetches atomic.Int32
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches.Add(1)
				return nil, fmt.Errorf("inactive fetch failed: %w", test.err)
			}
			b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
				t.Error("a permission error must not retire the persisted config")
				return false, nil
			}

			harness.start(t)

			select {
			case <-harness.runtimeEnded:
			case delay := <-harness.retryDelays:
				t.Fatalf("expected the runtime to stop retrying after a permission error, got a retry wait of %v", delay)
			case <-time.After(2 * time.Second):
				t.Fatal("expected the runtime to be suspended after a permission error")
			}

			if harness.runtimeRegistered() {
				t.Fatal("expected the suspended runtime to be unregistered")
			}
			if got := fetches.Load(); got != 1 {
				t.Fatalf("fetch attempts = %d, want 1", got)
			}
		})
	}
}

func TestInactivePurgeBacksOffWithACapOnRetryableFetchErrors(t *testing.T) {
	harness := newInactivePurgeHarness(t)
	b := harness.bot
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, disgoRESTError(http.StatusBadGateway, 0, "")
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		t.Error("a retryable error must not retire the persisted config")
		return false, nil
	}

	harness.start(t)

	const observedRetries = 8
	for attempt := 0; attempt < observedRetries; attempt++ {
		select {
		case delay := <-harness.retryDelays:
			if want := computeTimerRetryDelay(attempt); delay != want {
				t.Fatalf("retry %d delay = %v, want %v", attempt, delay, want)
			}
			if delay > maxTimerRetryDelay {
				t.Fatalf("retry %d delay = %v exceeds the cap %v", attempt, delay, maxTimerRetryDelay)
			}
		case <-harness.runtimeEnded:
			t.Fatalf("expected the runtime to keep retrying a retryable error, stopped after %d retries", attempt)
		case <-time.After(2 * time.Second):
			t.Fatalf("expected retry %d to be scheduled", attempt)
		}
	}
	if !harness.runtimeRegistered() {
		t.Fatal("expected the runtime to stay registered while it retries")
	}
}

func TestInactivePurgeRetriesPartialDeleteABoundedNumberOfTimes(t *testing.T) {
	harness := newInactivePurgeHarness(t)
	b := harness.bot
	olderThanCutoff := []*discordMessage{
		{ID: snowflakeID(harness.armedAt.Add(time.Minute))},
		{ID: snowflakeID(harness.armedAt)},
	}
	var purgeAttempts atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return olderThanCutoff, nil
	}
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		purgeAttempts.Add(1)
		return len(messageIDs) - 1
	}

	harness.start(t)

	select {
	case <-harness.runtimeEnded:
	case <-time.After(2 * time.Second):
		t.Fatal("expected partial delete retries to be bounded")
	}

	retries := len(harness.retryDelays)
	for retry := 0; retry < retries; retry++ {
		if delay, want := <-harness.retryDelays, computeTimerRetryDelay(retry); delay != want {
			t.Fatalf("partial delete retry %d delay = %v, want %v", retry, delay, want)
		}
	}

	if retries == 0 {
		t.Fatal("expected a partial delete to be retried before the runtime gives up")
	}
	if got := int(purgeAttempts.Load()); got != retries+1 {
		t.Fatalf("purge attempts = %d, want %d", got, retries+1)
	}
	if harness.runtimeRegistered() {
		t.Fatal("expected the runtime to be unregistered after the bounded retries are exhausted")
	}
}
