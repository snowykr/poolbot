package bot

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestTimerQueueRecoveryResumesOnAScheduledRecheckAfterAccessReturns(t *testing.T) {
	const deniedAttempts = 6

	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: missingAccessError()},
		{name: "missing permissions", err: missingPermissionsError()},
		{name: "forbidden without a discord code", err: disgoRESTError(http.StatusForbidden, 0, "")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return enabledTimerConfig(guildID, channelID), nil
			}
			var fetches atomic.Int32
			recovered := make(chan struct{})
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				if fetches.Add(1) <= deniedAttempts {
					return nil, test.err
				}
				close(recovered)
				return nil, nil
			}
			b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(string, string, int, int64) (bool, error) {
				t.Error("a permission error must not retire the persisted timer config")
				return false, nil
			}
			delays := make(chan time.Duration, deniedAttempts)
			b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
				delays <- delay
				return true
			}

			b.launchTimerStartupRestore("guild-1", "channel-1", 0)

			select {
			case <-recovered:
			case <-time.After(2 * time.Second):
				t.Fatal("expected the queue recovery to resume on a scheduled recheck once access returned")
			}
			for attempt := 0; attempt < deniedAttempts; attempt++ {
				delay := <-delays
				if want := computeTimerRetryDelay(attempt); delay != want {
					t.Fatalf("recheck %d delay = %v, want %v", attempt, delay, want)
				}
				if delay > maxTimerRetryDelay {
					t.Fatalf("recheck %d delay = %v exceeds the cap %v", attempt, delay, maxTimerRetryDelay)
				}
			}
		})
	}
}

func TestTimerQueueRecoveryRecheckExitsWithoutActingWhenTheConfigIsGone(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	var configDeleted atomic.Bool
	revalidated := make(chan struct{}, 1)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if configDeleted.Load() {
			revalidated <- struct{}{}
			return nil, nil
		}
		return enabledTimerConfig(guildID, channelID), nil
	}
	var fetches atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches.Add(1)
		return nil, missingAccessError()
	}
	var rechecks atomic.Int32
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		rechecks.Add(1)
		configDeleted.Store(true)
		return true
	}

	b.launchTimerStartupRestore("guild-1", "channel-1", 0)

	select {
	case <-revalidated:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the scheduled recheck to re-read the config")
	}
	if got := rechecks.Load(); got != 1 {
		t.Fatalf("scheduled rechecks = %d, want 1", got)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetch attempts = %d, want 1", got)
	}
}

func TestTimerQueueRecoveryKeepsOneRecheckOwnerUntilStop(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return enabledTimerConfig(guildID, channelID), nil
	}
	var fetches atomic.Int32
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches.Add(1)
		return nil, missingAccessError()
	}
	var waiting atomic.Int32
	backingOff := make(chan struct{}, 8)
	released := make(chan struct{}, 8)
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		waiting.Add(1)
		backingOff <- struct{}{}
		<-ctx.Done()
		waiting.Add(-1)
		released <- struct{}{}
		return false
	}

	b.launchTimerStartupRestore("guild-1", "channel-1", 0)

	select {
	case <-backingOff:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the denied queue recovery to back off")
	}
	for relaunch := 0; relaunch < 3; relaunch++ {
		b.launchTimerStartupRestore("guild-1", "channel-1", 0)
	}
	if got := waiting.Load(); got != 1 {
		t.Fatalf("in-flight recheck waits = %d, want 1", got)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetch attempts = %d, want 1", got)
	}

	b.Stop()

	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the recheck owner to exit on Stop")
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetch attempts after Stop = %d, want 1", got)
	}
}

type timerMessageWakeHarness struct {
	bot        *Bot
	mu         sync.Mutex
	now        time.Time
	fetchErr   error
	rescanned  chan struct{}
	backingOff chan context.Context
}

func newTimerMessageWakeHarness(t *testing.T, fetchErr error) *timerMessageWakeHarness {
	t.Helper()

	harness := &timerMessageWakeHarness{
		bot:        newTestBot(),
		now:        normalizeTimestamp(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)),
		fetchErr:   fetchErr,
		rescanned:  make(chan struct{}, 8),
		backingOff: make(chan context.Context, 8),
	}
	b := harness.bot
	t.Cleanup(b.Stop)
	b.cleanupNowFn = func() time.Time {
		harness.mu.Lock()
		defer harness.mu.Unlock()
		return harness.now
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return enabledTimerConfig(guildID, channelID), nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		return true, nil
	}
	fetches := 0
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		harness.mu.Lock()
		defer harness.mu.Unlock()
		fetches++
		if fetches > 1 {
			harness.rescanned <- struct{}{}
		}
		return nil, harness.fetchErr
	}
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		harness.backingOff <- ctx
		<-ctx.Done()
		return false
	}

	return harness
}

func (h *timerMessageWakeHarness) awaitBackoff(t *testing.T) context.Context {
	t.Helper()

	select {
	case waitCtx := <-h.backingOff:
		return waitCtx
	case <-time.After(2 * time.Second):
		t.Fatal("expected the denied queue recovery to back off")
		return nil
	}
}

func (h *timerMessageWakeHarness) receiveMessageAfter(elapsed time.Duration) {
	h.mu.Lock()
	h.now = h.now.Add(elapsed)
	messageID := snowflakeID(h.now)
	h.mu.Unlock()

	h.bot.handleMessageCreateActivityHandle(&messageCreateHandle{guildID: "guild-1", channelID: "channel-1", messageID: messageID, authorID: "user-1"})
}

func TestTimerQueueRecoveryWakesItsRecheckOnceWhenAReceivedMessageProvesAccessReturned(t *testing.T) {
	harness := newTimerMessageWakeHarness(t, missingAccessError())

	harness.bot.launchTimerStartupRestore("guild-1", "channel-1", 0)
	firstWait := harness.awaitBackoff(t)

	harness.receiveMessageAfter(timerRetryBaseDelay - time.Second)
	if firstWait.Err() != nil {
		t.Fatal("expected a message right after the denial not to wake the recheck")
	}

	harness.receiveMessageAfter(time.Second)
	select {
	case <-harness.rescanned:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the received message to wake the recheck")
	}

	secondWait := harness.awaitBackoff(t)
	harness.receiveMessageAfter(time.Hour)
	if secondWait.Err() != nil {
		t.Fatal("expected only one message wake while the channel stays denied")
	}
}

func TestTimerQueueRecoveryDoesNotWakeItsRecheckOnAMessageWhenPermissionsAreMissing(t *testing.T) {
	harness := newTimerMessageWakeHarness(t, missingPermissionsError())

	harness.bot.launchTimerStartupRestore("guild-1", "channel-1", 0)
	waitCtx := harness.awaitBackoff(t)

	harness.receiveMessageAfter(time.Hour)
	if waitCtx.Err() != nil {
		t.Fatal("expected a received message not to wake the recheck when it proves nothing about delete permission")
	}
}
