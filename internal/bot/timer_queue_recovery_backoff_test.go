package bot

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
)

func enabledTimerConfig(guildID, channelID string) *models.Channel {
	return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 4}
}

func TestTimerQueueRecoveryScansHealthyChannelWhileFailingChannelsBackOff(t *testing.T) {
	const healthyChannelID = "healthy"
	failingChannelCount := timerQueueRecoveryMaxConcurrentLaunches

	tests := []struct {
		name string
		err  error
	}{
		{name: "retryable failure", err: disgoRESTError(http.StatusBadGateway, 0, "")},
		{name: "access denied", err: disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return enabledTimerConfig(guildID, channelID), nil
			}
			healthyScanned := make(chan struct{}, 1)
			b.fetchChannelMessagesPageFn = func(channelID, _ string) ([]*discordMessage, error) {
				if channelID == healthyChannelID {
					healthyScanned <- struct{}{}
					return nil, nil
				}
				return nil, test.err
			}
			backingOff := make(chan struct{}, failingChannelCount)
			b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
				backingOff <- struct{}{}
				<-ctx.Done()
				return false
			}

			for i := 0; i < failingChannelCount; i++ {
				b.launchTimerStartupRestore("guild-1", fmt.Sprintf("failing-%d", i), 0)
			}
			for i := 0; i < failingChannelCount; i++ {
				select {
				case <-backingOff:
				case <-time.After(2 * time.Second):
					t.Fatalf("expected failing channel %d to enter its retry backoff", i)
				}
			}

			b.launchTimerStartupRestore("guild-1", healthyChannelID, 0)

			select {
			case <-healthyScanned:
			case <-time.After(2 * time.Second):
				t.Fatalf("expected the healthy channel to be scanned while %d failing channels back off", failingChannelCount)
			}
		})
	}
}

func TestTimerQueueRecoveryRequeuesFailingChannelWithGrowingBackoff(t *testing.T) {
	const failuresBeforeSuccess = 3

	b := newTestBot()
	t.Cleanup(b.Stop)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return enabledTimerConfig(guildID, channelID), nil
	}
	var mu sync.Mutex
	fetches := 0
	recovered := make(chan struct{})
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		mu.Lock()
		defer mu.Unlock()
		fetches++
		if fetches <= failuresBeforeSuccess {
			return nil, disgoRESTError(http.StatusBadGateway, 0, "")
		}
		close(recovered)
		return nil, nil
	}
	delays := make(chan time.Duration, failuresBeforeSuccess)
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		delays <- delay
		return true
	}

	b.launchTimerStartupRestore("guild-1", "channel-1", 0)

	select {
	case <-recovered:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the failing channel to be rescanned after its backoff")
	}
	for attempt := 0; attempt < failuresBeforeSuccess; attempt++ {
		if delay, want := <-delays, computeTimerRetryDelay(attempt); delay != want {
			t.Fatalf("retry %d delay = %v, want %v", attempt, delay, want)
		}
	}
}

func TestTimerQueueRecoveryKeepsConfigAndRetriesAfterBackoffWhenChannelAccessIsDenied(t *testing.T) {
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
			b := newTestBot()
			t.Cleanup(b.Stop)
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return enabledTimerConfig(guildID, channelID), nil
			}
			fetches := 0
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
				t.Error("a permission error must not retire the persisted timer config")
				return false, nil
			}
			b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(string, string, int, int64) (bool, error) {
				t.Error("a permission error must not retire the persisted timer config")
				return false, nil
			}
			waits := 0
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				waits++
				return false
			}

			outcome := b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

			if outcome == timerQueueRecoverySettled {
				t.Fatal("expected a permission error to leave the recovery scheduled for a recheck")
			}
			if fetches != 1 {
				t.Fatalf("fetch attempts = %d, want 1", fetches)
			}
			if waits != 0 {
				t.Fatalf("in-slot waits = %d, want none after a permission error", waits)
			}
		})
	}
}
