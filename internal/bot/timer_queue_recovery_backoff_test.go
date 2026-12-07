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
	return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 4, PolicyRevision: 4}
}

func TestTimerQueueRecoveryScansHealthyChannelWhileFailingChannelsBackOff(t *testing.T) {
	const healthyChannelID = "healthy"
	failingChannelCount := timerQueueRecoveryMaxConcurrentLaunches

	tests := []struct {
		name           string
		err            error
		startInBackoff bool
		wantDenials    int
	}{
		{name: "retryable failure", err: disgoRESTError(http.StatusBadGateway, 0, "")},
		{name: "access denied", err: missingAccessError(), wantDenials: 1},
		{name: "persisted retry deadline", startInBackoff: true, wantDenials: 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			now := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)
			b.cleanupNowFn = func() time.Time { return now }
			configs := make(map[string]*replaceableTimerConfig, failingChannelCount)
			for i := 0; i < failingChannelCount; i++ {
				id := fmt.Sprintf("failing-%d", i)
				row := enabledTimerConfig("guild-1", id)
				if test.startInBackoff {
					retryAt := now.Add(time.Minute)
					row.DeniedRetryAt = &retryAt
					row.DeniedAttempts = 1
				}
				configs[id] = &replaceableTimerConfig{config: row}
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				if channelID == healthyChannelID {
					return enabledTimerConfig(guildID, channelID), nil
				}
				return configs[channelID].current(guildID, channelID)
			}
			b.recordCleanupPermissionDenialFn = func(ctx context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
				return configs[channelID].recordDenial(ctx, guildID, channelID, revision, attempts, retryAt)
			}
			healthyScanned := make(chan struct{}, 1)
			b.fetchChannelMessagesPageFn = func(channelID, _ string) ([]*discordMessage, error) {
				if channelID == healthyChannelID {
					healthyScanned <- struct{}{}
					return nil, nil
				}
				if test.startInBackoff {
					t.Errorf("unexpected scan of %s before its persisted deadline", channelID)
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

			for channelID, config := range configs {
				row, _ := config.current("guild-1", channelID)
				if row.DeniedAttempts != test.wantDenials {
					t.Fatalf("%s denied attempts = %d, want %d", channelID, row.DeniedAttempts, test.wantDenials)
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
			state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
			b.getChannelConfigFn = state.current
			b.recordCleanupPermissionDenialFn = state.recordDenial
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

			if outcome != timerQueueRecoveryRetryAfterBackoff {
				t.Fatalf("recovery outcome = %v, want a recheck after the persisted backoff", outcome)
			}
			row, _ := state.current("guild-1", "channel-1")
			if row.DeniedAttempts != 1 || row.DeniedRetryAt == nil || row.PermissionSuspendedAt != nil {
				t.Fatalf("expected one recorded denial with a future retry, got %+v", row)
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
