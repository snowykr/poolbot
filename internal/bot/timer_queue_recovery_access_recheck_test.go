package bot

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/models"
)

func timerPermissionRecoveryTestClock() func() time.Time {
	start := time.Now()
	base := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)
	return func() time.Time { return base.Add(time.Since(start)) }
}

func newTimerPermissionRecoveryTestBot(state *replaceableTimerConfig, now func() time.Time) *Bot {
	b := newTestBot()
	b.cleanupNowFn = now
	b.getChannelConfigFn = state.current
	b.recordCleanupPermissionDenialFn = state.recordDenial
	return b
}

func TestTimerQueueRecoverySuspendsAfterThreeDeniedRoundsWithoutAutoResuming(t *testing.T) {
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
			synctest.Test(t, func(t *testing.T) {
				now := timerPermissionRecoveryTestClock()
				state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
				b := newTimerPermissionRecoveryTestBot(state, now)
				defer b.Stop()
				var fetches atomic.Int32
				fetch := func(string, string) ([]*discordMessage, error) {
					if fetches.Add(1) > 3 {
						return nil, nil
					}
					return nil, test.err
				}
				b.fetchChannelMessagesPageFn = fetch
				b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(string, string, int, int64) (bool, error) {
					t.Error("a permission error must not retire the persisted timer config")
					return false, nil
				}

				b.launchTimerStartupRestore("guild-1", "channel-1", 0)
				for attempt, delay := range []time.Duration{30 * time.Second, time.Minute} {
					synctest.Wait()
					row, _ := state.current("guild-1", "channel-1")
					if fetches.Load() != int32(attempt+1) || row.DeniedAttempts != attempt+1 || row.DeniedRetryAt == nil || !row.DeniedRetryAt.Equal(now().Add(delay)) {
						t.Fatalf("attempt %d: got %d scans and policy %+v, want one scan and a %v retry", attempt+1, fetches.Load(), row, delay)
					}
					time.Sleep(delay - time.Second)
					b.handleMessageCreateActivityHandle(&messageCreateHandle{guildID: "guild-1", channelID: "channel-1", messageID: snowflakeID(now()), authorID: "user-1"})
					synctest.Wait()
					if fetches.Load() != int32(attempt+1) {
						t.Fatalf("message activity bypassed the persisted deadline: %d scans, want %d", fetches.Load(), attempt+1)
					}
					time.Sleep(time.Second)
				}
				synctest.Wait()
				row, _ := state.current("guild-1", "channel-1")
				if fetches.Load() != 3 || row.DeniedAttempts != 3 || row.PermissionSuspendedAt == nil || row.DeniedRetryAt != nil || !row.Enabled {
					t.Fatalf("after three denials got %d scans and policy %+v, want suspension without disabling config", fetches.Load(), row)
				}

				time.Sleep(48 * time.Hour)
				b.handleMessageCreateActivityHandle(&messageCreateHandle{guildID: "guild-1", channelID: "channel-1", messageID: snowflakeID(now()), authorID: "user-1"})
				synctest.Wait()
				b.Stop()
				restarted := newTimerPermissionRecoveryTestBot(state, now)
				defer restarted.Stop()
				restarted.fetchChannelMessagesPageFn = fetch
				restarted.launchTimerStartupRestore("guild-1", "channel-1", 0)
				time.Sleep(48 * time.Hour)
				synctest.Wait()
				if fetches.Load() != 3 {
					t.Fatalf("suspended recovery made %d scans, want no scans after the third denial", fetches.Load())
				}
			})
		})
	}
}

func TestTimerQueueRecoveryRestartPreservesRemainingRetryWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := timerPermissionRecoveryTestClock()
		state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
		b := newTimerPermissionRecoveryTestBot(state, now)
		defer b.Stop()
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			return nil, missingAccessError()
		}
		b.launchTimerStartupRestore("guild-1", "channel-1", 0)
		synctest.Wait()
		time.Sleep(17 * time.Second)
		b.Stop()

		restarted := newTimerPermissionRecoveryTestBot(state, now)
		defer restarted.Stop()
		var fetches atomic.Int32
		restarted.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			fetches.Add(1)
			return nil, nil
		}
		restarted.launchTimerStartupRestore("guild-1", "channel-1", 0)
		time.Sleep(12 * time.Second)
		synctest.Wait()
		if fetches.Load() != 0 {
			t.Fatalf("restart attempted %d Discord scans before the persisted deadline", fetches.Load())
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if fetches.Load() != 1 {
			t.Fatalf("restart attempted %d Discord scans at the original deadline, want 1", fetches.Load())
		}
	})
}

func TestTimerQueueRecoveryRecheckExitsWithoutActingWhenTheConfigIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
		b := newTimerPermissionRecoveryTestBot(state, timerPermissionRecoveryTestClock())
		defer b.Stop()
		var reads atomic.Int32
		b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
			reads.Add(1)
			return state.current(guildID, channelID)
		}
		var fetches atomic.Int32
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			fetches.Add(1)
			return nil, missingAccessError()
		}
		b.launchTimerStartupRestore("guild-1", "channel-1", 0)
		synctest.Wait()
		_, _ = state.remove("guild-1", "channel-1", 600, 4)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if reads.Load() != 2 || fetches.Load() != 1 {
			t.Fatalf("config reads = %d, fetch attempts = %d; want two reads and the original scan only", reads.Load(), fetches.Load())
		}
	})
}

func TestTimerQueueRecoveryKeepsOneRecheckOwnerUntilStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
		b := newTimerPermissionRecoveryTestBot(state, timerPermissionRecoveryTestClock())
		defer b.Stop()
		var fetches atomic.Int32
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			fetches.Add(1)
			return nil, missingAccessError()
		}
		var started, released atomic.Int32
		b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
			started.Add(1)
			<-ctx.Done()
			released.Add(1)
			return false
		}
		b.launchTimerStartupRestore("guild-1", "channel-1", 0)
		synctest.Wait()
		for range 3 {
			b.launchTimerStartupRestore("guild-1", "channel-1", 0)
		}
		synctest.Wait()
		if started.Load() != 1 || released.Load() != 0 || fetches.Load() != 1 {
			t.Fatalf("started/released waits and scans = %d/%d/%d, want 1/0/1 while pending", started.Load(), released.Load(), fetches.Load())
		}
		b.Stop()
		synctest.Wait()
		if released.Load() != 1 || fetches.Load() != 1 {
			t.Fatalf("released waits = %d, scans = %d, want 1/1 after shutdown", released.Load(), fetches.Load())
		}
	})
}

func TestTimerQueueRecoveryRetriesTheSameDenialWriteBeforeMakingAnotherDiscordRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := timerPermissionRecoveryTestClock()
		state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
		b := newTimerPermissionRecoveryTestBot(state, now)
		defer b.Stop()
		var fetches, writes atomic.Int32
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			if fetches.Add(1) == 1 {
				return nil, missingPermissionsError()
			}
			return nil, nil
		}
		b.recordCleanupPermissionDenialFn = func(ctx context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
			write := writes.Add(1)
			if revision != 4 || attempts != 0 {
				t.Errorf("denial write %d used (%d, %d), want the observed (4, 0)", write, revision, attempts)
			}
			if write <= 2 {
				return nil, errors.New("database temporarily unavailable")
			}
			return state.recordDenial(ctx, guildID, channelID, revision, attempts, retryAt)
		}

		b.launchTimerStartupRestore("guild-1", "channel-1", 0)
		synctest.Wait()
		for attempt, delay := range []time.Duration{30 * time.Second, time.Minute} {
			if writes.Load() != int32(attempt+1) || fetches.Load() != 1 {
				t.Fatalf("during persistence backoff got %d writes, %d scans; want %d writes, 1 scan", writes.Load(), fetches.Load(), attempt+1)
			}
			time.Sleep(delay)
			synctest.Wait()
		}
		row, _ := state.current("guild-1", "channel-1")
		if writes.Load() != 3 || fetches.Load() != 1 || row.DeniedAttempts != 1 || row.DeniedRetryAt == nil || !row.DeniedRetryAt.Equal(now().Add(30*time.Second)) {
			t.Fatalf("after persistence recovered got %d writes, %d scans and policy %+v", writes.Load(), fetches.Load(), row)
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if fetches.Load() != 2 {
			t.Fatalf("fetches at the persisted deadline = %d, want 2", fetches.Load())
		}
	})
}

func TestTimerQueueRecoveryCASMissRechecksAuthoritativePermissionHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
		b := newTimerPermissionRecoveryTestBot(state, timerPermissionRecoveryTestClock())
		defer b.Stop()
		var fetches, writes atomic.Int32
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			if fetches.Add(1) == 1 {
				return nil, missingAccessError()
			}
			return nil, nil
		}
		b.recordCleanupPermissionDenialFn = func(ctx context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
			if writes.Add(1) == 1 {
				// Another lane persisted the denial before this lane's CAS.
				_, _ = state.recordDenial(ctx, guildID, channelID, revision, attempts, retryAt)
			}
			return state.recordDenial(ctx, guildID, channelID, revision, attempts, retryAt)
		}

		b.launchTimerStartupRestore("guild-1", "channel-1", 0)
		time.Sleep(29 * time.Second)
		synctest.Wait()
		if fetches.Load() != 1 || writes.Load() != 1 {
			t.Fatalf("before authoritative deadline got %d scans and %d writes, want 1 each", fetches.Load(), writes.Load())
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if fetches.Load() != 2 || writes.Load() != 1 {
			t.Fatalf("at the authoritative deadline got %d scans and %d writes, want 2 scans and no replay", fetches.Load(), writes.Load())
		}
	})
}

func TestTimerQueueRecoveryStopsOverdueDeletesWhenRevalidationFindsPermissionHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := timerPermissionRecoveryTestClock()
		state := &replaceableTimerConfig{config: enabledTimerConfig("guild-1", "channel-1")}
		b := newTimerPermissionRecoveryTestBot(state, now)
		defer b.Stop()
		var fetches atomic.Int32
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			if fetches.Add(1) > 1 {
				return nil, nil
			}
			_, _ = state.recordDenial(context.Background(), "guild-1", "channel-1", 4, 0, now().Add(30*time.Second))
			return []*discordMessage{{ID: snowflakeID(now().Add(-time.Hour)), Author: &discordUser{ID: "user-1"}}}, nil
		}
		b.deleteSingleMessageFn = func(string, string) error {
			t.Error("overdue deletion proceeded under a permission hold")
			return nil
		}

		b.launchTimerStartupRestore("guild-1", "channel-1", 0)
		time.Sleep(29 * time.Second)
		synctest.Wait()
		if fetches.Load() != 1 {
			t.Fatalf("fetches before the new deadline = %d, want 1", fetches.Load())
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if fetches.Load() != 2 {
			t.Fatalf("fetches at the new deadline = %d, want 2", fetches.Load())
		}
	})
}
