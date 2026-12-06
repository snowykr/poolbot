package bot

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
)

type persistedInactiveConfig struct {
	mu     sync.Mutex
	config models.Channel
}

func (p *persistedInactiveConfig) snapshot() *models.Channel {
	p.mu.Lock()
	defer p.mu.Unlock()

	current := p.config
	if p.config.LastActivity != nil {
		lastActivity := *p.config.LastActivity
		current.LastActivity = &lastActivity
	}
	return &current
}

func (p *persistedInactiveConfig) advanceLastActivity(lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if lastActivity == nil || !p.config.Enabled {
		return nil, nil
	}
	if p.config.LastActivity != nil && !p.config.LastActivity.Before(*lastActivity) {
		return nil, nil
	}
	advanced := normalizeTimestamp(*lastActivity)
	p.config.LastActivity = &advanced
	p.config.ConfigGeneration++
	return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: p.config.Interval, ConfigGeneration: p.config.ConfigGeneration}, nil
}

type armedInactiveRuntime struct {
	armedAt time.Time
	delay   time.Duration
}

type inactiveRestoreHarness struct {
	bot          *Bot
	persisted    *persistedInactiveConfig
	armed        chan armedInactiveRuntime
	releaseFetch chan struct{}
}

func newInactiveRestoreHarness(t *testing.T, now time.Time, interval int, lastActivity *time.Time, newestPage []*discordMessage, fetchErr error) *inactiveRestoreHarness {
	t.Helper()

	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	harness := &inactiveRestoreHarness{
		bot: newTestBot(),
		persisted: &persistedInactiveConfig{config: models.Channel{
			GuildID:          channel.GuildID,
			ChannelID:        channel.ID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         interval,
			ConfigGeneration: 3,
			LastActivity:     lastActivity,
		}},
		armed:        make(chan armedInactiveRuntime, 8),
		releaseFetch: make(chan struct{}),
	}
	b := harness.bot
	t.Cleanup(b.Stop)

	b.cleanupNowFn = func() time.Time { return now }
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{harness.persisted.snapshot()}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return harness.persisted.snapshot(), nil
	}
	b.updateInactiveLastActivityIfCurrentFn = func(_, _ string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
		return harness.persisted.advanceLastActivity(lastActivity)
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return channel, nil
	}
	b.fetchChannelMessagesPageFn = func(_, beforeID string) ([]*discordMessage, error) {
		<-harness.releaseFetch
		if beforeID != "" {
			return nil, nil
		}
		return newestPage, fetchErr
	}
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		t.Errorf("startup restore must not delete messages, got %v", messageIDs)
		return len(messageIDs)
	}
	b.afterInactiveStartupDelayComputedFn = func(_ string, task *CleanupTask, delay time.Duration) {
		harness.armed <- armedInactiveRuntime{armedAt: *task.armedAt, delay: delay}
	}
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		<-ctx.Done()
		return false
	}

	return harness
}

func (h *inactiveRestoreHarness) loadPersistentDataWithoutWaitingForDiscord(t *testing.T) {
	t.Helper()

	loaded := make(chan error, 1)
	go func() {
		loaded <- h.bot.loadPersistentData()
	}()
	select {
	case err := <-loaded:
		if err != nil {
			t.Fatalf("loadPersistentData returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected loadPersistentData to return without waiting for the newest-message fetch")
	}
	close(h.releaseFetch)
}

func TestInactiveStartupRestoreArmsFromMessagesPostedWhileTheBotWasDown(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	const day = 24 * 60 * 60
	yesterdayNoon := now.Add(-24*time.Hour + time.Minute)
	downtimeMessageAt := now.Add(-4 * time.Minute)
	botReplyAt := now.Add(-3 * time.Minute)
	human := &discordUser{ID: "user-1"}
	otherBot := &discordUser{ID: "bot-2", Bot: true}

	tests := []struct {
		name         string
		lastActivity *time.Time
		newestPage   []*discordMessage
		wantArmedAt  time.Time
		wantDelay    time.Duration
	}{
		{
			name:         "armed row moves to the downtime message instead of purging it early",
			lastActivity: &yesterdayNoon,
			newestPage:   []*discordMessage{{ID: snowflakeID(downtimeMessageAt), Author: human}},
			wantArmedAt:  downtimeMessageAt,
			wantDelay:    24*time.Hour - 4*time.Minute,
		},
		{
			name:         "armed row ignores a newer bot message and uses the human message behind it",
			lastActivity: &yesterdayNoon,
			newestPage:   []*discordMessage{{ID: snowflakeID(botReplyAt), Author: otherBot}, {ID: snowflakeID(downtimeMessageAt), Author: human}},
			wantArmedAt:  downtimeMessageAt,
			wantDelay:    24*time.Hour - 4*time.Minute,
		},
		{
			name:         "armed row keeps the persisted activity when nothing newer was posted",
			lastActivity: &yesterdayNoon,
			newestPage:   []*discordMessage{{ID: snowflakeID(botReplyAt), Author: otherBot}, {ID: snowflakeID(yesterdayNoon.Add(-time.Second)), Author: human}},
			wantArmedAt:  yesterdayNoon,
			wantDelay:    time.Minute,
		},
		{
			name:        "suspended row is armed from the downtime message",
			newestPage:  []*discordMessage{{ID: snowflakeID(botReplyAt), Author: otherBot}, {ID: snowflakeID(downtimeMessageAt), Author: human}},
			wantArmedAt: downtimeMessageAt,
			wantDelay:   24*time.Hour - 4*time.Minute,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, day, test.lastActivity, test.newestPage, nil)

			harness.loadPersistentDataWithoutWaitingForDiscord(t)

			select {
			case armed := <-harness.armed:
				if !armed.armedAt.Equal(test.wantArmedAt) {
					t.Fatalf("runtime armed at %v, want %v", armed.armedAt, test.wantArmedAt)
				}
				if armed.delay != test.wantDelay {
					t.Fatalf("purge delay = %v, want %v", armed.delay, test.wantDelay)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expected the inactive runtime to be armed after the downtime check")
			}

			persisted := harness.persisted.snapshot()
			if persisted.LastActivity == nil || !persisted.LastActivity.Equal(test.wantArmedAt) {
				t.Fatalf("persisted last_activity = %v, want %v", persisted.LastActivity, test.wantArmedAt)
			}
		})
	}
}

func TestInactiveStartupRestoreDoesNotArmWhenTheDowntimeCheckIsDenied(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	overdue := now.Add(-48 * time.Hour)
	harness := newInactiveRestoreHarness(t, now, 24*60*60, &overdue, nil, disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access"))
	b := harness.bot
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		t.Error("a permission error must not retire the persisted config")
		return false, nil
	}
	suspended := make(chan struct{})
	var suspendOnce sync.Once
	b.afterConditionalCleanupTaskSetFn = func(_ string, task *CleanupTask) {
		cancel := task.cancel
		task.cancel = func() {
			cancel()
			suspendOnce.Do(func() { close(suspended) })
		}
	}

	harness.loadPersistentDataWithoutWaitingForDiscord(t)

	select {
	case <-suspended:
	case armed := <-harness.armed:
		t.Fatalf("expected no purge to be armed without a downtime check, got %+v", armed)
	case <-time.After(2 * time.Second):
		t.Fatal("expected the restored runtime to be suspended after the denied downtime check")
	}
	if b.currentCleanupTask("guild-1:channel-1") != nil {
		t.Fatal("expected the suspended runtime to be unregistered")
	}
	if persisted := harness.persisted.snapshot(); persisted.LastActivity == nil || !persisted.LastActivity.Equal(overdue) {
		t.Fatalf("persisted last_activity = %v, want it kept at %v", persisted.LastActivity, overdue)
	}
}

func TestInactiveStartupRestoreBacksOffInsteadOfArmingFromUnverifiedActivity(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.November, 20, 11, 59, 0, 0, time.UTC))
	overdue := now.Add(-48 * time.Hour)
	downtimeMessage := &discordMessage{ID: snowflakeID(now.Add(-4 * time.Minute)), Author: &discordUser{ID: "user-1"}}

	tests := []struct {
		name               string
		newestPage         []*discordMessage
		fetchErr           error
		activityUpdateMiss bool
	}{
		{
			name:     "newest message fetch fails with a retryable error",
			fetchErr: disgoRESTError(http.StatusBadGateway, 0, ""),
		},
		{
			name:               "newer activity is found but the guarded update matches nothing",
			newestPage:         []*discordMessage{downtimeMessage},
			activityUpdateMiss: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			harness := newInactiveRestoreHarness(t, now, 24*60*60, &overdue, test.newestPage, test.fetchErr)
			b := harness.bot
			if test.activityUpdateMiss {
				b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
					return nil, nil
				}
			}
			backoffs := make(chan time.Duration, 1)
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				select {
				case backoffs <- delay:
				default:
				}
				<-ctx.Done()
				return false
			}

			harness.loadPersistentDataWithoutWaitingForDiscord(t)

			select {
			case delay := <-backoffs:
				if want := computeTimerRetryDelay(0); delay != want {
					t.Fatalf("backoff = %v, want %v", delay, want)
				}
			case armed := <-harness.armed:
				t.Fatalf("expected no purge to be armed from unverified activity, got %+v", armed)
			case <-time.After(2 * time.Second):
				t.Fatal("expected the downtime check to back off")
			}
			if b.currentCleanupTask("guild-1:channel-1") == nil {
				t.Fatal("expected the restored runtime to stay registered while the downtime check retries")
			}
		})
	}
}
