package bot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgorest "github.com/disgoorg/disgo/rest"
	"poolbot/internal/models"
)

func wireNoopExpiryWorkerProcessingHooks(b *Bot) {
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		return claimed, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		return 0, nil
	}
}

func wireExpiryWorkerNoticeSettlement(t *testing.T, b *Bot, notice models.MessageExpiry, record func(string)) {
	wireNoopExpiryWorkerProcessingHooks(b)
	lease := *notice.LeaseToken
	b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, messageID string) error {
		if target.GuildID != notice.GuildID || target.ID != notice.ChannelID || messageID != notice.MessageID {
			t.Fatalf("delete = %+v/%s, want %s/%s/%s", target, messageID, notice.GuildID, notice.ChannelID, notice.MessageID)
		}
		record("delete")
		return nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		if len(rows) != 1 || rows[0] == nil {
			t.Fatalf("finalize rows = %v, want exactly one notice", rows)
		}
		row := rows[0]
		if row.ID != notice.ID || row.GuildID != notice.GuildID || row.ChannelID != notice.ChannelID || row.MessageID != notice.MessageID ||
			row.LeaseToken == nil || *row.LeaseToken != lease {
			t.Fatalf("finalize row = %+v, want notice %d with lease %q", row, notice.ID, lease)
		}
		record("finalize")
		return 1, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("worker should not release the successfully deleted notice")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("worker should not mark the successfully deleted notice failed")
		return 0, nil
	}
}

func TestExpiryWorkerLifecycleStartsOnceAndStops(t *testing.T) {
	b := newTestBot()
	wireNoopExpiryWorkerProcessingHooks(b)
	session := &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1", Username: "poolbot"}}}}
	bindTestDiscordSession(b, session)
	b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		return []registeredCommand{}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return nil, nil
	}

	started := make(chan struct{})
	stopped := make(chan struct{})
	var stopOnce sync.Once
	var nextDueCalls int32
	b.nextPendingMessageExpiryDueAtFn = func(ctx context.Context) (*time.Time, error) {
		atomic.AddInt32(&nextDueCalls, 1)
		select {
		case <-started:
		default:
			close(started)
		}
		<-ctx.Done()
		stopOnce.Do(func() { close(stopped) })
		return nil, ctx.Err()
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		t.Fatal("worker should not claim rows in lifecycle start/stop test")
		return nil, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	b.handleReadyEvent("poolbot", "bot-1", 0)
	waitForBackgroundWork(t, b)

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("expected expiry worker to start after ready")
	}

	b.handleReadyEvent("poolbot", "bot-1", 0)
	waitForBackgroundWork(t, b)
	time.Sleep(25 * time.Millisecond)

	if got := atomic.LoadInt32(&nextDueCalls); got != 1 {
		t.Fatalf("expected expiry worker to start exactly once, got %d loop starts", got)
	}

	b.Stop()

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected expiry worker to stop after bot shutdown")
	}
}

func TestHandleReadyEventStartsExpiryWorkerEvenWhenLoadPersistentDataFails(t *testing.T) {
	b := newTestBot()
	wireNoopExpiryWorkerProcessingHooks(b)
	session := &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1", Username: "poolbot"}}}}
	bindTestDiscordSession(b, session)
	b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		return []registeredCommand{}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return nil, fmt.Errorf("temporary startup restore failure")
	}

	started := make(chan struct{})
	stopped := make(chan struct{})
	var stopOnce sync.Once
	b.nextPendingMessageExpiryDueAtFn = func(ctx context.Context) (*time.Time, error) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-ctx.Done()
		stopOnce.Do(func() { close(stopped) })
		return nil, ctx.Err()
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		t.Fatal("worker should not claim rows in startup robustness test")
		return nil, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	b.handleReadyEvent("poolbot", "bot-1", 0)

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("expected expiry worker to start even when loadPersistentData fails")
	}

	b.Stop()

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected expiry worker to stop after bot shutdown")
	}
}

func TestHandleReadyEventSkipsExpiryWorkerWithoutDatabaseOrCoreHooks(t *testing.T) {
	b := newTestBot()
	session := &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1", Username: "poolbot"}}}}
	bindTestDiscordSession(b, session)
	b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		return []registeredCommand{}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return nil, nil
	}

	waitCalled := make(chan time.Duration, 1)
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		select {
		case waitCalled <- expiryWorkerMaxPollDelay:
		default:
		}
		return false
	}

	b.handleReadyEvent("poolbot", "bot-1", 0)
	waitForBackgroundWork(t, b)

	select {
	case <-waitCalled:
		t.Fatal("expected expiry worker not to start without database or core hooks")
	case <-time.After(150 * time.Millisecond):
	}

	if b.expiryWorkerStarted {
		t.Fatal("expected expiry worker to remain stopped without database or core hooks")
	}
}

func TestHasExpiryWorkerStorageRequiresCompleteProcessingHooksWithoutDatabase(t *testing.T) {
	b := &Bot{}
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		return nil, nil
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		return nil, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	if b.hasExpiryWorkerStorage() {
		t.Fatal("expected expiry worker storage to remain unavailable when delete/release/failure hooks are missing and database is nil")
	}
}

func TestHasExpiryWorkerStorageAllowsCompleteHookSetWithoutDatabase(t *testing.T) {
	b := &Bot{}
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		return nil, nil
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		return nil, nil
	}
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(context.Context, []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		return nil, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		return 0, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	if !b.hasExpiryWorkerStorage() {
		t.Fatal("expected expiry worker storage to be available when all persistence hooks are provided without a database")
	}
}

func TestHasExpiryWorkerStorageRequiresEachProcessingHookWithoutDatabase(t *testing.T) {
	testCases := []struct {
		name string
		omit func(*Bot)
	}{
		{
			name: "missing authorize hook",
			omit: func(b *Bot) { b.authorizeClaimedMessageExpiriesForDeleteFn = nil },
		},
		{
			name: "missing delete hook",
			omit: func(b *Bot) { b.deleteClaimedMessageExpiriesFn = nil },
		},
		{
			name: "missing release hook",
			omit: func(b *Bot) { b.releaseClaimedMessageExpiriesFn = nil },
		},
		{
			name: "missing mark failed hook",
			omit: func(b *Bot) { b.markClaimedMessageExpiriesFailedFn = nil },
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			b := &Bot{}
			b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
				return nil, nil
			}
			b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
				return nil, nil
			}
			b.authorizeClaimedMessageExpiriesForDeleteFn = func(context.Context, []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
				return nil, nil
			}
			b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
				return 0, nil
			}
			b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
				return 0, nil
			}
			b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
				return 0, nil
			}
			b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
				return 0, nil
			}

			tc.omit(b)

			if b.hasExpiryWorkerStorage() {
				t.Fatal("expected expiry worker storage to remain unavailable when any required processing hook is missing and database is nil")
			}
		})
	}
}

func TestStartExpiryWorkerUsesOpaqueWorkerID(t *testing.T) {
	b := newTestBot()
	wireNoopExpiryWorkerProcessingHooks(b)
	now := normalizeTimestamp(time.Date(2026, time.March, 30, 9, 0, 0, 0, time.UTC))
	originalGenerator := expiryWorkerIDGenerator
	expiryWorkerIDGenerator = newExpiryWorkerID
	t.Cleanup(func() { expiryWorkerIDGenerator = originalGenerator })
	b.cleanupNowFn = func() time.Time { return now }
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	workerIDCh := make(chan string, 1)
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		dueAt := now
		return &dueAt, nil
	}
	b.claimDueMessageExpiriesFn = func(_ context.Context, workerID string) ([]*models.MessageExpiry, error) {
		select {
		case workerIDCh <- workerID:
		default:
		}
		b.Stop()
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		<-ctx.Done()
		return false
	}

	b.startExpiryWorker()

	select {
	case workerID := <-workerIDCh:
		if !strings.HasPrefix(workerID, "expiry-worker-") {
			t.Fatalf("expected opaque worker ID prefix, got %q", workerID)
		}
		if strings.Contains(workerID, "0x") {
			t.Fatalf("expected worker ID not to expose a pointer address, got %q", workerID)
		}
	case <-time.After(time.Second):
		t.Fatal("expected expiry worker to claim with an initialized worker ID")
	}
}

func TestStartExpiryWorkerFallsBackWhenIDGenerationFails(t *testing.T) {
	b := newTestBot()
	wireNoopExpiryWorkerProcessingHooks(b)
	now := normalizeTimestamp(time.Date(2026, time.March, 30, 9, 0, 0, 0, time.UTC))
	originalGenerator := expiryWorkerIDGenerator
	expiryWorkerIDGenerator = func() (string, error) {
		return "", fmt.Errorf("entropy unavailable")
	}
	t.Cleanup(func() { expiryWorkerIDGenerator = originalGenerator })
	b.cleanupNowFn = func() time.Time { return now }
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	workerIDCh := make(chan string, 1)
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		dueAt := now
		return &dueAt, nil
	}
	b.claimDueMessageExpiriesFn = func(_ context.Context, workerID string) ([]*models.MessageExpiry, error) {
		select {
		case workerIDCh <- workerID:
		default:
		}
		b.Stop()
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
		<-ctx.Done()
		return false
	}

	b.startExpiryWorker()

	select {
	case workerID := <-workerIDCh:
		if !strings.HasPrefix(workerID, "expiry-worker-") {
			t.Fatalf("expected fallback worker ID prefix, got %q", workerID)
		}
		if workerID == "expiry-worker-" {
			t.Fatalf("expected fallback worker ID to include a timestamp suffix, got %q", workerID)
		}
		if strings.Contains(workerID, "0x") {
			t.Fatalf("expected fallback worker ID not to expose a pointer address, got %q", workerID)
		}
	case <-time.After(time.Second):
		t.Fatal("expected expiry worker to start with fallback worker ID")
	}
}

func TestExpiryWorkerWaitsForNextDue(t *testing.T) {
	testCases := []struct {
		name     string
		nextDue  time.Duration
		expected time.Duration
	}{
		{name: "caps long waits at five hundred milliseconds", nextDue: 5 * time.Second, expected: 500 * time.Millisecond},
		{name: "uses exact wait before cap", nextDue: 200 * time.Millisecond, expected: 200 * time.Millisecond},
		{name: "floors short waits at fifty milliseconds", nextDue: 10 * time.Millisecond, expected: 50 * time.Millisecond},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			now := normalizeTimestamp(time.Date(2026, time.March, 28, 10, 0, 0, 0, time.UTC))
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
				dueAt := now.Add(tc.nextDue)
				return &dueAt, nil
			}
			claimCalls := 0
			b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
				claimCalls++
				return nil, nil
			}
			b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
				return 0, nil
			}

			waitCalls := 0
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				waitCalls++
				if delay != tc.expected {
					t.Fatalf("expected wait %v, got %v", tc.expected, delay)
				}
				return false
			}

			b.runExpiryWorker(context.Background(), "worker-test")

			if waitCalls != 1 {
				t.Fatalf("expected 1 wait call, got %d", waitCalls)
			}
			if claimCalls != 1 {
				t.Fatalf("expected 1 claim attempt before waiting, got %d", claimCalls)
			}
		})
	}
}

func TestExpiryWorkerClaimsRowsEvenWhenLocalClockLagsNextDueAt(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 10, 5, 0, 0, time.UTC))
	dueAt := now.Add(200 * time.Millisecond)
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		return &dueAt, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{
		ID:         1,
		GuildID:    "guild-1",
		ChannelID:  "channel-1",
		MessageID:  "101",
		ExpiresAt:  dueAt,
		Attempts:   1,
		LeaseToken: &leaseToken,
	}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	claimCalls := 0
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		claimCalls++
		return claimed, nil
	}
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		if channelID != "channel-1" {
			t.Fatalf("unexpected delete channel %q", channelID)
		}
		if len(messageIDs) != 1 || messageIDs[0] != "101" {
			t.Fatalf("unexpected delete message IDs: %v", messageIDs)
		}
		return []messageDeleteResult{{messageID: "101", outcome: messageDeleteOutcomeDeleted}}
	}
	finalized := 0
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		finalized += len(claimed)
		cancel()
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("clock-skew claim should not release rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("clock-skew claim should not fail rows")
		return 0, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("worker should claim DB-due rows before waiting on local time")
		return false
	}

	b.runExpiryWorker(ctx, "worker-test")

	if claimCalls != 1 {
		t.Fatalf("expected exactly one claim attempt before cancellation, got %d", claimCalls)
	}
	if finalized != 1 {
		t.Fatalf("expected claimed row to finalize once, got %d", finalized)
	}
}

func TestExpiryWorkerBacksOffAfterNextDueLookupErrorAndRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*expiryWorkerMaxPollDelay)
		defer cancel()
		lease := "notice-lease"
		dueAt := time.Now()
		notice := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: "101", Source: models.MessageExpirySourceMusicURLNotice, ExpiresAt: dueAt, LeaseToken: &lease}
		b := &Bot{}
		var events []string
		record := func(event string) { events = append(events, event) }
		wireExpiryWorkerNoticeSettlement(t, b, *notice, record)

		lookups := 0
		var failedAt time.Time
		b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
			lookups++
			switch lookups {
			case 1:
				// Prime idle backoff so treating the error as an empty lookup waits too long.
				record("empty lookup")
				return nil, nil
			case 2:
				failedAt = time.Now()
				record("lookup error")
				return nil, errors.New("next due query failed")
			case 3:
				if elapsed := time.Since(failedAt); elapsed != expiryWorkerMaxPollDelay {
					t.Fatalf("next lookup after error took %v, want %v", elapsed, expiryWorkerMaxPollDelay)
				}
				record("successful lookup")
				return &dueAt, nil
			case 4:
				record("drained")
				cancel()
				return nil, nil
			default:
				t.Fatalf("unexpected next-due lookup %d", lookups)
				return nil, nil
			}
		}
		b.claimDueMessageExpiriesFn = func(_ context.Context, workerID string) ([]*models.MessageExpiry, error) {
			if workerID != "worker-test" || lookups != 3 {
				t.Fatalf("claim by %q on lookup %d, want worker-test only on the recovered lookup", workerID, lookups)
			}
			record("claim")
			return []*models.MessageExpiry{notice}, nil
		}

		b.runExpiryWorker(ctx, "worker-test")
		want := []string{"empty lookup", "lookup error", "successful lookup", "claim", "delete", "finalize", "drained"}
		if !slices.Equal(events, want) {
			t.Fatalf("worker events = %v, want %v", events, want)
		}
	})
}

func TestExpiryWorkerBacksOffAfterClaimErrorAndProcessesNextClaim(t *testing.T) {
	now := time.Date(2026, time.July, 7, 9, 30, 0, 0, time.UTC)
	dueAt := now.Add(200 * time.Millisecond) // An empty successful claim would wait until dueAt.
	b := &Bot{cleanupNowFn: func() time.Time { return now }}
	wireNoopExpiryWorkerProcessingHooks(b)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	lease := "notice-lease"
	notice := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: "101", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &lease}
	var events []string
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		events = append(events, "next due")
		return &dueAt, nil
	}
	claims := 0
	b.claimDueMessageExpiriesFn = func(_ context.Context, workerID string) ([]*models.MessageExpiry, error) {
		if workerID != "worker-test" {
			t.Fatalf("claim worker = %q, want worker-test", workerID)
		}
		claims++
		switch claims {
		case 1:
			events = append(events, "failed claim")
			return nil, errors.New("claim query failed")
		case 2:
			events = append(events, "successful claim")
			return []*models.MessageExpiry{notice}, nil
		default:
			t.Fatalf("unexpected claim attempt %d", claims)
			return nil, nil
		}
	}
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		if delay != expiryWorkerMinPollDelay || claims != 1 {
			t.Fatalf("wait = %v after %d claims, want claim-error backoff after the first claim", delay, claims)
		}
		events = append(events, "backoff")
		return true
	}
	b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, id string) error {
		if target.GuildID != notice.GuildID || target.ID != notice.ChannelID || id != notice.MessageID {
			t.Fatalf("delete = %+v/%s, want the notice from the successful claim", target, id)
		}
		events = append(events, "delete notice")
		return nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		if !slices.Equal(rows, []*models.MessageExpiry{notice}) {
			t.Fatalf("finalize = %v, want the notice from the successful claim", rows)
		}
		events = append(events, "finalize notice")
		cancel()
		return 1, nil
	}

	b.runExpiryWorker(ctx, "worker-test")
	want := []string{"next due", "failed claim", "backoff", "next due", "successful claim", "delete notice", "finalize notice"}
	if !slices.Equal(events, want) {
		t.Fatalf("worker events = %v, want %v", events, want)
	}
}

func TestComputeExpiryRetryDelayCapsLargeAttemptCounts(t *testing.T) {
	if got := computeExpiryRetryDelay(1000); got != ExpiryRetryMaxDelay {
		t.Fatalf("expected retry delay to cap at %v for huge attempt counts, got %v", ExpiryRetryMaxDelay, got)
	}
}

func TestExpiryWorkerReapsStaleLeases(t *testing.T) {
	start := normalizeTimestamp(time.Date(2026, time.March, 28, 11, 0, 0, 0, time.UTC))
	now := start
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		return nil, nil
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		t.Fatal("worker should not claim rows when no due work exists")
		return nil, nil
	}

	reapCalls := 0
	var reapedAt []time.Time
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		reapCalls++
		reapedAt = append(reapedAt, now)
		return 1, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if reapCalls > 0 {
			return false
		}
		now = now.Add(delay)
		return true
	}

	b.runExpiryWorker(context.Background(), "worker-test")

	if reapCalls != 1 {
		t.Fatalf("expected 1 stale-lease reap call, got %d", reapCalls)
	}
	if len(reapedAt) != 1 {
		t.Fatalf("expected 1 reap timestamp, got %d", len(reapedAt))
	}
	expectedReapAt := start.Add(15 * time.Second)
	if !reapedAt[0].Equal(expectedReapAt) {
		t.Fatalf("expected stale-lease reap at %v, got %v", expectedReapAt, reapedAt[0])
	}
}

func TestExpiryWorkerProcessesDueWorkAfterReapErrorAndRetriesOnSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const firstReap = expiryWorkerReapInterval
		const secondReap = 2 * expiryWorkerReapInterval
		ctx, cancel := context.WithTimeout(t.Context(), secondReap+expiryWorkerMaxPollDelay)
		defer cancel()
		start := time.Now()
		dueAt := start.Add(firstReap)
		lease := "notice-lease"
		notice := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: "101", Source: models.MessageExpirySourceMusicURLNotice, ExpiresAt: dueAt, LeaseToken: &lease}
		b := &Bot{}
		type workerEvent struct {
			name    string
			elapsed time.Duration
		}
		var events []workerEvent
		record := func(name string) { events = append(events, workerEvent{name, time.Since(start)}) }
		wireExpiryWorkerNoticeSettlement(t, b, *notice, record)

		reaps := 0
		b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
			reaps++
			if reaps == 1 {
				record("reap error")
				return 0, errors.New("lease reap failed")
			}
			record("reap retry")
			cancel()
			return 1, nil
		}
		claimed := false
		b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
			if claimed || time.Now().Before(dueAt) {
				return nil, nil
			}
			return &dueAt, nil
		}
		b.claimDueMessageExpiriesFn = func(_ context.Context, workerID string) ([]*models.MessageExpiry, error) {
			if workerID != "worker-test" || claimed {
				t.Fatalf("claim by %q with already claimed=%t, want one claim by worker-test", workerID, claimed)
			}
			claimed = true
			record("claim")
			return []*models.MessageExpiry{notice}, nil
		}

		b.runExpiryWorker(ctx, "worker-test")
		want := []workerEvent{
			{"reap error", firstReap},
			{"claim", firstReap},
			{"delete", firstReap},
			{"finalize", firstReap},
			{"reap retry", secondReap},
		}
		if !slices.Equal(events, want) {
			t.Fatalf("worker events = %v, want %v", events, want)
		}
	})
}

func TestExpiryWorkerBacksOffIdlePollingWhenQueueStaysEmpty(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 11, 30, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	queryCalls := 0
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		queryCalls++
		return nil, nil
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		t.Fatal("worker should not claim rows when no pending work exists")
		return nil, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}

	waits := make([]time.Duration, 0, 3)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waits = append(waits, delay)
		now = now.Add(delay)
		return len(waits) < 3
	}

	b.runExpiryWorker(context.Background(), "worker-test")

	if len(waits) != 3 {
		t.Fatalf("expected 3 idle wait intervals, got %d", len(waits))
	}
	if queryCalls != 3 {
		t.Fatalf("expected 3 idle queue queries, got %d", queryCalls)
	}
	if waits[1] <= waits[0] || waits[2] <= waits[1] {
		t.Fatalf("expected idle queue waits to back off, got %v", waits)
	}
}

func TestComputeExpiryWorkerIdlePollDelayCapsAtMax(t *testing.T) {
	tests := []struct {
		name     string
		previous time.Duration
		want     time.Duration
	}{
		{name: "starts at base poll delay", previous: 0, want: expiryWorkerMaxPollDelay},
		{name: "doubles from base", previous: expiryWorkerMaxPollDelay, want: 2 * expiryWorkerMaxPollDelay},
		{name: "doubles intermediate", previous: 2 * expiryWorkerMaxPollDelay, want: 4 * expiryWorkerMaxPollDelay},
		{name: "caps at max idle delay", previous: 8 * expiryWorkerMaxPollDelay, want: expiryWorkerMaxIdlePollDelay},
		{name: "stays capped", previous: expiryWorkerMaxIdlePollDelay, want: expiryWorkerMaxIdlePollDelay},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := computeExpiryWorkerIdlePollDelay(tt.previous); got != tt.want {
				t.Fatalf("computeExpiryWorkerIdlePollDelay(%v) = %v, want %v", tt.previous, got, tt.want)
			}
		})
	}
}

func TestExpiryWorkerClipsIdleWaitToNextReapAt(t *testing.T) {
	start := normalizeTimestamp(time.Date(2026, time.March, 28, 11, 0, 0, 0, time.UTC))
	now := start
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		return nil, nil
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		t.Fatal("worker should not claim rows when no pending work exists")
		return nil, nil
	}

	reapCalls := 0
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		reapCalls++
		return 0, nil
	}

	waits := make([]time.Duration, 0, 6)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if reapCalls > 0 {
			return false
		}
		waits = append(waits, delay)
		now = now.Add(delay)
		return true
	}

	b.runExpiryWorker(context.Background(), "worker-test")

	expected := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second, 2500 * time.Millisecond}
	if len(waits) != len(expected) {
		t.Fatalf("expected %d idle waits before reap, got %d (%v)", len(expected), len(waits), waits)
	}
	for i, want := range expected {
		if waits[i] != want {
			t.Fatalf("expected wait %d to be %v, got %v (all waits: %v)", i, want, waits[i], waits)
		}
	}
	if reapCalls != 1 {
		t.Fatalf("expected exactly 1 reap after clipped idle waits, got %d", reapCalls)
	}
}

func TestExpiryWorkerDeletesDueRows(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }

	firstChannelOneID := snowflakeID(now.Add(-13 * time.Second))
	secondChannelOneID := snowflakeID(now.Add(-12 * time.Second))
	channelTwoID := snowflakeID(now.Add(-11 * time.Second))
	leaseTokenA := "lease-a"
	leaseTokenB := "lease-b"
	claimed := []*models.MessageExpiry{
		{ID: 1, ChannelID: "channel-2", MessageID: channelTwoID, ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseTokenB},
		{ID: 2, ChannelID: "channel-1", MessageID: firstChannelOneID, ExpiresAt: now.Add(-3 * time.Second), Attempts: 1, LeaseToken: &leaseTokenA},
		{ID: 3, ChannelID: "channel-1", MessageID: secondChannelOneID, ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseTokenA},
	}

	var deleteCalls []struct {
		channelID  string
		messageIDs []string
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		ids := append([]string(nil), messageIDs...)
		deleteCalls = append(deleteCalls, struct {
			channelID  string
			messageIDs []string
		}{channelID: channelID, messageIDs: ids})
		return nil
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		deleteCalls = append(deleteCalls, struct {
			channelID  string
			messageIDs []string
		}{channelID: channelID, messageIDs: []string{messageID}})
		return nil
	}

	var finalized [][]int64
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		ids := make([]int64, 0, len(claimed))
		for _, expiry := range claimed {
			ids = append(ids, expiry.ID)
		}
		finalized = append(finalized, ids)
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("worker should not release due rows on successful delete")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("worker should not fail due rows on successful delete")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}

	if len(deleteCalls) != 2 {
		t.Fatalf("expected 2 grouped delete calls, got %d", len(deleteCalls))
	}
	if deleteCalls[0].channelID != "channel-1" || len(deleteCalls[0].messageIDs) != 2 || deleteCalls[0].messageIDs[0] != firstChannelOneID || deleteCalls[0].messageIDs[1] != secondChannelOneID {
		t.Fatalf("expected first delete call to batch channel-1 messages in expiry order, got %+v", deleteCalls[0])
	}
	if deleteCalls[1].channelID != "channel-2" || len(deleteCalls[1].messageIDs) != 1 || deleteCalls[1].messageIDs[0] != channelTwoID {
		t.Fatalf("expected second delete call to target channel-2, got %+v", deleteCalls[1])
	}
	if len(finalized) != 2 {
		t.Fatalf("expected 2 finalize calls, got %d", len(finalized))
	}
}

func TestExpiryWorkerDeletesDueRowsInBatchesOf100(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 5, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"

	claimed := make([]*models.MessageExpiry, 0, 205)
	for i := 0; i < 205; i++ {
		claimed = append(claimed, &models.MessageExpiry{
			ID:         int64(i + 1),
			ChannelID:  "channel-1",
			MessageID:  snowflakeID(now.Add(-time.Duration(i+1) * time.Second)),
			ExpiresAt:  now.Add(-time.Duration(i+1) * time.Second),
			Attempts:   1,
			LeaseToken: &leaseToken,
		})
	}

	var batchSizes []int
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		batchSizes = append(batchSizes, len(messageIDs))
		return nil
	}
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("batched successful deletes should not release rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("batched successful deletes should not fail rows")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if len(batchSizes) != 3 {
		t.Fatalf("expected 3 delete batches, got %d", len(batchSizes))
	}
	if batchSizes[0] != 100 || batchSizes[1] != 100 || batchSizes[2] != 5 {
		t.Fatalf("expected delete batches [100 100 5], got %v", batchSizes)
	}
}

func TestExpiryWorkerTreatsUnknownMessageAsSuccess(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 15, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken}}

	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		return terminalChannelLookupError(http.StatusNotFound, 10008, "Unknown Message")
	}

	finalized := 0
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		finalized += len(claimed)
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("unknown message should finalize instead of releasing")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("unknown message should finalize instead of failing")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if finalized != 1 {
		t.Fatalf("expected unknown-message row to finalize once, got %d", finalized)
	}
}

func TestClassifyMessageDeleteErrorTreatsAmbiguous404AsPermanent(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{
			name: "nil discord payload",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}},
		},
		{
			name: "zero discord code",
			err: &discordRESTError{
				Response: &http.Response{StatusCode: http.StatusNotFound},
				Message:  &discordAPIErrorMessage{Code: 0, Message: "not found"},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			classification := classifyMessageDeleteError(test.err)
			if classification.outcome != messageDeleteOutcomeFailed {
				t.Fatalf("expected ambiguous 404 to be permanent failure, got %v", classification.outcome)
			}
		})
	}
}

func TestExpiryWorkerRetriesOn429(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 30, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 3, LeaseToken: &leaseToken}}

	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		return &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": []string{"2.5"}}},
			Message:  &discordAPIErrorMessage{Code: 0, Message: "rate limited"},
		}
	}

	var releasedDelay time.Duration
	var releasedError string
	b.releaseClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
		releasedDelay = retryDelay
		releasedError = lastError
		return int64(len(claimed)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("429 should not finalize claimed rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("429 should not mark claimed rows failed")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if releasedDelay != 2500*time.Millisecond {
		t.Fatalf("expected release delay from Retry-After header, got %v", releasedDelay)
	}
	if releasedError == "" {
		t.Fatal("expected release to preserve last error")
	}
}

func TestExpiryWorkerRetriesWithoutRetryHeader(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 35, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 3, LeaseToken: &leaseToken}}

	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		return &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}},
			Message:  &discordAPIErrorMessage{Code: 0, Message: "rate limited"},
		}
	}

	var releasedDelay time.Duration
	var releasedError string
	b.releaseClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
		releasedDelay = retryDelay
		releasedError = lastError
		return int64(len(claimed)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("429 without retry headers should not finalize claimed rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("429 without retry headers should not mark claimed rows failed")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if releasedDelay != computeExpiryRetryDelay(claimed[0].Attempts) {
		t.Fatalf("expected fallback exponential retry delay %v, got %v", computeExpiryRetryDelay(claimed[0].Attempts), releasedDelay)
	}
	if releasedError == "" {
		t.Fatal("expected release to preserve last error")
	}
}

func TestExpiryWorkerRetriesOnServerError(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 40, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 2, LeaseToken: &leaseToken}}

	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		return &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusBadGateway},
			Message:  &discordAPIErrorMessage{Code: 0, Message: "bad gateway"},
		}
	}

	var releasedDelay time.Duration
	var releasedError string
	b.releaseClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
		releasedDelay = retryDelay
		releasedError = lastError
		return int64(len(claimed)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("5xx delete failure should not finalize claimed rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("5xx delete failure should not mark claimed rows failed")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if releasedDelay != computeExpiryRetryDelay(claimed[0].Attempts) {
		t.Fatalf("expected fallback exponential retry delay %v, got %v", computeExpiryRetryDelay(claimed[0].Attempts), releasedDelay)
	}
	if releasedError == "" {
		t.Fatal("expected release to preserve last error")
	}
}

func TestExpiryWorkerRetriesMusicURLNoticeDeleteWithoutTimerConfig(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.July, 7, 9, 50, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("music URL notice expiry processing must not require timer channel config")
		return nil, nil
	}
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{
			ID:               1,
			GuildID:          "guild-1",
			ChannelID:        "music-text",
			MessageID:        "notice-1",
			Source:           models.MessageExpirySourceMusicURLNotice,
			CreatedAt:        now.Add(-2 * time.Minute),
			ExpiresAt:        now.Add(-time.Minute),
			AvailableAt:      now.Add(-time.Minute),
			ConfigGeneration: 0,
			Attempts:         2,
			LeaseToken:       &leaseToken,
		},
	}

	b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		return rows, nil
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "music-text" || messageID != "notice-1" {
			t.Fatalf("unexpected notice delete target: %s/%s", channelID, messageID)
		}
		return &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusBadGateway},
			Message:  &discordAPIErrorMessage{Code: 0, Message: "bad gateway"},
		}
	}

	var releasedDelay time.Duration
	var releasedError string
	b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
		if len(rows) != 1 || rows[0].ID != 1 {
			t.Fatalf("expected only the notice row to be released, got %+v", rows)
		}
		releasedDelay = retryDelay
		releasedError = lastError
		return int64(len(rows)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("transient notice delete failure should not finalize claimed rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("transient notice delete failure should not mark claimed rows failed")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if releasedDelay != computeExpiryRetryDelay(claimed[0].Attempts) {
		t.Fatalf("expected notice retry delay %v, got %v", computeExpiryRetryDelay(claimed[0].Attempts), releasedDelay)
	}
	if releasedError == "" {
		t.Fatal("expected release to preserve notice delete error")
	}
}

func TestExpiryWorkerRetriesUncertainNoticeDeletesUntilSuccess(t *testing.T) {
	for _, test := range []struct {
		name   string
		err    error
		reason string
		delay  time.Duration
	}{
		{name: "missing access", err: disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "private body"), reason: "access_denied"},
		{name: "missing permissions", err: disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "private body"), reason: "access_denied"},
		{name: "bare 403", err: disgoRESTError(http.StatusForbidden, 0, ""), reason: "access_denied"},
		{name: "bare 404", err: disgoRESTError(http.StatusNotFound, 0, ""), reason: "channel_unavailable"},
		{name: "unknown channel code without 404", err: disgoRESTError(http.StatusBadGateway, discordErrCodeUnknownChannel, "private body"), reason: "channel_unavailable"},
		{name: "rate limited", err: disgoRateLimitError("2.5"), reason: "rate_limited", delay: 2500 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := &Bot{}
			wireNoopExpiryWorkerProcessingHooks(b)
			lease := "notice-lease"
			notice := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: "notice-1", Source: models.MessageExpirySourceMusicURLNotice, Attempts: 2, LeaseToken: &lease}
			deleteErr := test.err
			b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, id string) error {
				if target.GuildID != notice.GuildID || target.ID != notice.ChannelID || id != notice.MessageID {
					t.Fatalf("delete target = %+v/%s, want notice", target, id)
				}
				return deleteErr
			}
			wantDelay := test.delay
			if wantDelay == 0 {
				wantDelay = computeExpiryRetryDelay(notice.Attempts)
			}
			released, finalized := 0, 0
			b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, delay time.Duration, reason string) (int64, error) {
				if len(rows) != 1 || rows[0] != notice || delay != wantDelay || reason != test.reason {
					t.Fatalf("release = %v / %v / %q, want notice / %v / %q", rows, delay, reason, wantDelay, test.reason)
				}
				released++
				return 1, nil
			}
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				if len(rows) != 1 || rows[0] != notice {
					t.Fatalf("finalization = %v, want only the notice", rows)
				}
				finalized++
				return 1, nil
			}
			b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
				t.Fatal("uncertain delete must not permanently fail a notice")
				return 0, nil
			}
			if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{notice}); err != nil || released != 1 || finalized != 0 {
				t.Fatalf("after uncertain delete: released=%d finalized=%d err=%v", released, finalized, err)
			}
			deleteErr = nil
			lease = "new-lease"
			if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{notice}); err != nil || released != 1 || finalized != 1 {
				t.Fatalf("after successful delete: released=%d finalized=%d err=%v", released, finalized, err)
			}
		})
	}
}

func TestExpiryWorkerSettlesSameChannelNoticesIndependently(t *testing.T) {
	b := &Bot{}
	retryLease, goneLease := "retry-lease", "gone-lease"
	retry := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: "101", Source: models.MessageExpirySourceMusicURLNotice, Attempts: 2, LeaseToken: &retryLease}
	gone := &models.MessageExpiry{ID: 2, GuildID: retry.GuildID, ChannelID: retry.ChannelID, MessageID: "102", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &goneLease}
	channelGone := &models.MessageExpiry{ID: 3, GuildID: retry.GuildID, ChannelID: retry.ChannelID, MessageID: "103", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &goneLease}

	var events []string
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		if len(rows) != 1 || (rows[0] != retry && rows[0] != gone && rows[0] != channelGone) {
			t.Fatalf("notice authorization must receive one exact row: %v", rows)
		}
		events = append(events, "authorize "+rows[0].MessageID)
		return rows, nil
	}
	b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, id string) error {
		if target.GuildID != retry.GuildID || target.ID != retry.ChannelID {
			t.Fatalf("unexpected notice channel %v", target)
		}
		events = append(events, "delete "+id)
		switch id {
		case retry.MessageID:
			return disgoRESTError(http.StatusNotFound, 0, "")
		case gone.MessageID:
			return disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMessage, "Unknown Message")
		case channelGone.MessageID:
			return disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")
		default:
			t.Fatalf("unexpected notice ID %q", id)
			return nil
		}
	}
	b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, delay time.Duration, reason string) (int64, error) {
		if len(rows) != 1 || rows[0] != retry || delay != computeExpiryRetryDelay(retry.Attempts) || reason != "channel_unavailable" {
			t.Fatalf("release = %v / %v / %q, want only the bare-404 notice with its own backoff", rows, delay, reason)
		}
		events = append(events, "release "+rows[0].MessageID)
		return 1, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		if len(rows) != 1 || (rows[0] != gone && rows[0] != channelGone) {
			t.Fatalf("finalized %v, want only the exact gone notice", rows)
		}
		events = append(events, "finalize "+rows[0].MessageID)
		return 1, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("no notice should fail permanently")
		return 0, nil
	}
	if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{gone, retry, channelGone}); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"authorize 101", "authorize 101", "delete 101", "release 101",
		"authorize 102", "authorize 102", "delete 102", "finalize 102",
		"authorize 103", "authorize 103", "delete 103", "finalize 103",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("notice processing = %v, want %v", events, want)
	}
}

func TestExpiryWorkerDoesNotSettleNoticeWithUnrelatedTimerBulkFailure(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.July, 7, 10, 5, 0, 0, time.UTC))
	b := &Bot{cleanupNowFn: func() time.Time { return now }}
	wireNoopExpiryWorkerProcessingHooks(b)
	lease := "batch-lease"
	timerA := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: snowflakeID(now.Add(-3 * time.Minute)), ExpiresAt: now.Add(-3 * time.Second), LeaseToken: &lease}
	notice := &models.MessageExpiry{ID: 2, GuildID: timerA.GuildID, ChannelID: timerA.ChannelID, MessageID: snowflakeID(now.Add(-2 * time.Minute)), ExpiresAt: now.Add(-2 * time.Second), Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &lease}
	timerB := &models.MessageExpiry{ID: 3, GuildID: timerA.GuildID, ChannelID: timerA.ChannelID, MessageID: snowflakeID(now.Add(-time.Minute)), ExpiresAt: now.Add(-time.Second), LeaseToken: &lease}
	bulkCalls, singleCalls, failed, finalized := 0, 0, 0, 0
	b.bulkDeleteMessagesFn = func(channelID string, ids []string) error {
		if channelID != timerA.ChannelID || len(ids) != 2 || ids[0] != timerA.MessageID || ids[1] != timerB.MessageID {
			t.Fatalf("bulk delete = %s/%v, want timer rows only", channelID, ids)
		}
		bulkCalls++
		return disgoRESTError(http.StatusForbidden, discordErrCodeMissingAccess, "Missing Access")
	}
	b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, id string) error {
		if target.GuildID != notice.GuildID || target.ID != notice.ChannelID || id != notice.MessageID {
			t.Fatalf("single delete = %+v/%s, want only notice", target, id)
		}
		singleCalls++
		return disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMessage, "Unknown Message")
	}
	b.markClaimedMessageExpiriesFailedFn = func(_ context.Context, rows []*models.MessageExpiry, _ string) (int64, error) {
		if len(rows) != 2 || rows[0] != timerA || rows[1] != timerB {
			t.Fatalf("failed rows = %+v, want timer rows only", rows)
		}
		failed += len(rows)
		return int64(len(rows)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		if len(rows) != 1 || rows[0] != notice {
			t.Fatalf("finalized rows = %+v, want only notice", rows)
		}
		finalized++
		return 1, nil
	}
	if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{timerA, notice, timerB}); err != nil {
		t.Fatalf("processClaimedMessageExpiries: %v", err)
	}
	if bulkCalls != 1 || singleCalls != 1 || failed != 2 || finalized != 1 {
		t.Fatalf("bulk=%d single=%d failed=%d finalized=%d", bulkCalls, singleCalls, failed, finalized)
	}
}

func TestExpiryWorkerAuthorizesNoticeEvenWhenTimerStorageFails(t *testing.T) {
	for _, failure := range []string{"config", "settlement"} {
		t.Run(failure, func(t *testing.T) {
			b := &Bot{}
			timerLease, noticeLease := "timer-lease", "notice-lease"
			timer := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "timer-channel", MessageID: "101", LeaseToken: &timerLease}
			notice := &models.MessageExpiry{ID: 2, GuildID: "guild-1", ChannelID: "music-channel", MessageID: "102", LeaseToken: &noticeLease, Source: models.MessageExpirySourceMusicURLNotice}
			timerFailure := errors.New("injected timer-only storage error")
			calls := 0
			b.getChannelConfigFn = func(_, channelID string) (*models.Channel, error) {
				if channelID != timer.ChannelID {
					t.Fatalf("looked up timer config for independent notice channel %s", channelID)
				}
				if failure == "config" {
					return nil, timerFailure
				}
				return nil, nil // stale timer row, so its settlement hook fails below
			}
			authorizations := 0
			b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
				if len(rows) != 1 || rows[0].ID != notice.ID || rows[0].LeaseToken == nil || *rows[0].LeaseToken != noticeLease {
					t.Fatalf("authorization did not use the exact notice lease: %+v", rows)
				}
				authorizations++
				return rows, nil
			}
			b.deleteSingleMessageTargetFn = func(channel cleanupChannelTarget, id string) error {
				if authorizations != 2 || channel.ID != notice.ChannelID || id != notice.MessageID {
					t.Fatalf("delete had %d authorizations or wrong scope %s/%s", authorizations, channel.ID, id)
				}
				calls++
				return nil
			}
			settled := 0
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				if len(rows) != 1 || rows[0].LeaseToken == nil {
					t.Fatalf("unexpected settlement rows: %+v", rows)
				}
				if rows[0].ID == timer.ID && failure == "settlement" {
					return 0, timerFailure
				}
				if rows[0].ID != notice.ID || *rows[0].LeaseToken != noticeLease || calls != 1 {
					t.Fatalf("invalid notice settlement: %+v", rows[0])
				}
				settled++
				return 1, nil
			}
			if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{timer, notice}); !errors.Is(err, timerFailure) || calls != 1 || settled != 1 {
				t.Fatalf("err=%v notice deletes=%d settled=%d, want surfaced timer failure and successful notice delete", err, calls, settled)
			}
		})
	}
}

func TestExpiryWorkerKeepsProcessingNoticesAfterDispositionWriteErrors(t *testing.T) {
	now := time.Date(2026, time.July, 7, 10, 10, 0, 0, time.UTC)
	b := &Bot{cleanupNowFn: func() time.Time { return now }}
	wireNoopExpiryWorkerProcessingHooks(b)
	newRow := func(id int64, source string) *models.MessageExpiry {
		token := fmt.Sprintf("lease-%d", id)
		return &models.MessageExpiry{ID: id, GuildID: "guild-1", ChannelID: "cleanup-text", MessageID: fmt.Sprint(100 + id),
			Source: source, Attempts: 2, LeaseToken: &token, CreatedAt: now.Add(-2 * time.Minute), ExpiresAt: now.Add(-time.Minute)}
	}
	timer := newRow(1, models.MessageExpirySourceUserMessage)
	timer.CreatedAt = now.Add(-6 * time.Minute)
	timer.ConfigGeneration = 7
	acceptedNotice := newRow(2, models.MessageExpirySourceMusicURLNotice)
	retryNotice := newRow(3, models.MessageExpirySourceMusicURLNotice)
	independentNotice := newRow(4, models.MessageExpirySourceMusicURLNotice)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 7}, nil
	}
	timerCompletionErr := errors.New("timer completion write failed")
	noticeCompletionErr := errors.New("notice completion write failed")
	noticeReleaseErr := errors.New("notice release write failed")
	var events []string
	b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, id string) error {
		if target.GuildID != timer.GuildID || target.ID != timer.ChannelID {
			t.Fatalf("delete target = %+v, want the claimed channel", target)
		}
		events = append(events, "delete "+id)
		if id == retryNotice.MessageID {
			return disgoRESTError(http.StatusNotFound, 0, "")
		}
		return nil
	}
	requireLease := func(rows []*models.MessageExpiry) *models.MessageExpiry {
		t.Helper()
		if len(rows) != 1 || rows[0] == nil || rows[0].LeaseToken == nil || *rows[0].LeaseToken != fmt.Sprintf("lease-%d", rows[0].ID) {
			t.Fatalf("disposition must use one original claim and lease: %v", rows)
		}
		return rows[0]
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		row := requireLease(rows)
		events = append(events, "finalize "+row.MessageID)
		switch row {
		case timer:
			return 0, timerCompletionErr
		case acceptedNotice:
			return 0, noticeCompletionErr
		case independentNotice:
			return 1, nil
		default:
			t.Fatalf("unexpected completion write for %+v", row)
			return 0, nil
		}
	}
	b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, delay time.Duration, reason string) (int64, error) {
		row := requireLease(rows)
		if row != retryNotice || delay != 2*ExpiryRetryInitialDelay || reason != "channel_unavailable" {
			t.Fatalf("release = %+v/%v/%q, want only the uncertain notice with retry backoff", row, delay, reason)
		}
		events = append(events, "release "+row.MessageID)
		return 0, noticeReleaseErr
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("neither a successful delete nor an uncertain notice delete is a permanent failure")
		return 0, nil
	}

	err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{timer, acceptedNotice, retryNotice, independentNotice})
	if !errors.Is(err, timerCompletionErr) || !errors.Is(err, noticeCompletionErr) || !errors.Is(err, noticeReleaseErr) {
		t.Fatalf("processing error = %v, want both completion errors and the notice release error", err)
	}
	want := []string{"delete 101", "finalize 101", "delete 102", "finalize 102", "delete 103", "release 103", "delete 104", "finalize 104"}
	if !slices.Equal(events, want) {
		t.Fatalf("worker events = %v, want %v", events, want)
	}
}

func TestExpiryWorkerRetriesWhenDeleteResultMissing(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 42, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 4, LeaseToken: &leaseToken}}

	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		if channelID != "channel-1" {
			t.Fatalf("unexpected channelID %q", channelID)
		}
		if len(messageIDs) != 1 || messageIDs[0] != "101" {
			t.Fatalf("unexpected delete message IDs: %v", messageIDs)
		}
		return nil
	}

	var releasedDelay time.Duration
	var releasedError string
	b.releaseClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
		releasedDelay = retryDelay
		releasedError = lastError
		return int64(len(claimed)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("missing delete result should not finalize claimed rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("missing delete result should not mark claimed rows failed")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if releasedDelay != computeExpiryRetryDelay(claimed[0].Attempts) {
		t.Fatalf("expected missing-result fallback retry delay %v, got %v", computeExpiryRetryDelay(claimed[0].Attempts), releasedDelay)
	}
	if releasedError != "delete wrapper returned no result" {
		t.Fatalf("expected missing-result error reason, got %q", releasedError)
	}
}

func TestExpiryWorkerMarksUnknownChannelDeleteFailuresPermanent(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 45, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken}}

	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		return terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}

	failed := 0
	b.markClaimedMessageExpiriesFailedFn = func(ctx context.Context, claimed []*models.MessageExpiry, lastError string) (int64, error) {
		failed += len(claimed)
		if lastError == "" {
			t.Fatal("expected permanent failure to preserve last error")
		}
		return int64(len(claimed)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("permanent delete failure should not finalize rows")
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("permanent delete failure should not release rows")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if failed != 1 {
		t.Fatalf("expected permanent delete failure to mark one row failed, got %d", failed)
	}
}

func TestExpiryWorkerRetainsTimerRowsAfterPermissionDenial(t *testing.T) {
	now := time.Date(2026, time.March, 28, 12, 50, 0, 0, time.UTC)
	lease := "lease-a"
	for _, casMiss := range []bool{false, true} {
		t.Run(fmt.Sprintf("cas_miss_%t", casMiss), func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			policy := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 7, PolicyRevision: 9, DeniedAttempts: 1}
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return policy, nil }
			row := func(id int64, messageID, source string) *models.MessageExpiry {
				return &models.MessageExpiry{ID: id, GuildID: policy.GuildID, ChannelID: policy.ChannelID, MessageID: messageID, Source: source, CreatedAt: now.Add(-6 * time.Minute), ExpiresAt: now.Add(-time.Minute), ConfigGeneration: 7, LeaseToken: &lease}
			}
			notice := row(4, "104", models.MessageExpirySourceMusicURLNotice)
			notice.Attempts = 2
			claimed := []*models.MessageExpiry{row(1, "101", ""), row(2, "102", ""), row(3, "103", ""), notice}
			wireNoopExpiryWorkerProcessingHooks(b)
			failure := disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions")
			b.deleteChannelMessagesDetailedFn = func(channelID string, ids []string) []messageDeleteResult {
				if channelID != policy.ChannelID || !slices.Equal(ids, []string{"101", "102", "103"}) {
					t.Fatalf("unexpected timer delete batch %s/%v", channelID, ids)
				}
				return []messageDeleteResult{
					{messageID: "101", outcome: messageDeleteOutcomeDeleted},
					{messageID: "102", outcome: messageDeleteOutcomeFailed, err: failure},
					{messageID: "103", outcome: messageDeleteOutcomeFailed, err: failure},
				}
			}
			var events []string
			b.deleteSingleMessageTargetFn = func(channel cleanupChannelTarget, id string) error {
				if channel.GuildID != notice.GuildID || channel.ID != notice.ChannelID || id != notice.MessageID {
					t.Fatalf("unexpected notice delete %v/%s", channel, id)
				}
				events = append(events, "delete-notice")
				return failure
			}
			b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
				t.Fatal("permission denial must not permanently fail timers or notices")
				return 0, nil
			}
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				if len(rows) != 1 || rows[0].ID != 1 {
					t.Fatalf("completed rows = %v; want only the successful timer row", rows)
				}
				events = append(events, "complete-success")
				return 1, nil
			}
			b.recordCleanupPermissionDenialFn = func(_ context.Context, guild, channel string, revision int64, observed int, retryAt time.Time) (*models.Channel, error) {
				if guild != policy.GuildID || channel != policy.ChannelID || revision != 9 || observed != 1 || !retryAt.Equal(now.Add(computeTimerRetryDelay(1))) {
					t.Fatalf("unexpected denial observation: %s/%s rev=%d attempts=%d retry=%v", guild, channel, revision, observed, retryAt)
				}
				events = append(events, "record-once")
				if casMiss {
					return nil, nil
				}
				committed := *policy
				committed.DeniedAttempts++
				committed.DeniedRetryAt = &retryAt
				return &committed, nil
			}
			b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, delay time.Duration, reason string) (int64, error) {
				if len(rows) == 1 && rows[0] == notice {
					if delay != computeExpiryRetryDelay(notice.Attempts) || reason != "access_denied" {
						t.Fatalf("notice released after %v with reason %q; want its own backoff and access_denied", delay, reason)
					}
					events = append(events, "retry-notice")
					return 1, nil
				}
				if !slices.Equal(rows, claimed[1:3]) || delay != 0 {
					t.Fatalf("released rows = %v after %v; want both denied timer rows held by the channel policy", rows, delay)
				}
				events = append(events, "release-denied")
				return 2, nil
			}
			if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(events, ","); got != "complete-success,record-once,release-denied,delete-notice,retry-notice" {
				t.Fatalf("expiry settlement = %s", got)
			}
		})
	}
}

func TestExpiryWorkerBatchesRetryUpdatesByDelayAndReason(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 0, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-3 * time.Second), Attempts: 2, LeaseToken: &leaseToken},
		{ID: 2, ChannelID: "channel-1", MessageID: "102", ExpiresAt: now.Add(-2 * time.Second), Attempts: 2, LeaseToken: &leaseToken},
		{ID: 3, ChannelID: "channel-1", MessageID: "103", ExpiresAt: now.Add(-time.Second), Attempts: 4, LeaseToken: &leaseToken},
	}

	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		if channelID != "channel-1" {
			t.Fatalf("unexpected channelID %q", channelID)
		}
		return []messageDeleteResult{
			{messageID: "101", outcome: messageDeleteOutcomeRetry, retryDelay: 3 * time.Second, errorReason: "rate limited"},
			{messageID: "102", outcome: messageDeleteOutcomeRetry, retryDelay: 3 * time.Second, errorReason: "rate limited"},
			{messageID: "103", outcome: messageDeleteOutcomeRetry, retryDelay: 5 * time.Second, errorReason: "server error"},
		}
	}

	type releaseCall struct {
		ids        []int64
		retryDelay time.Duration
		lastError  string
	}
	var releaseCalls []releaseCall
	b.releaseClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
		ids := make([]int64, 0, len(claimed))
		for _, expiry := range claimed {
			ids = append(ids, expiry.ID)
		}
		releaseCalls = append(releaseCalls, releaseCall{ids: ids, retryDelay: retryDelay, lastError: lastError})
		return int64(len(claimed)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("retrying rows should not finalize")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("retrying rows should not mark failed")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}

	if len(releaseCalls) != 2 {
		t.Fatalf("expected 2 batched release calls, got %d", len(releaseCalls))
	}
	if releaseCalls[0].retryDelay != 3*time.Second || releaseCalls[0].lastError != "rate limited" || len(releaseCalls[0].ids) != 2 || releaseCalls[0].ids[0] != 1 || releaseCalls[0].ids[1] != 2 {
		t.Fatalf("unexpected first batched release call: %+v", releaseCalls[0])
	}
	if releaseCalls[1].retryDelay != 5*time.Second || releaseCalls[1].lastError != "server error" || len(releaseCalls[1].ids) != 1 || releaseCalls[1].ids[0] != 3 {
		t.Fatalf("unexpected second batched release call: %+v", releaseCalls[1])
	}
}

func TestExpiryWorkerBatchesPermanentFailureUpdatesByReason(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 5, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-3 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, ChannelID: "channel-1", MessageID: "102", ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 3, ChannelID: "channel-1", MessageID: "103", ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken},
	}

	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		if channelID != "channel-1" {
			t.Fatalf("unexpected channelID %q", channelID)
		}
		return []messageDeleteResult{
			{messageID: "101", outcome: messageDeleteOutcomeFailed, errorReason: "missing access"},
			{messageID: "102", outcome: messageDeleteOutcomeFailed, errorReason: "missing access"},
			{messageID: "103", outcome: messageDeleteOutcomeFailed, errorReason: "missing permissions"},
		}
	}

	type failCall struct {
		ids       []int64
		lastError string
	}
	var failCalls []failCall
	b.markClaimedMessageExpiriesFailedFn = func(ctx context.Context, claimed []*models.MessageExpiry, lastError string) (int64, error) {
		ids := make([]int64, 0, len(claimed))
		for _, expiry := range claimed {
			ids = append(ids, expiry.ID)
		}
		failCalls = append(failCalls, failCall{ids: ids, lastError: lastError})
		return int64(len(claimed)), nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("failed rows should not finalize")
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("failed rows should not release")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}

	if len(failCalls) != 2 {
		t.Fatalf("expected 2 batched failed-update calls, got %d", len(failCalls))
	}
	if failCalls[0].lastError != "missing access" || len(failCalls[0].ids) != 2 || failCalls[0].ids[0] != 1 || failCalls[0].ids[1] != 2 {
		t.Fatalf("unexpected first batched failed-update call: %+v", failCalls[0])
	}
	if failCalls[1].lastError != "missing permissions" || len(failCalls[1].ids) != 1 || failCalls[1].ids[0] != 3 {
		t.Fatalf("unexpected second batched failed-update call: %+v", failCalls[1])
	}
}

func TestExpiryWorkerSkipsDiscordDeleteWhenClaimLosesAuthorizationBeforeDelete(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 55, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken}}

	deleteCalls := 0
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		deleteCalls++
		return []messageDeleteResult{{messageID: "101", outcome: messageDeleteOutcomeDeleted}}
	}
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(context.Context, []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		return nil, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("authorization miss should skip final delete")
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("authorization miss should not release rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("authorization miss should not fail rows")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if deleteCalls != 0 {
		t.Fatalf("expected authorization miss to skip Discord delete, got %d delete calls", deleteCalls)
	}
}

func TestExpiryWorkerDeletesOnlyAuthorizedSubsetOfMixedBatch(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 56, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, ChannelID: "channel-1", MessageID: "102", ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken},
	}
	authorized := []*models.MessageExpiry{claimed[1]}

	var deletedIDs []string
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		deletedIDs = append([]string(nil), messageIDs...)
		return []messageDeleteResult{{messageID: "102", outcome: messageDeleteOutcomeDeleted}}
	}
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(context.Context, []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		return authorized, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, finalized []*models.MessageExpiry) (int64, error) {
		if len(finalized) != 1 || finalized[0].ID != 2 {
			t.Fatalf("expected only authorized row to finalize, got %+v", finalized)
		}
		return 1, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("mixed authorization should not release rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("mixed authorization should not fail rows")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if len(deletedIDs) != 1 || deletedIDs[0] != "102" {
		t.Fatalf("expected only authorized subset to be sent to Discord delete, got %v", deletedIDs)
	}
}

func TestExpiryWorkerDeleteBatchPrefersTargetAwareDeleteHook(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 56, 30, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "102", ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken},
	}

	targetDeleteCalls := 0
	b.deleteChannelMessagesDetailedTargetFn = func(channel cleanupChannelTarget, messageIDs []string) []messageDeleteResult {
		targetDeleteCalls++
		if channel.GuildID != "guild-1" || channel.ID != "channel-1" {
			t.Fatalf("unexpected target channel: %+v", channel)
		}
		if len(messageIDs) != 2 || messageIDs[0] != "101" || messageIDs[1] != "102" {
			t.Fatalf("unexpected delete message IDs: %v", messageIDs)
		}
		return []messageDeleteResult{
			{messageID: "101", outcome: messageDeleteOutcomeDeleted},
			{messageID: "102", outcome: messageDeleteOutcomeDeleted},
		}
	}
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		t.Fatalf("target-aware delete hook should be preferred, got channelID=%s ids=%v", channelID, messageIDs)
		return nil
	}

	var finalized []int64
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		for _, expiry := range claimed {
			finalized = append(finalized, expiry.ID)
		}
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("successful delete batch should not release rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("successful delete batch should not fail rows")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if targetDeleteCalls != 1 {
		t.Fatalf("expected target-aware delete hook exactly once, got %d", targetDeleteCalls)
	}
	if len(finalized) != 2 || finalized[0] != 1 || finalized[1] != 2 {
		t.Fatalf("expected both rows finalized, got %v", finalized)
	}
}

func TestExpiryWorkerDeleteBatchPrefersTargetAwareBulkDeleteHook(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 56, 45, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	firstID := snowflakeID(now.Add(-12 * time.Second))
	secondID := snowflakeID(now.Add(-11 * time.Second))
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: firstID, ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: secondID, ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken},
	}

	targetBulkDeleteCalls := 0
	b.bulkDeleteMessagesTargetFn = func(channel cleanupChannelTarget, messageIDs []string) error {
		targetBulkDeleteCalls++
		if channel.GuildID != "guild-1" || channel.ID != "channel-1" {
			t.Fatalf("unexpected target channel: %+v", channel)
		}
		if len(messageIDs) != 2 || messageIDs[0] != firstID || messageIDs[1] != secondID {
			t.Fatalf("unexpected bulk delete IDs: %v", messageIDs)
		}
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		t.Fatalf("target-aware bulk delete hook should be preferred, got channelID=%s ids=%v", channelID, messageIDs)
		return nil
	}

	var finalized []int64
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		for _, expiry := range claimed {
			finalized = append(finalized, expiry.ID)
		}
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("successful bulk delete should not release rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("successful bulk delete should not fail rows")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if targetBulkDeleteCalls != 1 {
		t.Fatalf("expected target-aware bulk delete hook exactly once, got %d", targetBulkDeleteCalls)
	}
	if len(finalized) != 2 || finalized[0] != 1 || finalized[1] != 2 {
		t.Fatalf("expected both rows finalized, got %v", finalized)
	}
}

func TestExpiryWorkerRevalidatesAuthorizationImmediatelyBeforeDiscordDelete(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 57, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-time.Second), Attempts: 1, LeaseToken: &leaseToken}}

	authorizeCalls := 0
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		authorizeCalls++
		if len(rows) != 1 || rows[0].ID != 1 {
			t.Fatalf("unexpected authorization rows on call %d: %+v", authorizeCalls, rows)
		}
		if authorizeCalls == 1 {
			return rows, nil
		}
		if authorizeCalls == 2 {
			return nil, nil
		}
		t.Fatalf("unexpected authorization call count %d", authorizeCalls)
		return nil, nil
	}

	deleteCalls := 0
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		deleteCalls++
		if channelID != "channel-1" {
			t.Fatalf("unexpected delete channel %q", channelID)
		}
		if len(messageIDs) != 1 || messageIDs[0] != "101" {
			t.Fatalf("unexpected delete message IDs: %v", messageIDs)
		}
		return []messageDeleteResult{{messageID: "101", outcome: messageDeleteOutcomeDeleted}}
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("revalidation miss should skip final delete")
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("revalidation miss should not release rows")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("revalidation miss should not fail rows")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if authorizeCalls != 2 {
		t.Fatalf("expected authorization to be rechecked before delete, got %d calls", authorizeCalls)
	}
	if deleteCalls != 0 {
		t.Fatalf("expected revalidation miss to skip Discord delete, got %d delete calls", deleteCalls)
	}
}

func TestExpiryWorkerReportsLeasePreflightErrorsAndProcessesOtherNotices(t *testing.T) {
	for _, tt := range []struct {
		name       string
		source     string
		failOnCall int
	}{
		{name: "timer first preflight", source: models.MessageExpirySourceUserMessage, failOnCall: 1},
		{name: "timer second preflight", source: models.MessageExpirySourceUserMessage, failOnCall: 2},
		{name: "notice first preflight", source: models.MessageExpirySourceMusicURLNotice, failOnCall: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := &Bot{}
			blockedLease, noticeLease := "blocked-lease", "notice-lease"
			blocked := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "cleanup-text", MessageID: "101", Source: tt.source, LeaseToken: &blockedLease}
			notice := &models.MessageExpiry{ID: 2, GuildID: blocked.GuildID, ChannelID: blocked.ChannelID, MessageID: "102", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &noticeLease}
			authorizeErr := errors.New("lease authorization query failed")
			blockedChecks, noticeChecks, deletes, completions := 0, 0, 0, 0
			b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
				if len(rows) != 1 {
					t.Fatalf("authorization = %v, want a singleton claim", rows)
				}
				switch rows[0] {
				case blocked:
					blockedChecks++
					if blockedChecks == tt.failOnCall {
						return nil, authorizeErr
					}
				case notice:
					noticeChecks++
				default:
					t.Fatalf("unexpected authorization of %v", rows)
				}
				return rows, nil
			}
			b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, id string) error {
				if target.GuildID != notice.GuildID || target.ID != notice.ChannelID || id != notice.MessageID || noticeChecks != 2 {
					t.Fatalf("delete = %+v/%s after %d notice checks, want only the fully authorized notice", target, id, noticeChecks)
				}
				deletes++
				return nil
			}
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				if !slices.Equal(rows, []*models.MessageExpiry{notice}) || deletes != 1 {
					t.Fatalf("finalization = %v after %d deletes, want only the deleted notice", rows, deletes)
				}
				completions++
				return 1, nil
			}
			b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
				t.Fatal("a lease preflight error must not be settled as a Discord retry")
				return 0, nil
			}
			b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
				t.Fatal("a lease preflight error must not be settled as a permanent Discord failure")
				return 0, nil
			}

			err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{blocked, notice})
			if !errors.Is(err, authorizeErr) || blockedChecks != tt.failOnCall || deletes != 1 || completions != 1 {
				t.Fatalf("preflight checks=%d deletes=%d completions=%d err=%v, want %d checks, the independent notice finalized and %v", blockedChecks, deletes, completions, err, tt.failOnCall, authorizeErr)
			}
		})
	}
}

func TestExpiryWorkerSkipsNoticeAfterSecondLeasePreflight(t *testing.T) {
	b := &Bot{}
	lease := "notice-lease"
	notice := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: "101", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &lease}

	authorizations := 0
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		if len(rows) != 1 || rows[0].ID != notice.ID || rows[0].LeaseToken == nil || *rows[0].LeaseToken != lease {
			t.Fatalf("authorization did not use the exact notice lease: %v", rows)
		}
		authorizations++
		if authorizations == 1 {
			return rows, nil
		}
		return nil, nil
	}
	b.deleteSingleMessageTargetFn = func(cleanupChannelTarget, string) error {
		t.Fatal("lost notice lease must prevent the singleton DELETE")
		return nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		t.Fatal("lost notice lease must prevent finalization")
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("lost notice lease must prevent release")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("lost notice lease must prevent permanent failure")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{notice}); err != nil {
		t.Fatal(err)
	}
	if authorizations != 2 {
		t.Fatalf("notice authorizations = %d, want two preflights", authorizations)
	}
}

func TestExpiryWorkerRetriesNoticeDispatchAuthorizationErrors(t *testing.T) {
	// A local authorization error is retryable even if it wraps an error that
	// would otherwise prove the message gone or suggest a Discord retry delay.
	restErr := disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMessage, "Unknown Message")
	restErr.Response.Header.Set("Retry-After", "120")
	authorizeErr := fmt.Errorf("notice authorization query failed: %w", restErr)
	releaseErr := errors.New("notice retry release failed")
	for _, tt := range []struct {
		name         string
		releaseErr   error
		cancelWorker bool
	}{
		{name: "releases the original lease with backoff"},
		{name: "reports authorization and release errors", releaseErr: releaseErr},
		{name: "does not release after worker cancellation", cancelWorker: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			b := &Bot{}
			const lease = "notice-lease"
			leaseToken := lease
			notice := &models.MessageExpiry{ID: 1, GuildID: "321", ChannelID: "400", MessageID: "550", Source: models.MessageExpirySourceMusicURLNotice, Attempts: 2, LeaseToken: &leaseToken}
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter()}
			authorizations, releases := 0, 0
			requireOriginalClaim := func(rows []*models.MessageExpiry) {
				t.Helper()
				if len(rows) != 1 || rows[0] != notice || rows[0].LeaseToken == nil || *rows[0].LeaseToken != lease {
					t.Fatalf("expected exact original notice row and token, got %v", rows)
				}
			}
			b.authorizeClaimedMessageExpiriesForDeleteFn = func(authCtx context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
				requireOriginalClaim(rows)
				authorizations++
				if authorizations == 1 {
					if limiter.locked || authCtx != ctx {
						t.Fatal("preliminary authorization must run before the rate wait with the worker context")
					}
					authorized := *notice
					authorized.State = models.MessageExpiryStateDeleting
					return []*models.MessageExpiry{&authorized}, nil
				}
				if deadline, ok := authCtx.Deadline(); authorizations != 2 || !limiter.locked || authCtx == ctx || !ok || time.Until(deadline) > musicNoticeRESTTimeout {
					t.Fatal("dispatch recheck must run after the rate wait with the bounded request context")
				}
				if tt.cancelWorker {
					cancel()
				}
				return nil, authorizeErr
			}
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				t.Fatalf("failed local recheck must prevent dispatch: %s %s", req.Method, req.URL.Path)
				return nil, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithURL("https://expiry-worker.invalid"), disgorest.WithRateLimiter(limiter),
				disgorest.WithHTTPClient(&http.Client{Transport: transport})))})
			b.releaseClaimedMessageExpiriesFn = func(releaseCtx context.Context, rows []*models.MessageExpiry, delay time.Duration, reason string) (int64, error) {
				requireOriginalClaim(rows)
				releases++
				if limiter.locked || releaseCtx != ctx || releaseCtx.Err() != nil || delay != 2*ExpiryRetryInitialDelay || reason != "delete_authorization_failed" {
					t.Fatalf("retry settlement uses worker context=%t, ctx err=%v, limiter locked=%t, delay=%v, reason=%q",
						releaseCtx == ctx, releaseCtx.Err(), limiter.locked, delay, reason)
				}
				if tt.releaseErr != nil {
					return 0, tt.releaseErr
				}
				return 1, nil
			}
			b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
				t.Fatal("local recheck error must not finalize the notice")
				return 0, nil
			}
			b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
				t.Fatal("local recheck error must not permanently fail the notice")
				return 0, nil
			}

			wantReleases, wantErr := 1, authorizeErr
			if tt.cancelWorker {
				wantReleases, wantErr = 0, context.Canceled
			}
			err := b.processClaimedMessageExpiries(ctx, []*models.MessageExpiry{notice})
			if !errors.Is(err, wantErr) || (tt.releaseErr != nil && !errors.Is(err, tt.releaseErr)) {
				t.Fatalf("worker error = %v, want %v and any release error %v", err, wantErr, tt.releaseErr)
			}
			if authorizations != 2 || releases != wantReleases {
				t.Fatalf("authorization calls = %d, releases = %d; want 2 and %d", authorizations, releases, wantReleases)
			}
		})
	}
}

func TestExpiryWorkerFencesNoticeDispatchThroughRetirementRetry(t *testing.T) {
	for _, retry := range []bool{false, true} {
		name := "first dispatch"
		retireAt := 2
		if retry {
			name = "429 retry"
			retireAt = 3
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
			scope := cleanupTopologyScope{guildID: "321"}
			inbox := &b.cleanupTopology.inbox
			retryAt := now.Add(time.Minute)
			oldLease, independentLease, freshLease := "old", "independent", "fresh"
			old := &models.MessageExpiry{ID: 1, GuildID: scope.guildID, ChannelID: "400", MessageID: "550", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &oldLease}
			independent := &models.MessageExpiry{ID: 2, GuildID: "322", ChannelID: "401", MessageID: "551", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &independentLease}
			fresh := &models.MessageExpiry{ID: 3, GuildID: old.GuildID, ChannelID: old.ChannelID, MessageID: "552", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &freshLease}
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter()}
			checks := map[int64]int{}
			var leave *cleanupTopologyReceipt
			b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
				if len(rows) != 1 || (rows[0] != old && rows[0] != independent && rows[0] != fresh) {
					t.Fatalf("authorization = %v, want one exact notice lease", rows)
				}
				row := rows[0]
				checks[row.ID]++
				if limiter.locked != (checks[row.ID] > 1) {
					t.Fatalf("notice %d authorization %d: limiter locked = %t", row.ID, checks[row.ID], limiter.locked)
				}
				if row == old && checks[old.ID] == retireAt {
					if !b.publishCleanupTopology(scope, true) || !b.publishCleanupTopology(scope, false) {
						t.Fatal("leave or rejoin was not published during notice authorization")
					}
					leave = requireCleanupTopologyHead(t, inbox, now, scope, true)
					// Model a rolled-back SQL sweep; authorization still sees the old row.
					b.settleCleanupTopologyReceipt(leave, retryAt)
				}
				return rows, nil
			}

			var requests []string
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodDelete || !limiter.locked {
					t.Fatalf("request = %s %s, expected a guarded singleton DELETE", req.Method, req.URL.Path)
				}
				requests = append(requests, req.URL.Path)
				status, body := http.StatusNoContent, ""
				header := make(http.Header)
				if retry && len(requests) == 1 {
					status, body = http.StatusTooManyRequests, `{}`
					header.Set("X-RateLimit-Bucket", "test-bucket")
					header.Set("Retry-After", "0")
					header.Set("Via", "1.1 discord")
				}
				return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithURL("https://expiry-worker.invalid"), disgorest.WithRateLimiter(limiter),
				disgorest.WithHTTPClient(&http.Client{Transport: transport})))})
			var finalized []int64
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				if len(rows) != 1 || (rows[0] != independent && rows[0] != fresh) {
					t.Fatalf("unexpected expiry finalization: %v", rows)
				}
				finalized = append(finalized, rows[0].ID)
				return 1, nil
			}
			b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
				t.Fatal("a topology refusal is not a Discord retry result")
				return 0, nil
			}
			b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
				t.Fatal("a topology refusal must not fail an expiry")
				return 0, nil
			}
			b.recordCleanupPermissionDenialFn = func(context.Context, string, string, int64, int, time.Time) (*models.Channel, error) {
				t.Fatal("a topology refusal must not consume a permission denial")
				return nil, nil
			}
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				t.Fatal("a fenced timer must not read the config left by the rolled-back sweep")
				return nil, nil
			}
			process := func(rows ...*models.MessageExpiry) {
				t.Helper()
				if err := b.processClaimedMessageExpiries(t.Context(), rows); err != nil {
					t.Fatal(err)
				}
			}
			process(old, independent)
			want := []string{"/channels/401/messages/551"}
			if retry {
				want = append([]string{"/channels/400/messages/550"}, want...)
			}
			if leave == nil || checks[old.ID] != retireAt || checks[independent.ID] != 2 || !slices.Equal(requests, want) || !slices.Equal(finalized, []int64{independent.ID}) {
				t.Fatalf("after publication: checks=%v requests=%v finalized=%v, want requests=%v and only independent finalization", checks, requests, finalized, want)
			}

			// A physical rejoin does not unblock old timer or notice work while the
			// SQL retirement still needs to retry or its activation remains queued.
			timer := *old
			timer.ID = 4
			timer.Source = models.MessageExpirySourceUserMessage
			process(old, &timer)
			if receipt, next := inbox.claim(now); receipt != nil || !next.Equal(retryAt) {
				t.Fatalf("before retry: receipt=%v, next=%v; want pending leave until %v", receipt, next, retryAt)
			}
			if got := requireCleanupTopologyHead(t, inbox, retryAt, scope, true); got != leave {
				t.Fatal("rejoin bypassed the pending leave")
			}
			b.settleCleanupTopologyReceipt(leave, time.Time{})
			process(old, &timer)
			if checks[old.ID] != retireAt || !slices.Equal(requests, want) {
				t.Fatalf("old expiry dispatched before activation: checks=%v requests=%v", checks, requests)
			}
			b.settleCleanupTopologyReceipt(requireCleanupTopologyHead(t, inbox, retryAt, scope, false), time.Time{})
			process(fresh)
			want = append(want, "/channels/400/messages/552")
			if checks[fresh.ID] != 2 || !slices.Equal(requests, want) || !slices.Equal(finalized, []int64{independent.ID, fresh.ID}) {
				t.Fatalf("after activation: checks=%v requests=%v finalized=%v, want requests=%v and both current expiries finalized", checks, requests, finalized, want)
			}
		})
	}
}

func TestExpiryWorkerSettlesLateNoticeResponsesWithOriginalLease(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{name: "success", want: "finalize old"},
		{name: "uncertain", err: disgoRESTError(http.StatusNotFound, 0, ""), want: "release old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &Bot{}
			oldLease, newLease := "old", "new"
			old := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "music-text", MessageID: "101", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &oldLease}
			successor := *old
			successor.LeaseToken = &newLease
			current := oldLease
			var events []string
			claimToken := func(rows []*models.MessageExpiry) string {
				t.Helper()
				if len(rows) != 1 || rows[0].ID != old.ID || rows[0].MessageID != old.MessageID || rows[0].LeaseToken == nil {
					t.Fatalf("not the exact leased notice: %v", rows)
				}
				return *rows[0].LeaseToken
			}
			b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
				if claimToken(rows) != current {
					return nil, nil
				}
				return rows, nil
			}
			b.deleteSingleMessageTargetFn = func(target cleanupChannelTarget, id string) error {
				if target.GuildID != old.GuildID || target.ID != old.ChannelID || id != old.MessageID {
					t.Fatalf("delete targeted %v / %q, want the original notice", target, id)
				}
				events = append(events, "delete "+current)
				if current == oldLease {
					// Ownership turns over after dispatch but before the response.
					current = newLease
					return tc.err
				}
				return disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMessage, "Unknown Message")
			}
			settle := func(action string, rows []*models.MessageExpiry) (int64, error) {
				token := claimToken(rows)
				events = append(events, action+" "+token)
				if token != current {
					return 0, nil
				}
				current = ""
				return 1, nil
			}
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				return settle("finalize", rows)
			}
			b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, _ time.Duration, _ string) (int64, error) {
				return settle("release", rows)
			}
			if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{old}); err != nil || current != newLease {
				t.Fatalf("late response changed successor lease to %q, err=%v", current, err)
			}
			if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{&successor}); err != nil || current != "" {
				t.Fatalf("successor failed to settle notice: lease=%q err=%v", current, err)
			}
			if want := []string{"delete old", tc.want, "delete new", "finalize new"}; !slices.Equal(events, want) {
				t.Fatalf("notice events = %v, want %v", events, want)
			}
		})
	}
}

func TestExpiryWorkerReauthorizesExactTimerDeletesAfterDisgoWait(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	const channelID = "123456789"
	const bulk = "POST /channels/" + channelID + "/messages/bulk-delete"
	firstOldID := snowflakeID(now.Add(-16 * 24 * time.Hour))
	firstSingle := "DELETE /channels/" + channelID + "/messages/" + firstOldID
	// Even a local fault that wraps a Discord-shaped error must not consume a denial.
	storeErr := fmt.Errorf("authorization query failed: %w", terminalChannelLookupError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions"))
	completionErr := errors.New("accepted bulk delete completion write failed")
	releaseErr := errors.New("interrupted singleton release write failed")
	for _, tt := range []struct {
		name           string
		changeOnWait   int
		change         string
		mixed          bool
		rateLimitSend  int
		wantWaits      int
		wantRequests   []string
		wantFinalized  []int64
		wantReleased   []int64
		wantRetryDelay time.Duration
		wantErr        error
		completionErr  error
		releaseErr     error
	}{
		{name: "current policy", wantWaits: 1, wantRequests: []string{bulk}, wantFinalized: []int64{1, 2}},
		{name: "suspension before first send", changeOnWait: 1, change: "suspend", wantWaits: 1, wantReleased: []int64{1, 2}},
		{name: "suspension before bulk retry", changeOnWait: 2, change: "suspend", rateLimitSend: 1, wantWaits: 2, wantRequests: []string{bulk}, wantReleased: []int64{1, 2}},
		{name: "future denial retry", changeOnWait: 1, change: "hold", wantWaits: 1, wantReleased: []int64{1, 2}},
		{name: "same generation policy replacement", changeOnWait: 1, change: "replace", wantWaits: 1, wantReleased: []int64{1, 2}},
		{name: "part of bulk lost ownership", changeOnWait: 1, change: "retoken", wantWaits: 1, wantReleased: []int64{1, 2}},
		{name: "same sized authorization for wrong IDs", changeOnWait: 1, change: "wrong set", wantWaits: 1, wantReleased: []int64{1, 2}},
		{name: "channel retirement during bulk authorization", changeOnWait: 1, change: "delete channel", wantWaits: 1, wantReleased: []int64{1, 2}},
		{name: "leave and settled rejoin during bulk retry authorization", changeOnWait: 2, change: "reopen", rateLimitSend: 1, wantWaits: 2,
			wantRequests: []string{bulk}, wantReleased: []int64{1, 2}},
		{name: "missing authorizer cannot send", change: "no authorizer", wantWaits: 1, wantReleased: []int64{1, 2}, wantRetryDelay: computeExpiryRetryDelay(2)},
		{name: "bulk success then singleton retry refused", changeOnWait: 3, change: "suspend", mixed: true, rateLimitSend: 2, wantWaits: 3,
			wantRequests: []string{bulk, firstSingle}, wantFinalized: []int64{1, 2}, wantReleased: []int64{3, 4}},
		{name: "bulk success then singleton authorization fault", changeOnWait: 2, change: "fault", mixed: true, wantWaits: 2,
			wantRequests: []string{bulk}, wantFinalized: []int64{1, 2}, wantReleased: []int64{3, 4}, wantRetryDelay: computeExpiryRetryDelay(2), wantErr: storeErr},
		{name: "bulk completion write fault after singleton authorization fault", changeOnWait: 2, change: "fault", mixed: true, wantWaits: 2,
			wantRequests: []string{bulk}, wantFinalized: []int64{1, 2}, wantErr: storeErr, completionErr: completionErr},
		{name: "release write fault after singleton authorization fault", changeOnWait: 2, change: "fault", mixed: true, wantWaits: 2,
			wantRequests: []string{bulk}, wantFinalized: []int64{1, 2}, wantReleased: []int64{3, 4}, wantRetryDelay: computeExpiryRetryDelay(2), wantErr: storeErr, releaseErr: releaseErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			policy := models.Channel{GuildID: "guild-1", ChannelID: channelID, Enabled: true, Option: "timer", Interval: 600, ConfigGeneration: 7, PolicyRevision: 31}
			live := policy
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return &policy, nil }
			var claimed []*models.MessageExpiry
			liveTokens := map[int64]string{}
			for i, age := range []time.Duration{30 * time.Minute, 20 * time.Minute, 16 * 24 * time.Hour, 15 * 24 * time.Hour} {
				if i >= 2 && !tt.mixed {
					break
				}
				id := int64(i + 1)
				token := fmt.Sprintf("lease-%d", id)
				created := now.Add(-age)
				claimed = append(claimed, &models.MessageExpiry{ID: id, MessageID: snowflakeID(created), GuildID: policy.GuildID, ChannelID: policy.ChannelID,
					Source: models.MessageExpirySourceUserMessage, CreatedAt: created, ExpiresAt: created.Add(10 * time.Minute),
					ConfigGeneration: policy.ConfigGeneration, Attempts: 2, LeaseToken: &token})
				liveTokens[id] = token
			}
			var preflights int
			b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
				preflights++
				return rows, nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var waits, checks int
			var requests, settlements []string
			var finalized, released []int64
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter(), afterWait: func() {
				waits++
				if waits != tt.changeOnWait {
					return
				}
				switch tt.change {
				case "suspend":
					live.PermissionSuspendedAt = &now
				case "hold":
					retryAt := now.Add(time.Minute)
					live.DeniedRetryAt = &retryAt
				case "replace":
					live.PolicyRevision++
				case "retoken":
					liveTokens[1] = "different owner"
				}
			}}
			ids := func(rows []*models.MessageExpiry) []int64 {
				t.Helper()
				var got []int64
				for _, row := range rows {
					if row.ID < 1 || row.ID > int64(len(claimed)) || row.LeaseToken == nil || *row.LeaseToken != *claimed[row.ID-1].LeaseToken {
						t.Fatalf("operation did not use the original expiry lease: %+v", row)
					}
					got = append(got, row.ID)
				}
				return got
			}
			authorize := func(checkCtx context.Context, rows []*models.MessageExpiry, revision int64) ([]*models.MessageExpiry, error) {
				checks++
				wantIDs := []int64{1, 2}
				if tt.mixed && waits > 1 {
					wantIDs = []int64{3}
				}
				if preflights != 2 || !limiter.locked || waits != checks || ctx != checkCtx || revision != policy.PolicyRevision || !slices.Equal(ids(rows), wantIDs) {
					t.Fatalf("bad check at wait %d: preflights=%d, checks=%d, locked=%v, revision=%d, rows=%v; want exact rows %v",
						waits, preflights, checks, limiter.locked, revision, ids(rows), wantIDs)
				}
				if waits == tt.changeOnWait {
					switch tt.change {
					case "fault":
						return nil, storeErr
					case "wrong set":
						return []*models.MessageExpiry{rows[0], rows[0]}, nil
					case "delete channel":
						if !b.publishCleanupTopology(cleanupTopologyScope{guildID: policy.GuildID, channelID: policy.ChannelID}, true) {
							t.Fatal("channel retirement was not published during authorization")
						}
					case "reopen":
						scope := cleanupTopologyScope{guildID: policy.GuildID}
						if !b.publishCleanupTopology(scope, true) || !b.publishCleanupTopology(scope, false) {
							t.Fatal("leave or rejoin was not published during authorization")
						}
						inbox := &b.cleanupTopology.inbox
						b.settleCleanupTopologyReceipt(requireCleanupTopologyHead(t, inbox, now, scope, true), time.Time{})
						b.settleCleanupTopologyReceipt(requireCleanupTopologyHead(t, inbox, now, scope, false), time.Time{})
						requireOpenCleanupTopology(t, b, policy.GuildID+":"+policy.ChannelID)
					}
				}
				if revision != live.PolicyRevision || live.PermissionSuspendedAt != nil || (live.DeniedRetryAt != nil && live.DeniedRetryAt.After(now)) {
					return nil, nil
				}
				var authorized []*models.MessageExpiry
				for _, row := range rows {
					if liveTokens[row.ID] == *row.LeaseToken {
						authorized = append(authorized, row)
					}
				}
				return authorized, nil
			}
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				request := req.Method + " " + req.URL.Path
				requests = append(requests, request)
				if waits != checks || !limiter.locked {
					t.Fatalf("request reached transport without post-wait check: waits=%d, checks=%d", waits, checks)
				}
				if request == bulk {
					var payload struct {
						Messages []string `json:"messages"`
					}
					if err := json.NewDecoder(req.Body).Decode(&payload); err != nil || !slices.Equal(payload.Messages, []string{claimed[0].MessageID, claimed[1].MessageID}) {
						t.Fatalf("bulk payload = %v, %v; want the two checked messages", payload, err)
					}
				}
				status, body := http.StatusNoContent, ""
				headers := make(http.Header)
				if len(requests) == tt.rateLimitSend {
					status, body = http.StatusTooManyRequests, `{}`
					headers.Set("X-RateLimit-Bucket", "test-bucket")
					headers.Set("Retry-After", "0")
					headers.Set("Via", "1.1 discord")
				} else if tt.mixed && request == bulk {
					// The next guarded singleton must not require the earlier chunk's leases.
					delete(liveTokens, 1)
					delete(liveTokens, 2)
				}
				return &http.Response{StatusCode: status, Header: headers, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithURL("https://expiry-worker.invalid"), disgorest.WithRateLimiter(limiter),
				disgorest.WithHTTPClient(&http.Client{Transport: transport})))})
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				settlements = append(settlements, "finalize")
				finalized = append(finalized, ids(rows)...)
				if tt.completionErr != nil {
					return 0, tt.completionErr
				}
				return int64(len(rows)), nil
			}
			b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, delay time.Duration, _ string) (int64, error) {
				if delay != tt.wantRetryDelay {
					t.Errorf("release delay = %v, want %v", delay, tt.wantRetryDelay)
				}
				settlements = append(settlements, "release")
				released = append(released, ids(rows)...)
				if tt.releaseErr != nil {
					return 0, tt.releaseErr
				}
				return int64(len(rows)), nil
			}
			b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
				t.Fatal("local authorization refusal must not permanently fail an expiry")
				return 0, nil
			}
			b.recordCleanupPermissionDenialFn = func(context.Context, string, string, int64, int, time.Time) (*models.Channel, error) {
				t.Fatal("local authorization refusal must not count as a Discord permission denial")
				return nil, nil
			}
			targets, err := newClaimedMessageExpiryTargets(claimed)
			if err != nil {
				t.Fatal(err)
			}
			current, stale, err := b.partitionClaimedMessageExpiryTargetsByCurrentTimerConfig(targets)
			if err != nil || len(current) != len(claimed) || len(stale) != 0 {
				t.Fatalf("could not admit fixture before Discord wait: current=%d stale=%d, err=%v", len(current), len(stale), err)
			}
			wantChecks := tt.wantWaits
			if tt.change == "no authorizer" {
				wantChecks = 0
				var rejected *cleanupMessageDispatchRejected
				if err := b.processClaimedMessageExpiries(ctx, claimed); !errors.As(err, &rejected) || rejected.cause == nil {
					t.Fatalf("missing guarded storage must reject real REST, got %v", err)
				}
			} else {
				batch := groupClaimedMessageExpiryTargetBatches(current)[0]
				err := b.deleteReadyClaimedMessageExpiryBatch(ctx, batch, authorize)
				if !errors.Is(err, tt.wantErr) || (tt.completionErr != nil && !errors.Is(err, tt.completionErr)) || (tt.releaseErr != nil && !errors.Is(err, tt.releaseErr)) {
					t.Fatalf("expiry batch error = %v, want dispatch=%v completion=%v release=%v", err, tt.wantErr, tt.completionErr, tt.releaseErr)
				}
			}
			if !slices.Equal(requests, tt.wantRequests) || waits != tt.wantWaits || checks != wantChecks || limiter.locked {
				t.Fatalf("requests=%v waits=%d checks=%d locked=%t; want requests=%v, %d waits, %d checks and unlocked", requests, waits, checks, limiter.locked, tt.wantRequests, tt.wantWaits, wantChecks)
			}
			if !slices.Equal(finalized, tt.wantFinalized) || !slices.Equal(released, tt.wantReleased) {
				t.Fatalf("finalized=%v released=%v; want finalized=%v released=%v", finalized, released, tt.wantFinalized, tt.wantReleased)
			}
			if tt.mixed {
				wantSettlements := []string{"finalize"}
				if tt.completionErr == nil {
					wantSettlements = append(wantSettlements, "release")
				}
				if !slices.Equal(settlements, wantSettlements) {
					t.Fatalf("settlement order = %v, want %v", settlements, wantSettlements)
				}
			}
		})
	}
}

func TestExpiryWorkerSkipsStaleGeneration(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 0, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{{
		ID:               1,
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "101",
		CreatedAt:        now.Add(-10 * time.Minute),
		ExpiresAt:        now.Add(-5 * time.Minute),
		ConfigGeneration: 4,
		Attempts:         1,
		LeaseToken:       &leaseToken,
	}}

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         300,
			ConfigGeneration: 5,
		}, nil
	}

	deleteCalls := 0
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		deleteCalls++
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		deleteCalls++
		return nil
	}

	finalized := 0
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		finalized += len(claimed)
		if len(claimed) != 1 || claimed[0].ID != 1 {
			t.Fatalf("expected stale claim to finalize directly, got %+v", claimed)
		}
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("stale claimed rows should finalize instead of releasing")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("stale claimed rows should finalize instead of failing")
		return 0, nil
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if deleteCalls != 0 {
		t.Fatalf("expected stale claimed rows to skip Discord deletion, got %d delete calls", deleteCalls)
	}
	if finalized != 1 {
		t.Fatalf("expected stale claimed rows to finalize once, got %d", finalized)
	}
}

func TestPartitionClaimedMessageExpiriesCachesChannelConfigPerChannel(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 5, 0, 0, time.UTC))
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101", CreatedAt: now.Add(-10 * time.Minute), ExpiresAt: now.Add(-5 * time.Minute), ConfigGeneration: 7},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "102", CreatedAt: now.Add(-9 * time.Minute), ExpiresAt: now.Add(-4 * time.Minute), ConfigGeneration: 7},
		{ID: 3, GuildID: "guild-1", ChannelID: "channel-2", MessageID: "201", CreatedAt: now.Add(-8 * time.Minute), ExpiresAt: now.Add(-3 * time.Minute), ConfigGeneration: 7},
	}

	b := newTestBot()
	lookupCounts := map[string]int{}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCounts[channelID]++
		switch channelID {
		case "channel-1":
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 7}, nil
		case "channel-2":
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: false, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 7}, nil
		default:
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
	}

	targets, err := newClaimedMessageExpiryTargets(claimed)
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}
	current, stale, err := b.partitionClaimedMessageExpiryTargetsByCurrentTimerConfig(targets)
	if err != nil {
		t.Fatalf("partitionClaimedMessageExpiryTargetsByCurrentTimerConfig returned error: %v", err)
	}
	if lookupCounts["channel-1"] != 1 {
		t.Fatalf("expected one config lookup for channel-1, got %d", lookupCounts["channel-1"])
	}
	if lookupCounts["channel-2"] != 1 {
		t.Fatalf("expected one config lookup for channel-2, got %d", lookupCounts["channel-2"])
	}
	if len(current) != 2 || current[0].row == nil || current[0].row.ID != 1 || current[1].row == nil || current[1].row.ID != 2 {
		t.Fatalf("expected channel-1 rows to remain current, got %+v", current)
	}
	if len(stale) != 1 || stale[0].row == nil || stale[0].row.ID != 3 {
		t.Fatalf("expected disabled channel-2 row to be stale, got %+v", stale)
	}
}

func TestPartitionClaimedMessageExpiriesSeparatesGuildScopedConfigCacheKeys(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 7, 0, 0, time.UTC))
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101", CreatedAt: now.Add(-10 * time.Minute), ExpiresAt: now.Add(-5 * time.Minute), ConfigGeneration: 7},
		{ID: 2, GuildID: "guild-2", ChannelID: "channel-1", MessageID: "201", CreatedAt: now.Add(-9 * time.Minute), ExpiresAt: now.Add(-4 * time.Minute), ConfigGeneration: 7},
	}

	b := newTestBot()
	lookupCounts := map[string]int{}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		key := guildID + ":" + channelID
		lookupCounts[key]++
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 7}, nil
	}

	targets, err := newClaimedMessageExpiryTargets(claimed)
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}
	current, stale, err := b.partitionClaimedMessageExpiryTargetsByCurrentTimerConfig(targets)
	if err != nil {
		t.Fatalf("partitionClaimedMessageExpiryTargetsByCurrentTimerConfig returned error: %v", err)
	}
	if lookupCounts["guild-1:channel-1"] != 1 {
		t.Fatalf("expected one config lookup for guild-1:channel-1, got %d", lookupCounts["guild-1:channel-1"])
	}
	if lookupCounts["guild-2:channel-1"] != 1 {
		t.Fatalf("expected one config lookup for guild-2:channel-1, got %d", lookupCounts["guild-2:channel-1"])
	}
	if len(current) != 2 || len(stale) != 0 {
		t.Fatalf("expected both rows current and none stale, got current=%+v stale=%+v", current, stale)
	}
}

func TestPartitionClaimedMessageExpiriesReturnsErrorForNilEntry(t *testing.T) {
	b := newTestBot()
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("nil claimed rows should fail before config lookup")
		return nil, nil
	}

	_, err := newClaimedMessageExpiryTargets([]*models.MessageExpiry{nil})
	if err == nil {
		t.Fatal("expected nil claimed row to return an error")
	}
	if !strings.Contains(err.Error(), "claimed message expiry is nil") {
		t.Fatalf("expected nil claimed row error, got %v", err)
	}
}

func TestPartitionClaimedMessageExpiriesCachesNilChannelConfigPerChannel(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 10, 0, 0, time.UTC))
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-missing", MessageID: "101", CreatedAt: now.Add(-10 * time.Minute), ExpiresAt: now.Add(-5 * time.Minute), ConfigGeneration: 7},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-missing", MessageID: "102", CreatedAt: now.Add(-9 * time.Minute), ExpiresAt: now.Add(-4 * time.Minute), ConfigGeneration: 7},
	}

	b := newTestBot()
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "channel-missing" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return nil, nil
	}

	targets, err := newClaimedMessageExpiryTargets(claimed)
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}
	current, stale, err := b.partitionClaimedMessageExpiryTargetsByCurrentTimerConfig(targets)
	if err != nil {
		t.Fatalf("partitionClaimedMessageExpiryTargetsByCurrentTimerConfig returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one nil-config lookup for repeated channel, got %d", lookupCalls)
	}
	if len(current) != 0 {
		t.Fatalf("expected no current rows for missing channel config, got %+v", current)
	}
	if len(stale) != 2 || stale[0].row == nil || stale[0].row.ID != 1 || stale[1].row == nil || stale[1].row.ID != 2 {
		t.Fatalf("expected both rows to be stale for missing channel config, got %+v", stale)
	}
}

func TestPartitionClaimedMessageExpiriesKeepsMusicURLNoticeRowsWithoutTimerConfig(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.July, 7, 9, 35, 0, 0, time.UTC))
	claimed := []*models.MessageExpiry{
		{
			ID:               1,
			GuildID:          "guild-1",
			ChannelID:        "music-text",
			MessageID:        "101",
			Source:           models.MessageExpirySourceMusicURLNotice,
			CreatedAt:        now.Add(-2 * time.Minute),
			ExpiresAt:        now.Add(-time.Minute),
			AvailableAt:      now.Add(-time.Minute),
			ConfigGeneration: 0,
		},
		{
			ID:               2,
			GuildID:          "guild-1",
			ChannelID:        "music-text",
			MessageID:        "102",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        now.Add(-10 * time.Minute),
			ExpiresAt:        now.Add(-5 * time.Minute),
			AvailableAt:      now.Add(-5 * time.Minute),
			ConfigGeneration: 7,
		},
	}

	b := newTestBot()
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "music-text" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return nil, nil
	}

	targets, err := newClaimedMessageExpiryTargets(claimed)
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}
	current, stale, err := b.partitionClaimedMessageExpiryTargetsByCurrentTimerConfig(targets)
	if err != nil {
		t.Fatalf("partitionClaimedMessageExpiryTargetsByCurrentTimerConfig returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one config lookup for timer-bound rows, got %d", lookupCalls)
	}
	if len(current) != 1 || current[0].row == nil || current[0].row.ID != 1 {
		t.Fatalf("expected music URL notice row to remain current, got %+v", current)
	}
	if len(stale) != 1 || stale[0].row == nil || stale[0].row.ID != 2 {
		t.Fatalf("expected timer-bound row without config to become stale, got %+v", stale)
	}
}

func TestGroupClaimedMessageExpiryBatchesSeparatesGuildScopedTargets(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 15, 0, 0, time.UTC))
	claimed := []*models.MessageExpiry{
		{ID: 1, GuildID: "guild-2", ChannelID: "channel-1", MessageID: "201", ExpiresAt: now.Add(2 * time.Minute)},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101", ExpiresAt: now},
		{ID: 3, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "102", ExpiresAt: now.Add(1 * time.Minute)},
	}

	targets, err := newClaimedMessageExpiryTargets(claimed)
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}
	batches := groupClaimedMessageExpiryTargetBatches(targets)
	if len(batches) != 2 {
		t.Fatalf("expected 2 guild-scoped batches, got %d", len(batches))
	}
	if batches[0].channel.GuildID != "guild-1" || batches[0].channel.ID != "channel-1" {
		t.Fatalf("unexpected first batch target: %+v", batches[0].channel)
	}
	if got := batches[0].messageIDs(); len(got) != 2 || got[0] != "101" || got[1] != "102" {
		t.Fatalf("unexpected first batch message ids: %v", got)
	}
	if batches[1].channel.GuildID != "guild-2" || batches[1].channel.ID != "channel-1" {
		t.Fatalf("unexpected second batch target: %+v", batches[1].channel)
	}
	if got := batches[1].messageIDs(); len(got) != 1 || got[0] != "201" {
		t.Fatalf("unexpected second batch message ids: %v", got)
	}
}

func TestGroupClaimedMessageExpiryTargetBatchesPreservesTargetMetadata(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 16, 0, 0, time.UTC))
	targets, err := newClaimedMessageExpiryTargets([]*models.MessageExpiry{
		{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101", Attempts: 2, ExpiresAt: now},
		{ID: 2, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "102", Attempts: 3, ExpiresAt: now.Add(1 * time.Minute)},
	})
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}

	batches := groupClaimedMessageExpiryTargetBatches(targets)
	if len(batches) != 1 {
		t.Fatalf("expected 1 batch, got %d", len(batches))
	}
	if batches[0].channel.GuildID != "guild-1" || batches[0].channel.ID != "channel-1" {
		t.Fatalf("unexpected batch channel target: %+v", batches[0].channel)
	}
	if len(batches[0].targets) != 2 || batches[0].targets[0].attempts != 2 || batches[0].targets[1].attempts != 3 {
		t.Fatalf("unexpected batch targets: %+v", batches[0].targets)
	}
}

func TestRowsFromClaimedMessageExpiryTargetsPreservesRowOrder(t *testing.T) {
	targets, err := newClaimedMessageExpiryTargets([]*models.MessageExpiry{
		{ID: 11, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101"},
		{ID: 12, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "102"},
	})
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}

	rows := rowsFromClaimedMessageExpiryTargets(targets)
	if len(rows) != 2 || rows[0].ID != 11 || rows[1].ID != 12 {
		t.Fatalf("unexpected row order from targets: %+v", rows)
	}
}

func TestAuthorizeClaimedMessageExpiryTargetsForDeleteReturnsTargetSlice(t *testing.T) {
	b := newTestBot()
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		if len(claimed) != 2 || claimed[0].ID != 11 || claimed[1].ID != 12 {
			t.Fatalf("unexpected claimed rows passed to authorize: %+v", claimed)
		}
		return []*models.MessageExpiry{claimed[1]}, nil
	}

	targets, err := newClaimedMessageExpiryTargets([]*models.MessageExpiry{
		{ID: 11, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101", Attempts: 2},
		{ID: 12, GuildID: "guild-2", ChannelID: "channel-2", MessageID: "201", Attempts: 3},
	})
	if err != nil {
		t.Fatalf("newClaimedMessageExpiryTargets returned error: %v", err)
	}

	authorized, err := b.authorizeClaimedMessageExpiryTargetsForDelete(context.Background(), targets)
	if err != nil {
		t.Fatalf("authorizeClaimedMessageExpiryTargetsForDelete returned error: %v", err)
	}
	if len(authorized) != 1 {
		t.Fatalf("expected 1 authorized target, got %d", len(authorized))
	}
	if authorized[0].row == nil || authorized[0].row.ID != 12 {
		t.Fatalf("unexpected authorized target row: %+v", authorized[0].row)
	}
	if authorized[0].channel.GuildID != "guild-2" || authorized[0].channel.ID != "channel-2" {
		t.Fatalf("unexpected authorized target channel: %+v", authorized[0].channel)
	}
	if authorized[0].messageID != "201" || authorized[0].attempts != 3 {
		t.Fatalf("unexpected authorized target metadata: %+v", authorized[0])
	}
}

func TestClaimedMessageExpiryTargetMatchesTimerConfig(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 17, 0, 0, time.UTC))
	target := newClaimedMessageExpiryTarget(&models.MessageExpiry{
		ID:               21,
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "101",
		CreatedAt:        now.Add(-10 * time.Minute),
		ExpiresAt:        now.Add(-5 * time.Minute),
		ConfigGeneration: 7,
	})

	matches, err := target.matchesTimerConfig(&models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         300,
		ConfigGeneration: 7,
	})
	if err != nil {
		t.Fatalf("matchesTimerConfig returned error: %v", err)
	}
	if !matches {
		t.Fatal("expected matching timer config")
	}

	matches, err = target.matchesTimerConfig(&models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         300,
		ConfigGeneration: 8,
	})
	if err != nil {
		t.Fatalf("matchesTimerConfig returned error for generation mismatch: %v", err)
	}
	if matches {
		t.Fatal("expected generation mismatch to fail config match")
	}
}

func TestExpiryWorkerDeletesClaimedRowsWithoutLocalClockWait(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 30, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, ChannelID: "channel-1", MessageID: "102", ExpiresAt: now.Add(200 * time.Millisecond), Attempts: 2, LeaseToken: &leaseToken},
	}

	deleteCalls := 0
	var deletedIDs []string
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		deleteCalls++
		if channelID != "channel-1" {
			t.Fatalf("unexpected delete channel %s", channelID)
		}
		deletedIDs = append([]string(nil), messageIDs...)
		results := make([]messageDeleteResult, 0, len(messageIDs))
		for _, messageID := range messageIDs {
			results = append(results, messageDeleteResult{messageID: messageID, outcome: messageDeleteOutcomeDeleted})
		}
		return results
	}

	var finalized []int64
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		for _, expiry := range claimed {
			finalized = append(finalized, expiry.ID)
		}
		return int64(len(claimed)), nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		t.Fatal("claimed rows should not be requeued based on local clock")
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("claimed rows should not be marked failed")
		return 0, nil
	}
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		t.Fatalf("claimed rows should not be delayed by local clock wait, got %v", delay)
		return false
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if deleteCalls != 1 {
		t.Fatalf("expected a single delete call for already-claimed rows, got %d", deleteCalls)
	}
	if len(deletedIDs) != 2 || deletedIDs[0] != "101" || deletedIDs[1] != "102" {
		t.Fatalf("expected claimed rows to delete immediately in batch order, got %v", deletedIDs)
	}
	if len(finalized) != 2 || finalized[0] != 1 || finalized[1] != 2 {
		t.Fatalf("expected both rows to finalize in order, got %v", finalized)
	}
}

func TestExpiryWorkerDoesNotReleaseClaimedRowsWhenAppClockLags(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 13, 30, 0, 0, time.UTC))
	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	leaseToken := "lease-a"
	claimed := []*models.MessageExpiry{
		{ID: 1, ChannelID: "channel-1", MessageID: "101", ExpiresAt: now.Add(-2 * time.Second), Attempts: 1, LeaseToken: &leaseToken},
		{ID: 2, ChannelID: "channel-1", MessageID: "102", ExpiresAt: now.Add(2 * time.Second), Attempts: 2, LeaseToken: &leaseToken},
	}

	deleteCalls := 0
	var deletedIDs []string
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		deleteCalls++
		if channelID != "channel-1" {
			t.Fatalf("unexpected delete channel %s", channelID)
		}
		deletedIDs = append([]string(nil), messageIDs...)
		results := make([]messageDeleteResult, 0, len(messageIDs))
		for _, messageID := range messageIDs {
			results = append(results, messageDeleteResult{messageID: messageID, outcome: messageDeleteOutcomeDeleted})
		}
		return results
	}

	var finalized []int64
	b.deleteClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
		for _, expiry := range claimed {
			finalized = append(finalized, expiry.ID)
		}
		return int64(len(claimed)), nil
	}
	released := 0
	var releasedIDs []int64
	var releasedDelay time.Duration
	b.releaseClaimedMessageExpiriesFn = func(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
		t.Fatalf("claimed rows should not be released under app/DB clock skew: ids=%+v retryDelay=%v lastError=%q", claimed, retryDelay, lastError)
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		t.Fatal("claimed rows should not be marked failed")
		return 0, nil
	}
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		t.Fatalf("worker should not wait on already-claimed rows, got %v", delay)
		return false
	}

	if err := b.processClaimedMessageExpiries(context.Background(), claimed); err != nil {
		t.Fatalf("processClaimedMessageExpiries returned error: %v", err)
	}
	if deleteCalls != 1 {
		t.Fatalf("expected exactly one delete call for already-due rows, got %d", deleteCalls)
	}
	if len(deletedIDs) != 2 || deletedIDs[0] != "101" || deletedIDs[1] != "102" {
		t.Fatalf("expected both claimed rows to delete immediately, got %v", deletedIDs)
	}
	if len(finalized) != 2 || finalized[0] != 1 || finalized[1] != 2 {
		t.Fatalf("expected both claimed rows to finalize, got %v", finalized)
	}
	if released != 0 || len(releasedIDs) != 0 {
		t.Fatalf("expected no local-clock release for claimed rows, got count=%d ids=%v", released, releasedIDs)
	}
	if releasedDelay != 0 {
		t.Fatalf("expected no local-clock release delay, got %v", releasedDelay)
	}
}

func TestClassifyDiscordAPIErrorParsesStatusCodeAPIErrorAndRetryAfter(t *testing.T) {
	err := &discordRESTError{
		Response: &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Retry-After": []string{"1.75"}},
		},
		Message: &discordAPIErrorMessage{Code: discordErrCodeMissingAccess, Message: "Missing Access"},
	}

	info := classifyDiscordAPIError(err)
	if !info.hasStatusCode || info.statusCode != http.StatusTooManyRequests {
		t.Fatalf("expected status code %d, got %+v", http.StatusTooManyRequests, info)
	}
	if !info.hasAPICode || info.apiCode != discordErrCodeMissingAccess {
		t.Fatalf("expected api code %d, got %+v", discordErrCodeMissingAccess, info)
	}
	if !info.hasRetryAfter || info.retryAfter != 1750*time.Millisecond {
		t.Fatalf("expected retry-after 1750ms, got %+v", info)
	}
}

func TestClassifyDiscordAPIErrorParsesDisgoTopLevelCode(t *testing.T) {
	err := &disgorest.Error{
		Response: &http.Response{StatusCode: http.StatusNotFound},
		Code:     disgorest.JSONErrorCode(discordErrCodeUnknownMessage),
		Message:  "Unknown Message",
	}

	info := classifyDiscordAPIError(err)
	if !info.hasStatusCode || info.statusCode != http.StatusNotFound {
		t.Fatalf("expected status code %d, got %+v", http.StatusNotFound, info)
	}
	if !info.hasAPICode || info.apiCode != discordErrCodeUnknownMessage {
		t.Fatalf("expected disgo top-level api code %d, got %+v", discordErrCodeUnknownMessage, info)
	}
	if !isDiscordRESTErrorCode(err, discordErrCodeUnknownMessage) {
		t.Fatalf("expected disgo unknown-message error to match code %d", discordErrCodeUnknownMessage)
	}
}

func TestClassifyDiscordAPIErrorIgnoresNonDiscordErrors(t *testing.T) {
	info := classifyDiscordAPIError(fmt.Errorf("plain failure"))
	if info.hasStatusCode || info.hasAPICode || info.hasRetryAfter {
		t.Fatalf("expected empty classifier info for non-discord error, got %+v", info)
	}
}
