package bot

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/models"
)

func TestInactiveActivityBootstrapScopesTimerExpiryWrite(t *testing.T) {
	b := &Bot{db: &database.Database{}}
	ctx := t.Context()
	now := normalizeTimestamp(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	b.cleanupNowFn = func() time.Time { return now }
	row := models.Channel{GuildID: "g", ChannelID: "target", Enabled: true, Option: CleanupModeTimer,
		Interval: 120, PolicyRevision: 23, ConfigGeneration: 8}
	b.getScopedTimerChannelConfigFn = func(readCtx context.Context, guildID, channelID string) (*models.Channel, error) {
		if readCtx != ctx || guildID != row.GuildID || channelID != row.ChannelID {
			t.Fatal("timer policy did not use the startup context and exact target")
		}
		return &row, nil
	}
	id := snowflakeID(now.Add(-time.Minute))
	b.fetchChannelMessagesPageFn = func(channelID, before string) ([]*discordMessage, error) {
		if channelID != row.ChannelID || before != "" {
			t.Fatal("unexpected timer history target or cursor")
		}
		return []*discordMessage{{ID: id}}, nil
	}
	writes := 0
	b.ensureTimerRecoveryExpiryFn = func(writeCtx context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
		writes++
		if writeCtx != ctx || expiry.MessageID != id || interval != row.Interval || scope.policyRevision != row.PolicyRevision ||
			scope.configGeneration != row.ConfigGeneration || expiry.ConfigGeneration != row.ConfigGeneration {
			t.Fatalf("wrong startup timer write: expiry=%+v interval=%d scope=%+v", expiry, interval, scope)
		}
		return true, nil
	}
	target := cleanupChannelTarget{GuildID: row.GuildID, ID: row.ChannelID}
	if err := b.scanTimerRecoveryMessages(ctx, target, &row, true, timerQueueRecoveryScope{}); err != nil || writes != 1 {
		t.Fatalf("scoped timer scan completed with %d writes, error %v", writes, err)
	}
}

func TestInactiveActivityBootstrapWakesRecoveryBeforeFirstRestoreReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
		fence := newInactiveActivityFence(2, 1)
		b.inactiveActivity = fence
		ctx := b.backgroundContext()
		at := normalizeTimestamp(time.Now())

		listStarted, releaseList := make(chan struct{}), make(chan struct{})
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			close(listStarted)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-releaseList:
			}
			return []*models.Channel{
				{GuildID: "g", ChannelID: "timer", Enabled: true, Option: CleanupModeTimer, Interval: 600},
				{GuildID: "g", ChannelID: "held", Enabled: true, Option: CleanupModeInactive, Interval: 600, PermissionSuspendedAt: &at},
				{GuildID: "g", ChannelID: "disarmed", Enabled: true, Option: CleanupModeInactive, Interval: 600},
				{GuildID: "g", ChannelID: "armed", Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &at},
				{GuildID: "g", ChannelID: "invalid", Enabled: true, Option: "invalid", Interval: 600},
				{GuildID: "g", ChannelID: "disabled", Option: CleanupModeTimer, Interval: 600},
				nil,
			}, nil
		}
		restoreStarted, releaseRestore := make(chan struct{}), make(chan struct{})
		b.launchTimerStartupRestoreFn = func(_, channelID string, _ time.Duration) {
			if channelID != "timer" {
				t.Errorf("unexpected timer restore for %q", channelID)
				return
			}
			close(restoreStarted)
			select {
			case <-releaseRestore:
			case <-ctx.Done():
			}
		}
		b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {}
		recoveryRead := make(chan string, 1)
		b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, channelID string) (*models.Channel, error) {
			recoveryRead <- channelID
			<-ctx.Done()
			return nil, ctx.Err()
		}

		loaded := make(chan error, 1)
		go func() { loaded <- b.loadPersistentData() }()
		<-listStarted
		credit := fence.admit("", "provisional", at, true)
		if credit == nil || fence.admit("", "overflow", at, true) != nil {
			t.Fatal("could not saturate the pre-ready admission bucket")
		}
		defer fence.settle(credit)
		b.signalInactiveActivityRecovery()
		synctest.Wait()
		select {
		case id := <-recoveryRead:
			t.Fatalf("recovery read %q before the enabled list returned", id)
		default:
		}

		close(releaseList)
		synctest.Wait()
		select {
		case <-restoreStarted:
		default:
			t.Fatal("first restore did not start")
		}
		select {
		case id := <-recoveryRead:
			if s := fence.snapshot(id); s.pending != 1 || !s.overflow.humanAt.Equal(at) || !s.overflow.repair {
				t.Fatalf("recovery did not claim inherited saturation for %q: %+v", id, s)
			}
		default:
			t.Fatal("recovery was not woken while the first restore remained blocked")
		}
		for _, id := range []string{"timer", "held", "disarmed", "armed"} {
			if s := fence.snapshot(id); !s.ready || !s.registered || !s.overflow.humanAt.Equal(at) || !s.overflow.repair {
				t.Errorf("%s did not inherit startup saturation: %+v", id, s)
			}
		}
		for _, id := range []string{"invalid", "disabled"} {
			if fence.snapshot(id).registered {
				t.Errorf("%s was registered", id)
			}
		}
		if fence.snapshot("provisional").pending != 1 {
			t.Fatal("registration discarded the outstanding provisional credit")
		}
		close(releaseRestore)
		if err := <-loaded; err != nil {
			t.Fatal(err)
		}
	})
}

func TestInactiveActivityBootstrapReloadAndRetryCannotRestoreRetiredRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		ctx := b.backgroundContext()
		fence := newInactiveActivityFence(1, 1)
		b.inactiveActivity = fence
		heldAt := normalizeTimestamp(time.Now())
		row := models.Channel{
			GuildID: "g", ChannelID: "retiring", Enabled: true, Option: CleanupModeInactive,
			Interval: 600, ConfigGeneration: 3, PolicyRevision: 7, PermissionSuspendedAt: &heldAt,
		}
		sibling := row
		sibling.ChannelID = "held-sibling"
		staleReadStarted, releaseStaleRead := make(chan struct{}), make(chan struct{})
		var reads, ttsLoads atomic.Int32
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			if reads.Add(1) == 1 {
				close(staleReadStarted)
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-releaseStaleRead:
				}
			}
			return []*models.Channel{&row, &sibling}, nil
		}
		b.loadPersistentTTSAccessDataFn = func() error {
			if ttsLoads.Add(1) == 1 {
				return errors.New("TTS startup temporarily unavailable")
			}
			return nil
		}
		retryWaiting, releaseRetry := make(chan struct{}), make(chan struct{})
		b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
			close(retryWaiting)
			select {
			case <-ctx.Done():
				return false
			case <-releaseRetry:
				return true
			}
		}
		var live atomic.Pointer[models.Channel]
		live.Store(&row)
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, _, channelID string) (*models.Channel, error) {
			if channelID != row.ChannelID {
				t.Errorf("unexpected cleanup policy read for %q", channelID)
				return nil, nil
			}
			return live.Load(), nil
		}
		b.removeInactivePolicyIfCurrentFn = func(_ context.Context, expected models.Channel) (bool, error) {
			if expected.ChannelID != row.ChannelID || expected.PolicyRevision != row.PolicyRevision {
				t.Errorf("retired a different policy: %+v", expected)
				return false, nil
			}
			return live.CompareAndSwap(&row, nil), nil
		}

		reloaded := make(chan error, 1)
		go func() { reloaded <- b.loadPersistentData() }()
		<-staleReadStarted
		retryDone := make(chan struct{})
		go func() {
			defer close(retryDone)
			b.runPersistentDataRecovery(ctx)
		}()
		<-retryWaiting
		survivor := fence.snapshot(sibling.ChannelID)
		if !survivor.clean() || !fence.snapshot(row.ChannelID).clean() {
			t.Fatal("initial startup did not register both held policies")
		}
		if removed, err := b.retireInactivePolicyWithLifetime(ctx, row); err != nil || !removed {
			t.Fatalf("retirement did not succeed: %t, %v", removed, err)
		}
		synctest.Wait()
		if fence.snapshot(row.ChannelID).cell != nil {
			t.Fatal("acknowledged retirement did not unlink the old lifetime")
		}

		close(releaseRetry)
		<-retryDone
		if fence.snapshot(row.ChannelID).cell != nil || !fence.recheck(survivor) {
			t.Fatal("persistent-data retry replayed startup registrations")
		}
		close(releaseStaleRead)
		if err := <-reloaded; err != nil {
			t.Fatal(err)
		}
		if fence.snapshot(row.ChannelID).cell != nil || !fence.recheck(survivor) {
			t.Fatal("overlapping stale reload replayed startup registrations")
		}
		if ttsLoads.Load() != 3 {
			t.Fatalf("TTS startup load count = %d, want 3", ttsLoads.Load())
		}
	})
}

type inactiveBootstrapChannelRuntime struct {
	recordingDiscordRuntime
	lookup func(context.Context, string) (*discordChannel, error)
}

func (r *inactiveBootstrapChannelRuntime) channelWithContext(ctx context.Context, channelID string) (*discordChannel, error) {
	return r.lookup(ctx, channelID)
}

func TestInactiveActivityBootstrapCanceledLookupDoesNotHandoffTerminalResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(1, 1)
		b.inactiveActivity = fence
		at := normalizeTimestamp(time.Now())
		row := models.Channel{
			GuildID: "g", ChannelID: "armed", Enabled: true, Option: CleanupModeInactive, Interval: 600,
			ConfigGeneration: 3, PolicyRevision: 7, LastActivity: &at,
		}
		fence.register(row.GuildID, row.ChannelID)
		fence.finishRegistration()
		b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
			return &row, nil
		}
		b.removeInactivePolicyIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
			t.Error("a canceled restore published an actionable terminal result")
			return false, nil
		}
		b.cleanupWaitFn = func(context.Context, time.Duration) bool { return false }
		ctx, cancel := context.WithCancel(b.backgroundContext())
		defer cancel()
		lookupStarted := make(chan struct{})
		b.runtime = &inactiveBootstrapChannelRuntime{lookup: func(lookupCtx context.Context, channelID string) (*discordChannel, error) {
			if lookupCtx != ctx || channelID != row.ChannelID {
				t.Errorf("lookup received the wrong restore context or channel: %q", channelID)
			}
			close(lookupStarted)
			select {
			case <-lookupCtx.Done():
			case <-b.backgroundContext().Done():
			}
			return nil, disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")
		}}
		done := make(chan struct{})
		go func() {
			defer close(done)
			b.runInactiveStartupRestoreSnapshot(ctx, row.GuildID, row.ChannelID, newInactiveStartupRestoreSnapshot(&row))
		}()
		synctest.Wait()
		select {
		case <-lookupStarted:
		default:
			t.Fatal("exact startup restore did not use the contextual channel adapter")
		}
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("canceling the restore did not release its channel lookup")
		}
		if s := fence.snapshot(row.ChannelID); s.recoveryBlock != nil || s.retired != nil {
			t.Fatalf("canceled restore changed retirement state: %+v", s)
		}
	})
}
