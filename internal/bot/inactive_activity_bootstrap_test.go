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

		rows := []*models.Channel{
			{GuildID: "g", ChannelID: "timer", Enabled: true, Option: CleanupModeTimer, Interval: 600},
			{GuildID: "g", ChannelID: "held", Enabled: true, Option: CleanupModeInactive, Interval: 600, PermissionSuspendedAt: &at},
			{GuildID: "g", ChannelID: "disarmed", Enabled: true, Option: CleanupModeInactive, Interval: 600},
			{GuildID: "g", ChannelID: "armed", Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &at},
			{GuildID: "unrelated", ChannelID: "other-armed", Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &at},
			{GuildID: "g", ChannelID: "invalid", Enabled: true, Option: "invalid", Interval: 600},
			{GuildID: "g", ChannelID: "disabled", Option: CleanupModeTimer, Interval: 600},
			nil,
		}
		listStarted, releaseList := make(chan struct{}), make(chan struct{})
		firstRead := true
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			if firstRead {
				firstRead = false
				return rows, nil
			}
			close(listStarted)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-releaseList:
				return rows, nil
			}
		}
		b.sessionOpenFn = func(context.Context) error { return nil }
		if err := b.Start(t.Context()); err != nil {
			t.Fatal(err)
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
		holder := fence.admit("g", "held-credit", at, true)
		if holder == nil || fence.admit("g", "overflow", at, true) != nil || !fence.settle(holder) {
			t.Fatal("could not saturate and retire the pre-ready guild's admission bucket")
		}
		credit := fence.admit("", "provisional", at, true)
		if credit == nil {
			t.Fatal("could not reserve a provisional credit before the list returned")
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
			if s := fence.snapshot(id); s.guildID != "g" || s.pending != 1 || !s.overflow.humanAt.Equal(at) || !s.overflow.repair {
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
		if s := fence.snapshot("other-armed"); !s.clean() {
			t.Fatalf("another guild inherited startup saturation: %+v", s)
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

func TestInactiveActivityBootstrapReadyRetriesWithoutReplayingSeed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
		fence := newInactiveActivityFence(1, 1)
		b.inactiveActivity = fence
		b.sessionOpenFn = func(context.Context) error { return nil }
		heldAt := normalizeTimestamp(time.Now())
		retiring := &models.Channel{
			GuildID: "g", ChannelID: "retiring", Enabled: true, Option: CleanupModeInactive,
			Interval: 600, PolicyRevision: 7, PermissionSuspendedAt: &heldAt,
		}
		old := &models.Channel{
			GuildID: "g", ChannelID: "surviving", Enabled: true, Option: CleanupModeInactive,
			Interval: 600, PolicyRevision: 8, PermissionSuspendedAt: &heldAt,
		}
		fresh := *old
		fresh.Interval, fresh.PolicyRevision, fresh.PermissionSuspendedAt = 1200, 9, nil
		unmanaged := &models.Channel{GuildID: "g", ChannelID: "unmanaged", Enabled: true, Option: CleanupModeTimer, Interval: 600}
		b.launchTimerStartupRestoreFn = func(_, channel string, _ time.Duration) {
			t.Errorf("READY scheduled timer recovery for unregistered channel %q", channel)
		}
		retryRead, releaseRetryRead := make(chan struct{}), make(chan struct{})
		var reads atomic.Int32
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			switch reads.Add(1) {
			case 1:
				return []*models.Channel{retiring, old}, nil
			case 2:
				return []*models.Channel{&fresh}, errors.New("READY inventory temporarily unavailable")
			case 3:
				// Recovery retries immediately, then backs off on its own failure.
				return nil, errors.New("recovery inventory temporarily unavailable")
			case 4:
				close(retryRead)
				select {
				case <-b.backgroundContext().Done():
					return nil, b.backgroundContext().Err()
				case <-releaseRetryRead:
					return []*models.Channel{retiring, &fresh, unmanaged}, nil
				}
			default:
				t.Error("unexpected cleanup inventory read")
				return nil, nil
			}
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
		restored := make(chan int, 1)
		b.launchInactiveStartupRestoreFn = func(_, channel string, interval int, _ *time.Time) {
			if !fence.snapshot(channel).ready || channel != fresh.ChannelID {
				t.Errorf("unexpected restore before ready or for the wrong channel: %s", channel)
			}
			restored <- interval
		}
		if err := b.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		seeded := fence.snapshot(old.ChannelID)
		if !seeded.registered || seeded.ready {
			t.Fatalf("startup did not seed the held policy without opening the fence: %+v", seeded)
		}
		b.runReadyBootstrap()
		synctest.Wait()
		select {
		case <-retryWaiting:
		default:
			t.Fatal("the recovery read failure did not enter backoff after the READY failure")
		}
		if fence.snapshot(old.ChannelID).ready || len(restored) != 0 {
			t.Fatal("the failed READY load opened the fence or restored a partial list")
		}

		close(releaseRetry)
		synctest.Wait()
		select {
		case <-retryRead:
		default:
			t.Fatal("the recovery did not re-read the inventory")
		}
		// Model a confirmed retirement draining its old cell after the read
		// captured a snapshot but before it can publish the READY transition.
		if !fence.unregister(retiring.GuildID, retiring.ChannelID) {
			t.Fatal("could not retire the seeded policy during the blocked read")
		}
		if s := fence.snapshot(old.ChannelID); s.ready {
			t.Fatalf("the fence opened before the retry inventory completed: %+v", s)
		}
		close(releaseRetryRead)
		synctest.Wait()
		if s := fence.snapshot(retiring.ChannelID); s.cell != nil {
			t.Fatalf("a stale READY snapshot re-registered the retired policy: %+v", s)
		}
		if s := fence.snapshot(unmanaged.ChannelID); s.cell != nil {
			t.Fatalf("READY adopted a policy with no seeded or managed registration: %+v", s)
		}
		if s := fence.snapshot(old.ChannelID); !s.ready || s.cell != seeded.cell || s.epoch != seeded.epoch {
			t.Fatalf("READY replayed an existing seeded registration: before=%+v after=%+v", seeded, s)
		}
		select {
		case interval := <-restored:
			if interval != fresh.Interval {
				t.Fatalf("restore interval = %d, want fresh interval %d", interval, fresh.Interval)
			}
		default:
			t.Fatal("recovery did not restore the fresh policy after marking the fence ready")
		}
	})
}

func TestInactiveActivityBootstrapGatewayReceiptCannotAdoptUnmanagedPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
		fence := newInactiveActivityFence(1, 1)
		b.inactiveActivity = fence
		b.sessionOpenFn = func(context.Context) error { return nil }
		b.listAllMusicChannelConfigsFn = func() ([]*models.MusicChannel, error) { return nil, nil }
		routed := recordInactiveGatewayRouting(b)
		at := normalizeTimestamp(time.Now())
		oldArm := at.Add(-time.Hour)
		seeded := &models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeInactive,
			Interval: 600, PolicyRevision: 7, ConfigGeneration: 3, PermissionSuspendedAt: &at}
		unmanaged := &models.Channel{GuildID: "322", ChannelID: "655", Enabled: true, Option: CleanupModeInactive,
			Interval: 600, PolicyRevision: 8, ConfigGeneration: 4, LastActivity: &oldArm}

		blockedRetry, releaseRetry := musicCapacityBarrier(t)
		defer releaseRetry()
		blockedHolder, releaseHolder := musicCapacityBarrier(t)
		defer releaseHolder()
		blockedLookup, releaseLookup := musicCapacityBarrier(t)
		defer releaseLookup()
		blockedPolicy, releasePolicy := musicCapacityBarrier(t)
		defer releasePolicy()
		var inventoryReads, holderReads, policyReads, lookups, cleanupRequests atomic.Int32
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			switch inventoryReads.Add(1) {
			case 1:
				return []*models.Channel{seeded}, nil
			case 2:
				return nil, errors.New("READY inventory temporarily unavailable")
			case 3:
				stale := *unmanaged // Outside writer added this after the startup seed.
				<-blockedRetry
				return []*models.Channel{seeded, &stale}, nil
			default:
				t.Error("unexpected additional inventory read")
				return nil, nil
			}
		}
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
			switch {
			case guild == seeded.GuildID && channel == seeded.ChannelID:
				holderReads.Add(1)
				<-blockedHolder
				return seeded, nil
			case guild == unmanaged.GuildID && channel == unmanaged.ChannelID:
				policyReads.Add(1)
				<-blockedPolicy
				return unmanaged, nil
			default:
				t.Errorf("unexpected cleanup policy read: %s:%s", guild, channel)
				return nil, nil
			}
		}
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			cleanupRequests.Add(1)
			return nil, nil
		}
		useInactiveGatewayChannelTransport(b, func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet && req.URL.Path == "/channels/655" {
				lookups.Add(1)
				<-blockedLookup
				return inactiveGatewayChannelResponse(http.StatusOK, `{"id":"655","guild_id":"322","type":0}`), nil
			}
			cleanupRequests.Add(1)
			return inactiveGatewayChannelResponse(http.StatusNotFound, `{}`), nil
		})
		post := inactiveGatewayTestDispatch(t, b)
		if err := b.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		b.runReadyBootstrap()
		synctest.Wait()
		if inventoryReads.Load() != 3 || fence.snapshot(seeded.ChannelID).ready || !fence.hasManagedPolicy(seeded.GuildID, seeded.ChannelID) {
			t.Fatal("READY retry did not block after seeding only the original policy")
		}

		holder := post(321, 654, 987, 111, true, "hold the only credit")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, holder)
		if holderReads.Load() != 1 || fence.snapshot(seeded.ChannelID).pending != 1 {
			t.Fatal("the managed gateway receipt did not saturate the fence")
		}
		human := post(322, 655, 988, 112, false, "https://youtu.be/overflow")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, human)
		requireInactiveGatewayRoutes(t, routed, []string{"url:322", "tts:322"})
		fence.mu.Lock()
		_, hasUnmanagedGuild := fence.guilds[unmanaged.GuildID]
		fence.mu.Unlock()
		if policyReads.Load() != 0 || fence.snapshot(unmanaged.ChannelID).cell != nil || hasUnmanagedGuild {
			t.Fatal("the refused human receipt left a credit or witness for the untouched guild")
		}
		releaseHolder()
		synctest.Wait()
		if s := fence.snapshot(seeded.ChannelID); s.pending != 0 || !s.exact.clean() || !s.overflow.clean() {
			t.Fatalf("the refused receipt affected the managed guild: %+v", s)
		}

		bot := post(0, 655, 989, 113, true, "third-party bot message")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, bot)
		provisional := fence.snapshot(unmanaged.ChannelID)
		if lookups.Load() != 1 || provisional.cell == nil || provisional.guildID != "" || provisional.registered || provisional.pending != 1 {
			t.Fatalf("guild-absent receipt did not hold a provisional credit: %+v", provisional)
		}
		releaseLookup()
		synctest.Wait()
		if s := fence.snapshot(unmanaged.ChannelID); policyReads.Load() != 1 || s.cell != provisional.cell || s.guildID != unmanaged.GuildID || s.registered || s.pending != 1 {
			t.Fatalf("exact guild resolution did not classify the original credit: %+v", s)
		}
		releasePolicy()
		synctest.Wait()
		requireInactiveGatewayQueueIdle(t, b)
		if s := fence.snapshot(unmanaged.ChannelID); policyReads.Load() != 1 || s.cell != nil {
			t.Errorf("the classified and settled receipt adopted an unmanaged policy: %+v", s)
		}

		releaseRetry()
		synctest.Wait()
		requireInactiveGatewayRoutes(t, routed, nil)
		if !fence.snapshot(seeded.ChannelID).clean() || fence.snapshot(unmanaged.ChannelID).cell != nil ||
			b.currentCleanupTask(unmanaged.GuildID+":"+unmanaged.ChannelID) != nil || policyReads.Load() != 1 || lookups.Load() != 1 || cleanupRequests.Load() != 0 {
			t.Fatalf("stale READY retry authorized cleanup of the unmanaged arm: policy reads=%d, lookups=%d, cleanup requests=%d",
				policyReads.Load(), lookups.Load(), cleanupRequests.Load())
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
