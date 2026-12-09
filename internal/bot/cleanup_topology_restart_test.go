package bot

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgohandlers "github.com/disgoorg/disgo/bot/handlers"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgoflake "github.com/disgoorg/snowflake/v2"

	"poolbot/internal/database"
	"poolbot/internal/models"
)

func TestDisgoCleanupTopologyReplaysUncommittedGuildLeaveBeforeReady(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	synctest.Test(t, func(t *testing.T) {
		const guildID, channelID = "321", "111"
		const key = guildID + ":" + channelID
		scope := cleanupTopologyScope{guildID: guildID}
		now := time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC)

		// These rows and the version-zero fence simulate PostgreSQL state shared
		// across processes. The removal receipt itself is a real journal file.
		policy := enabledTimerConfig(guildID, channelID)
		dueAt := now.Add(-time.Second)
		createdAt := dueAt.Add(-time.Duration(policy.Interval) * time.Second)
		expiry := &models.MessageExpiry{
			ID: 1, GuildID: guildID, ChannelID: channelID, MessageID: snowflakeID(createdAt),
			Source: models.MessageExpirySourceUserMessage, CreatedAt: createdAt,
			ExpiresAt: dueAt, AvailableAt: dueAt,
			ConfigGeneration: policy.ConfigGeneration, State: models.MessageExpiryStatePending,
		}
		version, active := database.CleanupTopologyVersion{}, true
		bind := func(b *Bot) *disgobot.Client {
			client := &disgobot.Client{Caches: disgocache.New()}
			client.EventManager = disgobot.NewEventManager(client, disgobot.WithGatewayHandlers(disgohandlers.GetGatewayHandlers()))
			bindDisgoBotHandlers(client, b)
			return client
		}
		requireReached := func(ch <-chan struct{}, phase string) {
			t.Helper()
			select {
			case <-ch:
			default:
				t.Fatalf("did not reach %s", phase)
			}
		}

		first := newTestBot()
		firstJournal := openTestCleanupTopologyJournal(t, dir)
		first.cleanupTopology.journal = firstJournal
		defer first.Stop()
		prior := requireOpenCleanupTopology(t, first, key)
		firstRetire, firstRollback, leaveReturned := make(chan struct{}), make(chan struct{}), make(chan struct{})
		first.cleanupTopology.storeOverride = cleanupTopologyTestStore{
			retire: func(ctx context.Context, got cleanupTopologyScope, current func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
				if got != scope || !current() {
					t.Errorf("first retirement: scope=%+v, want current %+v", got, scope)
				}
				close(firstRetire)
				<-ctx.Done() // Stop the process without letting retirement commit.
				close(firstRollback)
				return false, nil, ctx.Err()
			},
			activate: func(id string) { t.Errorf("unexpected activation before restart for %s", id) },
		}
		firstClient := bind(first)
		go func() {
			leave := disgogateway.EventGuildDelete{UnavailableGuild: disgodiscord.UnavailableGuild{ID: 321}}
			firstClient.EventManager.HandleGatewayEvent(cleanupTopologyTestGateway{}, disgogateway.EventTypeGuildDelete, 1, leave)
			close(leaveReturned)
		}()
		synctest.Wait()
		requireReached(firstRetire, "first retirement before commit")
		requireReached(leaveReturned, "typed leave callback return while retirement is blocked")
		if _, open := first.captureCleanupTopology(key); open {
			t.Fatal("old scope stayed open after the leave callback")
		}
		entries, err := firstJournal.pending()
		if err != nil || len(entries) != 1 || entries[0].scope != scope {
			t.Fatalf("journal after leave: entries=%+v, err=%v; want the guild removal", entries, err)
		}
		first.Stop()
		requireReached(firstRollback, "first process cancellation before commit")
		if _, err := firstJournal.pending(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("journal held open after shutdown: %v", err)
		}

		restarted := newTestBot() // Do not carry over the first process's inbox or listeners.
		journal := openTestCleanupTopologyJournal(t, dir)
		restarted.cleanupTopology.journal = journal
		defer restarted.Stop()
		requireCleanupTopologyJournalPending(t, journal, entries[0])
		restarted.cleanupTopology.inbox.seedGuilds([]string{guildID})
		replayRetire, commitRetirement := make(chan struct{}), make(chan struct{})
		activationStarted, commitActivation := make(chan struct{}), make(chan struct{})
		store := cleanupTopologyTestStore{
			read: func(cleanupTopologyScope) (database.CleanupTopologyVersion, bool, error) {
				return version, active, nil
			},
			retire: func(ctx context.Context, got cleanupTopologyScope, current func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
				if got != scope || !current() || !active || version != (database.CleanupTopologyVersion{}) || policy == nil || expiry == nil {
					t.Errorf("replay did not target the active old scope and its rows: scope=%+v, version=%+v, active=%t, policy=%+v, expiry=%+v", got, version, active, policy, expiry)
					return false, nil, nil
				}
				close(replayRetire)
				select {
				case <-ctx.Done():
					return false, nil, ctx.Err()
				case <-commitRetirement:
				}
				if !current() {
					return false, nil, nil
				}
				deleted := database.CleanupTopologyDeletedPolicy{GuildID: guildID, ChannelID: channelID, PolicyRevision: policy.PolicyRevision}
				policy, expiry, active = nil, nil, false // Fake atomic retirement commit.
				version.Guild++
				return true, []database.CleanupTopologyDeletedPolicy{deleted}, nil
			},
			activate: func(id string) {
				if id != guildID {
					t.Errorf("activated guild %q, want %q", id, guildID)
				}
				close(activationStarted)
				select {
				case <-restarted.backgroundContext().Done():
					return
				case <-commitActivation:
				}
				active = true
				version.Guild++
			},
		}
		restarted.cleanupTopology.storeOverride = store
		restarted.getAllEnabledChannelsFn = func() ([]*models.Channel, error) { return []*models.Channel{policy}, nil }
		restarted.launchTimerStartupRestoreFn = func(string, string, time.Duration) {
			t.Error("READY tried to restore the old persisted timer policy")
		}

		// Let the real READY bootstrap start the real expiry worker. Its storage
		// hooks offer the surviving due row and would authorize its valid lease.
		wireNoopExpiryWorkerProcessingHooks(restarted)
		claimed := false
		expiryProcessed := make(chan struct{})
		restarted.cleanupNowFn = func() time.Time { return now }
		restarted.nextPendingMessageExpiryDueAtFn = func(ctx context.Context) (*time.Time, error) {
			if claimed {
				close(expiryProcessed) // A second poll means the first batch was processed.
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &dueAt, nil
		}
		restarted.claimDueMessageExpiriesFn = func(_ context.Context, workerID string) ([]*models.MessageExpiry, error) {
			claimed = true
			row := *expiry
			lease, leaseUntil := "old-row-lease", now.Add(time.Minute)
			row.State, row.Attempts = models.MessageExpiryStateLeased, 1
			row.WorkerID, row.LeaseToken, row.LeaseUntil = &workerID, &lease, &leaseUntil
			return []*models.MessageExpiry{&row}, nil
		}
		restarted.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) { return 0, nil }
		var policyReads, authorizations, dispatches int
		restarted.getChannelConfigFn = func(string, string) (*models.Channel, error) {
			policyReads++
			return policy, nil
		}
		restarted.authorizeClaimedMessageExpiriesForDeleteFn = func(_ context.Context, rows []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
			authorizations++
			return rows, nil
		}
		restarted.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
			t.Error("expiry worker tried to remove the old row before retirement")
			return 0, nil
		}
		restarted.deleteSingleMessageFn = func(string, string) error {
			dispatches++
			return nil
		}

		if err := restarted.replayCleanupTopologyJournal(store); err != nil {
			t.Fatalf("replay journal: %v", err)
		}
		synctest.Wait()
		requireReached(replayRetire, "replayed retirement before READY")
		var ready disgogateway.EventReady
		if err := json.Unmarshal([]byte(`{"user":{"id":"999","username":"poolbot"},"guilds":[{"id":"321","unavailable":true}]}`), &ready); err != nil {
			t.Fatal(err)
		}
		restartedClient := bind(restarted)
		readyReturned := make(chan struct{})
		go func() {
			restartedClient.EventManager.HandleGatewayEvent(cleanupTopologyTestGateway{}, disgogateway.EventTypeReady, 1, ready)
			close(readyReturned)
		}()
		synctest.Wait()
		requireReached(readyReturned, "typed READY callback return while replay is blocked")
		requireReached(expiryProcessed, "expiry worker processing the surviving due row while replay is blocked")
		select {
		case <-activationStarted:
			t.Fatal("READY activation overtook the replayed retirement")
		default:
		}
		if _, open := restarted.captureCleanupTopology(key); open {
			t.Fatal("complete READY reopened the old scope while replay was blocked")
		}
		if policyReads != 0 || authorizations != 0 || dispatches != 0 {
			t.Fatalf("old expiry reached policy/authorization/dispatch: reads=%d authorizations=%d dispatches=%d", policyReads, authorizations, dispatches)
		}
		requireCleanupTopologyJournalPending(t, journal, entries[0])

		close(commitRetirement)
		synctest.Wait()
		requireReached(activationStarted, "activation after replayed retirement commit")
		if policy != nil || expiry != nil || active || version.Guild != 1 {
			t.Fatal("activation reached storage before retirement removed the old policy and expiry")
		}
		requireCleanupTopologyJournalPending(t, journal)
		if _, open := restarted.captureCleanupTopology(key); open {
			t.Fatal("scope reopened before activation committed")
		}

		close(commitActivation)
		synctest.Wait()
		fresh := requireOpenCleanupTopology(t, restarted, key)
		if fresh == prior || !active || version.Guild != 2 {
			t.Fatalf("activation did not open a fresh scope: prior=%+v fresh=%+v active=%t version=%+v", prior, fresh, active, version)
		}
	})
}

func TestCleanupTopologyStopReleasesJournalAfterGatewayStartupFailure(t *testing.T) {
	b := newTestBot()
	journal := openTestCleanupTopologyJournal(t, filepath.Join(t.TempDir(), "topology"))
	b.cleanupTopology.journal = journal
	startupErr := errors.New("gateway unavailable")
	b.sessionOpenFn = func(context.Context) error { return startupErr }
	defer b.Stop()
	if err := b.Start(t.Context()); !errors.Is(err, startupErr) {
		t.Fatalf("Start = %v, want gateway error %v", err, startupErr)
	}
	requireCleanupTopologyJournalPending(t, journal)
	b.Stop()
	if b.ShutdownError() != nil {
		t.Fatalf("Stop after startup failure: %v", b.ShutdownError())
	}
	if _, err := journal.pending(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("journal held open after failed startup and Stop: %v", err)
	}
}

func TestCleanupTopologyRecordsRemovalWhileGatewayShutdownIsBlocked(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		b.cleanupTopology.journal = openTestCleanupTopologyJournal(t, dir)
		b.cleanupTopology.storeOverride = cleanupTopologyTestStore{
			retire: func(context.Context, cleanupTopologyScope, func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
				t.Error("retirement SQL ran after lifecycle cancellation")
				return false, nil, context.Canceled
			},
		}
		client := &disgobot.Client{Caches: disgocache.New()}
		client.EventManager = disgobot.NewEventManager(client, disgobot.WithGatewayHandlers(disgohandlers.GetGatewayHandlers()))
		bindDisgoBotHandlers(client, b)
		leave := func(guild disgoflake.ID) {
			event := disgogateway.EventGuildDelete{UnavailableGuild: disgodiscord.UnavailableGuild{ID: guild}}
			client.EventManager.HandleGatewayEvent(cleanupTopologyTestGateway{}, disgogateway.EventTypeGuildDelete, 1, event)
		}
		closing, finish, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
		b.sessionCloseFn = func() error {
			close(closing)
			<-finish
			return nil
		}
		go func() {
			b.Stop()
			close(stopped)
		}()
		defer func() {
			close(finish)
			<-stopped
			// The SDK may attempt late dispatch; it must not become a new
			// PoolBot callback after the application boundary is sealed.
			leave(323)
			journal := openTestCleanupTopologyJournal(t, dir)
			entries, err := journal.pending()
			if err != nil || len(entries) != 2 || entries[0].scope.guildID != "321" || entries[1].scope.guildID != "322" {
				t.Errorf("journal after shutdown = %v, %v; want pending removals for 321 and 322 only", entries, err)
			}
		}()
		<-closing
		if b.backgroundContext().Err() == nil {
			t.Fatal("gateway is closing before application workers are canceled")
		}
		leave(321)
		parked := dir + ".moved"
		if err := os.Rename(dir, parked); err != nil {
			t.Fatal(err)
		}
		leave(322)
		entries, err := b.cleanupTopology.journal.pending()
		restoreErr := os.Rename(parked, dir)
		if err != nil || restoreErr != nil || len(entries) != 2 || entries[0].scope.guildID != "321" || entries[1].scope.guildID != "322" {
			t.Fatalf("journal before shutdown drain = %v, %v; restore=%v; want both 321 and 322 persisted", entries, err, restoreErr)
		}
	})
}

func TestCleanupTopologyShutdownWaitsForAdmittedWriteAndRetriesIt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		state := &b.cleanupTopology
		state.journal = openTestCleanupTopologyJournal(t, dir)
		entry, err := newCleanupTopologyJournalEntry(cleanupTopologyScope{guildID: "321"})
		if err != nil {
			t.Fatal(err)
		}
		// An inert collision fails the exact write without moving the pinned
		// directory. Clear the fixture before letting the callback finish.
		marker := filepath.Join(dir, entry.name)
		if err := os.WriteFile(marker, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		// Pause the callback after handoff by the actual listener boundary.
		handed, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		wrote, returnFromCallback := make(chan error, 1), make(chan struct{})
		callback := primaryTopologyCallback(state, func(*disgoevents.GuildLeave) {
			close(handed)
			<-resume
			wrote <- state.journal.record(entry)
			<-returnFromCallback
		})
		go func() {
			callback(&disgoevents.GuildLeave{})
			close(done)
		}()
		<-handed
		stopped := make(chan struct{})
		go func() {
			b.Stop()
			close(stopped)
		}()
		synctest.Wait()
		returnedEarly := false
		select {
		case <-stopped:
			returnedEarly = true
		default:
		}
		close(resume)
		writeErr := <-wrote
		removeErr := os.Remove(marker)
		close(returnFromCallback)
		<-done
		<-stopped
		if returnedEarly || writeErr == nil || removeErr != nil || b.ShutdownError() != nil {
			t.Fatalf("admitted write was not drained: early=%t write=%v remove=%v shutdown=%v", returnedEarly, writeErr, removeErr, b.ShutdownError())
		}
		if _, err := state.journal.pending(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("journal held open after admitted write drained: %v", err)
		}
		requireCleanupTopologyJournalPending(t, openTestCleanupTopologyJournal(t, dir), entry)
	})
}

func TestCleanupTopologyShutdownReportsUndrainedWrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		state := &b.cleanupTopology
		state.journal = openTestCleanupTopologyJournal(t, dir)
		if !state.beginTopologyDispatch() {
			t.Fatal("unexpectedly sealed before shutdown")
		}
		b.Stop()
		if !errors.Is(b.ShutdownError(), context.DeadlineExceeded) {
			state.endTopologyDispatch()
			t.Fatalf("Stop reported %v for a write still in progress at the deadline", b.ShutdownError())
		}
		entry, err := newCleanupTopologyJournalEntry(cleanupTopologyScope{guildID: "321"})
		if err == nil {
			err = state.journal.record(entry)
		}
		state.endTopologyDispatch()
		if err != nil {
			t.Fatalf("shutdown interrupted already admitted write: %v", err)
		}
		synctest.Wait()
		if _, err := state.journal.pending(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("journal held open after timed-out dispatch completed: %v", err)
		}
		requireCleanupTopologyJournalPending(t, openTestCleanupTopologyJournal(t, dir), entry)
	})
}

func TestCleanupTopologyShutdownLetsLateWorkerReleaseJournal(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		journal := openTestCleanupTopologyJournal(t, dir)
		b.cleanupTopology.journal = journal
		started, finish := make(chan struct{}), make(chan struct{})
		journalErr := make(chan error, 1)
		if !b.goBackground("topology_owner", func() {
			close(started)
			<-finish
			_, err := journal.pending()
			journalErr <- err
		}) {
			t.Fatal("background work refused before shutdown")
		}
		<-started
		b.Stop()
		close(finish)
		if err := <-journalErr; err != nil {
			t.Fatalf("shutdown closed the journal while the background owner could still use it: %v", err)
		}
		synctest.Wait()
		if b.ShutdownError() != nil {
			t.Fatalf("late worker turned a successful journal drain into a failure: %v", b.ShutdownError())
		}
		if _, err := journal.pending(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("journal held open after the background owner finished: %v", err)
		}
	})
}

func TestCleanupTopologyRetriesFailedJournalWriteBeforeRetirement(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	synctest.Test(t, func(t *testing.T) {
		const guild = "321"
		b := newTestBot()
		defer b.Stop()
		journal := openTestCleanupTopologyJournal(t, dir)
		b.cleanupTopology.journal = journal
		var retired, activated atomic.Int32
		b.cleanupTopology.storeOverride = cleanupTopologyTestStore{
			retire: func(_ context.Context, scope cleanupTopologyScope, _ func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
				retired.Add(1)
				entries, err := journal.pending()
				if err != nil || len(entries) != 1 || entries[0].scope != scope {
					t.Errorf("retirement without an exact recorded marker: %v, %v", entries, err)
				}
				return true, nil, nil
			},
			activate: func(string) { activated.Add(1) },
		}
		// Hand off a fenced receipt whose exact marker is temporarily blocked
		// by an inert filesystem entry. Neither retirement nor the successor
		// activation may overtake the failed record.
		scope := cleanupTopologyScope{guildID: guild}
		entry, err := newCleanupTopologyJournalEntry(scope)
		if err != nil {
			t.Fatal(err)
		}
		marker := filepath.Join(dir, entry.name)
		if err := os.WriteFile(marker, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		receipt := b.publishCleanupTopologyReceipt(scope, true, true, entry)
		if receipt == nil {
			t.Fatal("failed to fence removal receipt")
		}
		if err := journal.record(entry); err == nil {
			t.Fatal("record accepted the marker collision")
		}
		b.cleanupTopology.inbox.finishJournalAttempt(receipt, true)
		b.wakeCleanupTopology(b.cleanupTopology.storeOverride)
		b.observeCleanupTopology(guild, "", false)
		synctest.Wait()
		if _, open := b.captureCleanupTopology(guild + ":111"); open || retired.Load() != 0 || activated.Load() != 0 {
			t.Fatalf("failed journal opened the scope or allowed SQL: open=%t retire=%d activate=%d", open, retired.Load(), activated.Load())
		}
		select {
		case err := <-b.FatalErrors():
			t.Fatalf("failed journal triggered restart with a volatile receipt: %v", err)
		default:
		}
		if err := os.Remove(marker); err != nil {
			t.Fatal(err)
		}
		time.Sleep(maxTimerRetryDelay)
		synctest.Wait()
		if _, open := b.captureCleanupTopology(guild + ":111"); !open || retired.Load() != 1 || activated.Load() != 1 {
			t.Fatalf("journal recovery did not retire then activate: open=%t retire=%d activate=%d", open, retired.Load(), activated.Load())
		}
		requireCleanupTopologyJournalPending(t, journal)
	})
}
