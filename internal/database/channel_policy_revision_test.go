package database

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestCanceledCleanupConfigWriteDoesNotReplaceLockedPolicy(t *testing.T) {
	for _, mode := range []string{"inactive", "timer"} {
		t.Run(mode, func(t *testing.T) {
			db := newTestDatabase(t)
			const guildID, channelID = "guild-1", "channel-1"
			original := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "inactive", Interval: 600}
			if err := db.ReplaceChannelConfig(t.Context(), original, time.Now(), CleanupTopologyVersion{}); err != nil {
				t.Fatal(err)
			}
			before, err := db.GetChannelConfig(guildID, channelID)
			if err != nil || before == nil {
				t.Fatalf("read original policy: %+v, %v", before, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			holder, err := db.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = holder.Rollback() }()
			if _, err := holder.ExecContext(ctx, `SELECT 1 FROM channels WHERE guild_id = $1 AND channel_id = $2 FOR UPDATE`, guildID, channelID); err != nil {
				t.Fatal(err)
			}
			var holderPID int
			if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
				t.Fatal(err)
			}
			writeCtx, cancelWrite := context.WithCancel(ctx)
			defer cancelWrite()
			done := make(chan error, 1)
			go func() {
				config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: mode, Interval: 300}
				if mode == "timer" {
					done <- db.ReplaceTimerConfigAndRequeueMessageExpiries(writeCtx, config, CleanupTopologyVersion{})
					return
				}
				done <- db.ReplaceChannelConfig(writeCtx, config, time.Now(), CleanupTopologyVersion{})
			}()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			var writerPID int
			for {
				if err := db.db.QueryRowContext(ctx, `
					SELECT COALESCE((SELECT pid FROM pg_stat_activity
					WHERE datname = current_database() AND query LIKE '%INSERT INTO channels%'
					AND $1 = ANY(pg_blocking_pids(pid)) LIMIT 1), 0)
				`, holderPID).Scan(&writerPID); err != nil {
					t.Fatal(err)
				}
				if writerPID != 0 {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("write returned before waiting on the held row: %v", err)
				case <-ctx.Done():
					t.Fatal("write never waited on the held row")
				case <-ticker.C:
				}
			}
			cancelWrite()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("blocked write returned %v, want context cancellation", err)
				}
			case <-ctx.Done():
				t.Fatal("canceled write did not return while the row remained locked")
			}
			if err := holder.Rollback(); err != nil {
				t.Fatal(err)
			}
			for {
				var unfinished bool
				if err := db.db.QueryRowContext(ctx, `
					SELECT EXISTS (SELECT 1 FROM pg_stat_activity
					WHERE pid = $1 AND datname = current_database() AND state IS DISTINCT FROM 'idle')
				`, writerPID).Scan(&unfinished); err != nil {
					t.Fatal(err)
				}
				if !unfinished {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("canceled writer backend %d did not settle: %v", writerPID, ctx.Err())
				case <-ticker.C:
				}
			}
			after, err := db.GetChannelConfig(guildID, channelID)
			if err != nil || after == nil || after.PolicyRevision != before.PolicyRevision || after.ConfigGeneration != before.ConfigGeneration || after.Option != before.Option || after.Interval != before.Interval {
				t.Fatalf("canceled write changed policy: before=%+v after=%+v err=%v", before, after, err)
			}
		})
	}
}

func TestPostgresCleanupConfigReplacementFencesPreviousGuildLifetime(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	const guildID, channelID = "guild-1", "channel-1"
	configureTimer := func(version CleanupTopologyVersion) *models.Channel {
		t.Helper()
		config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "timer", Interval: 600}
		if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, config, version); err != nil {
			t.Fatalf("configure timer policy: %v", err)
		}
		return mustReadCleanupPolicy(t, db, guildID, channelID)
	}

	oldTopology := CleanupTopologyVersion{}
	original := configureTimer(oldTopology)
	seedDueMessageExpiry(t, db.DB(), "old-expiry")
	current := func() bool { return true }
	if retired, _, err := db.RetireCleanupTopology(ctx, guildID, "", oldTopology, current); err != nil || !retired {
		t.Fatalf("retire guild = %t, %v; want true, nil", retired, err)
	}
	assertCleanupTopologyRows(t, db, guildID, channelID, [3]int{})
	if activated, err := db.ActivateCleanupTopologyGuild(ctx, guildID, current); err != nil || !activated {
		t.Fatalf("activate guild = %t, %v; want true, nil", activated, err)
	}

	freshTopology := CleanupTopologyVersion{Guild: 2}
	assertCleanupTopology(t, db, guildID, channelID, freshTopology, true)
	successor := configureTimer(freshTopology)
	if successor.ConfigGeneration != original.ConfigGeneration || successor.PolicyRevision == original.PolicyRevision {
		t.Fatalf("successor must reuse the work generation, not the policy revision: original=%+v successor=%+v", original, successor)
	}
	const messageID = "successor-expiry"
	seedDueMessageExpiry(t, db.DB(), messageID)
	expiry := queryMessageExpiryByMessageID(t, db.DB(), messageID)
	if expiry == nil || expiry.ConfigGeneration != successor.ConfigGeneration {
		t.Fatalf("expiry does not belong to successor policy: %+v", expiry)
	}

	now := queryDatabaseClock(t, db.DB())
	for _, mode := range []string{"inactive", "timer", "off"} {
		t.Run(mode, func(t *testing.T) {
			generation := original.ConfigGeneration
			config := &models.ChannelConfig{
				GuildID: guildID, ChannelID: channelID, Enabled: true, Option: mode, Interval: 300,
				ConfigGeneration: &generation,
			}
			var err error
			if mode == "timer" {
				err = db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, config, oldTopology)
			} else {
				err = db.ReplaceChannelConfig(ctx, config, now, oldTopology)
			}
			if !errors.Is(err, ErrCleanupTopologyChanged) {
				t.Fatalf("stale replacement = %v, want ErrCleanupTopologyChanged", err)
			}
			if config.ConfigGeneration != &generation || generation != original.ConfigGeneration {
				t.Fatalf("stale replacement changed generation output: %+v", config)
			}
			if got := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(got, successor) {
				t.Fatalf("stale replacement changed successor policy: got %+v, want %+v", got, successor)
			}
			if got := queryMessageExpiryByMessageID(t, db.DB(), messageID); !reflect.DeepEqual(got, expiry) {
				t.Fatalf("stale replacement changed successor expiry: got %+v, want %+v", got, expiry)
			}
		})
	}

	config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "timer", Interval: 300}
	if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, config, freshTopology); err != nil {
		t.Fatalf("current timer replacement: %v", err)
	}
	wantGeneration := successor.ConfigGeneration + 1
	if got := mustReadCleanupPolicy(t, db, guildID, channelID); got.ID != successor.ID || got.ConfigGeneration != wantGeneration ||
		got.PolicyRevision == successor.PolicyRevision || got.Interval != config.Interval ||
		config.ConfigGeneration == nil || *config.ConfigGeneration != wantGeneration {
		t.Fatalf("current replacement did not update the successor: policy=%+v config=%+v", got, config)
	}
	wantExpiry := expiry.CreatedAt.Add(time.Duration(config.Interval) * time.Second)
	if got := queryMessageExpiryByMessageID(t, db.DB(), messageID); got == nil || got.ID != expiry.ID ||
		got.ConfigGeneration != wantGeneration || !got.ExpiresAt.Equal(wantExpiry) || !got.AvailableAt.Equal(wantExpiry) {
		t.Fatalf("current replacement did not requeue the successor expiry for %v: %+v", wantExpiry, got)
	}
}

func TestPostgresCleanupConfigReplacementRejectsChannelTombstone(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	const guildID, channelID = "guild-1", "channel-1"
	seedDueMessageExpiry(t, db.DB(), "retired-expiry")
	if retired, _, err := db.RetireCleanupTopology(ctx, guildID, channelID, CleanupTopologyVersion{}, func() bool { return true }); err != nil || !retired {
		t.Fatalf("retire channel = %t, %v; want true, nil", retired, err)
	}
	// Even an exact version match cannot authorize writes to the retired channel.
	tombstone := CleanupTopologyVersion{Channel: 1}
	assertCleanupTopology(t, db, guildID, channelID, tombstone, false)
	now := queryDatabaseClock(t, db.DB())
	for _, mode := range []string{"inactive", "timer", "off"} {
		t.Run(mode, func(t *testing.T) {
			config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: mode, Interval: 300}
			var err error
			if mode == "timer" {
				err = db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, config, tombstone)
			} else {
				err = db.ReplaceChannelConfig(ctx, config, now, tombstone)
			}
			if !errors.Is(err, ErrCleanupTopologyChanged) {
				t.Fatalf("replacement on tombstoned channel = %v, want ErrCleanupTopologyChanged", err)
			}
			if config.ConfigGeneration != nil {
				t.Fatalf("rejected replacement set generation output: %+v", config)
			}
			assertCleanupTopologyRows(t, db, guildID, channelID, [3]int{})
		})
	}
}

func TestChannelPolicyRevisionChangesOnlyOnReconfiguration(t *testing.T) {
	t.Parallel()
	const guildID, channelID = "guild-1", "channel-1"
	db := newTestDatabase(t)
	configuredAt := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	activityAt := configuredAt.Add(time.Minute)

	current := func() *models.Channel {
		t.Helper()

		config, err := db.GetChannelConfig(guildID, channelID)
		if err != nil || config == nil {
			t.Fatalf("GetChannelConfig returned %+v, %v", config, err)
		}
		return config
	}
	replaceInactive := func(interval int) {
		t.Helper()

		config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "inactive", Interval: interval}
		if err := db.ReplaceChannelConfig(t.Context(), config, configuredAt, CleanupTopologyVersion{}); err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}
	}

	replaceInactive(300)
	configured := current()
	if configured.PolicyRevision == 0 {
		t.Fatal("expected a configured channel to carry a policy revision")
	}
	seenRevisions := []int64{configured.PolicyRevision}

	advanced, err := db.AdvanceInactiveActivity(t.Context(), *configured, activityAt, false)
	if err != nil || advanced == nil {
		t.Fatalf("AdvanceInactiveActivity returned %+v, %v", advanced, err)
	}
	afterActivity := current()
	if !reflect.DeepEqual(advanced, afterActivity) {
		t.Fatalf("returned activity row = %+v, want persisted row %+v", advanced, afterActivity)
	}
	if afterActivity.ConfigGeneration != configured.ConfigGeneration+1 {
		t.Fatalf("config generation after activity = %d, want %d", afterActivity.ConfigGeneration, configured.ConfigGeneration+1)
	}
	if afterActivity.PolicyRevision != configured.PolicyRevision {
		t.Fatalf("policy revision after an activity update = %d, want it kept at %d", afterActivity.PolicyRevision, configured.PolicyRevision)
	}

	if afterActivity.LastActivity == nil || !afterActivity.LastActivity.Equal(activityAt) {
		t.Fatalf("last activity after activity update = %v, want %v", afterActivity.LastActivity, activityAt)
	}
	if cleared, err := db.ClearInactiveActivityIfCurrent(t.Context(), *afterActivity); err != nil || !cleared {
		t.Fatalf("ClearInactiveActivityIfCurrent returned %v, %v", cleared, err)
	}
	afterPurge := current()
	if afterPurge.LastActivity != nil {
		t.Fatalf("last activity after clearing = %v, want nil", afterPurge.LastActivity)
	}
	if afterPurge.PolicyRevision != configured.PolicyRevision {
		t.Fatalf("policy revision after clearing last activity = %d, want it kept at %d", afterPurge.PolicyRevision, configured.PolicyRevision)
	}

	reconfigurations := []struct {
		name        string
		reconfigure func()
	}{
		{name: "the same inactive interval is configured again", reconfigure: func() { replaceInactive(300) }},
		{name: "the inactive interval changes", reconfigure: func() { replaceInactive(600) }},
		{name: "a timer config replaces it", reconfigure: func() {
			config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "timer", Interval: 300}
			if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), config, CleanupTopologyVersion{}); err != nil {
				t.Fatalf("ReplaceTimerConfigAndRequeueMessageExpiries returned error: %v", err)
			}
		}},
		{name: "it is removed and configured again", reconfigure: func() {
			timer := current()
			if removed, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t.Context(), guildID, channelID, timer.Interval, timer.ConfigGeneration, timer.PolicyRevision); err != nil || !removed {
				t.Fatalf("retire timer policy before recreating channel: removed=%t, err=%v", removed, err)
			}
			replaceInactive(300)
		}},
	}
	for _, reconfiguration := range reconfigurations {
		reconfiguration.reconfigure()

		revision := current().PolicyRevision
		if slices.Contains(seenRevisions, revision) {
			t.Fatalf("policy revision after %s = %d, want one not used before (%v)", reconfiguration.name, revision, seenRevisions)
		}
		seenRevisions = append(seenRevisions, revision)
	}

	enabled, err := db.GetAllEnabledChannels(t.Context())
	if err != nil || len(enabled) != 1 {
		t.Fatalf("GetAllEnabledChannels returned %+v, %v", enabled, err)
	}
	if want := seenRevisions[len(seenRevisions)-1]; enabled[0].PolicyRevision != want {
		t.Fatalf("policy revision from GetAllEnabledChannels = %d, want %d", enabled[0].PolicyRevision, want)
	}
}

func TestScopedTimerRecoveryRejectsRecreatedPolicyWithSameGeneration(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	const guildID, channelID = "guild-1", "channel-1"
	config := models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "timer", Interval: 600}
	configure := func() {
		t.Helper()
		if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, &config, CleanupTopologyVersion{}); err != nil {
			t.Fatalf("configure timer policy: %v", err)
		}
	}

	configure()
	configured := mustReadCleanupPolicy(t, db, guildID, channelID)
	now := queryDatabaseClock(t, db.DB())
	suspended := mustSuspendCleanupPolicy(t, db, configured, now)
	resumed, err := db.ReactivateCleanupPermissionSuspension(ctx, guildID, channelID, suspended.PolicyRevision, now)
	if err != nil || resumed == nil {
		t.Fatalf("resume original timer policy: %+v, %v", resumed, err)
	}
	if removed, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(ctx, guildID, channelID, resumed.Interval, resumed.ConfigGeneration, resumed.PolicyRevision); err != nil || !removed {
		t.Fatalf("stop original timer policy: removed=%t, err=%v", removed, err)
	}
	configure()
	configure() // Reuse the generation advanced by the old resume, with a different revision.
	replacement := mustReadCleanupPolicy(t, db, guildID, channelID)
	if replacement.ID == resumed.ID || replacement.PolicyRevision == resumed.PolicyRevision ||
		replacement.Interval != resumed.Interval || replacement.ConfigGeneration != resumed.ConfigGeneration {
		t.Fatalf("fixture did not recreate the timer with the same interval and generation: resumed=%+v replacement=%+v", resumed, replacement)
	}

	const messageID = "replacement-timer-expiry"
	expiresAt := now.Add(time.Duration(config.Interval) * time.Second)
	insertMessageExpiryRow(t, db.DB(), &models.MessageExpiry{
		GuildID:          guildID,
		ChannelID:        channelID,
		MessageID:        messageID,
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        expiresAt,
		AvailableAt:      expiresAt,
		ConfigGeneration: replacement.ConfigGeneration,
		Attempts:         2,
		State:            models.MessageExpiryStateFailed,
	})
	before := queryMessageExpiryByMessageID(t, db.DB(), messageID)
	if before == nil {
		t.Fatal("replacement expiry was not stored")
	}
	for _, tc := range []struct {
		name                 string
		generation, revision int64
	}{
		{name: "stale revision", generation: resumed.ConfigGeneration, revision: resumed.PolicyRevision},
		{name: "stale generation", generation: configured.ConfigGeneration, revision: replacement.PolicyRevision},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := *before
			candidate.ConfigGeneration = tc.generation
			ensured, err := db.EnsureMessageExpiryIfTimerPolicyMatches(t.Context(), &candidate, replacement.Interval, tc.generation, tc.revision)
			if err != nil || ensured {
				t.Fatalf("stale ensure = %t, %v; want no change", ensured, err)
			}
			retired, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t.Context(), guildID, channelID, replacement.Interval, tc.generation, tc.revision)
			if err != nil || retired {
				t.Fatalf("stale retirement = %t, %v; want no change", retired, err)
			}
			if got := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(got, replacement) {
				t.Fatalf("replacement policy changed: got %+v, want %+v", got, replacement)
			}
			if got := queryMessageExpiryByMessageID(t, db.DB(), messageID); !reflect.DeepEqual(got, before) {
				t.Fatalf("replacement expiry changed: got %+v, want %+v", got, before)
			}
		})
	}

	ensured, err := db.EnsureMessageExpiryIfTimerPolicyMatches(ctx, before, replacement.Interval, replacement.ConfigGeneration, replacement.PolicyRevision)
	if err != nil || !ensured {
		t.Fatalf("current ensure = %t, %v; want changed", ensured, err)
	}
	if got := queryMessageExpiryByMessageID(t, db.DB(), messageID); got == nil || got.ID != before.ID || got.State != models.MessageExpiryStatePending || got.Attempts != 0 {
		t.Fatalf("current ensure did not revive the replacement expiry: %+v", got)
	}
	retired, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(ctx, guildID, channelID, replacement.Interval, replacement.ConfigGeneration, replacement.PolicyRevision)
	if err != nil || !retired {
		t.Fatalf("current retirement = %t, %v; want removed", retired, err)
	}
	if got, err := db.GetChannelConfig(guildID, channelID); err != nil || got != nil {
		t.Fatalf("current retirement left timer policy: %+v, %v", got, err)
	}
	if got := queryMessageExpiryByMessageID(t, db.DB(), messageID); got != nil {
		t.Fatalf("current retirement left timer expiry: %+v", got)
	}
}

func TestCleanupPermissionDenialPersistsAndSuspendsOnThirdRound(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	db := target.connect(t)
	const guildID, channelID = "guild-1", "channel-1"
	activityAt := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "inactive", Interval: 300}
	if err := db.ReplaceChannelConfig(t.Context(), config, activityAt, CleanupTopologyVersion{}); err != nil {
		t.Fatalf("failed to configure inactive policy: %v", err)
	}
	original := mustReadCleanupPolicy(t, db, guildID, channelID)
	assertCleanupPermissionState(t, original, 0, nil, nil)

	// Use an absolute instant with a non-UTC offset to exercise TIMESTAMPTZ.
	firstRetry := time.Date(2026, time.March, 12, 1, 1, 2, 345678000, time.FixedZone("KST", 9*60*60))
	secondRetry := firstRetry.Add(time.Minute)
	first := mustRecordCleanupDenial(t, db, original, firstRetry)
	assertCleanupPermissionState(t, first, 1, &firstRetry, nil)
	assertUnchangedCleanupPolicy(t, original, first)

	if err := db.Close(); err != nil {
		t.Fatalf("failed to close the original pool: %v", err)
	}
	db = target.connect(t, "timezone=Asia/Seoul")
	persisted := mustReadCleanupPolicy(t, db, guildID, channelID)
	assertCleanupPermissionState(t, persisted, 1, &firstRetry, nil)
	assertUnchangedCleanupPolicy(t, original, persisted)
	enabled, err := db.GetAllEnabledChannels(t.Context())
	if err != nil || len(enabled) != 1 {
		t.Fatalf("policy waiting to retry disappeared from enabled channel read: %+v, %v", enabled, err)
	}
	assertCleanupPermissionState(t, enabled[0], 1, &firstRetry, nil)
	mustMissCleanupDenial(t, db, original, firstRetry)

	second := mustRecordCleanupDenial(t, db, persisted, secondRetry)
	assertCleanupPermissionState(t, second, 2, &secondRetry, nil)
	assertUnchangedCleanupPolicy(t, original, second)
	before := queryDatabaseClock(t, db.DB())
	suspended := mustRecordCleanupDenial(t, db, second, secondRetry.Add(time.Minute))
	after := queryDatabaseClock(t, db.DB())
	if suspended.PermissionSuspendedAt == nil {
		t.Fatal("third denial did not suspend the policy")
	}
	assertTimeBetween(t, *suspended.PermissionSuspendedAt, before, after)
	assertCleanupPermissionState(t, suspended, 3, nil, suspended.PermissionSuspendedAt)
	assertUnchangedCleanupPolicy(t, original, suspended)
	mustMissCleanupDenial(t, db, second, secondRetry)
	mustMissCleanupDenial(t, db, suspended, secondRetry)

	if err := db.Close(); err != nil {
		t.Fatalf("failed to close the policy writer: %v", err)
	}
	db = target.connect(t)
	stored := mustReadCleanupPolicy(t, db, guildID, channelID)
	assertCleanupPermissionState(t, stored, 3, nil, suspended.PermissionSuspendedAt)
	assertUnchangedCleanupPolicy(t, original, stored)
	enabled, err = db.GetAllEnabledChannels(t.Context())
	if err != nil || len(enabled) != 1 {
		t.Fatalf("suspended policy disappeared from enabled channel read: %+v, %v", enabled, err)
	}
	assertCleanupPermissionState(t, enabled[0], 3, nil, suspended.PermissionSuspendedAt)
	assertUnchangedCleanupPolicy(t, original, enabled[0])
}

func TestCleanupPermissionDenialRejectsConcurrentSameRound(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	db := target.connect(t, "application_name=denial-writer-a")
	other := target.connect(t, "application_name=denial-writer-b")
	raw := target.open(t)
	insertChannel(t, db.DB(), "inactive", 300, nil)
	original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	holder, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin lock holder: %v", err)
	}
	defer func() { _ = holder.Rollback() }()
	var holderPID int
	if err := holder.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM channels WHERE id = $1 FOR UPDATE`, original.ID).Scan(&holderPID); err != nil {
		t.Fatalf("failed to lock policy row: %v", err)
	}

	type result struct {
		ch      *models.Channel
		err     error
		retryAt time.Time
	}
	results := make(chan result, 2)
	retryAt := time.Date(2026, time.March, 11, 17, 0, 0, 0, time.UTC)
	for i, writer := range []*Database{db, other} {
		candidate := retryAt.Add(time.Duration(i) * time.Minute)
		go func() {
			ch, err := writer.RecordCleanupPermissionDenial(ctx, original.GuildID, original.ChannelID, original.PolicyRevision, 0, candidate)
			results <- result{ch: ch, err: err, retryAt: candidate}
		}()
	}
	awaitDatabaseCondition(ctx, t, raw, nil, "both denial writers to wait on the policy row", `
		SELECT count(*) = 2 AND count(*) FILTER (WHERE $1 = ANY(pg_blocking_pids(pid))) > 0
		FROM pg_stat_activity
		WHERE datname = current_database()
		  AND application_name IN ('denial-writer-a', 'denial-writer-b')
		  AND cardinality(pg_blocking_pids(pid)) > 0
	`, holderPID)
	if err := holder.Rollback(); err != nil {
		t.Fatalf("failed to release policy row: %v", err)
	}

	var winner *models.Channel
	for range 2 {
		select {
		case got := <-results:
			if got.err != nil {
				t.Fatalf("unexpected denial error: %v", got.err)
			}
			if got.ch != nil {
				if winner != nil {
					t.Fatal("both CAS attempts committed the same round")
				}
				assertCleanupPermissionState(t, got.ch, 1, &got.retryAt, nil)
				winner = got.ch
			}
		case <-ctx.Done():
			t.Fatalf("denial writers did not finish: %v", ctx.Err())
		}
	}
	if winner == nil {
		t.Fatal("neither CAS attempt committed the round")
	}
	persisted := mustReadCleanupPolicy(t, db, original.GuildID, original.ChannelID)
	assertCleanupPermissionState(t, persisted, 1, winner.DeniedRetryAt, nil)
	assertUnchangedCleanupPolicy(t, original, persisted)
}

func TestCleanupPermissionDenialPreservedUntilPolicyReplacement(t *testing.T) {
	t.Parallel()
	for _, replace := range []struct {
		name string
		call func(*Database, context.Context, *models.ChannelConfig, time.Time, CleanupTopologyVersion) error
	}{
		{name: "inactive replacement", call: (*Database).ReplaceChannelConfig},
		{name: "atomic timer replacement", call: func(db *Database, ctx context.Context, c *models.ChannelConfig, _ time.Time, expectedTopology CleanupTopologyVersion) error {
			c.Option = "timer"
			return db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, c, expectedTopology)
		}},
	} {
		t.Run(replace.name, func(t *testing.T) {
			t.Parallel()
			db := newTestDatabase(t)
			activityAt := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
			insertChannel(t, db.DB(), "inactive", 300, &activityAt)
			original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
			retryAt := activityAt.Add(time.Minute)
			first := mustRecordCleanupDenial(t, db, original, retryAt)

			laterActivity := activityAt.Add(10 * time.Second)
			advanced, err := db.AdvanceInactiveActivity(t.Context(), *first, laterActivity, false)
			if err != nil || advanced == nil || advanced.ConfigGeneration != original.ConfigGeneration+1 {
				t.Fatalf("activity should advance only work generation: %+v, %v", advanced, err)
			}
			active := mustReadCleanupPolicy(t, db, original.GuildID, original.ChannelID)
			if !reflect.DeepEqual(advanced, active) || !timePtrsEqual(active.LastActivity, &laterActivity) {
				t.Fatalf("activity update did not return and persist the advanced row: returned=%+v persisted=%+v (last activity=%v), want activity %v", advanced, active, active.LastActivity, laterActivity)
			}
			assertCleanupPermissionState(t, active, 1, &retryAt, nil)
			if active.PolicyRevision != original.PolicyRevision {
				t.Fatal("activity changed the policy revision")
			}

			// The denial observed before the activity update still belongs to the same policy.
			second := mustRecordCleanupDenial(t, db, first, retryAt.Add(time.Minute))
			suspended := mustRecordCleanupDenial(t, db, second, retryAt.Add(2*time.Minute))
			if suspended.PermissionSuspendedAt == nil {
				t.Fatal("expected a suspended policy before reconfiguration")
			}
			config := &models.ChannelConfig{GuildID: original.GuildID, ChannelID: original.ChannelID, Enabled: true, Option: "inactive", Interval: 300}
			if err := replace.call(db, t.Context(), config, laterActivity, CleanupTopologyVersion{}); !errors.Is(err, ErrCleanupPermissionSuspended) {
				t.Fatalf("replacement of suspended policy = %v, want ErrCleanupPermissionSuspended", err)
			}
			unchanged := mustReadCleanupPolicy(t, db, original.GuildID, original.ChannelID)
			assertUnchangedCleanupPolicy(t, suspended, unchanged)
			assertCleanupPermissionState(t, unchanged, 3, nil, suspended.PermissionSuspendedAt)
			resumed, err := db.ReactivateCleanupPermissionSuspension(t.Context(), original.GuildID, original.ChannelID, unchanged.PolicyRevision, laterActivity)
			if err != nil {
				t.Fatalf("reactivation failed: %v", err)
			}
			assertResumedCleanupPolicy(t, unchanged, resumed)

			// Ordinary replacement is still allowed to clear a nonterminal retry.
			waiting := mustRecordCleanupDenial(t, db, resumed, retryAt)
			assertCleanupPermissionState(t, waiting, 1, &retryAt, nil)
			if err := replace.call(db, t.Context(), config, laterActivity, CleanupTopologyVersion{}); err != nil {
				t.Fatalf("replacement during retry wait failed: %v", err)
			}
			fresh := mustReadCleanupPolicy(t, db, original.GuildID, original.ChannelID)
			if fresh.PolicyRevision == waiting.PolicyRevision || fresh.ConfigGeneration != waiting.ConfigGeneration+1 {
				t.Fatalf("replacement did not advance policy and generation: %+v", fresh)
			}
			mustMissCleanupDenial(t, db, resumed, retryAt) // Its observed count matches again, but its revision does not.
			assertCleanupPermissionState(t, fresh, 0, nil, nil)
		})
	}
}

func TestCleanupPermissionSuspensionGuardsConcurrentReplacement(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		mode string
		call func(*Database, context.Context, *models.ChannelConfig, time.Time, CleanupTopologyVersion) error
	}{
		{mode: "inactive", call: (*Database).ReplaceChannelConfig},
		{mode: "timer", call: func(db *Database, ctx context.Context, c *models.ChannelConfig, _ time.Time, expectedTopology CleanupTopologyVersion) error {
			return db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, c, expectedTopology)
		}},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			t.Parallel()
			target := newMigratedTestDatabase(t)
			db := target.connect(t)
			raw := target.open(t)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			writerPID := singleSessionPID(ctx, t, db)
			seedDueMessageExpiry(t, raw, "retained-expiry")
			leased, err := db.ClaimDueMessageExpiries("retained-worker")
			if err != nil || len(leased) != 1 {
				t.Fatalf("could not seed a leased expiry: %+v, %v", leased, err)
			}
			originalExpiry := queryMessageExpiryByMessageID(t, raw, "retained-expiry")
			now := queryDatabaseClock(t, raw)
			original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
			first := mustRecordCleanupDenial(t, db, original, now.Add(time.Minute))
			second := mustRecordCleanupDenial(t, db, first, now.Add(time.Minute))

			holder, err := raw.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin terminal denial transaction: %v", err)
			}
			defer func() { _ = holder.Rollback() }()
			holderPID := backendPID(ctx, t, holder)
			var suspended models.Channel
			if err := scanChannel(holder.QueryRowContext(ctx, `
				UPDATE channels
				SET denied_attempts = $2, denied_retry_at = NULL, permission_suspended_at = clock_timestamp()
				WHERE id = $1 AND denied_attempts = $2 - 1
				RETURNING `+channelConfigColumns, second.ID, models.CleanupPermissionDenialLimit), &suspended); err != nil {
				t.Fatalf("write uncommitted terminal denial: %v", err)
			}
			if visible := mustReadCleanupPolicy(t, db, second.GuildID, second.ChannelID); visible.PermissionSuspendedAt != nil {
				t.Fatalf("ordinary caller unexpectedly saw the uncommitted hold: %+v", visible)
			}

			generation := second.ConfigGeneration
			config := &models.ChannelConfig{
				GuildID: second.GuildID, ChannelID: second.ChannelID, Enabled: true, Option: tc.mode, Interval: second.Interval / 2,
				ConfigGeneration: &generation,
			}
			finished := make(chan error, 1)
			go func() { finished <- tc.call(db, ctx, config, now, CleanupTopologyVersion{}) }()
			waitForPostgresBlock(ctx, t, raw, finished, writerPID, holderPID)
			if err := holder.Commit(); err != nil {
				t.Fatalf("commit terminal denial: %v", err)
			}
			if err := awaitPostgresResult(ctx, t, finished); !errors.Is(err, ErrCleanupPermissionSuspended) {
				t.Fatalf("replacement = %v, want ErrCleanupPermissionSuspended", err)
			}
			if config.ConfigGeneration != &generation || generation != second.ConfigGeneration {
				t.Fatalf("rejected replacement changed the generation output: %+v", config)
			}
			if stored := mustReadCleanupPolicy(t, db, second.GuildID, second.ChannelID); !reflect.DeepEqual(stored, &suspended) {
				t.Fatalf("rejected replacement changed the terminal policy: got %+v, want %+v", stored, &suspended)
			}
			if stored := queryMessageExpiryByMessageID(t, raw, originalExpiry.MessageID); !reflect.DeepEqual(stored, originalExpiry) {
				t.Fatalf("rejected replacement changed the leased timer row: got %+v, want %+v", stored, originalExpiry)
			}
			if affected, err := db.DeleteClaimedMessageExpiries(leased); err != nil || affected != 1 {
				t.Fatalf("original lease did not survive rejected replacement: affected=%d, err=%v", affected, err)
			}
			if err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{GuildID: second.GuildID, ChannelID: second.ChannelID, Option: "off"}, now, CleanupTopologyVersion{}); err != nil {
				t.Fatalf("explicit disable rejected on a suspended policy: %v", err)
			}
			if stored, err := db.GetChannelConfig(second.GuildID, second.ChannelID); err != nil || stored != nil {
				t.Fatalf("explicit disable did not remove suspended policy: %+v, %v", stored, err)
			}
		})
	}
}

func TestCleanupPermissionDenialMissesDisabledAndMissingPolicy(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	insertPostgresChannel(t, db.DB(), false, "inactive", 300, nil)
	disabled := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	retryAt := time.Date(2026, time.March, 11, 17, 0, 0, 0, time.UTC)
	mustMissCleanupDenial(t, db, disabled, retryAt)
	assertCleanupPermissionState(t, mustReadCleanupPolicy(t, db, disabled.GuildID, disabled.ChannelID), 0, nil, nil)
	// Contrast a missing fixture row with a persisted but disabled one.
	if _, err := db.db.ExecContext(t.Context(), `DELETE FROM channels WHERE id = $1`, disabled.ID); err != nil {
		t.Fatalf("failed to remove disabled fixture policy: %v", err)
	}
	mustMissCleanupDenial(t, db, disabled, retryAt)
	if ch, err := db.GetChannelConfig(disabled.GuildID, disabled.ChannelID); err != nil || ch != nil {
		t.Fatalf("denial recreated a missing policy: %+v, %v", ch, err)
	}
}

func TestCleanupPermissionDenialCanceledBeforeWrite(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	insertChannel(t, db.DB(), "inactive", 300, nil)
	original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ch, err := db.RecordCleanupPermissionDenial(ctx, original.GuildID, original.ChannelID, original.PolicyRevision, 0, original.CreatedAt); ch != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled write without accepted state: %+v, %v", ch, err)
	}
	assertCleanupPermissionState(t, mustReadCleanupPolicy(t, db, original.GuildID, original.ChannelID), 0, nil, nil)
}

func TestReactivateCleanupPermissionSuspensionRearmsInactive(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	insertChannel(t, db.db, "inactive", 300, nil)
	original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	now := queryDatabaseClock(t, db.db)
	mustMissCleanupReactivation(t, db, original, now)
	suspended := mustSuspendCleanupPolicy(t, db, original, now)
	mustMissCleanupReactivation(t, db, &models.Channel{GuildID: original.GuildID, ChannelID: original.ChannelID, PolicyRevision: 0}, now)

	// Concurrent command attempts on the same revision can reactivate it only once.
	type result struct {
		ch  *models.Channel
		err error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			ch, err := db.ReactivateCleanupPermissionSuspension(t.Context(), suspended.GuildID, suspended.ChannelID, suspended.PolicyRevision, now)
			results <- result{ch: ch, err: err}
		}()
	}
	var reactivated *models.Channel
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatalf("reactivation failed: %v", got.err)
		}
		if got.ch != nil {
			if reactivated != nil {
				t.Fatal("both commands reactivated the same revision")
			}
			reactivated = got.ch
		}
	}
	assertResumedCleanupPolicy(t, suspended, reactivated)
	if !timePtrsEqual(reactivated.LastActivity, &now) {
		t.Fatalf("inactive activity = %v, want resume time %v", reactivated.LastActivity, now)
	}
	mustMissCleanupReactivation(t, db, suspended, now.Add(time.Second))
	mustMissCleanupReactivation(t, db, reactivated, now.Add(time.Second))
	mustMissCleanupDenial(t, db, original, now)
	assertUnchangedCleanupPolicy(t, reactivated, mustReadCleanupPolicy(t, db, original.GuildID, original.ChannelID))
}

func TestReactivateCleanupPermissionSuspensionRequeuesCurrentTimerRows(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	seedDueMessageExpiry(t, db.db, "pending")
	original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	now := queryDatabaseClock(t, db.db)
	pending := queryMessageExpiryByMessageID(t, db.db, "pending")
	leaseToken, worker, lastError := "old-lease", "old-worker", "prior retry"
	leaseUntil := now.Add(time.Minute)
	retained := []*models.MessageExpiry{pending}
	untouched := make([]*models.MessageExpiry, 0, 4)
	var expiredOwners []*models.MessageExpiry
	for _, tc := range []struct {
		name, state     string
		staleGeneration bool
		staleInterval   bool
		notice          bool
		wantRequeue     bool
	}{
		{name: "leased", state: models.MessageExpiryStateLeased, wantRequeue: true},
		{name: "deleting", state: models.MessageExpiryStateDeleting, wantRequeue: true},
		{name: "failed", state: models.MessageExpiryStateFailed},
		{name: "stale-generation", state: models.MessageExpiryStatePending, staleGeneration: true},
		{name: "stale-interval", state: models.MessageExpiryStatePending, staleInterval: true},
		{name: "notice", state: models.MessageExpiryStateDeleting, notice: true},
	} {
		row := *pending
		row.MessageID, row.State, row.Attempts = tc.name, tc.state, 2
		row.LastError = &lastError
		row.AvailableAt = now.Add(time.Minute)
		if tc.state == models.MessageExpiryStateLeased || tc.state == models.MessageExpiryStateDeleting {
			row.LeaseToken, row.LeaseUntil, row.WorkerID = &leaseToken, &leaseUntil, &worker
		}
		if tc.staleGeneration {
			row.ConfigGeneration--
		}
		if tc.staleInterval {
			row.ExpiresAt = row.ExpiresAt.Add(-time.Second)
		}
		if tc.notice {
			row.Source = models.MessageExpirySourceMusicURLNotice
		}
		insertMessageExpiryRow(t, db.db, &row)
		stored := queryMessageExpiryByMessageID(t, db.db, row.MessageID)
		if tc.wantRequeue {
			retained = append(retained, stored)
			expiredOwners = append(expiredOwners, stored)
		} else {
			untouched = append(untouched, stored)
		}
	}

	suspended := mustSuspendCleanupPolicy(t, db, original, now)
	resumed, err := db.ReactivateCleanupPermissionSuspension(t.Context(), suspended.GuildID, suspended.ChannelID, suspended.PolicyRevision, now)
	if err != nil {
		t.Fatalf("reactivation failed: %v", err)
	}
	assertResumedCleanupPolicy(t, suspended, resumed)
	if !timePtrsEqual(resumed.LastActivity, suspended.LastActivity) {
		t.Fatalf("timer reactivation changed last activity: %+v", resumed)
	}
	for _, old := range retained {
		stored := queryMessageExpiryByMessageID(t, db.db, old.MessageID)
		if stored == nil || stored.ID != old.ID || stored.ConfigGeneration != resumed.ConfigGeneration || stored.State != models.MessageExpiryStatePending ||
			stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil || !stored.ExpiresAt.Equal(old.ExpiresAt) ||
			!stored.AvailableAt.Equal(old.AvailableAt) || stored.Attempts != old.Attempts ||
			(old.LastError != nil && (stored.LastError == nil || *stored.LastError != *old.LastError)) {
			t.Fatalf("expected current row %q to be requeued without changing its schedule: %+v", old.MessageID, stored)
		}
	}
	for _, old := range untouched {
		stored := queryMessageExpiryByMessageID(t, db.db, old.MessageID)
		if stored == nil || stored.ConfigGeneration != old.ConfigGeneration || stored.State != old.State ||
			!stored.UpdatedAt.Equal(old.UpdatedAt) || !timePtrsEqual(stored.LeaseUntil, old.LeaseUntil) ||
			(old.LeaseToken != nil && (stored.LeaseToken == nil || *stored.LeaseToken != *old.LeaseToken)) {
			t.Fatalf("reactivation changed exempt row %q: %+v", old.MessageID, stored)
		}
	}
	if affected, err := db.DeleteClaimedMessageExpiries(expiredOwners); err != nil || affected != 0 {
		t.Fatalf("previous lease owners must not delete requeued rows: affected=%d, err=%v", affected, err)
	}
	mustMissCleanupReactivation(t, db, suspended, now)
}

func mustMissCleanupReactivation(t *testing.T, db *Database, observed *models.Channel, now time.Time) {
	t.Helper()
	ch, err := db.ReactivateCleanupPermissionSuspension(t.Context(), observed.GuildID, observed.ChannelID, observed.PolicyRevision, now)
	if ch != nil || err != nil {
		t.Fatalf("expected reactivation CAS miss for revision %d: %+v, %v", observed.PolicyRevision, ch, err)
	}
}

func assertResumedCleanupPolicy(t *testing.T, suspended, resumed *models.Channel) {
	t.Helper()
	if resumed == nil || resumed.ID != suspended.ID || resumed.GuildID != suspended.GuildID || resumed.ChannelID != suspended.ChannelID ||
		resumed.Enabled != suspended.Enabled || resumed.Option != suspended.Option || resumed.Interval != suspended.Interval ||
		resumed.PolicyRevision == suspended.PolicyRevision || resumed.ConfigGeneration != suspended.ConfigGeneration+1 {
		t.Fatalf("reactivation should advance policy and generation while preserving settings: %+v", resumed)
	}
	assertCleanupPermissionState(t, resumed, 0, nil, nil)
}

func TestMigrateGivesExistingChannelsDistinctPolicyRevisions(t *testing.T) {
	t.Parallel()
	target := newEmptyTestDatabase(t)
	legacyDB := target.open(t)
	applyEmbeddedMigrationsThrough(t, legacyDB, 3)

	insertChannel := func(channelID string) {
		t.Helper()

		if _, err := legacyDB.Exec(`
			INSERT INTO channels (guild_id, channel_id, enabled, option, interval)
			VALUES ($1, $2, $3, $4, $5)
		`, "guild-1", channelID, true, "inactive", 600); err != nil {
			t.Fatalf("failed to insert channel %s: %v", channelID, err)
		}
	}
	insertChannel("channel-before-1")
	insertChannel("channel-before-2")

	db := target.connect(t)
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate returned error: %v", err)
	}
	assertMigrationApplied(t, db.DB(), 25)
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, db.DB())
	insertChannel("channel-after")

	var revisions []int64
	for _, channelID := range []string{"channel-before-1", "channel-before-2", "channel-after"} {
		config, err := db.GetChannelConfig("guild-1", channelID)
		if err != nil || config == nil {
			t.Fatalf("GetChannelConfig(%s) returned %+v, %v", channelID, config, err)
		}
		if config.PolicyRevision == 0 || slices.Contains(revisions, config.PolicyRevision) {
			t.Fatalf("policy revision for %s = %d, want a distinct non-zero value (others %v)", channelID, config.PolicyRevision, revisions)
		}
		revisions = append(revisions, config.PolicyRevision)
	}
}

func TestMigrateAddsCleanupPermissionStateToVersion25Policies(t *testing.T) {
	t.Parallel()
	target := newEmptyTestDatabase(t)
	raw := target.open(t)
	applyEmbeddedMigrationsThrough(t, raw, 25)
	const guildID, channelID = "guild-1", "channel-1"
	activityAt := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
	var original models.Channel
	if err := raw.QueryRow(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, config_generation, last_activity)
		VALUES ($1, $2, true, 'inactive', 600, 8, $3)
		RETURNING id, guild_id, channel_id, enabled, option, interval, config_generation, policy_revision, last_activity, created_at, updated_at
	`, guildID, channelID, activityAt).Scan(&original.ID, &original.GuildID, &original.ChannelID, &original.Enabled,
		&original.Option, &original.Interval, &original.ConfigGeneration, &original.PolicyRevision, &original.LastActivity,
		&original.CreatedAt, &original.UpdatedAt); err != nil {
		t.Fatalf("failed to seed legacy channel: %v", err)
	}

	db := target.connect(t)
	if err := db.Migrate(); err != nil {
		t.Fatalf("failed to upgrade version 25 database: %v", err)
	}
	assertMigrationApplied(t, db.DB(), 26)
	assertRecordedMigrationChecksumsMatchEmbeddedFiles(t, db.DB())
	upgraded := mustReadCleanupPolicy(t, db, guildID, channelID)
	assertUnchangedCleanupPolicy(t, &original, upgraded)
	assertCleanupPermissionState(t, upgraded, 0, nil, nil)

	if _, err := raw.Exec(`UPDATE channels SET denied_attempts = 3 WHERE id = $1`, original.ID); !isPostgresError(err, "23514") {
		t.Fatalf("expected migration CHECK to reject a capped budget without a suspension timestamp: %v", err)
	}
}

func mustReadCleanupPolicy(t *testing.T, db *Database, guildID, channelID string) *models.Channel {
	t.Helper()
	ch, err := db.GetChannelConfig(guildID, channelID)
	if err != nil || ch == nil {
		t.Fatalf("failed to load cleanup policy %s/%s: %+v, %v", guildID, channelID, ch, err)
	}
	return ch
}

func mustRecordCleanupDenial(t *testing.T, db *Database, observed *models.Channel, retryAt time.Time) *models.Channel {
	t.Helper()
	ch, err := db.RecordCleanupPermissionDenial(t.Context(), observed.GuildID, observed.ChannelID, observed.PolicyRevision, observed.DeniedAttempts, retryAt)
	if err != nil || ch == nil {
		t.Fatalf("expected accepted denial at round %d, got %+v, %v", observed.DeniedAttempts+1, ch, err)
	}
	return ch
}

func mustSuspendCleanupPolicy(t *testing.T, db *Database, observed *models.Channel, retryAt time.Time) *models.Channel {
	t.Helper()
	for observed.DeniedAttempts < models.CleanupPermissionDenialLimit {
		observed = mustRecordCleanupDenial(t, db, observed, retryAt)
	}
	if observed.PermissionSuspendedAt == nil {
		t.Fatal("cleanup policy did not suspend after exhausting its denial budget")
	}
	return observed
}

func mustMissCleanupDenial(t *testing.T, db *Database, observed *models.Channel, retryAt time.Time) {
	t.Helper()
	ch, err := db.RecordCleanupPermissionDenial(t.Context(), observed.GuildID, observed.ChannelID, observed.PolicyRevision, observed.DeniedAttempts, retryAt)
	if err != nil || ch != nil {
		t.Fatalf("expected denial CAS miss for revision %d at count %d, got %+v, %v", observed.PolicyRevision, observed.DeniedAttempts, ch, err)
	}
}

func assertCleanupPermissionState(t *testing.T, ch *models.Channel, attempts int, retryAt, suspendedAt *time.Time) {
	t.Helper()
	if ch.DeniedAttempts != attempts || !timePtrsEqual(ch.DeniedRetryAt, retryAt) || !timePtrsEqual(ch.PermissionSuspendedAt, suspendedAt) {
		t.Fatalf("permission state = (%d, %v, %v), want (%d, %v, %v)", ch.DeniedAttempts, ch.DeniedRetryAt, ch.PermissionSuspendedAt, attempts, retryAt, suspendedAt)
	}
	for _, ts := range []*time.Time{ch.DeniedRetryAt, ch.PermissionSuspendedAt} {
		if ts != nil && ts.Location() != time.UTC {
			t.Fatalf("permission state timestamp was not normalized to UTC: %v", ts)
		}
	}
}

func assertUnchangedCleanupPolicy(t *testing.T, before, after *models.Channel) {
	t.Helper()
	if after.ID != before.ID || after.GuildID != before.GuildID || after.ChannelID != before.ChannelID ||
		after.Enabled != before.Enabled || after.Option != before.Option || after.Interval != before.Interval ||
		after.ConfigGeneration != before.ConfigGeneration || after.PolicyRevision != before.PolicyRevision ||
		!timePtrsEqual(after.LastActivity, before.LastActivity) || !after.CreatedAt.Equal(before.CreatedAt) || after.UpdatedAt.Before(before.UpdatedAt) {
		t.Fatalf("denial state changed existing policy fields:\nbefore %+v\nafter  %+v", before, after)
	}
}
