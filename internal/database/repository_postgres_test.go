package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"poolbot/internal/models"
)

type ttsChannelRow struct {
	guildID           string
	channelID         *string
	externalBotUserID *string
	chatRoleID        *string
	configGeneration  *int64
	enabled           bool
}

const (
	postgresRowUpdateBarrierLockID int64 = 2955616683
	postgresProofTimeout                 = 25 * time.Second
	postgresModeSwitchSQL                = `
		UPDATE channels
		SET option = 'timer', interval = 300, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = 'guild-1' AND channel_id = 'channel-1'
	`
)

func TestPostgresLastActivityLockProof(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	raw := target.open(t)
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	insertPostgresChannel(t, raw, true, "inactive", 600, &stored)

	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	updater := mustConn(ctx, t, raw)
	updaterPID := backendPID(ctx, t, updater)
	tx, err := updater.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin updater transaction: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	result, err := tx.ExecContext(ctx, `
		UPDATE channels
		SET last_activity = $1, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $2
		  AND channel_id = $3
		  AND enabled = true
		  AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND (last_activity IS NULL OR last_activity < $1)
	`, stored.Add(time.Hour), "guild-1", "channel-1")
	if err != nil {
		t.Fatalf("failed to run conditional updater statement: %v", err)
	}
	if affected, err := result.RowsAffected(); err != nil || affected != 1 {
		t.Fatalf("expected updater to affect 1 row, got %d: %v", affected, err)
	}

	assertModeSwitchTimesOut(ctx, t, raw, updaterPID)
}

func TestPostgresInactiveRearmDecisionDirectMethodPath(t *testing.T) {
	t.Parallel()
	t.Run("same-row writer cannot interleave before method returns its decision", func(t *testing.T) {
		t.Parallel()
		target := newMigratedTestDatabase(t)
		db := target.connect(t)
		raw := target.open(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		insertPostgresChannel(t, raw, true, "inactive", 600, &stored)

		ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
		defer cancel()
		methodPID := singleSessionPID(ctx, t, db)
		holder := holdPostgresRowUpdate(ctx, t, raw, methodPID, "channels")
		holderPID := backendPID(ctx, t, holder)

		updatedAt := time.Date(2026, time.March, 11, 18, 30, 0, 654321000, time.UTC)
		finished := make(chan error, 1)
		var decision *models.InactiveRearmDecision
		go func() {
			var err error
			decision, err = db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &updatedAt)
			finished <- err
		}()
		waitForPostgresBlock(ctx, t, raw, finished, methodPID, holderPID)
		assertModeSwitchTimesOut(ctx, t, raw, methodPID)
		unlockPostgresRowUpdate(ctx, t, holder)

		if err := awaitPostgresResult(ctx, t, finished); err != nil {
			t.Fatalf("UpdateLastActivityIfInactiveAndEnabled returned error: %v", err)
		}
		if decision == nil || decision.Option != "inactive" || decision.Interval != 600 || decision.ConfigGeneration != 2 {
			t.Fatalf("expected inactive rearm for interval 600 at generation 2, got %+v", decision)
		}
		assertPostgresChannelRow(t, raw, &postgresChannelRow{
			enabled:      true,
			option:       "inactive",
			interval:     600,
			lastActivity: &updatedAt,
		})
		if config, err := db.GetChannelConfig("guild-1", "channel-1"); err != nil || config == nil || config.ConfigGeneration != decision.ConfigGeneration {
			t.Fatalf("expected the decision's generation to be persisted, got %+v: %v", config, err)
		}
	})

	t.Run("non-applicable timer row remains a no-op", func(t *testing.T) {
		t.Parallel()
		db := newTestDatabase(t)
		insertPostgresChannel(t, db.DB(), true, "timer", 600, nil)
		now := time.Date(2026, time.March, 11, 19, 0, 0, 0, time.UTC)

		decision, err := db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &now)
		if err != nil || decision != nil {
			t.Fatalf("expected timer row to remain a no-op, got %+v: %v", decision, err)
		}
		assertPostgresChannelRow(t, db.DB(), &postgresChannelRow{enabled: true, option: "timer", interval: 600})
	})
}

func TestUpdateLastActivityIfInactiveAndEnabledHonoursConcurrentModeSwitch(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	db := target.connect(t)
	raw := target.open(t)
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
	insertPostgresChannel(t, raw, true, "inactive", 600, &stored)

	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	methodPID := singleSessionPID(ctx, t, db)
	switcher := mustConn(ctx, t, raw)
	switcherPID := backendPID(ctx, t, switcher)
	tx, err := switcher.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin mode switch transaction: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, postgresModeSwitchSQL); err != nil {
		t.Fatalf("failed to stage mode switch: %v", err)
	}

	later := stored.Add(time.Hour)
	finished := make(chan error, 1)
	var decision *models.InactiveRearmDecision
	go func() {
		var err error
		decision, err = db.UpdateLastActivityIfInactiveAndEnabled("guild-1", "channel-1", &later)
		finished <- err
	}()
	// Wait for the repository UPDATE to contend for the row, not merely start.
	waitForPostgresBlock(ctx, t, raw, finished, methodPID, switcherPID)
	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit mode switch: %v", err)
	}
	if err := awaitPostgresResult(ctx, t, finished); err != nil || decision != nil {
		t.Fatalf("expected no rearm after the winning mode switch, got %+v: %v", decision, err)
	}
	assertPostgresChannelRow(t, raw, &postgresChannelRow{enabled: true, option: "timer", interval: 300, lastActivity: &stored})
}

func TestPostgresCleanupPolicyCommitReceipt(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"enabled replacement insert", "atomic timer replacement update", "reactivation"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			db := newTestDatabase(t)
			ctx := t.Context()
			const guildID, channelID, messageID = "guild-1", "channel-1", "pending"
			const initialGeneration = int64(7000)
			inputGeneration := initialGeneration
			config := &models.ChannelConfig{
				GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "inactive", Interval: 300,
				ConfigGeneration: &inputGeneration,
			}
			now := queryDatabaseClock(t, db.DB())
			var before *models.Channel
			var beforeExpiry *models.MessageExpiry
			var resumed *models.Channel
			var mutate func() error
			switch path {
			case "enabled replacement insert":
				mutate = func() error { return db.ReplaceChannelConfig(ctx, config, now, CleanupTopologyVersion{}) }
			case "atomic timer replacement update":
				config.Option = "timer"
				seedDueMessageExpiry(t, db.DB(), messageID)
				before = mustReadCleanupPolicy(t, db, guildID, channelID)
				beforeExpiry = queryMessageExpiryByMessageID(t, db.DB(), messageID)
				mutate = func() error {
					return db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, config, CleanupTopologyVersion{})
				}
			case "reactivation":
				insertPostgresChannel(t, db.DB(), true, "inactive", 300, &now)
				before = mustSuspendCleanupPolicy(t, db, mustReadCleanupPolicy(t, db, guildID, channelID), now)
				mutate = func() error {
					var err error
					resumed, err = db.ReactivateCleanupPermissionSuspension(ctx, guildID, channelID, before.PolicyRevision, now)
					return err
				}
			}

			exec := func(query string, args ...any) {
				t.Helper()
				if _, err := db.DB().ExecContext(ctx, query, args...); err != nil {
					t.Fatalf("cleanup policy commit fixture: %v", err)
				}
			}
			// The deferred trigger runs after RETURNING, and observes the exact revision
			// of the attempted row (not the input generation or a separate sequence read).
			exec(`
				SELECT setval('channels_policy_revision_seq', 1000);
				CREATE TABLE cleanup_policy_commit_probe (error_code text, revision bigint);
				INSERT INTO cleanup_policy_commit_probe VALUES (NULL, NULL);
				CREATE FUNCTION probe_cleanup_policy_commit() RETURNS trigger LANGUAGE plpgsql AS $$
				DECLARE rejection text;
				BEGIN
					-- Make the sequence's current value differ from the attempted revision.
					PERFORM nextval('channels_policy_revision_seq');
					SELECT error_code INTO STRICT rejection FROM cleanup_policy_commit_probe;
					IF rejection IS NOT NULL THEN
						RAISE EXCEPTION 'deferred cleanup policy rejection'
							USING ERRCODE = rejection, DETAIL = NEW.policy_revision::text;
					END IF;
					UPDATE cleanup_policy_commit_probe SET revision = NEW.policy_revision;
					RETURN NULL;
				END;
				$$;
				CREATE CONSTRAINT TRIGGER probe_cleanup_policy_commit
					AFTER INSERT OR UPDATE ON channels DEFERRABLE INITIALLY DEFERRED
					FOR EACH ROW EXECUTE FUNCTION probe_cleanup_policy_commit();
			`)

			var attempted int64
			for _, code := range []string{"23514", "40003"} {
				exec(`UPDATE cleanup_policy_commit_probe SET error_code = $1`, code)
				err := mutate()
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != code || pgErr.Message != "deferred cleanup policy rejection" {
					t.Fatalf("expected wrapped deferred PostgreSQL error %s, got %v", code, err)
				}
				revision, parseErr := strconv.ParseInt(pgErr.Detail, 10, 64)
				if parseErr != nil || revision <= attempted || revision <= 1000 {
					t.Fatalf("invalid attempted revision in PostgreSQL error: %q", pgErr.Detail)
				}
				attempted = revision
				var receipt *CleanupPolicyCommitError
				if code == "23514" {
					if errors.As(err, &receipt) {
						t.Fatalf("deferred check rejection is definite, got receipt %+v", receipt)
					}
				} else if !errors.As(err, &receipt) || receipt.PolicyRevision != attempted {
					// This fixture also rolls back. It only tests conservative classification
					// of the reported SQLSTATE, not a committed-on-error outcome.
					t.Fatalf("completion unknown for revision %d: got receipt %+v, error %v", attempted, receipt, err)
				}
				if resumed != nil || config.ConfigGeneration != &inputGeneration || inputGeneration != initialGeneration {
					t.Fatalf("failed commit published success: generation=%v, reactivated=%+v", config.ConfigGeneration, resumed)
				}
				stored, err := db.GetChannelConfigContext(ctx, guildID, channelID)
				if err != nil || !reflect.DeepEqual(stored, before) {
					t.Fatalf("fixture rejection changed cleanup policy: before=%+v after=%+v err=%v", before, stored, err)
				}
				if beforeExpiry != nil {
					if storedExpiry := queryMessageExpiryByMessageID(t, db.DB(), messageID); !reflect.DeepEqual(storedExpiry, beforeExpiry) {
						t.Fatalf("fixture rejection changed expiry: before=%+v after=%+v", beforeExpiry, storedExpiry)
					}
				}
			}

			exec(`UPDATE cleanup_policy_commit_probe SET error_code = NULL`)
			if err := mutate(); err != nil {
				t.Fatalf("expected successful cleanup policy mutation: %v", err)
			}
			stored := mustReadCleanupPolicy(t, db, guildID, channelID)
			var committedRevision int64
			if err := db.DB().QueryRowContext(ctx, `SELECT revision FROM cleanup_policy_commit_probe`).Scan(&committedRevision); err != nil {
				t.Fatalf("failed to read committed revision from deferred probe: %v", err)
			}
			wantGeneration := int64(1)
			if before != nil {
				wantGeneration = before.ConfigGeneration + 1
			}
			if stored.PolicyRevision != committedRevision || committedRevision <= attempted || stored.ConfigGeneration != wantGeneration {
				t.Fatalf("stored revision/generation not bound to successful write: stored=%+v probed=%d", stored, committedRevision)
			}
			if path == "reactivation" {
				if !reflect.DeepEqual(resumed, stored) {
					t.Fatalf("reactivation returned %+v, stored %+v", resumed, stored)
				}
			} else if config.ConfigGeneration == nil || *config.ConfigGeneration != wantGeneration {
				t.Fatalf("replacement did not publish generation %d (not revision %d): %+v", wantGeneration, committedRevision, config)
			}
			if beforeExpiry != nil {
				storedExpiry := queryMessageExpiryByMessageID(t, db.DB(), messageID)
				if storedExpiry.ConfigGeneration != wantGeneration || storedExpiry.ExpiresAt.Sub(storedExpiry.CreatedAt) != 300*time.Second {
					t.Fatalf("successful timer replacement did not requeue expiry: %+v", storedExpiry)
				}
			}
		})
	}
}

func TestPostgresAdvanceInactiveActivity(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
	insertPostgresChannel(t, db.DB(), true, " Periodic ", 600, &stored)
	original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	retryAt := queryDatabaseClock(t, db.DB()).Add(time.Hour)
	original = mustRecordCleanupDenial(t, db, original, retryAt)
	read := func() *models.Channel {
		return mustReadCleanupPolicy(t, db, original.GuildID, original.ChannelID)
	}
	assertMiss := func(expected *models.Channel, at time.Time, protectArmed bool) {
		t.Helper()
		before := read()
		if got, err := db.AdvanceInactiveActivity(ctx, *expected, at, protectArmed); err != nil || got != nil {
			t.Fatalf("advance for %v with protectArmed=%t: got %+v, %v; want a miss", at, protectArmed, got, err)
		}
		if after := read(); !reflect.DeepEqual(after, before) {
			t.Fatalf("miss changed row: before=%+v after=%+v", before, after)
		}
	}
	assertAdvance := func(expected *models.Channel, at time.Time, protectArmed bool, wantAt time.Time) *models.Channel {
		t.Helper()
		want := *read()
		got, err := db.AdvanceInactiveActivity(ctx, *expected, at, protectArmed)
		if err != nil || got == nil {
			t.Fatalf("advance for %v with protectArmed=%t: got %+v, %v; want a replacement", at, protectArmed, got, err)
		}
		want.LastActivity = &wantAt
		want.ConfigGeneration++
		want.UpdatedAt = got.UpdatedAt
		if !reflect.DeepEqual(got, &want) {
			t.Fatalf("returned unexpected replacement: got %+v (arm=%v), want %+v (arm=%v)", got, got.LastActivity, &want, wantAt)
		}
		if persisted := read(); !reflect.DeepEqual(persisted, got) {
			t.Fatalf("returned replacement not persisted: got %+v, stored %+v", got, persisted)
		}
		return got
	}

	equal := stored.Add(999 * time.Nanosecond).In(time.FixedZone("KST", 9*60*60))
	older := stored.Add(-time.Minute)
	assertMiss(original, equal, false)
	assertMiss(original, older, false)
	protected := assertAdvance(original, equal, true, stored)
	assertMiss(original, equal, true) // Same arm, stale generation.

	// Activity can protect a held policy without erasing its newer permission state.
	mustSuspendCleanupPolicy(t, db, protected, retryAt)
	protected = assertAdvance(protected, older, true, stored)
	moved := stored.Add(time.Minute)
	if _, err := db.DB().ExecContext(ctx, `UPDATE channels SET last_activity = $2 WHERE id = $1`, protected.ID, moved); err != nil {
		t.Fatalf("failed to replace only the stored arm: %v", err)
	}
	assertMiss(protected, moved, true) // Even with the same policy identity, only the observed arm is protected.

	prior := read()
	if _, err := db.DB().ExecContext(ctx, `UPDATE channels SET policy_revision = nextval('channels_policy_revision_seq') WHERE id = $1`, prior.ID); err != nil {
		t.Fatalf("failed to replace only the policy revision: %v", err)
	}
	assertMiss(prior, moved, true) // Same generation and arm, different policy.
	newer := moved.Add(time.Microsecond)
	assertAdvance(read(), newer.Add(999*time.Nanosecond).In(equal.Location()), false, newer)
}

func TestPostgresClearInactiveActivityIfCurrentRechecksLockedRow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		mutation string
		clear    bool
		cancel   bool
		noDenial bool
	}{
		{name: "different arm same identity", mutation: "last_activity = last_activity + interval '1 second'"},
		{name: "same time different revision", mutation: "policy_revision = nextval('channels_policy_revision_seq')"},
		{name: "same time different generation", mutation: "config_generation = config_generation + 1"},
		{name: "same time newly held", mutation: "denied_attempts = 3, denied_retry_at = NULL, permission_suspended_at = clock_timestamp()"},
		{name: "same time different denial count", mutation: "denied_attempts = denied_attempts + 1"},
		{name: "same time different eligible retry", mutation: "denied_retry_at = denied_retry_at - interval '1 minute'"},
		{name: "exact eligible row", clear: true},
		{name: "exact row without denial", clear: true, noDenial: true},
		{name: "canceled while waiting", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			target := newMigratedTestDatabase(t)
			db := target.connect(t)
			raw := target.open(t)
			stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
			insertPostgresChannel(t, raw, true, " Periodic ", 600, &stored)
			expected := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
			if !tc.noDenial {
				expected = mustRecordCleanupDenial(t, db, expected, queryDatabaseClock(t, raw).Add(-time.Hour))
			}

			ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
			defer cancel()
			methodPID := singleSessionPID(ctx, t, db)
			holder := mustConn(ctx, t, raw)
			holderPID := backendPID(ctx, t, holder)
			tx, err := holder.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("failed to begin competing transaction: %v", err)
			}
			defer func() { _ = tx.Rollback() }()

			want := *expected
			if tc.mutation == "" {
				if err := tx.QueryRowContext(ctx, `SELECT id FROM channels WHERE id = $1 FOR UPDATE`, expected.ID).Scan(&want.ID); err != nil {
					t.Fatalf("failed to lock exact row: %v", err)
				}
			} else {
				query := `UPDATE channels SET ` + tc.mutation + ` WHERE id = $1 RETURNING ` + channelConfigColumns
				if err := scanChannel(tx.QueryRowContext(ctx, query, expected.ID), &want); err != nil {
					t.Fatalf("failed to stage competing mutation: %v", err)
				}
			}

			clearCtx, cancelClear := context.WithCancel(ctx)
			defer cancelClear()
			finished := make(chan error, 1)
			var cleared bool
			go func() {
				var err error
				cleared, err = db.ClearInactiveActivityIfCurrent(clearCtx, *expected)
				finished <- err
			}()
			waitForPostgresBlock(ctx, t, raw, finished, methodPID, holderPID)
			if tc.cancel {
				cancelClear()
				if err := awaitPostgresResult(ctx, t, finished); !errors.Is(err, context.Canceled) || cleared {
					t.Fatalf("blocked clear: cleared=%t err=%v, want cancellation", cleared, err)
				}
				awaitDatabaseCondition(ctx, t, raw, nil, "canceled backend to settle before unlocking", `
					SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state IS DISTINCT FROM 'idle')
				`, methodPID)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("failed to release competing transaction: %v", err)
			}
			if !tc.cancel {
				if err := awaitPostgresResult(ctx, t, finished); err != nil || cleared != tc.clear {
					t.Fatalf("clear after competing transaction: cleared=%t err=%v, want %t", cleared, err, tc.clear)
				}
			}
			got := mustReadCleanupPolicy(t, db, expected.GuildID, expected.ChannelID)
			if tc.clear {
				want.LastActivity = nil
				want.UpdatedAt = got.UpdatedAt
			}
			if !reflect.DeepEqual(got, &want) {
				t.Fatalf("clear did not preserve expected row: got %+v, want %+v", got, &want)
			}
			if tc.clear {
				if cleared, err := db.ClearInactiveActivityIfCurrent(ctx, *got); err != nil || cleared {
					t.Fatalf("clear after disarm: cleared=%t err=%v, want a miss", cleared, err)
				}
				rearmed, err := db.AdvanceInactiveActivity(ctx, *got, stored, false)
				if err != nil || rearmed == nil || rearmed.LastActivity == nil || !rearmed.LastActivity.Equal(stored) || rearmed.ConfigGeneration != got.ConfigGeneration+1 {
					t.Fatalf("normal activity did not rearm the cleared row at the same timestamp: got %+v, err=%v", rearmed, err)
				}
			}
		})
	}
}

func TestPostgresClearInactiveActivityIfCurrentRequiresEligibleArm(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
	insertPostgresChannel(t, db.DB(), true, "inactive", 600, &stored)
	original := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	assertMiss := func(expected, want *models.Channel) {
		t.Helper()
		if cleared, err := db.ClearInactiveActivityIfCurrent(t.Context(), *expected); err != nil || cleared {
			t.Fatalf("ineligible clear: cleared=%t err=%v", cleared, err)
		}
		if got := mustReadCleanupPolicy(t, db, expected.GuildID, expected.ChannelID); !reflect.DeepEqual(got, want) {
			t.Fatalf("ineligible clear changed row: got %+v, want %+v", got, want)
		}
	}
	future := queryDatabaseClock(t, db.DB()).Add(time.Hour)
	waiting := mustRecordCleanupDenial(t, db, original, future)
	assertMiss(waiting, waiting)
	held := mustSuspendCleanupPolicy(t, db, waiting, future)
	assertMiss(held, held)
	staleHold := *held
	staleHold.PermissionSuspendedAt = nil
	assertMiss(&staleHold, held)
}

func TestPostgresRemoveInactivePolicyIfCurrent(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
	insertPostgresChannel(t, db.DB(), true, " Periodic ", 600, nil)
	read := func() *models.Channel {
		return mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	}
	assertMiss := func(reason string, expected models.Channel, want *models.Channel) {
		t.Helper()
		if removed, err := db.RemoveInactivePolicyIfCurrent(ctx, expected); err != nil || removed {
			t.Fatalf("%s: removed=%t err=%v, want a miss", reason, removed, err)
		}
		if got := read(); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: miss changed row: got %+v, want %+v", reason, got, want)
		}
	}
	assertRemoved := func(expected models.Channel) {
		t.Helper()
		if removed, err := db.RemoveInactivePolicyIfCurrent(ctx, expected); err != nil || !removed {
			t.Fatalf("exact snapshot: removed=%t err=%v, want success", removed, err)
		}
		if got, err := db.GetChannelConfigContext(ctx, expected.GuildID, expected.ChannelID); err != nil || got != nil {
			t.Fatalf("exact row was not deleted: got %+v, err=%v", got, err)
		}
	}

	unarmed := read()
	stale := *unarmed
	stale.LastActivity = &stored
	assertMiss("armed snapshot cannot delete unarmed row", stale, unarmed)
	if _, err := db.DB().ExecContext(ctx, `UPDATE channels SET last_activity = $2 WHERE id = $1`, unarmed.ID, stored); err != nil {
		t.Fatalf("failed to arm row without changing policy identity: %v", err)
	}
	armed := read()
	assertMiss("unarmed snapshot cannot delete armed row", *unarmed, armed)
	changed := stored.Add(time.Microsecond)
	stale = *armed
	stale.LastActivity = &changed
	assertMiss("different arm", stale, armed)
	stale = *armed
	stale.ConfigGeneration = 0
	assertMiss("generation zero is not defaulted to one", stale, armed)
	stale = *armed
	stale.PolicyRevision = 0
	assertMiss("revision zero is not defaulted to one", stale, armed)

	if _, err := db.DB().ExecContext(ctx, `UPDATE channels SET policy_revision = nextval('channels_policy_revision_seq') WHERE id = $1`, armed.ID); err != nil {
		t.Fatalf("failed to replace policy revision without changing generation: %v", err)
	}
	replacement := read()
	assertMiss("same generation, new revision", *armed, replacement)

	waiting := mustRecordCleanupDenial(t, db, replacement, queryDatabaseClock(t, db.DB()).Add(time.Hour))
	stale = *waiting
	stale.DeniedAttempts++
	assertMiss("only denial count changed", stale, waiting)
	stale = *waiting
	stale.DeniedRetryAt = nil
	assertMiss("null retry cannot match a scheduled retry", stale, waiting)
	changedRetry := waiting.DeniedRetryAt.Add(time.Second)
	stale.DeniedRetryAt = &changedRetry
	assertMiss("only retry time changed", stale, waiting)

	exact := *waiting
	subMicrosecond := stored.Add(999 * time.Nanosecond).In(time.FixedZone("KST", 9*60*60))
	exact.LastActivity = &subMicrosecond
	assertRemoved(exact)
	if removed, err := db.RemoveInactivePolicyIfCurrent(ctx, exact); err != nil || removed {
		t.Fatalf("missing row: removed=%t err=%v, want a miss", removed, err)
	}
	insertPostgresChannel(t, db.DB(), true, "inactive", 600, nil)
	assertRemoved(*read())
}

func TestPostgresGetAllEnabledChannelsCancelsBlockedStartupRead(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	db, raw := target.connect(t), target.open(t)
	ctx, stop := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer stop()
	readerPID := singleSessionPID(ctx, t, db)
	holder := mustConn(ctx, t, raw)
	holderPID := backendPID(ctx, t, holder)
	tx, err := holder.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `LOCK TABLE channels IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := db.GetAllEnabledChannels(readCtx)
		finished <- err
	}()
	waitForPostgresBlock(ctx, t, raw, finished, readerPID, holderPID)
	cancel()
	if err := awaitPostgresResult(ctx, t, finished); !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked startup read returned %v, want cancellation before lock release", err)
	}
}

func TestPostgresRemoveInactivePolicyIfCurrentRechecksLockedRow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{name: "hold wins"},
		{name: "canceled while waiting", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			target := newMigratedTestDatabase(t)
			db := target.connect(t)
			raw := target.open(t)
			stored := time.Date(2026, time.March, 11, 16, 0, 0, 123456000, time.UTC)
			insertPostgresChannel(t, raw, true, "inactive", 600, &stored)
			expected := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")

			ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
			defer cancel()
			methodPID := singleSessionPID(ctx, t, db)
			holder := mustConn(ctx, t, raw)
			holderPID := backendPID(ctx, t, holder)
			tx, err := holder.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("failed to begin competing transaction: %v", err)
			}
			defer func() { _ = tx.Rollback() }()

			want := *expected
			if tc.cancel {
				if err := tx.QueryRowContext(ctx, `SELECT id FROM channels WHERE id = $1 FOR UPDATE`, expected.ID).Scan(&want.ID); err != nil {
					t.Fatalf("failed to lock exact row: %v", err)
				}
			} else {
				query := `UPDATE channels SET denied_attempts = 3, permission_suspended_at = clock_timestamp() WHERE id = $1 RETURNING ` + channelConfigColumns
				if err := scanChannel(tx.QueryRowContext(ctx, query, expected.ID), &want); err != nil {
					t.Fatalf("failed to stage competing hold: %v", err)
				}
			}

			removeCtx, cancelRemove := context.WithCancel(ctx)
			defer cancelRemove()
			finished := make(chan error, 1)
			var removed bool
			go func() {
				var err error
				removed, err = db.RemoveInactivePolicyIfCurrent(removeCtx, *expected)
				finished <- err
			}()
			waitForPostgresBlock(ctx, t, raw, finished, methodPID, holderPID)
			if tc.cancel {
				cancelRemove()
				if err := awaitPostgresResult(ctx, t, finished); !errors.Is(err, context.Canceled) || removed {
					t.Fatalf("blocked removal: removed=%t err=%v, want cancellation", removed, err)
				}
				awaitDatabaseCondition(ctx, t, raw, nil, "canceled backend to settle before unlocking", `
					SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state IS DISTINCT FROM 'idle')
				`, methodPID)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("failed to release competing transaction: %v", err)
			}
			if !tc.cancel {
				if err := awaitPostgresResult(ctx, t, finished); err != nil || removed {
					t.Fatalf("removal after winning hold: removed=%t err=%v, want a miss", removed, err)
				}
				stale := want
				changedHold := want.PermissionSuspendedAt.Add(time.Microsecond)
				stale.PermissionSuspendedAt = &changedHold
				if removed, err := db.RemoveInactivePolicyIfCurrent(ctx, stale); err != nil || removed {
					t.Fatalf("changed hold timestamp: removed=%t err=%v, want a miss", removed, err)
				}
			}
			got := mustReadCleanupPolicy(t, db, expected.GuildID, expected.ChannelID)
			if !reflect.DeepEqual(got, &want) {
				t.Fatalf("removal did not preserve expected row: got %+v, want %+v", got, &want)
			}
			if !tc.cancel {
				if removed, err := db.RemoveInactivePolicyIfCurrent(ctx, *got); err != nil || !removed {
					t.Fatalf("exact held snapshot: removed=%t err=%v, want success", removed, err)
				}
			}
		})
	}
}

func TestPostgresConcurrentTTSExternalBotUserAndChatRoleUpsertsBothPersist(t *testing.T) {
	t.Parallel()
	target := newMigratedTestDatabase(t)
	botDB := target.connect(t)
	chatDB := target.connect(t)
	raw := target.open(t)
	insertPostgresTTSChannelConfig(t, raw, &ttsChannelRow{guildID: "guild-1", channelID: stringPtr("tts-text"), enabled: true})

	ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
	defer cancel()
	botPID := singleSessionPID(ctx, t, botDB)
	chatPID := singleSessionPID(ctx, t, chatDB)
	holder := holdPostgresRowUpdate(ctx, t, raw, botPID, "tts_channels")
	holderPID := backendPID(ctx, t, holder)

	botFinished := make(chan error, 1)
	go func() {
		_, err := botDB.UpsertTTSExternalBotUserID("guild-1", "external-bot-user")
		botFinished <- err
	}()
	waitForPostgresBlock(ctx, t, raw, botFinished, botPID, holderPID)

	chatFinished := make(chan error, 1)
	go func() {
		_, err := chatDB.UpsertTTSChatRoleID("guild-1", "shared-role")
		chatFinished <- err
	}()
	waitForPostgresBlock(ctx, t, raw, chatFinished, chatPID, botPID)
	unlockPostgresRowUpdate(ctx, t, holder)

	if err := awaitPostgresResult(ctx, t, botFinished); err != nil {
		t.Fatalf("expected concurrent external-bot-user upsert to succeed, got %v", err)
	}
	if err := awaitPostgresResult(ctx, t, chatFinished); err != nil {
		t.Fatalf("expected concurrent chat-role upsert to succeed, got %v", err)
	}
	config, err := botDB.GetTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("failed to load final TTS config after concurrent upserts: %v", err)
	}
	assertTTSChannelConfig(t, config, &ttsChannelRow{
		guildID:           "guild-1",
		channelID:         stringPtr("tts-text"),
		externalBotUserID: stringPtr("external-bot-user"),
		chatRoleID:        stringPtr("shared-role"),
		enabled:           true,
	})
}

type postgresChannelRow struct {
	enabled      bool
	option       string
	interval     int
	lastActivity *time.Time
}

func singleSessionPID(ctx context.Context, t *testing.T, db *Database) int {
	t.Helper()
	db.DB().SetMaxOpenConns(1)
	db.DB().SetMaxIdleConns(1)
	return backendPID(ctx, t, db.DB())
}

func holdPostgresRowUpdate(ctx context.Context, t *testing.T, raw *sql.DB, pid int, table string) *sql.Conn {
	t.Helper()

	holder := mustConn(ctx, t, raw)
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, postgresRowUpdateBarrierLockID); err != nil {
		t.Fatalf("failed to hold advisory barrier: %v", err)
	}
	// Only the repository session pauses, after obtaining the row lock. The
	// trigger's transaction-scoped advisory lock releases automatically.
	if _, err := raw.ExecContext(ctx, fmt.Sprintf(`
		CREATE FUNCTION poolbot_test_row_update_barrier() RETURNS TRIGGER AS $$
		BEGIN
			IF pg_backend_pid() = %d THEN
				PERFORM pg_advisory_xact_lock(%d);
			END IF;
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER poolbot_test_row_update_barrier AFTER UPDATE ON %s
		FOR EACH ROW EXECUTE FUNCTION poolbot_test_row_update_barrier();
	`, pid, postgresRowUpdateBarrierLockID, table)); err != nil {
		t.Fatalf("failed to install row update barrier on %s: %v", table, err)
	}
	return holder
}

func unlockPostgresRowUpdate(ctx context.Context, t *testing.T, holder *sql.Conn) {
	t.Helper()

	var released bool
	if err := holder.QueryRowContext(ctx, `SELECT pg_advisory_unlock($1)`, postgresRowUpdateBarrierLockID).Scan(&released); err != nil || !released {
		t.Fatalf("failed to release row update barrier: released=%t err=%v", released, err)
	}
}

func waitForPostgresBlock(ctx context.Context, t *testing.T, raw *sql.DB, finished <-chan error, blockedPID, blockerPID int) {
	t.Helper()

	if blockedPID == blockerPID {
		t.Fatalf("expected distinct postgres sessions, got shared pid %d", blockedPID)
	}
	awaitDatabaseCondition(ctx, t, raw, finished, fmt.Sprintf("pid %d to be blocked by pid %d", blockedPID, blockerPID), `
		SELECT $2 = ANY(pg_blocking_pids($1))
	`, blockedPID, blockerPID)
}

func assertModeSwitchTimesOut(ctx context.Context, t *testing.T, raw *sql.DB, blockerPID int) {
	t.Helper()

	writer := mustConn(ctx, t, raw)
	writerPID := backendPID(ctx, t, writer)
	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin competing mode switch: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		t.Fatalf("failed to bound competing writer's lock wait: %v", err)
	}

	finished := make(chan error, 1)
	go func() {
		_, err := tx.ExecContext(ctx, postgresModeSwitchSQL)
		finished <- err
	}()
	waitForPostgresBlock(ctx, t, raw, finished, writerPID, blockerPID)
	if err := awaitPostgresResult(ctx, t, finished); !isPostgresError(err, postgresLockNotAvailable) {
		t.Fatalf("expected lock timeout from the competing mode switch, got %v", err)
	}
}

func awaitPostgresResult(ctx context.Context, t *testing.T, finished <-chan error) error {
	t.Helper()

	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
		t.Fatalf("timed out waiting for PostgreSQL operation: %v", ctx.Err())
		return ctx.Err()
	}
}

func insertPostgresChannel(t *testing.T, db *sql.DB, enabled bool, option string, interval int, lastActivity *time.Time) {
	t.Helper()

	if _, err := db.Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, "guild-1", "channel-1", enabled, option, interval, lastActivity); err != nil {
		t.Fatalf("failed to insert postgres channel row: %v", err)
	}
}

func insertPostgresTTSChannelConfig(t *testing.T, db *sql.DB, row *ttsChannelRow) {
	t.Helper()

	if row == nil {
		t.Fatal("expected TTS channel row input")
	}

	if _, err := db.Exec(`
		INSERT INTO tts_channels (guild_id, channel_id, external_tts_bot_user_id, chat_role_id, enabled)
		VALUES ($1, $2, $3, $4, $5)
	`, row.guildID, row.channelID, row.externalBotUserID, row.chatRoleID, row.enabled); err != nil {
		t.Fatalf("failed to insert postgres TTS channel row for guild %s: %v", row.guildID, err)
	}
}

func assertTTSChannelConfig(t *testing.T, got *models.TTSChannel, want *ttsChannelRow) {
	t.Helper()

	if want == nil {
		if got != nil {
			t.Fatalf("expected nil TTS channel config, got %+v", got)
		}
		return
	}
	if got == nil {
		t.Fatal("expected non-nil TTS channel config")
	}

	if got.GuildID != want.guildID {
		t.Fatalf("expected guild_id=%q, got %q", want.guildID, got.GuildID)
	}
	if !stringPtrsEqual(got.ChannelID, want.channelID) {
		t.Fatalf("expected channel_id=%v, got %v", want.channelID, got.ChannelID)
	}
	if !stringPtrsEqual(got.ExternalBotUserID, want.externalBotUserID) {
		t.Fatalf("expected external_tts_bot_user_id=%v, got %v", want.externalBotUserID, got.ExternalBotUserID)
	}
	if !stringPtrsEqual(got.ChatRoleID, want.chatRoleID) {
		t.Fatalf("expected chat_role_id=%v, got %v", want.chatRoleID, got.ChatRoleID)
	}
	if want.configGeneration != nil && got.ConfigGeneration != *want.configGeneration {
		t.Fatalf("expected config_generation=%d, got %d", *want.configGeneration, got.ConfigGeneration)
	}
	if got.Enabled != want.enabled {
		t.Fatalf("expected enabled=%t, got %t", want.enabled, got.Enabled)
	}
	if got.ID == 0 {
		t.Fatal("expected persisted TTS channel config to have non-zero ID")
	}
	if got.CreatedAt.IsZero() {
		t.Fatal("expected persisted TTS channel config to have created_at")
	}
	if got.UpdatedAt.IsZero() {
		t.Fatal("expected persisted TTS channel config to have updated_at")
	}
}

func insertPostgresTTSRoleGrant(t *testing.T, db *sql.DB, grant *models.TTSRoleGrant) {
	t.Helper()

	if grant == nil {
		t.Fatal("expected TTS role grant input")
	}
	state := strings.TrimSpace(grant.State)
	if state == "" {
		state = models.TTSRoleGrantStateTracked
	}

	if _, err := db.Exec(`
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
	`, grant.GuildID, grant.UserID, grant.RoleID, state); err != nil {
		t.Fatalf("failed to insert postgres TTS role grant for guild %s user %s role %s: %v", grant.GuildID, grant.UserID, grant.RoleID, err)
	}
}

func assertExactTTSChannelRowCount(t *testing.T, db *sql.DB, query string, want int) {
	t.Helper()
	assertExactRowCount(t, db, query, want)
}

func assertExactTTSRoleGrantRowCount(t *testing.T, db *sql.DB, query string, want int) {
	t.Helper()
	assertExactRowCount(t, db, query, want)
}

func assertPostgresChannelRow(t *testing.T, db *sql.DB, expected *postgresChannelRow) {
	t.Helper()

	var (
		enabled      bool
		option       string
		interval     int
		lastActivity sql.NullTime
	)

	err := db.QueryRow(`
		SELECT enabled, option, interval, last_activity
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1").Scan(&enabled, &option, &interval, &lastActivity)
	if err != nil {
		t.Fatalf("failed to query postgres channel row: %v", err)
	}

	if enabled != expected.enabled {
		t.Fatalf("expected enabled=%t, got %t", expected.enabled, enabled)
	}
	if option != expected.option {
		t.Fatalf("expected option=%q, got %q", expected.option, option)
	}
	if interval != expected.interval {
		t.Fatalf("expected interval=%d, got %d", expected.interval, interval)
	}

	if expected.lastActivity == nil {
		if lastActivity.Valid {
			t.Fatalf("expected nil last_activity, got %v", lastActivity.Time.UTC())
		}
		return
	}
	if !lastActivity.Valid {
		t.Fatal("expected non-nil last_activity, got nil")
	}
	if !lastActivity.Time.UTC().Equal(expected.lastActivity.UTC()) {
		t.Fatalf("expected last_activity %v, got %v", expected.lastActivity.UTC(), lastActivity.Time.UTC())
	}
}
