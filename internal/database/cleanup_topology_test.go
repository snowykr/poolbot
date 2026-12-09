package database

import (
	"context"
	"database/sql"
	"slices"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestPostgresCleanupTopologyInventoryIncludesVersionZeroWork(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	seedCleanupTopologyScope(t, db, "policy-only", "channel", true)
	seedCleanupTopologyScope(t, db, "expiry-only", "channel", false)
	seedCleanupTopologyScope(t, db, "intent-only", "channel", false)
	seedCleanupTopologyScope(t, db, "retired", "channel", true)
	if _, err := db.DB().ExecContext(ctx, `
		DELETE FROM message_expiries WHERE guild_id IN ('policy-only', 'intent-only');
		DELETE FROM music_notice_intents WHERE guild_id IN ('policy-only', 'expiry-only');
		INSERT INTO cleanup_topology_guilds (guild_id, version) VALUES ('fence-only', 2);
		INSERT INTO music_channels (guild_id, channel_id) VALUES ('music-only', 'channel');
		INSERT INTO tts_channels (guild_id, channel_id) VALUES ('tts-only', 'channel');
	`); err != nil {
		t.Fatal(err)
	}
	if applied, _, err := db.RetireCleanupTopology(ctx, "retired", "", CleanupTopologyVersion{}, func() bool { return true }); err != nil || !applied {
		t.Fatalf("retire seeded guild = %v, %v; want true, nil", applied, err)
	}
	assertCleanupTopologyRows(t, db, "retired", "channel", [3]int{0, 0, 2})
	got, err := db.ListActiveCleanupTopologyGuildIDs(ctx)
	want := []string{"expiry-only", "fence-only", "intent-only", "policy-only"}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("active cleanup guild inventory = %v, %v; want %v, nil", got, err, want)
	}
}

func TestPostgresCleanupTopologyRetirementScope(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	targetRevision := seedCleanupTopologyScope(t, db, "guild", "target", true)
	siblingRevision := seedCleanupTopologyScope(t, db, "guild", "sibling", true)
	secondSiblingRevision := seedCleanupTopologyScope(t, db, "guild", "second-sibling", true)
	seedCleanupTopologyScope(t, db, "guild", "orphan", false)
	seedCleanupTopologyScope(t, db, "guild", "channel-orphan", false)
	seedCleanupTopologyScope(t, db, "other-guild", "target", true)
	if _, err := db.DB().Exec(`
		INSERT INTO music_channels (guild_id, channel_id) VALUES ('guild', 'target');
		INSERT INTO tts_channels (guild_id, channel_id) VALUES ('guild', 'target');
		INSERT INTO tts_user_voices (guild_id, user_id) VALUES ('guild', 'listener');
	`); err != nil {
		t.Fatal(err)
	}

	initial := CleanupTopologyVersion{}
	assertCleanupTopology(t, db, "guild", "target", initial, true)
	assertCleanupTopology(t, db, "guild", "", initial, true)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM cleanup_topology_guilds`, 0)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM cleanup_topology_channels`, 0)
	current := func() bool { return true }
	for _, scope := range []struct {
		channelID string
		want      []CleanupTopologyDeletedPolicy
	}{
		{"target", []CleanupTopologyDeletedPolicy{{GuildID: "guild", ChannelID: "target", PolicyRevision: targetRevision}}},
		{"channel-orphan", nil},
	} {
		applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", scope.channelID, initial, current)
		if err != nil || !applied || !slices.Equal(deleted, scope.want) {
			t.Fatalf("retire channel %q = %v, %+v, %v; want true, %+v, nil", scope.channelID, applied, deleted, err, scope.want)
		}
		assertCleanupTopology(t, db, "guild", scope.channelID, CleanupTopologyVersion{Channel: 1}, false)
		assertCleanupTopologyRows(t, db, "guild", scope.channelID, [3]int{})
	}
	assertCleanupTopology(t, db, "guild", "", initial, true)
	assertCleanupTopologyRows(t, db, "guild", "sibling", [3]int{1, 12, 2})
	assertCleanupTopologyRows(t, db, "guild", "second-sibling", [3]int{1, 12, 2})
	assertCleanupTopologyRows(t, db, "guild", "orphan", [3]int{0, 12, 2})
	assertCleanupTopologyRows(t, db, "other-guild", "target", [3]int{1, 12, 2})

	applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "", initial, current)
	wantSibling := CleanupTopologyDeletedPolicy{GuildID: "guild", ChannelID: "sibling", PolicyRevision: siblingRevision}
	wantSecondSibling := CleanupTopologyDeletedPolicy{GuildID: "guild", ChannelID: "second-sibling", PolicyRevision: secondSiblingRevision}
	if err != nil || !applied || len(deleted) != 2 || !slices.Contains(deleted, wantSibling) || !slices.Contains(deleted, wantSecondSibling) {
		t.Fatalf("retire guild = %v, %+v, %v; want true, {%+v, %+v}, nil", applied, deleted, err, wantSibling, wantSecondSibling)
	}
	assertCleanupTopology(t, db, "guild", "", CleanupTopologyVersion{Guild: 1}, false)
	assertCleanupTopology(t, db, "guild", "target", CleanupTopologyVersion{Guild: 1, Channel: 1}, false)
	assertCleanupTopology(t, db, "guild", "unseen", CleanupTopologyVersion{Guild: 1}, false)
	assertCleanupTopology(t, db, "other-guild", "target", initial, true)
	assertCleanupTopologyRows(t, db, "guild", "sibling", [3]int{0, 0, 2})
	assertCleanupTopologyRows(t, db, "guild", "second-sibling", [3]int{0, 0, 2})
	assertCleanupTopologyRows(t, db, "guild", "orphan", [3]int{0, 0, 2})
	assertExactRowCount(t, db.DB(), `
		SELECT count(*) FROM music_notice_intents WHERE guild_id = 'guild'
		AND lease_token IS NULL AND lease_until IS NULL AND before_message_id IS NULL
	`, 6)
	assertCleanupTopologyRows(t, db, "other-guild", "target", [3]int{1, 12, 2})
	assertExactRowCount(t, db.DB(), `
		SELECT count(*) FROM music_notice_intents WHERE marker = 'other-guild:target:leased'
		AND lease_token = 'notice-lease' AND lease_until IS NOT NULL AND before_message_id = 'page-tail'
	`, 1)

	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "orphan", CleanupTopologyVersion{Guild: 1}, current); err != nil || !applied || deleted != nil {
		t.Fatalf("permanently delete channel in retired guild = %v, %+v, %v; want true, nil, nil", applied, deleted, err)
	}
	assertCleanupTopology(t, db, "guild", "orphan", CleanupTopologyVersion{Guild: 1, Channel: 1}, false)
	assertCleanupTopologyRows(t, db, "guild", "orphan", [3]int{})
	assertCleanupTopologyRows(t, db, "guild", "sibling", [3]int{0, 0, 2})
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM cleanup_topology_channels`, 3)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM music_channels WHERE guild_id = 'guild' AND channel_id = 'target'`, 1)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM tts_channels WHERE guild_id = 'guild' AND channel_id = 'target'`, 1)
	assertExactRowCount(t, db.DB(), `SELECT count(*) FROM tts_user_voices WHERE guild_id = 'guild' AND user_id = 'listener'`, 1)
}

func TestPostgresCleanupTopologyStaleAndDuplicateRetirement(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	revision := seedCleanupTopologyScope(t, db, "guild", "channel", true)
	// A previous guild lifetime must not be able to retire this active one.
	if _, err := db.DB().Exec(`INSERT INTO cleanup_topology_guilds (guild_id, version) VALUES ('guild', 2)`); err != nil {
		t.Fatal(err)
	}
	notExpected := func() bool {
		t.Error("an obsolete or retired token reached the local freshness callback")
		return true
	}
	for _, stale := range []CleanupTopologyVersion{{Guild: 1}, {Guild: 2, Channel: 1}} {
		if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "channel", stale, notExpected); err != nil || applied || deleted != nil {
			t.Fatalf("retire with stale token %+v = %v, %+v, %v; want false, nil, nil", stale, applied, deleted, err)
		}
	}
	guildToken := CleanupTopologyVersion{Guild: 2}
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "", guildToken, func() bool { return false }); err != nil || applied || deleted != nil {
		t.Fatalf("retire after early veto = %v, %+v, %v; want false, nil, nil", applied, deleted, err)
	}
	assertCleanupTopologyRows(t, db, "guild", "channel", [3]int{1, 12, 2})
	for _, scope := range []struct {
		channelID string
		retired   CleanupTopologyVersion
		want      []CleanupTopologyDeletedPolicy
	}{
		{"channel", CleanupTopologyVersion{Guild: 2, Channel: 1}, []CleanupTopologyDeletedPolicy{{GuildID: "guild", ChannelID: "channel", PolicyRevision: revision}}},
		{"", CleanupTopologyVersion{Guild: 3}, nil},
	} {
		applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", scope.channelID, guildToken, func() bool { return true })
		if err != nil || !applied || !slices.Equal(deleted, scope.want) {
			t.Fatalf("retire %q = %v, %+v, %v; want true, %+v, nil", scope.channelID, applied, deleted, err, scope.want)
		}
		for _, token := range []CleanupTopologyVersion{guildToken, scope.retired} {
			if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", scope.channelID, token, notExpected); err != nil || applied || deleted != nil {
				t.Fatalf("repeat retirement %q with %+v = %v, %+v, %v; want false, nil, nil", scope.channelID, token, applied, deleted, err)
			}
		}
		assertCleanupTopology(t, db, "guild", scope.channelID, scope.retired, false)
	}
	if _, _, err := db.ReadCleanupTopology(ctx, "", "channel"); err == nil {
		t.Error("read accepted an empty guild ID")
	}
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "", "channel", guildToken, notExpected); err == nil || applied || deleted != nil {
		t.Errorf("retirement with an empty guild ID = %v, %+v, %v; want false, nil, error", applied, deleted, err)
	}
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "", CleanupTopologyVersion{Guild: 3, Channel: 1}, notExpected); err == nil || applied || deleted != nil {
		t.Errorf("guild retirement with a channel token = %v, %+v, %v; want false, nil, error", applied, deleted, err)
	}
}

func TestPostgresCleanupTopologyRetirementRollsBack(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	seedCleanupTopologyScope(t, db, "guild", "channel", true)
	token := CleanupTopologyVersion{}
	assertUnchanged := func() {
		t.Helper()
		assertCleanupTopology(t, db, "guild", "channel", token, true)
		assertCleanupTopologyRows(t, db, "guild", "channel", [3]int{1, 12, 2})
		assertExactRowCount(t, db.DB(), `SELECT count(*) FROM cleanup_topology_guilds`, 0)
		assertExactRowCount(t, db.DB(), `SELECT count(*) FROM cleanup_topology_channels`, 0)
		assertExactRowCount(t, db.DB(), `
			SELECT count(*) FROM music_notice_intents WHERE marker = 'guild:channel:leased'
			AND lease_token = 'notice-lease' AND lease_until IS NOT NULL AND before_message_id = 'page-tail'
		`, 1)
	}

	checks := 0
	applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "channel", token, func() bool {
		checks++
		return checks == 1
	})
	if err != nil || applied || deleted != nil || checks != 2 {
		t.Fatalf("late callback veto = %v, %+v, %v after %d checks; want false, nil, nil after 2", applied, deleted, err, checks)
	}
	assertUnchanged()

	if _, err := db.DB().Exec(`
		CREATE FUNCTION reject_cleanup_topology_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'deferred topology retirement rejection' USING ERRCODE = '23514';
		END;
		$$;
		CREATE CONSTRAINT TRIGGER reject_cleanup_topology_commit
			AFTER DELETE ON message_expiries DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
			WHEN (OLD.state = 'deleting' AND OLD.source = 'music_url_notice')
			EXECUTE FUNCTION reject_cleanup_topology_commit();
	`); err != nil {
		t.Fatal(err)
	}
	checks = 0
	applied, deleted, err = db.RetireCleanupTopology(ctx, "guild", "", token, func() bool {
		checks++
		return true
	})
	if !isPostgresError(err, "23514") || applied || deleted != nil || checks != 2 {
		t.Fatalf("commit failure = %v, %+v, %v after %d checks; want false, nil, SQLSTATE 23514 after 2", applied, deleted, err, checks)
	}
	assertUnchanged()
}

func TestPostgresCleanupTopologyRechecksChannelAfterGuildLock(t *testing.T) {
	t.Parallel()
	for _, materialized := range []bool{false, true} {
		name := "first materialization"
		if materialized {
			name = "existing guild"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			target := newMigratedTestDatabase(t)
			db, raw := target.connect(t), target.open(t)
			seedCleanupTopologyScope(t, db, "guild", "channel", true)
			if materialized {
				if _, err := raw.Exec(`INSERT INTO cleanup_topology_guilds (guild_id) VALUES ('guild')`); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
			defer cancel()
			methodPID := singleSessionPID(ctx, t, db)
			holder := mustConn(ctx, t, raw)
			holderPID := backendPID(ctx, t, holder)
			tx, err := holder.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			if _, _, err := lockCleanupTopology(ctx, tx, "guild", "channel"); err != nil {
				t.Fatal(err)
			}
			var applied, checked bool
			var deleted []CleanupTopologyDeletedPolicy
			finished := make(chan error, 1)
			go func() {
				var err error
				applied, deleted, err = db.RetireCleanupTopology(ctx, "guild", "channel", CleanupTopologyVersion{}, func() bool {
					checked = true
					return true
				})
				finished <- err
			}()
			waitForPostgresBlock(ctx, t, raw, finished, methodPID, holderPID)
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO cleanup_topology_channels (guild_id, channel_id, version, retired)
				VALUES ('guild', 'channel', 1, TRUE)
			`); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := awaitPostgresResult(ctx, t, finished); err != nil || applied || deleted != nil || checked {
				t.Fatalf("blocked retirement = %v, %+v, %v (called callback: %v); want false, nil, nil without callback", applied, deleted, err, checked)
			}
			assertCleanupTopology(t, db, "guild", "channel", CleanupTopologyVersion{Channel: 1}, false)
			assertCleanupTopologyRows(t, db, "guild", "channel", [3]int{1, 12, 2})
		})
	}
}

func TestPostgresCleanupTopologyRejoinAdvancesGuildButKeepsChannelTombstones(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	current := func() bool { return true }
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "old-channel", CleanupTopologyVersion{}, current); err != nil || !applied || deleted != nil {
		t.Fatalf("retire empty channel = %v, %+v, %v; want true, nil, nil", applied, deleted, err)
	}
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "", CleanupTopologyVersion{}, current); err != nil || !applied || deleted != nil {
		t.Fatalf("retire empty guild = %v, %+v, %v; want true, nil, nil", applied, deleted, err)
	}
	checks := 0
	if applied, err := db.ActivateCleanupTopologyGuild(ctx, "guild", func() bool {
		checks++
		return checks == 1
	}); err != nil || applied || checks != 2 {
		t.Fatalf("superseded rejoin = %v, %v, %d freshness checks", applied, err, checks)
	}
	assertCleanupTopology(t, db, "guild", "", CleanupTopologyVersion{Guild: 1}, false)
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "deleted-during-leave", CleanupTopologyVersion{Guild: 1}, current); err != nil || !applied || deleted != nil {
		t.Fatalf("retire child while guild retired = %v, %+v, %v; want true, nil, nil", applied, deleted, err)
	}
	if applied, err := db.ActivateCleanupTopologyGuild(ctx, "guild", current); err != nil || !applied {
		t.Fatalf("current rejoin = %v, %v", applied, err)
	}
	assertCleanupTopology(t, db, "guild", "new-channel", CleanupTopologyVersion{Guild: 2}, true)
	if confirmed, err := db.ActivateCleanupTopologyGuild(ctx, "guild", current); err != nil || !confirmed {
		t.Fatalf("ordinary readiness confirmation = %v, %v", confirmed, err)
	}
	assertCleanupTopology(t, db, "guild", "new-channel", CleanupTopologyVersion{Guild: 2}, true)
	assertCleanupTopology(t, db, "guild", "old-channel", CleanupTopologyVersion{Guild: 2, Channel: 1}, false)
	assertCleanupTopology(t, db, "guild", "deleted-during-leave", CleanupTopologyVersion{Guild: 2, Channel: 1}, false)
	seedCleanupTopologyScope(t, db, "guild", "new-channel", true)
	if applied, deleted, err := db.RetireCleanupTopology(ctx, "guild", "", CleanupTopologyVersion{Guild: 1}, current); err != nil || applied || deleted != nil {
		t.Fatalf("old lifetime retirement = %v, %+v, %v; want false, nil, nil", applied, deleted, err)
	}
	assertCleanupTopologyRows(t, db, "guild", "new-channel", [3]int{1, 12, 2})
}

func TestPostgresCleanupTopologyRejoinFencesOldTimerAndNoticeWriters(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	const guildID, channelID = "guild-1", "channel-1"
	config := models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "timer", Interval: 600}
	if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, &config, CleanupTopologyVersion{}); err != nil {
		t.Fatal(err)
	}
	old := mustReadCleanupPolicy(t, db, guildID, channelID)
	seedCleanupTopologyScope(t, db, guildID, channelID, false)
	checks := 0
	if applied, deleted, err := db.RetireCleanupTopology(ctx, guildID, "", CleanupTopologyVersion{}, func() bool { checks++; return checks == 1 }); err != nil || applied || len(deleted) != 0 {
		t.Fatalf("uncommitted sweep = %t, %v, %v", applied, deleted, err)
	}
	assertCleanupTopologyRows(t, db, guildID, channelID, [3]int{1, 12, 2})
	current := func() bool { return true }
	if applied, deleted, err := db.RetireCleanupTopology(ctx, guildID, "", CleanupTopologyVersion{}, current); err != nil || !applied || len(deleted) != 1 || deleted[0].PolicyRevision != old.PolicyRevision {
		t.Fatalf("retry sweep = %t, %v, %v; want old revision %d", applied, deleted, err, old.PolicyRevision)
	}
	if applied, err := db.ActivateCleanupTopologyGuild(ctx, guildID, current); err != nil || !applied {
		t.Fatalf("rejoin = %t, %v", applied, err)
	}
	if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, &config, CleanupTopologyVersion{Guild: 2}); err != nil {
		t.Fatal(err)
	}
	fresh := mustReadCleanupPolicy(t, db, guildID, channelID)
	if fresh.ConfigGeneration != old.ConfigGeneration || fresh.PolicyRevision == old.PolicyRevision {
		t.Fatalf("expected generation reuse with a new revision: old=%+v, fresh=%+v", old, fresh)
	}
	now := queryDatabaseClock(t, db.DB()).Truncate(time.Microsecond)
	expires := now.Add(10 * time.Minute)
	if promoted, err := db.PromoteMusicNoticeIntent(ctx, guildID+":"+channelID+":leased", "notice-lease", "old-notice", now, now.Add(time.Minute), CleanupTopologyVersion{}, current); err != nil || promoted {
		t.Fatalf("old leased notice promoted after rejoin: %t, %v", promoted, err)
	}
	expiry := models.MessageExpiry{GuildID: guildID, ChannelID: channelID, MessageID: "old-timer", Source: models.MessageExpirySourceUserMessage, CreatedAt: now, ExpiresAt: expires, AvailableAt: expires, ConfigGeneration: old.ConfigGeneration}
	if ensured, err := db.EnsureMessageExpiryIfTimerPolicyMatches(ctx, &expiry, old.Interval, old.ConfigGeneration, old.PolicyRevision); err != nil || ensured {
		t.Fatalf("old exact timer ensure after rejoin = %t, %v", ensured, err)
	}
	assertCleanupTopologyRows(t, db, guildID, channelID, [3]int{1, 0, 2})
	expiry.MessageID = "fresh-timer"
	if ensured, err := db.EnsureMessageExpiryIfTimerPolicyMatches(ctx, &expiry, fresh.Interval, fresh.ConfigGeneration, fresh.PolicyRevision); err != nil || !ensured {
		t.Fatalf("fresh exact timer ensure after rejoin = %t, %v", ensured, err)
	}
	assertCleanupTopologyRows(t, db, guildID, channelID, [3]int{1, 1, 2})
}

func seedCleanupTopologyScope(t *testing.T, db *Database, guildID, channelID string, policy bool) int64 {
	t.Helper()
	var revision int64
	if policy {
		if err := db.DB().QueryRow(`
			INSERT INTO channels (guild_id, channel_id) VALUES ($1, $2) RETURNING policy_revision
		`, guildID, channelID).Scan(&revision); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.DB().Exec(`
		INSERT INTO message_expiries (guild_id, channel_id, message_id, source, state, config_generation,
		                             created_at, expires_at, available_at, lease_token, lease_until)
		SELECT $1, $2, concat_ws(':', $1::text, $2::text, source, state), source, state, 1,
		       now(), now(), now(),
		       CASE WHEN state IN ('leased', 'deleting') THEN 'expiry-lease' END,
		       CASE WHEN state IN ('leased', 'deleting') THEN now() + interval '1 minute' END
		FROM (VALUES ('user_message'), ('bot_followup'), ('music_url_notice')) AS sources(source)
		CROSS JOIN (VALUES ('pending'), ('leased'), ('deleting'), ('failed')) AS states(state)
	`, guildID, channelID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().Exec(`
		INSERT INTO music_notice_intents (marker, guild_id, channel_id, bot_user_id, config_generation,
		                                  armed_at, available_at, before_message_id, lease_token, lease_until)
		VALUES ($1::text || ':' || $2::text || ':unleased', $1, $2, 'bot', 1, now(), now(), NULL, NULL, NULL),
		       ($1::text || ':' || $2::text || ':leased', $1, $2, 'bot', 1, now(), now(), 'page-tail', 'notice-lease', now() + interval '1 hour')
	`, guildID, channelID); err != nil {
		t.Fatal(err)
	}
	return revision
}

func assertCleanupTopology(t *testing.T, db *Database, guildID, channelID string, want CleanupTopologyVersion, wantActive bool) {
	t.Helper()
	if got, active, err := db.ReadCleanupTopology(t.Context(), guildID, channelID); err != nil || got != want || active != wantActive {
		t.Fatalf("read topology %q/%q = %+v, %v, %v; want %+v, %v, nil", guildID, channelID, got, active, err, want, wantActive)
	}
}

func assertCleanupTopologyRows(t *testing.T, db *Database, guildID, channelID string, want [3]int) {
	t.Helper()
	var counts [3]int
	if err := db.DB().QueryRow(`
		SELECT (SELECT count(*) FROM channels WHERE guild_id = $1 AND channel_id = $2),
		       (SELECT count(*) FROM message_expiries WHERE guild_id = $1 AND channel_id = $2),
		       (SELECT count(*) FROM music_notice_intents WHERE guild_id = $1 AND channel_id = $2)
	`, guildID, channelID).Scan(&counts[0], &counts[1], &counts[2]); err != nil || counts != want {
		t.Fatalf("cleanup rows %q/%q = %v, %v; want %v (policy, expiries, intents)", guildID, channelID, counts, err, want)
	}
}
