package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"poolbot/internal/models"
)

const (
	musicNoticeIntentGuildLimit   = 32
	musicNoticeIntentInitialDelay = 30 * time.Second

	// Match the notice TTL (musicURLIngressNoticeTTL in internal/bot/music_url_ingress.go).
	musicNoticeIntentAdmissionWindow = time.Minute

	// Outlast musicNoticeRecoveryBudget (10s) in internal/bot/music_notice_recovery.go
	// while leaving time to reclaim an interrupted lease before the notice TTL.
	musicNoticeIntentLeaseDuration = 15 * time.Second
)

// ArmMusicNoticeIntent commits one recovery obligation before the caller may send.
// The caller must supply a fresh cryptographically random marker and the cleanup
// topology version it observed. An inactive or stale topology is a no-op. Only
// true with a nil error authorizes sending; even an uncertain commit never authorizes a retry.
func (d *Database) ArmMusicNoticeIntent(ctx context.Context, guildID, channelID, botUserID, marker string, generation int64, topologyVersion CleanupTopologyVersion) (bool, error) {
	if guildID == "" || channelID == "" || botUserID == "" || marker == "" || generation < 1 {
		return false, fmt.Errorf("invalid music notice intent scope")
	}

	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin music notice intent arm: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	current, active, err := lockCleanupTopology(ctx, tx, guildID, channelID)
	if err != nil {
		return false, fmt.Errorf("fence music notice intent arm: %w", err)
	}
	if !active || current != topologyVersion {
		return false, nil
	}

	// The authoritative config row serializes admission for this guild. Take a
	// fresh snapshot for the count after obtaining that lock. Older obligations
	// no longer count toward admission, but remain available to recovery.
	var matched int
	err = tx.QueryRowContext(ctx, `
		SELECT 1 FROM music_channels
		WHERE guild_id = $1 AND channel_id = $2 AND config_generation = $3 AND enabled
		FOR UPDATE
	`, guildID, channelID, generation).Scan(&matched)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock music notice config: %w", err)
	}

	var armedMarker string
	err = tx.QueryRowContext(ctx, `
		WITH arm_now AS (SELECT clock_timestamp() AS value)
		INSERT INTO music_notice_intents (
			guild_id, channel_id, bot_user_id, marker, config_generation, armed_at, available_at
		)
		SELECT $1, $2, $3, $4, $5, value, value + ($6 * interval '1 microsecond')
		FROM arm_now
		WHERE (
			SELECT count(*) FROM music_notice_intents
			WHERE guild_id = $1
			  AND armed_at > arm_now.value - ($7 * interval '1 microsecond')
		) < $8
		ON CONFLICT (marker) DO NOTHING
		RETURNING marker
	`, guildID, channelID, botUserID, marker, generation, musicNoticeIntentInitialDelay.Microseconds(),
		musicNoticeIntentAdmissionWindow.Microseconds(), musicNoticeIntentGuildLimit).Scan(&armedMarker)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("arm music notice intent: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit music notice intent arm: %w", err)
	}
	return true, nil
}

// ClaimDueMusicNoticeIntent leases at most one due intent from active, confirmed
// guilds and returns the lifetime that authorized the lease. An expired lease
// can be replaced with a fresh token without resetting scan progress.
func (d *Database) ClaimDueMusicNoticeIntent(ctx context.Context, confirmedGuildIDs []string) (*models.MusicNoticeIntent, CleanupTopologyVersion, error) {
	if len(confirmedGuildIDs) == 0 {
		return nil, CleanupTopologyVersion{}, nil
	}
	token, err := newMessageExpiryLeaseToken()
	if err != nil {
		return nil, CleanupTopologyVersion{}, fmt.Errorf("generate music notice intent lease token: %w", err)
	}

	var afterDue sql.NullTime
	var afterMarker string
	skippedGuilds := []string{}
	for {
		// Only discover candidates here. Taking an intent lock before the guild
		// lock would invert retirement's lock order. Walk past contended rows
		// without a fixed candidate limit that could hide other guilds.
		var guildID, channelID string
		var materialized bool
		err := d.db.QueryRowContext(ctx, `
			SELECT i.guild_id, i.channel_id, i.marker, GREATEST(i.available_at, i.lease_until), g.guild_id IS NOT NULL
			FROM music_notice_intents AS i
			LEFT JOIN cleanup_topology_guilds AS g ON g.guild_id = i.guild_id
			LEFT JOIN cleanup_topology_channels AS c ON c.guild_id = i.guild_id AND c.channel_id = i.channel_id
			WHERE NOT COALESCE(g.retired, FALSE) AND NOT COALESCE(c.retired, FALSE)
			  AND GREATEST(i.available_at, i.lease_until) <= statement_timestamp()
			  AND ($1::timestamptz IS NULL OR (GREATEST(i.available_at, i.lease_until), i.marker) > ($1, $2::text))
			  AND i.guild_id = ANY($3::text[]) AND i.guild_id <> ALL($4::text[])
			ORDER BY GREATEST(i.available_at, i.lease_until), i.marker
			LIMIT 1
		`, afterDue, afterMarker, confirmedGuildIDs, skippedGuilds).Scan(&guildID, &channelID, &afterMarker, &afterDue, &materialized)
		if err == sql.ErrNoRows {
			return nil, CleanupTopologyVersion{}, nil
		}
		if err != nil {
			return nil, CleanupTopologyVersion{}, fmt.Errorf("read due music notice intent scope: %w", err)
		}

		intent, topology, err := d.tryClaimMusicNoticeIntent(ctx, guildID, channelID, afterMarker, token, materialized)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == postgresLockNotAvailable {
			// The guild lock was busy. Skip other intents in that guild for
			// this claim, but retry it on the next poll.
			skippedGuilds = append(skippedGuilds, guildID)
			continue
		}
		if err != nil || intent != nil {
			return intent, topology, err
		}
	}
}

func (d *Database) tryClaimMusicNoticeIntent(ctx context.Context, guildID, channelID, marker, token string, materialized bool) (*models.MusicNoticeIntent, CleanupTopologyVersion, error) {
	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, CleanupTopologyVersion{}, fmt.Errorf("begin music notice intent claim: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if !materialized {
		// Pre-fence intents may not have a guild row. The unique insert has
		// no NOWAIT option; bound a wait on concurrent first materialization.
		if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout = '1ms'`); err != nil {
			return nil, CleanupTopologyVersion{}, fmt.Errorf("bound music notice claim fence creation: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO cleanup_topology_guilds (guild_id) VALUES ($1)
			ON CONFLICT (guild_id) DO NOTHING
		`, guildID); err != nil {
			return nil, CleanupTopologyVersion{}, fmt.Errorf("materialize music notice claim fence: %w", err)
		}
	}
	var locked int
	if err := tx.QueryRowContext(ctx, `
		SELECT 1 FROM cleanup_topology_guilds WHERE guild_id = $1 FOR UPDATE NOWAIT
	`, guildID).Scan(&locked); err != nil {
		return nil, CleanupTopologyVersion{}, fmt.Errorf("lock music notice claim fence: %w", err)
	}
	topology, active, err := scanCleanupTopology(tx.QueryRowContext(ctx, readCleanupTopologyQuery, guildID, channelID))
	if err != nil || !active {
		return nil, CleanupTopologyVersion{}, err
	}

	var intent models.MusicNoticeIntent
	err = tx.QueryRowContext(ctx, `
		WITH claim_now AS (SELECT clock_timestamp() AS value), due AS (
			SELECT marker FROM music_notice_intents
			WHERE marker = $1 AND guild_id = $2 AND channel_id = $3
			  AND GREATEST(available_at, lease_until) <= (SELECT value FROM claim_now)
			FOR UPDATE SKIP LOCKED
		)
		UPDATE music_notice_intents AS intent
		SET lease_token = $4,
		    lease_until = (SELECT value FROM claim_now) + ($5 * interval '1 microsecond'),
		    attempts = intent.attempts + 1
		FROM due
		WHERE intent.marker = due.marker
		RETURNING intent.guild_id, intent.channel_id, intent.bot_user_id, intent.marker,
		          intent.config_generation, intent.armed_at, intent.available_at,
		          COALESCE(intent.before_message_id, ''), intent.attempts, intent.lease_token, intent.lease_until
	`, marker, guildID, channelID, token, musicNoticeIntentLeaseDuration.Microseconds()).Scan(
		&intent.GuildID, &intent.ChannelID, &intent.BotUserID, &intent.Marker,
		&intent.ConfigGeneration, &intent.ArmedAt, &intent.AvailableAt,
		&intent.BeforeMessageID, &intent.Attempts, &intent.LeaseToken, &intent.LeaseUntil,
	)
	if err == sql.ErrNoRows {
		return nil, CleanupTopologyVersion{}, nil
	}
	if err != nil {
		return nil, CleanupTopologyVersion{}, fmt.Errorf("claim music notice intent: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, CleanupTopologyVersion{}, fmt.Errorf("commit music notice intent claim: %w", err)
	}
	return &intent, topology, nil
}

// RescheduleMusicNoticeIntent persists an exclusive history cursor and releases a
// live lease. An empty cursor starts a fresh scan; delays use the database clock.
// A guild sweep clears the token under the same row lock, fencing late settlement.
// stillCurrent has the same requirements as in PromoteMusicNoticeIntent.
func (d *Database) RescheduleMusicNoticeIntent(ctx context.Context, marker, leaseToken, beforeMessageID string, retryDelay time.Duration, stillCurrent func() bool) (bool, error) {
	if leaseToken == "" || retryDelay < 0 || stillCurrent == nil {
		return false, fmt.Errorf("invalid music notice intent reschedule")
	}

	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin music notice intent reschedule: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var rescheduledMarker string
	err = tx.QueryRowContext(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT marker, lease_token, lease_until
			FROM music_notice_intents WHERE marker = $1 FOR UPDATE
		)
		UPDATE music_notice_intents AS intent
		SET before_message_id = NULLIF($3, ''),
		    available_at = clock_timestamp() + ($4 * interval '1 microsecond'),
		    lease_token = NULL,
		    lease_until = NULL
		FROM locked
		WHERE intent.marker = locked.marker
		  AND locked.lease_token = $2 AND locked.lease_until > clock_timestamp()
		RETURNING intent.marker
	`, marker, leaseToken, beforeMessageID, retryDelay.Microseconds()).Scan(&rescheduledMarker)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reschedule music notice intent: %w", err)
	}
	if !stillCurrent() {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit music notice intent reschedule: %w", err)
	}
	return true, nil
}

// PromoteMusicNoticeIntent atomically transfers an intent to an exact notice expiry.
// The original sender may pass an empty token for an unleased intent; recovery must
// pass a live lease token. The caller must verify the Discord message identity and
// supply its creation timestamp and one-minute expiry, and the topology version
// from arming or claiming the intent. A stale lifetime or intent is a no-op.
// stillCurrent must be non-nil and only check the local lifetime; it runs under
// database locks and must not wait on the transaction or other work needing those locks.
// A false result from stillCurrent rolls back settlement and returns false, nil.
func (d *Database) PromoteMusicNoticeIntent(ctx context.Context, marker, leaseToken, messageID string, createdAt, expiresAt time.Time, expectedTopology CleanupTopologyVersion, stillCurrent func() bool) (bool, error) {
	if messageID == "" || createdAt.IsZero() || expiresAt.Sub(createdAt) != time.Minute {
		return false, fmt.Errorf("invalid music notice expiry")
	}
	if stillCurrent == nil {
		return false, fmt.Errorf("missing music notice promotion lifetime check")
	}

	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin music notice intent promotion: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Resolve the original marker's scope without locking the intent. The
	// guild fence must precede both the intent and expiry locks.
	var guildID, channelID string
	var generation int64
	err = tx.QueryRowContext(ctx, `
		SELECT guild_id, channel_id, config_generation FROM music_notice_intents WHERE marker = $1
	`, marker).Scan(&guildID, &channelID, &generation)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read music notice intent scope: %w", err)
	}
	current, active, err := lockCleanupTopology(ctx, tx, guildID, channelID)
	if err != nil {
		return false, fmt.Errorf("fence music notice intent promotion: %w", err)
	}
	if !active || current != expectedTopology || !stillCurrent() {
		return false, nil
	}

	// Recheck the observed scope and original lease after the fence wait.
	// A failed expiry write rolls the intent deletion back.
	var takenMarker string
	err = tx.QueryRowContext(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT marker, lease_token, lease_until
			FROM music_notice_intents
			WHERE marker = $1 AND guild_id = $3 AND channel_id = $4 AND config_generation = $5
			FOR UPDATE
		)
		DELETE FROM music_notice_intents AS intent
		USING locked
		WHERE intent.marker = locked.marker
		  AND locked.lease_token IS NOT DISTINCT FROM NULLIF($2, '')
		  AND (locked.lease_token IS NULL OR locked.lease_until > clock_timestamp())
		RETURNING intent.marker
	`, marker, leaseToken, guildID, channelID, generation).Scan(&takenMarker)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("take music notice intent for promotion: %w", err)
	}

	// A timer backfill may already have queued the exact Discord message. The
	// notice takes ownership of that schedule, but never rewrites a notice or
	// touches any expiry in another scope.
	var storedMessageID string
	err = tx.QueryRowContext(ctx, `
		INSERT INTO message_expiries (
			guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation
		)
		VALUES ($1, $2, $3, $4, $5, $6, $6, $7)
		ON CONFLICT (message_id) DO UPDATE
		SET source = EXCLUDED.source,
		    created_at = EXCLUDED.created_at,
		    expires_at = EXCLUDED.expires_at,
		    available_at = EXCLUDED.available_at,
		    config_generation = EXCLUDED.config_generation,
		    attempts = 0,
		    state = 'pending',
		    lease_token = NULL,
		    lease_until = NULL,
		    worker_id = NULL,
		    last_error = NULL,
		    updated_at = CURRENT_TIMESTAMP
		WHERE message_expiries.source <> EXCLUDED.source
		  AND message_expiries.guild_id = EXCLUDED.guild_id
		  AND message_expiries.channel_id = EXCLUDED.channel_id
		RETURNING message_id
	`, guildID, channelID, messageID, models.MessageExpirySourceMusicURLNotice, createdAt, expiresAt, generation).Scan(&storedMessageID)
	if err == sql.ErrNoRows {
		// ON CONFLICT holds the row lock even when its UPDATE is skipped.
		var fits bool
		err = tx.QueryRowContext(ctx, `
			SELECT guild_id = $2 AND channel_id = $3 AND source = $4
			FROM message_expiries WHERE message_id = $1
		`, messageID, guildID, channelID, models.MessageExpirySourceMusicURLNotice).Scan(&fits)
		if err == nil && !fits {
			return false, fmt.Errorf("music notice expiry conflicts with an existing message scope")
		}
	}
	if err != nil {
		return false, fmt.Errorf("persist promoted music notice expiry: %w", err)
	}
	// The expiry write may have blocked after the check under the guild fence.
	if !stillCurrent() {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit music notice intent promotion: %w", err)
	}
	return true, nil
}

// RetireClaimedMusicNoticeIntent deletes only the exact intent under a live recovery
// lease. It cannot consume dormant evidence after the sweep clears that lease.
// stillCurrent has the same requirements as in PromoteMusicNoticeIntent.
func (d *Database) RetireClaimedMusicNoticeIntent(ctx context.Context, marker, leaseToken string, stillCurrent func() bool) (bool, error) {
	if marker == "" || leaseToken == "" || stillCurrent == nil {
		return false, fmt.Errorf("invalid music notice intent retirement")
	}

	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin music notice intent retirement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var retiredMarker string
	err = tx.QueryRowContext(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT marker, lease_token, lease_until
			FROM music_notice_intents WHERE marker = $1 FOR UPDATE
		)
		DELETE FROM music_notice_intents AS intent
		USING locked
		WHERE intent.marker = locked.marker
		  AND locked.lease_token = $2 AND locked.lease_until > clock_timestamp()
		RETURNING intent.marker
	`, marker, leaseToken).Scan(&retiredMarker)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("retire claimed music notice intent: %w", err)
	}
	if !stillCurrent() {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit music notice intent retirement: %w", err)
	}
	return true, nil
}

// AbandonMusicNoticeIntent retires an unleased arm when the caller knows no notice was created.
func (d *Database) AbandonMusicNoticeIntent(ctx context.Context, marker string) (bool, error) {
	var abandonedMarker string
	err := d.db.QueryRowContext(ctx, `
		DELETE FROM music_notice_intents WHERE marker = $1 AND lease_token IS NULL
		RETURNING marker
	`, marker).Scan(&abandonedMarker)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("abandon music notice intent: %w", err)
	}
	return true, nil
}
