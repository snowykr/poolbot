package database

import (
	"context"
	"database/sql"
	"fmt"
	"time"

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
// The caller must supply a fresh cryptographically random marker. Only true with a
// nil error authorizes sending; even an uncertain commit never authorizes a retry.
func (d *Database) ArmMusicNoticeIntent(ctx context.Context, guildID, channelID, botUserID, marker string, generation int64) (bool, error) {
	if guildID == "" || channelID == "" || botUserID == "" || marker == "" || generation < 1 {
		return false, fmt.Errorf("invalid music notice intent scope")
	}

	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin music notice intent arm: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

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

// ClaimDueMusicNoticeIntent leases at most one due intent. An expired lease can
// be replaced directly, with a fresh token and without resetting scan progress.
func (d *Database) ClaimDueMusicNoticeIntent(ctx context.Context) (*models.MusicNoticeIntent, error) {
	token, err := newMessageExpiryLeaseToken()
	if err != nil {
		return nil, fmt.Errorf("generate music notice intent lease token: %w", err)
	}

	var intent models.MusicNoticeIntent
	err = d.db.QueryRowContext(ctx, `
		WITH claim_now AS (SELECT clock_timestamp() AS value), due AS (
			SELECT marker FROM music_notice_intents
			WHERE GREATEST(available_at, lease_until) <= (SELECT value FROM claim_now)
			ORDER BY GREATEST(available_at, lease_until), marker
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE music_notice_intents AS intent
		SET lease_token = $1,
		    lease_until = (SELECT value FROM claim_now) + ($2 * interval '1 microsecond'),
		    attempts = intent.attempts + 1
		FROM due
		WHERE intent.marker = due.marker
		RETURNING intent.guild_id, intent.channel_id, intent.bot_user_id, intent.marker,
		          intent.config_generation, intent.armed_at, intent.available_at,
		          COALESCE(intent.before_message_id, ''), intent.attempts, intent.lease_token, intent.lease_until
	`, token, musicNoticeIntentLeaseDuration.Microseconds()).Scan(
		&intent.GuildID, &intent.ChannelID, &intent.BotUserID, &intent.Marker,
		&intent.ConfigGeneration, &intent.ArmedAt, &intent.AvailableAt,
		&intent.BeforeMessageID, &intent.Attempts, &intent.LeaseToken, &intent.LeaseUntil,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim music notice intent: %w", err)
	}
	return &intent, nil
}

// RescheduleMusicNoticeIntent persists an exclusive history cursor and releases a
// live lease. An empty cursor starts a fresh scan; delays use the database clock.
func (d *Database) RescheduleMusicNoticeIntent(ctx context.Context, marker, leaseToken, beforeMessageID string, retryDelay time.Duration) (bool, error) {
	if leaseToken == "" || retryDelay < 0 {
		return false, fmt.Errorf("invalid music notice intent reschedule")
	}

	var rescheduledMarker string
	err := d.db.QueryRowContext(ctx, `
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
	return true, nil
}

// PromoteMusicNoticeIntent atomically transfers an intent to an exact notice expiry.
// The original sender may pass an empty token for an unleased intent; recovery must
// pass a live lease token. The caller must verify the Discord message identity and
// supply its creation timestamp and one-minute expiry. Missing/stale intents are no-ops.
func (d *Database) PromoteMusicNoticeIntent(ctx context.Context, marker, leaseToken, messageID string, createdAt, expiresAt time.Time) (bool, error) {
	if messageID == "" || createdAt.IsZero() || expiresAt.Sub(createdAt) != time.Minute {
		return false, fmt.Errorf("invalid music notice expiry")
	}

	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin music notice intent promotion: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Fence after locking the intent, before taking any expiry lock. Retiring
	// the intent here is safe: a failed expiry write rolls the deletion back.
	var guildID, channelID string
	var generation int64
	err = tx.QueryRowContext(ctx, `
		WITH locked AS MATERIALIZED (
			SELECT marker, lease_token, lease_until
			FROM music_notice_intents WHERE marker = $1 FOR UPDATE
		)
		DELETE FROM music_notice_intents AS intent
		USING locked
		WHERE intent.marker = locked.marker
		  AND locked.lease_token IS NOT DISTINCT FROM NULLIF($2, '')
		  AND (locked.lease_token IS NULL OR locked.lease_until > clock_timestamp())
		RETURNING intent.guild_id, intent.channel_id, intent.config_generation
	`, marker, leaseToken).Scan(&guildID, &channelID, &generation)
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
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit music notice intent promotion: %w", err)
	}
	return true, nil
}

// RetireClaimedMusicNoticeIntent deletes only the exact intent under a live recovery lease.
func (d *Database) RetireClaimedMusicNoticeIntent(ctx context.Context, marker, leaseToken string) (bool, error) {
	if marker == "" || leaseToken == "" {
		return false, fmt.Errorf("invalid music notice intent retirement")
	}

	var retiredMarker string
	err := d.db.QueryRowContext(ctx, `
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
