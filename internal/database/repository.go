package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

const (
	messageExpiryClaimLimit          = 100
	messageExpiryLeaseDuration       = 2 * time.Minute
	messageExpiryDeleteLeaseDuration = 10 * time.Minute
)

// ErrProbeTTSStateChanged reports that live TTS state diverged before probe setup could safely overwrite it.
var ErrProbeTTSStateChanged = errors.New("probe TTS state changed concurrently")

// ErrCleanupPermissionSuspended reports that a suspended policy must be resumed before replacement.
var ErrCleanupPermissionSuspended = errors.New("cleanup permission is suspended")

// CleanupPolicyCommitError reports an indeterminate commit of a cleanup policy mutation.
// PolicyRevision identifies the attempted write, not proof that it committed.
// An old or absent durable row does not prove rollback.
type CleanupPolicyCommitError struct {
	PolicyRevision int64
	err            error
}

func (e *CleanupPolicyCommitError) Error() string {
	return fmt.Sprintf("cleanup policy commit outcome unknown for revision %d: %v", e.PolicyRevision, e.err)
}

func (e *CleanupPolicyCommitError) Unwrap() error { return e.err }

func commitCleanupPolicy(ctx context.Context, tx *sql.Tx, policyRevision int64) error {
	if err := ctx.Err(); err != nil {
		return err // No COMMIT has been attempted.
	}
	err := tx.Commit()
	// Each caller commits at most once, so ErrTxDone here can only be a rollback
	// by database/sql. pgx also identifies a ROLLBACK response or a failure to send.
	if err == nil || err == sql.ErrTxDone || errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
		return err
	}

	var serverErr *pgconn.PgError
	if errors.As(err, &serverErr) && serverErr.SeverityUnlocalized == "ERROR" {
		switch serverErr.Code {
		case "23502", "23503", "23505", "23514", "23P01", "40001", "40P01":
			// Integrity checks and explicit serialization/deadlock aborts reject COMMIT.
			return err
		}
	}
	// pgx can return a bare context.Canceled after sending COMMIT. Neither it
	// nor an arbitrary server error (e.g. 40003 or connection termination) proves rollback.
	return &CleanupPolicyCommitError{PolicyRevision: policyRevision, err: err}
}

func normalizeTrimmedOptionalString(value *string) *string {
	if value == nil {
		return nil
	}

	trimmed := strings.TrimSpace(*value)
	if trimmed == "" {
		return nil
	}

	return &trimmed
}

func nullableUTCTimePtr(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	normalized := value.Time.UTC()
	return &normalized
}

const channelConfigColumns = `id, guild_id, channel_id, enabled, option, interval, config_generation, policy_revision,
	denied_attempts, denied_retry_at, permission_suspended_at, last_activity, created_at, updated_at`

// GetChannelConfig returns the stored cleanup configuration for a channel.
func (d *Database) GetChannelConfig(guildID, channelID string) (*models.Channel, error) {
	return d.GetChannelConfigContext(context.Background(), guildID, channelID)
}

// GetChannelConfigContext reads the stored cleanup configuration with caller cancellation.
func (d *Database) GetChannelConfigContext(ctx context.Context, guildID, channelID string) (*models.Channel, error) {
	query := `SELECT ` + channelConfigColumns + ` FROM channels WHERE guild_id = $1 AND channel_id = $2`

	var ch models.Channel
	if err := scanChannel(d.db.QueryRowContext(ctx, query, guildID, channelID), &ch); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get channel config: %w", err)
	}
	return &ch, nil
}

// RecordCleanupPermissionDenial records one denial against the observed policy and attempt count.
// It returns the updated channel, or nil on a CAS miss. The final denial suspends the policy instead of scheduling a retry.
func (d *Database) RecordCleanupPermissionDenial(ctx context.Context, guildID, channelID string, policyRevision int64, observedAttempts int, retryAt time.Time) (*models.Channel, error) {
	query := `
		UPDATE channels
		SET denied_attempts = denied_attempts + 1,
		    denied_retry_at = CASE WHEN denied_attempts + 1 < $5 THEN $6::timestamptz END,
		    permission_suspended_at = CASE WHEN denied_attempts + 1 = $5 THEN clock_timestamp() END
		WHERE guild_id = $1 AND channel_id = $2
		  AND enabled = true
		  AND policy_revision = $3
		  AND denied_attempts = $4
		  AND denied_attempts < $5
		  AND permission_suspended_at IS NULL
		RETURNING ` + channelConfigColumns

	var ch models.Channel
	err := scanChannel(d.db.QueryRowContext(ctx, query, guildID, channelID, policyRevision, observedAttempts,
		models.CleanupPermissionDenialLimit, retryAt.UTC()), &ch)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to record cleanup permission denial: %w", err)
	}
	return &ch, nil
}

// ReactivateCleanupPermissionSuspension clears a suspended policy after the caller verifies permissions.
// A stale or already resumed policy returns nil. Timer rows still belonging to the policy keep their schedule.
// An indeterminate commit returns a wrapped *CleanupPolicyCommitError.
func (d *Database) ReactivateCleanupPermissionSuspension(ctx context.Context, guildID, channelID string, policyRevision int64, now time.Time) (*models.Channel, error) {
	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("failed to begin cleanup permission reactivation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Lock the channel before taking the snapshot that will requeue expiries. An enqueue
	// that already holds a share lock may commit a timer row while this lock is waiting.
	var channelRowID int64
	err = tx.QueryRowContext(ctx, `
		SELECT id
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
		  AND enabled = true
		  AND policy_revision = $3
		  AND permission_suspended_at IS NOT NULL
		FOR UPDATE
	`, guildID, channelID, policyRevision).Scan(&channelRowID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to lock suspended cleanup policy: %w", err)
	}

	query := `
		WITH reactivated AS (
			UPDATE channels
			SET policy_revision = nextval('channels_policy_revision_seq'),
			    config_generation = config_generation + 1,
			    denied_attempts = DEFAULT,
			    denied_retry_at = DEFAULT,
			    permission_suspended_at = DEFAULT,
			    last_activity = CASE WHEN LOWER(TRIM(option)) IN ('inactive', 'periodic') THEN $2::timestamptz ELSE last_activity END,
			    updated_at = CURRENT_TIMESTAMP
			WHERE id = $1
			RETURNING ` + channelConfigColumns + `
		), requeued AS (
			UPDATE message_expiries
			SET config_generation = channels.config_generation,
			    state = 'pending',
			    lease_token = NULL,
			    lease_until = NULL,
			    worker_id = NULL,
			    updated_at = CURRENT_TIMESTAMP
			FROM reactivated AS channels
			WHERE ` + messageExpiryTimerPolicyMatch + `
			  AND message_expiries.config_generation = channels.config_generation - 1
			  AND message_expiries.state IN ('pending', 'leased', 'deleting')
		)
		SELECT ` + channelConfigColumns + ` FROM reactivated`

	var ch models.Channel
	if err := scanChannel(tx.QueryRowContext(ctx, query, channelRowID, normalizeLastActivityTimestamp(now)), &ch); err != nil {
		return nil, fmt.Errorf("failed to reactivate cleanup permission suspension: %w", err)
	}
	if err := commitCleanupPolicy(ctx, tx, ch.PolicyRevision); err != nil {
		return nil, fmt.Errorf("failed to commit cleanup permission reactivation: %w", err)
	}
	return &ch, nil
}

// UpsertChannelConfig inserts or updates a channel cleanup configuration.
func (d *Database) UpsertChannelConfig(config *models.ChannelConfig) error {
	query := `
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT(guild_id, channel_id)
		DO UPDATE SET
			enabled = excluded.enabled,
			option = excluded.option,
			interval = excluded.interval,
			config_generation = channels.config_generation + 1,
			last_activity = CASE
				WHEN excluded.last_activity IS NOT NULL THEN excluded.last_activity
				ELSE channels.last_activity
			END,
			updated_at = CURRENT_TIMESTAMP
		RETURNING config_generation
	`

	var generation int64
	err := d.db.QueryRow(query,
		config.GuildID,
		config.ChannelID,
		config.Enabled,
		config.Option,
		config.Interval,
		config.LastActivity,
	).Scan(&generation)

	if err != nil {
		return fmt.Errorf("failed to upsert channel config: %w", err)
	}

	config.ConfigGeneration = int64Ptr(generation)

	return nil
}

// ReplaceChannelConfig replaces a channel cleanup configuration with normalized values.
// An indeterminate commit of an enabled replacement returns a wrapped *CleanupPolicyCommitError.
func (d *Database) ReplaceChannelConfig(ctx context.Context, config *models.ChannelConfig, now time.Time) error {
	if config == nil {
		return fmt.Errorf("channel config is nil")
	}

	option := strings.TrimSpace(strings.ToLower(config.Option))
	normalizedNow := normalizeLastActivityTimestamp(now)
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin channel config replacement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if !config.Enabled || option == "off" {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2`,
			config.GuildID,
			config.ChannelID,
		); err != nil {
			return fmt.Errorf("failed to replace channel config: %w", err)
		}

		return tx.Commit()
	}

	var lastActivity *time.Time
	switch option {
	case "inactive":
		if config.Interval <= 0 {
			return fmt.Errorf("inactive cleanup interval must be greater than 0: %d", config.Interval)
		}
		lastActivity = &normalizedNow
	case "timer":
		if config.Interval < models.TimerCleanupMinimumIntervalSeconds {
			return fmt.Errorf("timer cleanup interval must be at least %d seconds: %d", models.TimerCleanupMinimumIntervalSeconds, config.Interval)
		}
		if config.Interval > models.TimerCleanupMaximumIntervalSeconds {
			return fmt.Errorf("timer cleanup interval must be at most %d seconds: %d", models.TimerCleanupMaximumIntervalSeconds, config.Interval)
		}
		lastActivity = nil
	default:
		return fmt.Errorf("unsupported channel config option: %q", config.Option)
	}

	query := `
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT(guild_id, channel_id)
		DO UPDATE SET
			enabled = excluded.enabled,
			option = excluded.option,
			interval = excluded.interval,
			config_generation = channels.config_generation + 1,
			policy_revision = nextval('channels_policy_revision_seq'),
			denied_attempts = DEFAULT,
			denied_retry_at = DEFAULT,
			permission_suspended_at = DEFAULT,
			last_activity = excluded.last_activity,
			updated_at = CURRENT_TIMESTAMP
		WHERE channels.permission_suspended_at IS NULL
		RETURNING config_generation, policy_revision
	`

	var generation, policyRevision int64
	if err := tx.QueryRowContext(ctx, query,
		config.GuildID,
		config.ChannelID,
		true,
		option,
		config.Interval,
		lastActivity,
	).Scan(&generation, &policyRevision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrCleanupPermissionSuspended
		}
		return fmt.Errorf("failed to replace channel config: %w", err)
	}

	if err := commitCleanupPolicy(ctx, tx, policyRevision); err != nil {
		return fmt.Errorf("commit channel config replacement: %w", err)
	}
	config.ConfigGeneration = int64Ptr(generation)

	return nil
}

// ReplaceTimerConfigAndRequeueMessageExpiries atomically persists a timer config update and requeues active expiry rows.
// An indeterminate commit returns a wrapped *CleanupPolicyCommitError.
func (d *Database) ReplaceTimerConfigAndRequeueMessageExpiries(ctx context.Context, config *models.ChannelConfig) error {
	if config == nil {
		return fmt.Errorf("channel config is nil")
	}
	option := strings.TrimSpace(strings.ToLower(config.Option))
	if !config.Enabled || option != "timer" {
		return fmt.Errorf("timer config is required for atomic timer requeue: enabled=%t option=%q", config.Enabled, config.Option)
	}
	if config.Interval < models.TimerCleanupMinimumIntervalSeconds {
		return fmt.Errorf("timer cleanup interval must be at least %d seconds: %d", models.TimerCleanupMinimumIntervalSeconds, config.Interval)
	}
	if config.Interval > models.TimerCleanupMaximumIntervalSeconds {
		return fmt.Errorf("timer cleanup interval must be at most %d seconds: %d", models.TimerCleanupMaximumIntervalSeconds, config.Interval)
	}

	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin atomic timer config requeue transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	query := `
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT(guild_id, channel_id)
		DO UPDATE SET
			enabled = excluded.enabled,
			option = excluded.option,
			interval = excluded.interval,
			config_generation = channels.config_generation + 1,
			policy_revision = nextval('channels_policy_revision_seq'),
			denied_attempts = DEFAULT,
			denied_retry_at = DEFAULT,
			permission_suspended_at = DEFAULT,
			last_activity = excluded.last_activity,
			updated_at = CURRENT_TIMESTAMP
		WHERE channels.permission_suspended_at IS NULL
		RETURNING config_generation, policy_revision
	`

	var generation, policyRevision int64
	if err := tx.QueryRowContext(ctx, query,
		config.GuildID,
		config.ChannelID,
		true,
		option,
		config.Interval,
		nil,
	).Scan(&generation, &policyRevision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrCleanupPermissionSuspended
		}
		return fmt.Errorf("failed to replace timer config atomically: %w", err)
	}

	result, err := tx.ExecContext(ctx, `
		UPDATE message_expiries
		SET expires_at = created_at + ($3 * interval '1 microsecond'),
		    available_at = created_at + ($3 * interval '1 microsecond'),
		    config_generation = $4,
		    attempts = CASE WHEN state IN ('leased', 'deleting') THEN 0 ELSE attempts END,
		    state = 'pending',
		    lease_token = NULL,
		    lease_until = NULL,
		    worker_id = NULL,
		    last_error = CASE WHEN state IN ('leased', 'deleting') THEN NULL ELSE last_error END,
		    updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $1
		  AND channel_id = $2
		  AND state IN ('pending', 'leased', 'deleting')
		  AND source <> 'music_url_notice'
	`, config.GuildID, config.ChannelID, (time.Duration(config.Interval) * time.Second).Microseconds(), generation)
	if err != nil {
		return fmt.Errorf("failed to atomically requeue message expiries for channel: %w", err)
	}
	if _, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("failed to get atomically requeued rows affected: %w", err)
	}

	if err := commitCleanupPolicy(ctx, tx, policyRevision); err != nil {
		return fmt.Errorf("failed to commit atomic timer config requeue transaction: %w", err)
	}
	committed = true
	config.ConfigGeneration = int64Ptr(generation)

	return nil
}

// RemoveChannelConfigAndInvalidateMessageExpiries removes a channel config and its queued expiry rows in one transaction.
func (d *Database) RemoveChannelConfigAndInvalidateMessageExpiries(guildID, channelID string) error {
	tx, err := d.db.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin atomic config remove and expiry invalidation transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	result, err := tx.Exec(`DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2`, guildID, channelID)
	if err != nil {
		return fmt.Errorf("failed to atomically remove channel config: %w", err)
	}
	if _, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("failed to get atomically removed channel config rows affected: %w", err)
	}

	result, err = tx.Exec(`DELETE FROM message_expiries WHERE guild_id = $1 AND channel_id = $2 AND source <> 'music_url_notice'`, guildID, channelID)
	if err != nil {
		return fmt.Errorf("failed to atomically invalidate message expiries for channel: %w", err)
	}
	if _, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("failed to get atomically invalidated message expiry rows affected: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit atomic config remove and expiry invalidation transaction: %w", err)
	}
	committed = true

	return nil
}

// RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries removes a matching timer config and its queued expiry rows in one transaction.
func (d *Database) RemoveTimerConfigIfMatchesAndInvalidateMessageExpiries(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
	if expectedConfigGeneration < 1 {
		expectedConfigGeneration = 1
	}
	return d.removeTimerConfigIfMatchesAndInvalidateMessageExpiries(context.Background(), guildID, channelID, expectedInterval, expectedConfigGeneration, nil)
}

// RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries also requires the exact policy revision.
func (d *Database) RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(ctx context.Context, guildID, channelID string, expectedInterval int, expectedConfigGeneration, expectedPolicyRevision int64) (bool, error) {
	return d.removeTimerConfigIfMatchesAndInvalidateMessageExpiries(ctx, guildID, channelID, expectedInterval, expectedConfigGeneration, &expectedPolicyRevision)
}

func (d *Database) removeTimerConfigIfMatchesAndInvalidateMessageExpiries(ctx context.Context, guildID, channelID string, expectedInterval int, expectedConfigGeneration int64, expectedPolicyRevision *int64) (bool, error) {
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("failed to begin atomic timer config remove and expiry invalidation transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	result, err := tx.ExecContext(ctx, `
		DELETE FROM channels
		WHERE guild_id = $1 AND channel_id = $2
		  AND enabled = true AND LOWER(TRIM(option)) = 'timer'
		  AND interval = $3 AND config_generation = $4
		  AND ($5::bigint IS NULL OR policy_revision = $5)
	`, guildID, channelID, expectedInterval, expectedConfigGeneration, expectedPolicyRevision)
	if err != nil {
		return false, fmt.Errorf("failed to atomically remove matching timer config: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get atomically removed matching timer config rows affected: %w", err)
	}
	if rowsAffected == 0 {
		return false, nil
	}

	result, err = tx.ExecContext(ctx, `DELETE FROM message_expiries WHERE guild_id = $1 AND channel_id = $2 AND source <> 'music_url_notice'`, guildID, channelID)
	if err != nil {
		return false, fmt.Errorf("failed to atomically invalidate message expiries for matching timer config: %w", err)
	}
	if _, err := result.RowsAffected(); err != nil {
		return false, fmt.Errorf("failed to get atomically invalidated matching timer expiry rows affected: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("failed to commit atomic timer config remove and expiry invalidation transaction: %w", err)
	}
	committed = true

	return true, nil
}

// UpdateLastActivity updates the last activity timestamp for a channel.
func (d *Database) UpdateLastActivity(guildID, channelID string, lastActivity *time.Time) error {
	query := `
		UPDATE channels
		SET last_activity = $1, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $2 AND channel_id = $3
	`

	result, err := d.db.Exec(query, lastActivity, guildID, channelID)
	if err != nil {
		return fmt.Errorf("failed to update last activity: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("no rows updated for guild_id=%s, channel_id=%s", guildID, channelID)
	}

	return nil
}

// UpdateLastActivityIfInactiveAndEnabled updates last activity for active inactive-mode rows only.
func (d *Database) UpdateLastActivityIfInactiveAndEnabled(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
	if lastActivity == nil {
		return nil, nil
	}

	normalized := normalizeLastActivityTimestamp(*lastActivity)
	lastActivity = &normalized

	query := `
		UPDATE channels
		SET last_activity = $1,
		    config_generation = config_generation + 1,
		    updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $2
		  AND channel_id = $3
		  AND enabled = true
		  AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND (last_activity IS NULL OR last_activity < $1)
		RETURNING 'inactive', interval, config_generation
	`

	var decision models.InactiveRearmDecision
	err := d.db.QueryRow(query, lastActivity, guildID, channelID).Scan(
		&decision.Option,
		&decision.Interval,
		&decision.ConfigGeneration,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to conditionally update last activity: %w", err)
	}

	return &decision, nil
}

// ClearLastActivityIfMatches clears last activity when the stored value matches the expected snapshot.
func (d *Database) ClearLastActivityIfMatches(guildID, channelID string, expected *time.Time) (bool, error) {
	if expected != nil {
		normalized := normalizeLastActivityTimestamp(*expected)
		expected = &normalized
	}

	query := `
		UPDATE channels
		SET last_activity = NULL, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $1
		  AND channel_id = $2
		  AND last_activity IS NOT DISTINCT FROM $3
	`

	result, err := d.db.Exec(query, guildID, channelID, expected)
	if err != nil {
		return false, fmt.Errorf("failed to conditionally clear last activity: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected > 0, nil
}

// AdvanceInactiveActivity advances activity for an observed inactive policy, or returns nil on a CAS miss.
// protectArmed also lets the exact observed arm advance its generation without moving its timestamp backward.
func (d *Database) AdvanceInactiveActivity(ctx context.Context, expected models.Channel, at time.Time, protectArmed bool) (*models.Channel, error) {
	if !isEnabledInactivePolicy(expected) {
		return nil, nil
	}

	var protectedArm *time.Time
	if protectArmed && expected.LastActivity != nil {
		normalized := normalizeLastActivityTimestamp(*expected.LastActivity)
		protectedArm = &normalized
	}

	query := `
		UPDATE channels
		SET last_activity = GREATEST(last_activity, $6::timestamptz),
		    config_generation = config_generation + 1,
		    updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $1 AND channel_id = $2
		  AND enabled = true AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND interval = $3 AND config_generation = $4 AND policy_revision = $5
		  AND (last_activity IS NULL OR last_activity < $6 OR last_activity = $7::timestamptz)
		RETURNING ` + channelConfigColumns

	var ch models.Channel
	err := scanChannel(d.db.QueryRowContext(ctx, query, expected.GuildID, expected.ChannelID, expected.Interval,
		expected.ConfigGeneration, expected.PolicyRevision, normalizeLastActivityTimestamp(at), protectedArm), &ch)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to advance inactive activity: %w", err)
	}
	return &ch, nil
}

// ClearInactiveActivityIfCurrent clears the exact eligible arm without changing its policy identity.
func (d *Database) ClearInactiveActivityIfCurrent(ctx context.Context, expected models.Channel) (bool, error) {
	if !isEnabledInactivePolicy(expected) || expected.LastActivity == nil || expected.PermissionSuspendedAt != nil {
		return false, nil
	}

	query := `
		UPDATE channels
		SET last_activity = NULL, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $1 AND channel_id = $2
		  AND enabled = true AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND interval = $3 AND config_generation = $4 AND policy_revision = $5
		  AND last_activity = $6::timestamptz
		  AND denied_attempts = $7 AND denied_retry_at IS NOT DISTINCT FROM $8::timestamptz
		  AND permission_suspended_at IS NULL
		  AND (denied_retry_at IS NULL OR denied_retry_at <= clock_timestamp())
	`

	result, err := d.db.ExecContext(ctx, query, expected.GuildID, expected.ChannelID, expected.Interval,
		expected.ConfigGeneration, expected.PolicyRevision, normalizeLastActivityTimestamp(*expected.LastActivity),
		expected.DeniedAttempts, expected.DeniedRetryAt)
	if err != nil {
		return false, fmt.Errorf("failed to clear inactive activity: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get cleared inactive activity rows affected: %w", err)
	}
	return rowsAffected > 0, nil
}

// RemoveInactivePolicyIfCurrent deletes the exact observed inactive policy, including its arm and permission state.
// It returns false with no error when the snapshot is stale or the policy is absent.
func (d *Database) RemoveInactivePolicyIfCurrent(ctx context.Context, expected models.Channel) (bool, error) {
	if !isEnabledInactivePolicy(expected) {
		return false, nil
	}

	var lastActivity *time.Time
	if expected.LastActivity != nil {
		normalized := normalizeLastActivityTimestamp(*expected.LastActivity)
		lastActivity = &normalized
	}

	query := `
		DELETE FROM channels
		WHERE guild_id = $1 AND channel_id = $2
		  AND enabled = true AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND interval = $3 AND config_generation = $4 AND policy_revision = $5
		  AND last_activity IS NOT DISTINCT FROM $6::timestamptz
		  AND denied_attempts = $7 AND denied_retry_at IS NOT DISTINCT FROM $8::timestamptz
		  AND permission_suspended_at IS NOT DISTINCT FROM $9::timestamptz
	`

	result, err := d.db.ExecContext(ctx, query, expected.GuildID, expected.ChannelID, expected.Interval,
		expected.ConfigGeneration, expected.PolicyRevision, lastActivity,
		expected.DeniedAttempts, expected.DeniedRetryAt, expected.PermissionSuspendedAt)
	if err != nil {
		return false, fmt.Errorf("failed to remove inactive policy: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get removed inactive policy rows affected: %w", err)
	}
	return rowsAffected > 0, nil
}

func isEnabledInactivePolicy(ch models.Channel) bool {
	mode := strings.ToLower(strings.TrimSpace(ch.Option))
	return ch.Enabled && (mode == "inactive" || mode == "periodic")
}

// GetTTSChannelConfig returns the guild-scoped TTS access configuration for one guild.
func (d *Database) GetTTSChannelConfig(guildID string) (*models.TTSChannel, error) {
	query := `
		SELECT id, guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled, created_at, updated_at
		FROM tts_channels
		WHERE guild_id = $1
	`

	config := &models.TTSChannel{}
	if err := scanTTSChannel(d.db.QueryRow(query, guildID), config); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}

		return nil, fmt.Errorf("failed to get TTS channel config: %w", err)
	}

	return config, nil
}

// ListAllTTSChannelConfigs returns every stored guild-scoped TTS access configuration.
func (d *Database) ListAllTTSChannelConfigs() ([]*models.TTSChannel, error) {
	rows, err := d.db.Query(`
		SELECT id, guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled, created_at, updated_at
		FROM tts_channels
		ORDER BY guild_id, id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list TTS channel configs: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	configs := make([]*models.TTSChannel, 0)
	for rows.Next() {
		config := &models.TTSChannel{}
		if err := scanTTSChannel(rows, config); err != nil {
			return nil, fmt.Errorf("failed to scan TTS channel config: %w", err)
		}

		configs = append(configs, config)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate TTS channel configs: %w", err)
	}

	return configs, nil
}

// GetMusicChannelConfig returns the persisted music channel configuration for one guild.
func (d *Database) GetMusicChannelConfig(guildID string) (*models.MusicChannel, error) {
	return d.GetMusicChannelConfigContext(context.Background(), guildID)
}

// GetMusicChannelConfigContext loads the music channel until ctx is canceled.
func (d *Database) GetMusicChannelConfigContext(ctx context.Context, guildID string) (*models.MusicChannel, error) {
	query := `
		SELECT id, guild_id, channel_id, panel_message_id, panel_repost_after, config_generation, enabled, created_at, updated_at
		FROM music_channels
		WHERE guild_id = $1
	`

	config := &models.MusicChannel{}
	if err := scanMusicChannel(d.db.QueryRowContext(ctx, query, guildID), config); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}

		return nil, fmt.Errorf("failed to get music channel config: %w", err)
	}

	return config, nil
}

// ListAllMusicChannelConfigs returns enabled guild-scoped music channel configurations with a configured text channel.
func (d *Database) ListAllMusicChannelConfigs() ([]*models.MusicChannel, error) {
	rows, err := d.db.Query(`
		SELECT id, guild_id, channel_id, panel_message_id, panel_repost_after, config_generation, enabled, created_at, updated_at
		FROM music_channels
		WHERE enabled = TRUE AND channel_id IS NOT NULL AND btrim(channel_id) <> ''
		ORDER BY guild_id, id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list music channel configs: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	configs := make([]*models.MusicChannel, 0)
	for rows.Next() {
		config := &models.MusicChannel{}
		if err := scanMusicChannel(rows, config); err != nil {
			return nil, fmt.Errorf("failed to scan music channel config: %w", err)
		}
		configs = append(configs, config)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate music channel configs: %w", err)
	}

	return configs, nil
}

// ListAllTTSRoleGrantGuildIDs returns distinct guild IDs that still hold durable TTS role-grant ownership rows.
func (d *Database) ListAllTTSRoleGrantGuildIDs() ([]string, error) {
	rows, err := d.db.Query(`
		SELECT DISTINCT guild_id
		FROM tts_role_grants
		ORDER BY guild_id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list TTS role grant guild IDs: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	guildIDs := make([]string, 0)
	for rows.Next() {
		var guildID string
		if err := rows.Scan(&guildID); err != nil {
			return nil, fmt.Errorf("failed to scan TTS role grant guild ID: %w", err)
		}
		guildIDs = append(guildIDs, guildID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate TTS role grant guild IDs: %w", err)
	}

	return guildIDs, nil
}

// ListAllTTSRoleGrantRecoveryGuildIDs returns the guild IDs that currently have
// at least one persisted TTS role-grant recovery marker.
func (d *Database) ListAllTTSRoleGrantRecoveryGuildIDs() ([]string, error) {
	rows, err := d.db.Query(`
		SELECT DISTINCT guild_id
		FROM tts_role_grant_recoveries
		ORDER BY guild_id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list TTS role grant recovery guild IDs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	guildIDs := make([]string, 0)
	for rows.Next() {
		var guildID string
		if err := rows.Scan(&guildID); err != nil {
			return nil, fmt.Errorf("failed to scan TTS role grant recovery guild ID: %w", err)
		}
		guildIDs = append(guildIDs, guildID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate TTS role grant recovery guild IDs: %w", err)
	}
	return guildIDs, nil
}

// ListAllTTSRoleGrantReceiptGuildIDs returns the guild IDs that currently have
// at least one persisted TTS role-grant receipt marker.
func (d *Database) ListAllTTSRoleGrantReceiptGuildIDs() ([]string, error) {
	rows, err := d.db.Query(`
		SELECT DISTINCT guild_id
		FROM tts_role_grant_receipts
		ORDER BY guild_id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list TTS role grant receipt guild IDs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	guildIDs := make([]string, 0)
	for rows.Next() {
		var guildID string
		if err := rows.Scan(&guildID); err != nil {
			return nil, fmt.Errorf("failed to scan TTS role grant receipt guild ID: %w", err)
		}
		guildIDs = append(guildIDs, guildID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate TTS role grant receipt guild IDs: %w", err)
	}
	return guildIDs, nil
}

// ReplaceTTSChannelConfig overwrites the guild-scoped TTS access configuration for one guild.
func (d *Database) ReplaceTTSChannelConfig(config *models.TTSChannelConfig) (*models.TTSChannelConfig, error) {
	if config == nil {
		return nil, fmt.Errorf("tts channel config is nil")
	}
	normalizedChannelID := normalizeTrimmedOptionalString(config.ChannelID)
	normalizedExternalBotUserID := normalizeTrimmedOptionalString(config.ExternalBotUserID)
	normalizedChatRoleID := normalizeTrimmedOptionalString(config.ChatRoleID)

	query := `
		INSERT INTO tts_channels (guild_id, channel_id, external_tts_bot_user_id, chat_role_id, enabled)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT(guild_id)
		DO UPDATE SET
			channel_id = excluded.channel_id,
			external_tts_bot_user_id = excluded.external_tts_bot_user_id,
			chat_role_id = excluded.chat_role_id,
			enabled = excluded.enabled,
			config_generation = CASE
				WHEN tts_channels.channel_id IS DISTINCT FROM excluded.channel_id
					OR tts_channels.external_tts_bot_user_id IS DISTINCT FROM excluded.external_tts_bot_user_id
					OR tts_channels.chat_role_id IS DISTINCT FROM excluded.chat_role_id
					OR tts_channels.enabled IS DISTINCT FROM excluded.enabled
				THEN tts_channels.config_generation + 1
				ELSE tts_channels.config_generation
			END,
			updated_at = CASE
				WHEN tts_channels.channel_id IS DISTINCT FROM excluded.channel_id
					OR tts_channels.external_tts_bot_user_id IS DISTINCT FROM excluded.external_tts_bot_user_id
					OR tts_channels.chat_role_id IS DISTINCT FROM excluded.chat_role_id
					OR tts_channels.enabled IS DISTINCT FROM excluded.enabled
				THEN CURRENT_TIMESTAMP
				ELSE tts_channels.updated_at
			END
		RETURNING guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled
	`

	stored := &models.TTSChannelConfig{}
	if err := scanTTSChannelConfig(d.db.QueryRow(query,
		config.GuildID,
		normalizedChannelID,
		normalizedExternalBotUserID,
		normalizedChatRoleID,
		config.Enabled,
	), stored); err != nil {
		return nil, fmt.Errorf("failed to replace TTS channel config: %w", err)
	}

	*config = *stored

	return stored, nil
}

// DeleteTTSChannelConfig removes the guild-scoped TTS access configuration for one guild.
func (d *Database) DeleteTTSChannelConfig(guildID string) error {
	if _, err := d.db.Exec(`
		DELETE FROM tts_channels
		WHERE guild_id = $1
	`, guildID); err != nil {
		return fmt.Errorf("failed to delete TTS channel config: %w", err)
	}

	return nil
}

// RestoreTTSChannelConfig restores the full guild-scoped TTS access configuration snapshot for one guild.
func (d *Database) RestoreTTSChannelConfig(config *models.TTSChannel) error {
	if config == nil {
		return fmt.Errorf("tts channel snapshot is nil")
	}
	normalizedChannelID := normalizeTrimmedOptionalString(config.ChannelID)
	normalizedExternalBotUserID := normalizeTrimmedOptionalString(config.ExternalBotUserID)
	normalizedChatRoleID := normalizeTrimmedOptionalString(config.ChatRoleID)

	tx, err := d.db.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin TTS channel restore transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if _, err := tx.Exec(`
		DELETE FROM tts_channels
		WHERE guild_id = $1
	`, config.GuildID); err != nil {
		return fmt.Errorf("failed to delete probe TTS channel config before restore: %w", err)
	}

	if _, err := tx.Exec(`
		INSERT INTO tts_channels (
			id,
			guild_id,
			channel_id,
			external_tts_bot_user_id,
			chat_role_id,
			config_generation,
			enabled,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`,
		config.ID,
		config.GuildID,
		normalizedChannelID,
		normalizedExternalBotUserID,
		normalizedChatRoleID,
		config.ConfigGeneration,
		config.Enabled,
		config.CreatedAt,
		config.UpdatedAt,
	); err != nil {
		return fmt.Errorf("failed to insert restored TTS channel config: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit TTS channel restore transaction: %w", err)
	}

	return nil
}

// UpsertTTSChannelID updates only the configured TTS channel for one guild.
func (d *Database) UpsertTTSChannelID(guildID, channelID string) (*models.TTSChannelConfig, error) {
	normalizedChannelID := normalizeTrimmedOptionalString(&channelID)

	query := `
		INSERT INTO tts_channels (guild_id, channel_id, enabled)
		VALUES ($1, $2, TRUE)
		ON CONFLICT(guild_id)
		DO UPDATE SET
			channel_id = EXCLUDED.channel_id,
			enabled = TRUE,
			config_generation = CASE
				WHEN tts_channels.channel_id IS DISTINCT FROM EXCLUDED.channel_id
					OR tts_channels.enabled IS DISTINCT FROM TRUE
				THEN tts_channels.config_generation + 1
				ELSE tts_channels.config_generation
			END,
			updated_at = CASE
				WHEN tts_channels.channel_id IS DISTINCT FROM EXCLUDED.channel_id
					OR tts_channels.enabled IS DISTINCT FROM TRUE
				THEN CURRENT_TIMESTAMP
				ELSE tts_channels.updated_at
			END
		RETURNING guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled
	`

	stored := &models.TTSChannelConfig{}
	if err := scanTTSChannelConfig(d.db.QueryRow(query, guildID, normalizedChannelID), stored); err != nil {
		return nil, fmt.Errorf("failed to upsert TTS channel ID: %w", err)
	}

	return stored, nil
}

// UpsertMusicChannelID updates only the configured music text channel for one guild.
func (d *Database) UpsertMusicChannelID(guildID, channelID string) (*models.MusicChannelConfig, error) {
	normalizedChannelID := normalizeTrimmedOptionalString(&channelID)

	query := `
		INSERT INTO music_channels (guild_id, channel_id, enabled)
		VALUES ($1, $2, TRUE)
		ON CONFLICT(guild_id)
		DO UPDATE SET
			channel_id = EXCLUDED.channel_id,
			enabled = TRUE,
			panel_message_id = CASE
				WHEN music_channels.channel_id IS DISTINCT FROM EXCLUDED.channel_id
					OR music_channels.enabled IS DISTINCT FROM TRUE
				THEN NULL
				ELSE music_channels.panel_message_id
			END,
			panel_repost_after = CASE
				WHEN music_channels.channel_id IS DISTINCT FROM EXCLUDED.channel_id
					OR music_channels.enabled IS DISTINCT FROM TRUE
				THEN NULL
				ELSE music_channels.panel_repost_after
			END,
			config_generation = CASE
				WHEN music_channels.channel_id IS DISTINCT FROM EXCLUDED.channel_id
					OR music_channels.enabled IS DISTINCT FROM TRUE
				THEN music_channels.config_generation + 1
				ELSE music_channels.config_generation
			END,
			updated_at = CASE
				WHEN music_channels.channel_id IS DISTINCT FROM EXCLUDED.channel_id
					OR music_channels.enabled IS DISTINCT FROM TRUE
				THEN CURRENT_TIMESTAMP
				ELSE music_channels.updated_at
			END
		RETURNING guild_id, channel_id, panel_message_id, panel_repost_after, config_generation, enabled
	`

	stored := &models.MusicChannelConfig{}
	if err := scanMusicChannelConfig(d.db.QueryRow(query, guildID, normalizedChannelID), stored); err != nil {
		return nil, fmt.Errorf("failed to upsert music channel ID: %w", err)
	}

	return stored, nil
}

// CompareAndSwapMusicPanelMessageID stores a music panel message ID when the observed
// music channel configuration still matches the caller's snapshot.
func (d *Database) CompareAndSwapMusicPanelMessageID(guildID, channelID string, expectedGeneration int64, expectedMessageID *string, newMessageID *string, repostAfter *time.Time) (bool, error) {
	normalizedChannelID := normalizeTrimmedOptionalString(&channelID)
	normalizedExpectedMessageID := normalizeTrimmedOptionalString(expectedMessageID)
	normalizedNewMessageID := normalizeTrimmedOptionalString(newMessageID)

	result, err := d.db.Exec(`
		UPDATE music_channels
		SET panel_message_id = $5,
			panel_repost_after = $6,
			updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $1
			AND channel_id IS NOT DISTINCT FROM $2
			AND config_generation = $3
			AND panel_message_id IS NOT DISTINCT FROM $4
	`, guildID, normalizedChannelID, expectedGeneration, normalizedExpectedMessageID, normalizedNewMessageID, repostAfter)
	if err != nil {
		return false, fmt.Errorf("failed to compare-and-swap music panel message ID: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to inspect music panel message ID compare-and-swap result: %w", err)
	}
	return rowsAffected > 0, nil
}

// ClearMusicPanelMessageIDIfMatches clears a stored music panel message ID when the
// observed music channel configuration still matches the caller's snapshot.
func (d *Database) ClearMusicPanelMessageIDIfMatches(guildID, channelID string, expectedGeneration int64, expectedMessageID *string) (bool, error) {
	return d.CompareAndSwapMusicPanelMessageID(guildID, channelID, expectedGeneration, expectedMessageID, nil, nil)
}

// UpsertTTSExternalBotUserID updates only the configured external TTS bot user for one guild.
func (d *Database) UpsertTTSExternalBotUserID(guildID, userID string) (*models.TTSChannelConfig, error) {
	selectedUserID := normalizeTrimmedOptionalString(&userID)

	query := `
		INSERT INTO tts_channels (guild_id, external_tts_bot_user_id, enabled)
		VALUES ($1, $2, TRUE)
		ON CONFLICT(guild_id)
		DO UPDATE SET
			external_tts_bot_user_id = EXCLUDED.external_tts_bot_user_id,
			enabled = TRUE,
			config_generation = CASE
				WHEN tts_channels.external_tts_bot_user_id IS DISTINCT FROM EXCLUDED.external_tts_bot_user_id
					OR tts_channels.enabled IS DISTINCT FROM TRUE
				THEN tts_channels.config_generation + 1
				ELSE tts_channels.config_generation
			END,
			updated_at = CASE
				WHEN tts_channels.external_tts_bot_user_id IS DISTINCT FROM EXCLUDED.external_tts_bot_user_id
					OR tts_channels.enabled IS DISTINCT FROM TRUE
				THEN CURRENT_TIMESTAMP
				ELSE tts_channels.updated_at
			END
		RETURNING guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled
	`

	stored := &models.TTSChannelConfig{}
	if err := scanTTSChannelConfig(d.db.QueryRow(query, guildID, selectedUserID), stored); err != nil {
		return nil, fmt.Errorf("failed to upsert TTS external bot user ID: %w", err)
	}

	return stored, nil
}

// UpsertTTSChatRoleID updates only the managed chat role for one guild.
func (d *Database) UpsertTTSChatRoleID(guildID, roleID string) (*models.TTSChannelConfig, error) {
	selectedRoleID := normalizeTrimmedOptionalString(&roleID)

	query := `
		INSERT INTO tts_channels (guild_id, chat_role_id, enabled)
		VALUES ($1, $2, TRUE)
		ON CONFLICT(guild_id)
		DO UPDATE SET
			chat_role_id = EXCLUDED.chat_role_id,
			enabled = TRUE,
			config_generation = CASE
				WHEN tts_channels.chat_role_id IS DISTINCT FROM EXCLUDED.chat_role_id
					OR tts_channels.enabled IS DISTINCT FROM TRUE
				THEN tts_channels.config_generation + 1
				ELSE tts_channels.config_generation
			END,
			updated_at = CASE
				WHEN tts_channels.chat_role_id IS DISTINCT FROM EXCLUDED.chat_role_id
					OR tts_channels.enabled IS DISTINCT FROM TRUE
				THEN CURRENT_TIMESTAMP
				ELSE tts_channels.updated_at
			END
		RETURNING guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled
	`

	stored := &models.TTSChannelConfig{}
	if err := scanTTSChannelConfig(d.db.QueryRow(query, guildID, selectedRoleID), stored); err != nil {
		return nil, fmt.Errorf("failed to upsert TTS chat role ID: %w", err)
	}

	return stored, nil
}

// GetTTSUserVoice returns the stored TTS voice selection for one guild/user pair.
func (d *Database) GetTTSUserVoice(guildID, userID string) (*models.TTSUserVoice, error) {
	voice := &models.TTSUserVoice{}
	if err := d.db.QueryRow(`
		SELECT id, user_id, guild_id, voice_key, created_at, updated_at
		FROM tts_user_voices
		WHERE guild_id = $1 AND user_id = $2
	`, guildID, userID).Scan(&voice.ID, &voice.UserID, &voice.GuildID, &voice.VoiceKey, &voice.CreatedAt, &voice.UpdatedAt); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}

		return nil, fmt.Errorf("failed to get TTS user voice: %w", err)
	}

	voice.VoiceKey = tts.NormalizeVoiceKey(voice.VoiceKey)

	return voice, nil
}

// UpsertTTSUserVoice inserts or updates the stored TTS voice key for one guild/user pair.
func (d *Database) UpsertTTSUserVoice(guildID, userID, voiceKey string) error {
	normalizedVoiceKey := strings.TrimSpace(voiceKey)
	if normalizedVoiceKey == "" {
		return fmt.Errorf("tts voice key is empty")
	}
	normalizedVoiceKey = tts.NormalizeVoiceKey(normalizedVoiceKey)

	if _, err := d.db.Exec(`
		INSERT INTO tts_user_voices (guild_id, user_id, voice_key)
		VALUES ($1, $2, $3)
		ON CONFLICT (guild_id, user_id)
		DO UPDATE SET
			voice_key = EXCLUDED.voice_key,
			updated_at = CURRENT_TIMESTAMP
	`, guildID, userID, normalizedVoiceKey); err != nil {
		return fmt.Errorf("failed to upsert TTS user voice: %w", err)
	}

	return nil
}

// ProvisionProbeTTSStateIfUnchanged installs probe-owned TTS rows only when the
// current database state still exactly matches the caller's pre-probe snapshot.
// Both writes are applied atomically in one transaction.
func (d *Database) ProvisionProbeTTSStateIfUnchanged(previousChannelConfig *models.TTSChannel, previousUserVoice *models.TTSUserVoice, probeChannelConfig *models.TTSChannelConfig, guildID, listenerUserID, voiceKey string) (*models.TTSChannel, *models.TTSUserVoice, error) {
	if probeChannelConfig == nil {
		return nil, nil, fmt.Errorf("probe TTS channel config is nil")
	}
	normalizedVoiceKey := strings.TrimSpace(voiceKey)
	if normalizedVoiceKey == "" {
		return nil, nil, fmt.Errorf("tts voice key is empty")
	}
	normalizedVoiceKey = tts.NormalizeVoiceKey(normalizedVoiceKey)

	tx, err := d.db.Begin()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to begin probe TTS setup transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	storedChannel, err := provisionProbeTTSChannelTx(tx, previousChannelConfig, probeChannelConfig)
	if err != nil {
		return nil, nil, err
	}
	storedVoice, err := provisionProbeTTSUserVoiceTx(tx, previousUserVoice, guildID, listenerUserID, normalizedVoiceKey)
	if err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("failed to commit probe TTS setup transaction: %w", err)
	}

	return storedChannel, storedVoice, nil
}

// DeleteTTSUserVoice removes the stored TTS voice selection for one guild/user pair.
func (d *Database) DeleteTTSUserVoice(guildID, userID string) error {
	if _, err := d.db.Exec(`
		DELETE FROM tts_user_voices
		WHERE guild_id = $1 AND user_id = $2
	`, guildID, userID); err != nil {
		return fmt.Errorf("failed to delete TTS user voice: %w", err)
	}

	return nil
}

// RestoreTTSUserVoice restores the full stored TTS voice snapshot for one guild/user pair.
func (d *Database) RestoreTTSUserVoice(voice *models.TTSUserVoice) error {
	if voice == nil {
		return fmt.Errorf("tts user voice snapshot is nil")
	}
	normalizedVoiceKey := strings.TrimSpace(voice.VoiceKey)
	if normalizedVoiceKey == "" {
		return fmt.Errorf("tts user voice snapshot has empty voice key")
	}
	normalizedVoiceKey = tts.NormalizeVoiceKey(normalizedVoiceKey)

	tx, err := d.db.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin TTS user voice restore transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	if _, err := tx.Exec(`
		DELETE FROM tts_user_voices
		WHERE guild_id = $1 AND user_id = $2
	`, voice.GuildID, voice.UserID); err != nil {
		return fmt.Errorf("failed to delete probe TTS user voice before restore: %w", err)
	}

	if _, err := tx.Exec(`
		INSERT INTO tts_user_voices (id, guild_id, user_id, voice_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, voice.ID, voice.GuildID, voice.UserID, normalizedVoiceKey, voice.CreatedAt, voice.UpdatedAt); err != nil {
		return fmt.Errorf("failed to insert restored TTS user voice: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit TTS user voice restore transaction: %w", err)
	}

	return nil
}

// RestoreProbeTTSStateIfUnchanged restores the pre-probe TTS config and voice state
// only when the current rows still match the probe-owned rows observed during setup.
// Both table updates are applied atomically in one transaction. It reports false when
// a probe-owned row had changed and was therefore left as it is.
func (d *Database) RestoreProbeTTSStateIfUnchanged(previousChannelConfig, probeChannelConfig *models.TTSChannel, previousUserVoice, probeUserVoice *models.TTSUserVoice, guildID, listenerUserID string) (bool, error) {
	tx, err := d.db.Begin()
	if err != nil {
		return false, fmt.Errorf("failed to begin atomic probe TTS restore transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	shouldRestoreChannel, err := deleteProbeOwnedTTSChannelTx(tx, guildID, probeChannelConfig)
	if err != nil {
		return false, fmt.Errorf("failed to claim probe-owned TTS config for restore: %w", err)
	}
	if shouldRestoreChannel {
		if err := restoreOrDeleteProbeTTSChannelTx(tx, previousChannelConfig); err != nil {
			return false, fmt.Errorf("failed to restore prior probe TTS config: %w", err)
		}
	}

	shouldRestoreVoice, err := deleteProbeOwnedTTSUserVoiceTx(tx, guildID, listenerUserID, probeUserVoice)
	if err != nil {
		return false, fmt.Errorf("failed to claim probe-owned TTS user voice for restore: %w", err)
	}
	if shouldRestoreVoice {
		if err := restoreOrDeleteProbeTTSUserVoiceTx(tx, previousUserVoice); err != nil {
			return false, fmt.Errorf("failed to restore prior probe TTS user voice: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("failed to commit atomic probe TTS restore transaction: %w", err)
	}

	channelRestored := probeChannelConfig == nil || shouldRestoreChannel
	voiceRestored := probeUserVoice == nil || shouldRestoreVoice
	return channelRestored && voiceRestored, nil
}

// ListTTSRoleGrants returns the tracked bot-managed TTS chat-role grants for one guild.
func (d *Database) ListTTSRoleGrants(guildID string) ([]*models.TTSRoleGrant, error) {
	rows, err := d.db.Query(`
		SELECT guild_id, user_id, role_id, state, created_at, updated_at
		FROM tts_role_grants
		WHERE guild_id = $1
		ORDER BY user_id, role_id
	`, guildID)
	if err != nil {
		return nil, fmt.Errorf("failed to list TTS role grants: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	grants := make([]*models.TTSRoleGrant, 0)
	for rows.Next() {
		grant := &models.TTSRoleGrant{}
		if err := rows.Scan(&grant.GuildID, &grant.UserID, &grant.RoleID, &grant.State, &grant.CreatedAt, &grant.UpdatedAt); err != nil {
			return nil, fmt.Errorf("failed to scan TTS role grant: %w", err)
		}

		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate TTS role grants: %w", err)
	}

	return grants, nil
}

// UpsertTTSRoleGrant inserts or refreshes one tracked bot-managed TTS chat-role grant.
func (d *Database) UpsertTTSRoleGrant(grant *models.TTSRoleGrant) error {
	if grant == nil {
		return fmt.Errorf("tts role grant is nil")
	}
	grant.State = strings.TrimSpace(grant.State)
	if grant.State == "" {
		grant.State = models.TTSRoleGrantStateTracked
	}
	if grant.State != models.TTSRoleGrantStatePending && grant.State != models.TTSRoleGrantStateTracked && grant.State != models.TTSRoleGrantStateIntentOnly && grant.State != models.TTSRoleGrantStateUnconfirmed && grant.State != models.TTSRoleGrantStateAppliedUnconfirmed {
		return fmt.Errorf("invalid tts role grant state %q", grant.State)
	}

	query := `
		INSERT INTO tts_role_grants (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT(guild_id, user_id, role_id)
		DO UPDATE SET state = excluded.state
	`

	if _, err := d.db.Exec(query, grant.GuildID, grant.UserID, grant.RoleID, grant.State); err != nil {
		return fmt.Errorf("failed to upsert TTS role grant: %w", err)
	}

	return nil
}

// DeleteTTSRoleGrant removes one tracked bot-managed TTS chat-role grant by exact key.
func (d *Database) DeleteTTSRoleGrant(guildID, userID, roleID string) error {
	if _, err := d.db.Exec(`
		DELETE FROM tts_role_grants
		WHERE guild_id = $1 AND user_id = $2 AND role_id = $3
	`, guildID, userID, roleID); err != nil {
		return fmt.Errorf("failed to delete TTS role grant: %w", err)
	}

	return nil
}

// ListTTSRoleGrantRecoveries returns all persisted TTS role-grant recovery rows
// for the given guild.
func (d *Database) ListTTSRoleGrantRecoveries(guildID string) ([]*models.TTSRoleGrantRecovery, error) {
	rows, err := d.db.Query(`
		SELECT guild_id, user_id, role_id, state, created_at, updated_at
		FROM tts_role_grant_recoveries
		WHERE guild_id = $1
		ORDER BY user_id, role_id
	`, guildID)
	if err != nil {
		return nil, fmt.Errorf("failed to list TTS role grant recoveries: %w", err)
	}
	defer func() { _ = rows.Close() }()

	recoveries := make([]*models.TTSRoleGrantRecovery, 0)
	for rows.Next() {
		recovery := &models.TTSRoleGrantRecovery{}
		if err := rows.Scan(&recovery.GuildID, &recovery.UserID, &recovery.RoleID, &recovery.State, &recovery.CreatedAt, &recovery.UpdatedAt); err != nil {
			return nil, fmt.Errorf("failed to scan TTS role grant recovery: %w", err)
		}
		recoveries = append(recoveries, recovery)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate TTS role grant recoveries: %w", err)
	}
	return recoveries, nil
}

// UpsertTTSRoleGrantRecovery creates or updates a durable fallback recovery row
// for a TTS role grant.
func (d *Database) UpsertTTSRoleGrantRecovery(recovery *models.TTSRoleGrantRecovery) error {
	if recovery == nil {
		return fmt.Errorf("tts role grant recovery is nil")
	}
	recovery.State = strings.TrimSpace(recovery.State)
	if recovery.State != models.TTSRoleGrantStatePending && recovery.State != models.TTSRoleGrantStateUnconfirmed && recovery.State != models.TTSRoleGrantStateAppliedUnconfirmed {
		return fmt.Errorf("invalid tts role grant recovery state %q", recovery.State)
	}
	if _, err := d.db.Exec(`
		INSERT INTO tts_role_grant_recoveries (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT(guild_id, user_id, role_id)
		DO UPDATE SET
			state = excluded.state,
			updated_at = CURRENT_TIMESTAMP
	`, recovery.GuildID, recovery.UserID, recovery.RoleID, recovery.State); err != nil {
		return fmt.Errorf("failed to upsert TTS role grant recovery: %w", err)
	}
	return nil
}

// DeleteTTSRoleGrantRecovery removes a persisted TTS role-grant recovery row.
func (d *Database) DeleteTTSRoleGrantRecovery(guildID, userID, roleID string) error {
	if _, err := d.db.Exec(`
		DELETE FROM tts_role_grant_recoveries
		WHERE guild_id = $1 AND user_id = $2 AND role_id = $3
	`, guildID, userID, roleID); err != nil {
		return fmt.Errorf("failed to delete TTS role grant recovery: %w", err)
	}
	return nil
}

// ListTTSRoleGrantReceipts returns all persisted TTS role-grant receipt rows
// for the given guild.
func (d *Database) ListTTSRoleGrantReceipts(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
	rows, err := d.db.Query(`
		SELECT guild_id, user_id, role_id, state, created_at, updated_at
		FROM tts_role_grant_receipts
		WHERE guild_id = $1
		ORDER BY user_id, role_id
	`, guildID)
	if err != nil {
		return nil, fmt.Errorf("failed to list TTS role grant receipts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	receipts := make([]*models.TTSRoleGrantReceipt, 0)
	for rows.Next() {
		receipt := &models.TTSRoleGrantReceipt{}
		if err := rows.Scan(&receipt.GuildID, &receipt.UserID, &receipt.RoleID, &receipt.State, &receipt.CreatedAt, &receipt.UpdatedAt); err != nil {
			return nil, fmt.Errorf("failed to scan TTS role grant receipt: %w", err)
		}
		receipts = append(receipts, receipt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate TTS role grant receipts: %w", err)
	}
	return receipts, nil
}

// UpsertTTSRoleGrantReceipt creates or updates a durable receipt row for a TTS
// role grant fallback chain.
func (d *Database) UpsertTTSRoleGrantReceipt(receipt *models.TTSRoleGrantReceipt) error {
	if receipt == nil {
		return fmt.Errorf("tts role grant receipt is nil")
	}
	receipt.State = strings.TrimSpace(receipt.State)
	if receipt.State != models.TTSRoleGrantStatePending && receipt.State != models.TTSRoleGrantStateUnconfirmed && receipt.State != models.TTSRoleGrantStateAppliedUnconfirmed {
		return fmt.Errorf("invalid tts role grant receipt state %q", receipt.State)
	}
	if _, err := d.db.Exec(`
		INSERT INTO tts_role_grant_receipts (guild_id, user_id, role_id, state)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT(guild_id, user_id, role_id)
		DO UPDATE SET
			state = excluded.state,
			updated_at = CURRENT_TIMESTAMP
	`, receipt.GuildID, receipt.UserID, receipt.RoleID, receipt.State); err != nil {
		return fmt.Errorf("failed to upsert TTS role grant receipt: %w", err)
	}
	return nil
}

// DeleteTTSRoleGrantReceipt removes a persisted TTS role-grant receipt row.
func (d *Database) DeleteTTSRoleGrantReceipt(guildID, userID, roleID string) error {
	if _, err := d.db.Exec(`
		DELETE FROM tts_role_grant_receipts
		WHERE guild_id = $1 AND user_id = $2 AND role_id = $3
	`, guildID, userID, roleID); err != nil {
		return fmt.Errorf("failed to delete TTS role grant receipt: %w", err)
	}
	return nil
}

func normalizeLastActivityTimestamp(ts time.Time) time.Time {
	return ts.UTC().Truncate(time.Microsecond)
}

func int64Ptr(value int64) *int64 {
	return &value
}

// RemoveChannelConfigIfMatches deletes a stored config only if the current row still matches the expected cleanup state.
func (d *Database) RemoveChannelConfigIfMatches(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time, expectedConfigGeneration ...int64) (bool, error) {
	if len(expectedConfigGeneration) > 1 {
		return false, fmt.Errorf("expected at most one config generation, got %d", len(expectedConfigGeneration))
	}

	normalizedMode := strings.TrimSpace(strings.ToLower(expectedMode))
	optionPredicate := ""
	switch normalizedMode {
	case "inactive":
		optionPredicate = "LOWER(TRIM(option)) IN ('inactive', 'periodic')"
	case "timer":
		optionPredicate = "LOWER(TRIM(option)) = 'timer'"
	default:
		return false, fmt.Errorf("unsupported channel config option: %q", expectedMode)
	}

	query := fmt.Sprintf(`
		DELETE FROM channels
		WHERE guild_id = $1
		  AND channel_id = $2
		  AND enabled = true
		  AND interval = $3
		  AND %s
	`, optionPredicate)
	args := []any{guildID, channelID, expectedInterval}

	if expectedLastActivity != nil {
		normalized := normalizeLastActivityTimestamp(*expectedLastActivity)
		expectedLastActivity = &normalized
		query += " AND last_activity IS NOT DISTINCT FROM $4"
		args = append(args, expectedLastActivity)
	}
	if len(expectedConfigGeneration) == 1 {
		normalizedExpectedGeneration := expectedConfigGeneration[0]
		if normalizedExpectedGeneration < 1 {
			normalizedExpectedGeneration = 1
		}
		query += fmt.Sprintf(" AND config_generation = $%d", len(args)+1)
		args = append(args, normalizedExpectedGeneration)
	}

	result, err := d.db.Exec(query, args...)
	if err != nil {
		return false, fmt.Errorf("failed to conditionally remove channel config: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected > 0, nil
}

// RemoveChannelConfigIfGenerationMatches deletes an enabled config only when the current row generation still matches.
func (d *Database) RemoveChannelConfigIfGenerationMatches(guildID, channelID string, expectedConfigGeneration int64) (bool, error) {
	if expectedConfigGeneration < 1 {
		expectedConfigGeneration = 1
	}

	result, err := d.db.Exec(
		`DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2 AND enabled = true AND config_generation = $3`,
		guildID,
		channelID,
		expectedConfigGeneration,
	)
	if err != nil {
		return false, fmt.Errorf("failed to conditionally remove channel config by generation: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected > 0, nil
}

// RemoveChannelConfig deletes a stored cleanup configuration for a channel.
func (d *Database) RemoveChannelConfig(guildID, channelID string) error {
	query := `DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2`

	result, err := d.db.Exec(query, guildID, channelID)
	if err != nil {
		return fmt.Errorf("failed to remove channel config: %w", err)
	}

	if _, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	return nil
}

// GetAllEnabledChannels returns every enabled channel cleanup configuration.
func (d *Database) GetAllEnabledChannels(ctx context.Context) ([]*models.Channel, error) {
	query := `SELECT ` + channelConfigColumns + ` FROM channels WHERE enabled = true`

	rows, err := d.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to get enabled channels: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var channels []*models.Channel
	for rows.Next() {
		var ch models.Channel
		if err := scanChannel(rows, &ch); err != nil {
			return nil, fmt.Errorf("failed to scan channel: %w", err)
		}

		channels = append(channels, &ch)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating channels: %w", err)
	}

	return channels, nil
}

// UpsertMessageExpiry inserts or replaces the stored expiry schedule for a message.
func (d *Database) UpsertMessageExpiry(expiry *models.MessageExpiry) error {
	if expiry == nil {
		return fmt.Errorf("message expiry is nil")
	}

	query := `
		INSERT INTO message_expiries (
			guild_id,
			channel_id,
			message_id,
			source,
			created_at,
			expires_at,
			available_at,
			config_generation,
			attempts,
			state,
			lease_token,
			lease_until,
			worker_id,
			last_error
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 'pending', NULL, NULL, NULL, NULL)
		ON CONFLICT (message_id)
		DO UPDATE SET
			guild_id = excluded.guild_id,
			channel_id = excluded.channel_id,
			source = excluded.source,
			created_at = excluded.created_at,
			expires_at = excluded.expires_at,
			available_at = excluded.available_at,
			config_generation = excluded.config_generation,
			attempts = 0,
			state = 'pending',
			lease_token = NULL,
			lease_until = NULL,
			worker_id = NULL,
			last_error = NULL,
			updated_at = CURRENT_TIMESTAMP
		RETURNING id, guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, attempts, state, lease_token, lease_until, worker_id, last_error, inserted_at, updated_at
	`

	if err := scanMessageExpiry(d.db.QueryRow(
		query,
		expiry.GuildID,
		expiry.ChannelID,
		expiry.MessageID,
		expiry.Source,
		expiry.CreatedAt,
		expiry.ExpiresAt,
		expiry.AvailableAt,
		expiry.ConfigGeneration,
	), expiry); err != nil {
		return fmt.Errorf("failed to upsert message expiry: %w", err)
	}

	return nil
}

// InsertMissingMessageExpiry inserts an expiry row only when the message is not already queued.
func (d *Database) InsertMissingMessageExpiry(expiry *models.MessageExpiry) (bool, error) {
	if expiry == nil {
		return false, fmt.Errorf("message expiry is nil")
	}

	result, err := d.db.Exec(`
		INSERT INTO message_expiries (
			guild_id,
			channel_id,
			message_id,
			source,
			created_at,
			expires_at,
			available_at,
			config_generation,
			attempts,
			state,
			lease_token,
			lease_until,
			worker_id,
			last_error
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 'pending', NULL, NULL, NULL, NULL)
		ON CONFLICT (message_id) DO NOTHING
	`,
		expiry.GuildID,
		expiry.ChannelID,
		expiry.MessageID,
		expiry.Source,
		expiry.CreatedAt,
		expiry.ExpiresAt,
		expiry.AvailableAt,
		expiry.ConfigGeneration,
	)
	if err != nil {
		return false, fmt.Errorf("failed to insert missing message expiry: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected > 0, nil
}

// EnsureMessageExpiryIfTimerConfigMatches attempts to ensure the timer-config-matching expiry row is current.
//
// It returns true only when it inserts a new row or refreshes an existing failed/stale row. It returns false
// when the live timer config no longer matches or when the existing row is already current and unchanged.
func (d *Database) EnsureMessageExpiryIfTimerConfigMatches(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
	return d.ensureMessageExpiryIfTimerConfigMatches(context.Background(), expiry, expectedInterval, expectedConfigGeneration, nil)
}

// EnsureMessageExpiryIfTimerPolicyMatches also requires the exact policy revision.
func (d *Database) EnsureMessageExpiryIfTimerPolicyMatches(ctx context.Context, expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration, expectedPolicyRevision int64) (bool, error) {
	return d.ensureMessageExpiryIfTimerConfigMatches(ctx, expiry, expectedInterval, expectedConfigGeneration, &expectedPolicyRevision)
}

func (d *Database) ensureMessageExpiryIfTimerConfigMatches(ctx context.Context, expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64, expectedPolicyRevision *int64) (bool, error) {
	if expiry == nil {
		return false, fmt.Errorf("message expiry is nil")
	}
	expiryGeneration := expiry.ConfigGeneration
	if expectedPolicyRevision == nil {
		expiryGeneration = max(expiryGeneration, 1)
		expectedConfigGeneration = max(expectedConfigGeneration, 1)
	}
	if expiryGeneration != expectedConfigGeneration {
		return false, fmt.Errorf("message expiry config generation %d does not match expected timer config generation %d", expiryGeneration, expectedConfigGeneration)
	}

	// Lock the matching channel before writing the expiry, so reactivation either requeues
	// this write or makes the old snapshot fail the match below.
	result, err := d.db.ExecContext(ctx, `
		WITH timer_config AS (
			SELECT 1
			FROM channels
			WHERE guild_id = $1
			  AND channel_id = $2
			  AND enabled = true
			  AND LOWER(TRIM(option)) = 'timer'
			  AND interval = $9
			  AND config_generation = $10
			  AND ($11::bigint IS NULL OR policy_revision = $11)
			FOR SHARE
		)
		INSERT INTO message_expiries (
			guild_id,
			channel_id,
			message_id,
			source,
			created_at,
			expires_at,
			available_at,
			config_generation,
			attempts,
			state,
			lease_token,
			lease_until,
			worker_id,
			last_error
		)
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, 0, 'pending', NULL, NULL, NULL, NULL
		FROM timer_config
		ON CONFLICT (message_id) DO UPDATE
		SET guild_id = EXCLUDED.guild_id,
		    channel_id = EXCLUDED.channel_id,
		    source = EXCLUDED.source,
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
		WHERE message_expiries.source <> 'music_url_notice'
		  AND (
		    message_expiries.state = 'failed'
		    OR (message_expiries.state = 'pending' AND message_expiries.config_generation <> EXCLUDED.config_generation)
		  )
	`,
		expiry.GuildID,
		expiry.ChannelID,
		expiry.MessageID,
		expiry.Source,
		expiry.CreatedAt,
		expiry.ExpiresAt,
		expiry.AvailableAt,
		expiryGeneration,
		expectedInterval,
		expectedConfigGeneration,
		expectedPolicyRevision,
	)
	if err != nil {
		return false, fmt.Errorf("failed to ensure guarded message expiry: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected > 0, nil
}

// Match only expiries still governed by a timer policy; stale rows and music notices do not inherit its hold.
const messageExpiryTimerPolicyMatch = `
	channels.guild_id = message_expiries.guild_id
	AND channels.channel_id = message_expiries.channel_id
	AND channels.enabled = true
	AND LOWER(TRIM(channels.option)) = 'timer'
	AND channels.interval > 0
	AND message_expiries.expires_at = message_expiries.created_at + (channels.interval * interval '1 second')
	AND message_expiries.source <> 'music_url_notice'`

const messageExpiryCurrentTimerPolicyMatch = messageExpiryTimerPolicyMatch + `
	AND message_expiries.config_generation = channels.config_generation`

// NextPendingMessageExpiryDueAt returns the next eligible pending expiry time, or nil when none can run.
func (d *Database) NextPendingMessageExpiryDueAt(ctx context.Context) (*time.Time, error) {
	var dueAt sql.NullTime
	err := d.db.QueryRowContext(ctx, `
		SELECT LEAST(
			(
				SELECT GREATEST(message_expiries.available_at, message_expiries.expires_at)
				FROM message_expiries
				WHERE message_expiries.state = 'pending'
				  AND NOT EXISTS (
					SELECT 1 FROM channels
					WHERE `+messageExpiryCurrentTimerPolicyMatch+`
					  AND (channels.permission_suspended_at IS NOT NULL OR channels.denied_retry_at IS NOT NULL)
				  )
				ORDER BY GREATEST(message_expiries.available_at, message_expiries.expires_at), message_expiries.id
				LIMIT 1
			),
			(
				SELECT MIN(GREATEST(channels.denied_retry_at, retry_due.due_at))
				FROM channels
				CROSS JOIN LATERAL (
					SELECT MIN(GREATEST(message_expiries.available_at, message_expiries.expires_at)) AS due_at
					FROM message_expiries
					WHERE message_expiries.state = 'pending'
					  AND `+messageExpiryCurrentTimerPolicyMatch+`
				) AS retry_due
				WHERE channels.denied_retry_at IS NOT NULL
				  AND retry_due.due_at IS NOT NULL
			)
		)
	`).Scan(&dueAt)
	if err != nil {
		return nil, fmt.Errorf("failed to query next pending message expiry due time: %w", err)
	}
	return nullableUTCTimePtr(dueAt), nil
}

// ClaimDueMessageExpiries leases due expiry rows for a worker to process.
func (d *Database) ClaimDueMessageExpiries(workerID string) ([]*models.MessageExpiry, error) {
	leaseToken, err := newMessageExpiryLeaseToken()
	if err != nil {
		return nil, fmt.Errorf("failed to claim due message expiries: %w", err)
	}

	query := `
		WITH claim_now AS (
			SELECT clock_timestamp() AS value
		), due AS (
			SELECT message_expiries.id
			FROM message_expiries
			LEFT JOIN channels ON ` + messageExpiryCurrentTimerPolicyMatch + `
			CROSS JOIN claim_now
			WHERE message_expiries.state = 'pending'
			  AND GREATEST(message_expiries.available_at, message_expiries.expires_at) <= claim_now.value
			  AND channels.permission_suspended_at IS NULL
			  AND (channels.denied_retry_at IS NULL OR channels.denied_retry_at <= claim_now.value)
			ORDER BY GREATEST(message_expiries.available_at, message_expiries.expires_at), message_expiries.id
			LIMIT $3
			FOR UPDATE OF message_expiries SKIP LOCKED
		), claimed AS (
			UPDATE message_expiries AS message_expiries
			SET state = 'leased',
			    lease_token = $1,
			    worker_id = $2,
			    lease_until = (SELECT value FROM claim_now) + ($4 * interval '1 microsecond'),
			    attempts = message_expiries.attempts + 1,
			    updated_at = CURRENT_TIMESTAMP
			FROM due
			WHERE message_expiries.id = due.id
			RETURNING message_expiries.id, message_expiries.guild_id, message_expiries.channel_id, message_expiries.message_id, message_expiries.source, message_expiries.created_at, message_expiries.expires_at, message_expiries.available_at, message_expiries.config_generation, message_expiries.attempts, message_expiries.state, message_expiries.lease_token, message_expiries.lease_until, message_expiries.worker_id, message_expiries.last_error, message_expiries.inserted_at, message_expiries.updated_at
		)
		SELECT id, guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, attempts, state, lease_token, lease_until, worker_id, last_error, inserted_at, updated_at
		FROM claimed
		ORDER BY GREATEST(available_at, expires_at), id
	`

	rows, err := d.db.Query(query, leaseToken, workerID, messageExpiryClaimLimit, messageExpiryLeaseDuration.Microseconds())
	if err != nil {
		return nil, fmt.Errorf("failed to claim due message expiries: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var claimed []*models.MessageExpiry
	for rows.Next() {
		expiry := &models.MessageExpiry{}
		if err := scanMessageExpiry(rows, expiry); err != nil {
			return nil, fmt.Errorf("failed to scan claimed message expiry: %w", err)
		}
		claimed = append(claimed, expiry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate claimed message expiries: %w", err)
	}

	return claimed, nil
}

// AuthorizeClaimedMessageExpiriesForDelete moves or refreshes still-owned eligible rows into deleting.
// A current timer row under a permission hold returns to pending, not to the caller's authorized set.
func (d *Database) AuthorizeClaimedMessageExpiriesForDelete(claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
	return d.AuthorizeClaimedMessageExpiriesForDeleteContext(context.Background(), claimed)
}

// AuthorizeClaimedMessageExpiriesForDeleteContext is the cancellable worker preflight.
func (d *Database) AuthorizeClaimedMessageExpiriesForDeleteContext(ctx context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
	return d.authorizeClaimedMessageExpiriesForDelete(ctx, claimed, nil)
}

// AuthorizeClaimedTimerMessageExpiriesForDelete rechecks still-owned timers under
// the original policy revision immediately before a Discord request can send.
func (d *Database) AuthorizeClaimedTimerMessageExpiriesForDelete(ctx context.Context, claimed []*models.MessageExpiry, policyRevision int64) ([]*models.MessageExpiry, error) {
	return d.authorizeClaimedMessageExpiriesForDelete(ctx, claimed, &policyRevision)
}

func (d *Database) authorizeClaimedMessageExpiriesForDelete(ctx context.Context, claimed []*models.MessageExpiry, policyRevision *int64) ([]*models.MessageExpiry, error) {
	query, args, err := buildMessageExpiryLeaseMatchCTE(claimed, `
		, authorization_now AS (
			SELECT clock_timestamp() AS value
		), eligible AS (
			SELECT claimed.id, claimed.lease_token,
			       channels.permission_suspended_at IS NOT NULL
			         OR COALESCE(channels.denied_retry_at > authorization_now.value, false) AS paused
			FROM claimed
			JOIN message_expiries ON message_expiries.id = claimed.id AND message_expiries.lease_token = claimed.lease_token
			LEFT JOIN channels ON `+messageExpiryCurrentTimerPolicyMatch+`
			  AND ($%[2]d::bigint IS NULL OR channels.policy_revision = $%[2]d)
			CROSS JOIN authorization_now
			WHERE channels.id IS NOT NULL
			   OR ($%[2]d::bigint IS NULL AND message_expiries.source = 'music_url_notice')
		), settled AS (
			UPDATE message_expiries
			SET state = CASE WHEN eligible.paused THEN 'pending' ELSE 'deleting' END,
			    lease_token = CASE WHEN NOT eligible.paused THEN message_expiries.lease_token END,
			    lease_until = CASE WHEN NOT eligible.paused THEN clock_timestamp() + ($%[1]d * interval '1 microsecond') END,
			    worker_id = CASE WHEN NOT eligible.paused THEN message_expiries.worker_id END,
			    updated_at = CURRENT_TIMESTAMP
			FROM eligible
			WHERE message_expiries.id = eligible.id
			  AND message_expiries.lease_token = eligible.lease_token
			  AND message_expiries.state IN ('leased', 'deleting')
			RETURNING message_expiries.id, message_expiries.guild_id, message_expiries.channel_id, message_expiries.message_id, message_expiries.source, message_expiries.created_at, message_expiries.expires_at, message_expiries.available_at, message_expiries.config_generation, message_expiries.attempts, message_expiries.state, message_expiries.lease_token, message_expiries.lease_until, message_expiries.worker_id, message_expiries.last_error, message_expiries.inserted_at, message_expiries.updated_at
		)
		SELECT id, guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, attempts, state, lease_token, lease_until, worker_id, last_error, inserted_at, updated_at
		FROM settled
		WHERE state = 'deleting'
		ORDER BY expires_at, id
	`, messageExpiryDeleteLeaseDuration.Microseconds(), policyRevision)
	if err != nil {
		return nil, fmt.Errorf("failed to authorize claimed message expiries for delete: %w", err)
	}
	if query == "" {
		return nil, nil
	}

	rows, err := d.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to authorize claimed message expiries for delete: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	authorized := make([]*models.MessageExpiry, 0, len(claimed))
	for rows.Next() {
		expiry := &models.MessageExpiry{}
		if err := scanMessageExpiry(rows, expiry); err != nil {
			return nil, fmt.Errorf("failed to scan authorized message expiry: %w", err)
		}
		authorized = append(authorized, expiry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate authorized message expiries: %w", err)
	}

	return authorized, nil
}

// DeleteClaimedMessageExpiries permanently removes claimed expiry rows that were handled successfully.
func (d *Database) DeleteClaimedMessageExpiries(claimed []*models.MessageExpiry) (int64, error) {
	query, args, err := buildMessageExpiryLeaseMatchCTE(claimed, `
		DELETE FROM message_expiries AS message_expiries
		USING claimed
		WHERE message_expiries.id = claimed.id
		  AND message_expiries.lease_token = claimed.lease_token
		  AND message_expiries.state IN ('leased', 'deleting')
	`)
	if err != nil {
		return 0, fmt.Errorf("failed to delete claimed message expiries: %w", err)
	}
	if query == "" {
		return 0, nil
	}

	result, err := d.db.Exec(query, args...)
	if err != nil {
		return 0, fmt.Errorf("failed to delete claimed message expiries: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// ReleaseClaimedMessageExpiries returns claimed expiry rows to pending with a retry delay.
func (d *Database) ReleaseClaimedMessageExpiries(claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
	query, args, err := buildMessageExpiryLeaseMatchCTE(claimed, `
		UPDATE message_expiries AS message_expiries
		SET state = 'pending',
		    lease_token = NULL,
		    lease_until = NULL,
		    worker_id = NULL,
		    available_at = clock_timestamp() + ($%d * interval '1 microsecond'),
		    last_error = $%d,
		    updated_at = CURRENT_TIMESTAMP
		FROM claimed
		WHERE message_expiries.id = claimed.id
		  AND message_expiries.lease_token = claimed.lease_token
		  AND message_expiries.state IN ('leased', 'deleting')
	`, retryDelay.Microseconds(), lastError)
	if err != nil {
		return 0, fmt.Errorf("failed to release claimed message expiries: %w", err)
	}
	if query == "" {
		return 0, nil
	}

	result, err := d.db.Exec(query, args...)
	if err != nil {
		return 0, fmt.Errorf("failed to release claimed message expiries: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// MarkClaimedMessageExpiriesFailed marks claimed expiry rows as permanently failed.
func (d *Database) MarkClaimedMessageExpiriesFailed(claimed []*models.MessageExpiry, lastError string) (int64, error) {
	query, args, err := buildMessageExpiryLeaseMatchCTE(claimed, `
		UPDATE message_expiries AS message_expiries
		SET state = 'failed',
		    lease_token = NULL,
		    lease_until = NULL,
		    worker_id = NULL,
		    last_error = $%d,
		    updated_at = CURRENT_TIMESTAMP
		FROM claimed
		WHERE message_expiries.id = claimed.id
		  AND message_expiries.lease_token = claimed.lease_token
		  AND message_expiries.state IN ('leased', 'deleting')
	`, lastError)
	if err != nil {
		return 0, fmt.Errorf("failed to mark claimed message expiries failed: %w", err)
	}
	if query == "" {
		return 0, nil
	}

	result, err := d.db.Exec(query, args...)
	if err != nil {
		return 0, fmt.Errorf("failed to mark claimed message expiries failed: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// InvalidateMessageExpiriesForChannel removes a channel's expiry rows during timer queue teardown.
func (d *Database) InvalidateMessageExpiriesForChannel(guildID, channelID string) (int64, error) {
	result, err := d.db.Exec(`
		DELETE FROM message_expiries
		WHERE guild_id = $1
		  AND channel_id = $2
		  AND source <> 'music_url_notice'
	`, guildID, channelID)
	if err != nil {
		return 0, fmt.Errorf("failed to invalidate message expiries for channel: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// RecomputePendingMessageExpiriesForChannel updates pending expiry rows for a channel to a new timer config.
func (d *Database) RecomputePendingMessageExpiriesForChannel(guildID, channelID string, interval time.Duration, configGeneration int64) (int64, error) {
	result, err := d.db.Exec(`
		UPDATE message_expiries
		SET expires_at = created_at + ($3 * interval '1 microsecond'),
		    available_at = created_at + ($3 * interval '1 microsecond'),
		    config_generation = $4,
		    updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $1
		  AND channel_id = $2
		  AND state = 'pending'
		  AND source <> 'music_url_notice'
	`, guildID, channelID, interval.Microseconds(), configGeneration)
	if err != nil {
		return 0, fmt.Errorf("failed to recompute pending message expiries for channel: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// RequeueMessageExpiriesForChannel reapplies a timer config to both pending and leased expiry rows for a channel.
func (d *Database) RequeueMessageExpiriesForChannel(guildID, channelID string, interval time.Duration, configGeneration int64) (int64, error) {
	result, err := d.db.Exec(`
		UPDATE message_expiries
		SET expires_at = created_at + ($3 * interval '1 microsecond'),
		    available_at = created_at + ($3 * interval '1 microsecond'),
		    config_generation = $4,
		    attempts = CASE WHEN state IN ('leased', 'deleting') THEN 0 ELSE attempts END,
		    state = 'pending',
		    lease_token = NULL,
		    lease_until = NULL,
		    worker_id = NULL,
		    last_error = CASE WHEN state IN ('leased', 'deleting') THEN NULL ELSE last_error END,
		    updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $1
		  AND channel_id = $2
		  AND state IN ('pending', 'leased', 'deleting')
		  AND source <> 'music_url_notice'
	`, guildID, channelID, interval.Microseconds(), configGeneration)
	if err != nil {
		return 0, fmt.Errorf("failed to requeue message expiries for channel: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// ReapExpiredMessageExpiryLeases returns expired leases to the pending queue.
func (d *Database) ReapExpiredMessageExpiryLeases() (int64, error) {
	result, err := d.db.Exec(`
		UPDATE message_expiries
		SET state = 'pending',
		    lease_token = NULL,
		    lease_until = NULL,
		    worker_id = NULL,
		    available_at = clock_timestamp(),
		    updated_at = CURRENT_TIMESTAMP
		WHERE state IN ('leased', 'deleting')
		  AND lease_until < clock_timestamp()
	`)
	if err != nil {
		return 0, fmt.Errorf("failed to reap expired message expiry leases: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanChannel(scanner rowScanner, ch *models.Channel) error {
	var lastActivity, deniedRetryAt, suspendedAt sql.NullTime
	if err := scanner.Scan(
		&ch.ID,
		&ch.GuildID,
		&ch.ChannelID,
		&ch.Enabled,
		&ch.Option,
		&ch.Interval,
		&ch.ConfigGeneration,
		&ch.PolicyRevision,
		&ch.DeniedAttempts,
		&deniedRetryAt,
		&suspendedAt,
		&lastActivity,
		&ch.CreatedAt,
		&ch.UpdatedAt,
	); err != nil {
		return err
	}
	ch.LastActivity = nullableUTCTimePtr(lastActivity)
	ch.DeniedRetryAt = nullableUTCTimePtr(deniedRetryAt)
	ch.PermissionSuspendedAt = nullableUTCTimePtr(suspendedAt)
	return nil
}

func scanMessageExpiry(scanner rowScanner, expiry *models.MessageExpiry) error {
	var leaseToken sql.NullString
	var leaseUntil sql.NullTime
	var workerID sql.NullString
	var lastError sql.NullString

	if err := scanner.Scan(
		&expiry.ID,
		&expiry.GuildID,
		&expiry.ChannelID,
		&expiry.MessageID,
		&expiry.Source,
		&expiry.CreatedAt,
		&expiry.ExpiresAt,
		&expiry.AvailableAt,
		&expiry.ConfigGeneration,
		&expiry.Attempts,
		&expiry.State,
		&leaseToken,
		&leaseUntil,
		&workerID,
		&lastError,
		&expiry.InsertedAt,
		&expiry.UpdatedAt,
	); err != nil {
		return err
	}

	expiry.LeaseToken = nil
	if leaseToken.Valid {
		expiry.LeaseToken = &leaseToken.String
	}

	expiry.LeaseUntil = nil
	if leaseUntil.Valid {
		expiry.LeaseUntil = &leaseUntil.Time
	}

	expiry.WorkerID = nil
	if workerID.Valid {
		expiry.WorkerID = &workerID.String
	}

	expiry.LastError = nil
	if lastError.Valid {
		expiry.LastError = &lastError.String
	}

	return nil
}

func scanTTSChannel(scanner rowScanner, channel *models.TTSChannel) error {
	var channelID sql.NullString
	var externalBotUserID sql.NullString
	var chatRoleID sql.NullString

	if err := scanner.Scan(
		&channel.ID,
		&channel.GuildID,
		&channelID,
		&externalBotUserID,
		&chatRoleID,
		&channel.ConfigGeneration,
		&channel.Enabled,
		&channel.CreatedAt,
		&channel.UpdatedAt,
	); err != nil {
		return err
	}

	channel.ChannelID = nullableStringPtr(channelID)
	channel.ExternalBotUserID = nullableStringPtr(externalBotUserID)
	channel.ChatRoleID = nullableStringPtr(chatRoleID)

	return nil
}

func scanTTSChannelConfig(scanner rowScanner, config *models.TTSChannelConfig) error {
	var channelID sql.NullString
	var externalBotUserID sql.NullString
	var chatRoleID sql.NullString

	if err := scanner.Scan(
		&config.GuildID,
		&channelID,
		&externalBotUserID,
		&chatRoleID,
		&config.ConfigGeneration,
		&config.Enabled,
	); err != nil {
		return err
	}

	config.ChannelID = nullableStringPtr(channelID)
	config.ExternalBotUserID = nullableStringPtr(externalBotUserID)
	config.ChatRoleID = nullableStringPtr(chatRoleID)

	return nil
}

func scanMusicChannel(scanner rowScanner, channel *models.MusicChannel) error {
	var channelID sql.NullString
	var panelMessageID sql.NullString
	var panelRepostAfter sql.NullTime

	if err := scanner.Scan(
		&channel.ID,
		&channel.GuildID,
		&channelID,
		&panelMessageID,
		&panelRepostAfter,
		&channel.ConfigGeneration,
		&channel.Enabled,
		&channel.CreatedAt,
		&channel.UpdatedAt,
	); err != nil {
		return err
	}

	channel.ChannelID = nullableStringPtr(channelID)
	channel.PanelMessageID = nullableStringPtr(panelMessageID)
	channel.PanelRepostAfter = nullableUTCTimePtr(panelRepostAfter)
	return nil
}

func scanMusicChannelConfig(scanner rowScanner, config *models.MusicChannelConfig) error {
	var channelID sql.NullString
	var panelMessageID sql.NullString
	var panelRepostAfter sql.NullTime

	if err := scanner.Scan(
		&config.GuildID,
		&channelID,
		&panelMessageID,
		&panelRepostAfter,
		&config.ConfigGeneration,
		&config.Enabled,
	); err != nil {
		return err
	}

	config.ChannelID = nullableStringPtr(channelID)
	config.PanelMessageID = nullableStringPtr(panelMessageID)
	config.PanelRepostAfter = nullableUTCTimePtr(panelRepostAfter)
	return nil
}

func scanTTSUserVoice(scanner rowScanner, voice *models.TTSUserVoice) error {
	if err := scanner.Scan(
		&voice.ID,
		&voice.UserID,
		&voice.GuildID,
		&voice.VoiceKey,
		&voice.CreatedAt,
		&voice.UpdatedAt,
	); err != nil {
		return err
	}

	voice.VoiceKey = tts.NormalizeVoiceKey(voice.VoiceKey)

	return nil
}

func provisionProbeTTSChannelTx(tx *sql.Tx, previousChannelConfig *models.TTSChannel, probeChannelConfig *models.TTSChannelConfig) (*models.TTSChannel, error) {
	stored := &models.TTSChannel{}
	normalizedChannelID := normalizeTrimmedOptionalString(probeChannelConfig.ChannelID)
	normalizedExternalBotUserID := normalizeTrimmedOptionalString(probeChannelConfig.ExternalBotUserID)
	normalizedChatRoleID := normalizeTrimmedOptionalString(probeChannelConfig.ChatRoleID)

	if previousChannelConfig == nil {
		if err := scanTTSChannel(tx.QueryRow(`
			INSERT INTO tts_channels (guild_id, channel_id, external_tts_bot_user_id, chat_role_id, enabled)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (guild_id) DO NOTHING
			RETURNING id, guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled, created_at, updated_at
		`, probeChannelConfig.GuildID, normalizedChannelID, normalizedExternalBotUserID, normalizedChatRoleID, probeChannelConfig.Enabled), stored); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, ErrProbeTTSStateChanged
			}
			return nil, fmt.Errorf("failed to insert probe TTS channel config: %w", err)
		}
		return stored, nil
	}

	previousChannelID := normalizeTrimmedOptionalString(previousChannelConfig.ChannelID)
	previousExternalBotUserID := normalizeTrimmedOptionalString(previousChannelConfig.ExternalBotUserID)
	previousChatRoleID := normalizeTrimmedOptionalString(previousChannelConfig.ChatRoleID)
	if err := scanTTSChannel(tx.QueryRow(`
		UPDATE tts_channels
		SET channel_id = $1,
			external_tts_bot_user_id = $2,
			chat_role_id = $3,
			enabled = $4,
			config_generation = CASE
				WHEN channel_id IS DISTINCT FROM $1
					OR external_tts_bot_user_id IS DISTINCT FROM $2
					OR chat_role_id IS DISTINCT FROM $3
					OR enabled IS DISTINCT FROM $4
				THEN config_generation + 1
				ELSE config_generation
			END,
			updated_at = CASE
				WHEN channel_id IS DISTINCT FROM $1
					OR external_tts_bot_user_id IS DISTINCT FROM $2
					OR chat_role_id IS DISTINCT FROM $3
					OR enabled IS DISTINCT FROM $4
				THEN CURRENT_TIMESTAMP
				ELSE updated_at
			END
		WHERE guild_id = $5
		  AND id = $6
		  AND channel_id IS NOT DISTINCT FROM $7
		  AND external_tts_bot_user_id IS NOT DISTINCT FROM $8
		  AND chat_role_id IS NOT DISTINCT FROM $9
		  AND config_generation = $10
		  AND enabled = $11
		  AND created_at = $12
		  AND updated_at = $13
		RETURNING id, guild_id, channel_id, external_tts_bot_user_id, chat_role_id, config_generation, enabled, created_at, updated_at
	`, normalizedChannelID, normalizedExternalBotUserID, normalizedChatRoleID, probeChannelConfig.Enabled, previousChannelConfig.GuildID, previousChannelConfig.ID, previousChannelID, previousExternalBotUserID, previousChatRoleID, previousChannelConfig.ConfigGeneration, previousChannelConfig.Enabled, previousChannelConfig.CreatedAt, previousChannelConfig.UpdatedAt), stored); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrProbeTTSStateChanged
		}
		return nil, fmt.Errorf("failed to compare-and-swap probe TTS channel config: %w", err)
	}

	return stored, nil
}

func provisionProbeTTSUserVoiceTx(tx *sql.Tx, previousUserVoice *models.TTSUserVoice, guildID, userID, normalizedVoiceKey string) (*models.TTSUserVoice, error) {
	stored := &models.TTSUserVoice{}

	if previousUserVoice == nil {
		if err := scanTTSUserVoice(tx.QueryRow(`
			INSERT INTO tts_user_voices (guild_id, user_id, voice_key)
			VALUES ($1, $2, $3)
			ON CONFLICT (guild_id, user_id) DO NOTHING
			RETURNING id, user_id, guild_id, voice_key, created_at, updated_at
		`, guildID, userID, normalizedVoiceKey), stored); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, ErrProbeTTSStateChanged
			}
			return nil, fmt.Errorf("failed to insert probe TTS user voice: %w", err)
		}
		return stored, nil
	}

	previousVoiceKey := strings.TrimSpace(previousUserVoice.VoiceKey)
	if previousVoiceKey == "" {
		return nil, fmt.Errorf("tts user voice snapshot has empty voice key")
	}
	previousVoiceKey = tts.NormalizeVoiceKey(previousVoiceKey)
	if err := scanTTSUserVoice(tx.QueryRow(`
		UPDATE tts_user_voices
		SET voice_key = $1,
			updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $2
		  AND user_id = $3
		  AND id = $4
		  AND voice_key = $5
		  AND created_at = $6
		  AND updated_at = $7
		RETURNING id, user_id, guild_id, voice_key, created_at, updated_at
	`, normalizedVoiceKey, guildID, userID, previousUserVoice.ID, previousVoiceKey, previousUserVoice.CreatedAt, previousUserVoice.UpdatedAt), stored); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrProbeTTSStateChanged
		}
		return nil, fmt.Errorf("failed to compare-and-swap probe TTS user voice: %w", err)
	}

	return stored, nil
}

func nullableStringPtr(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}

	return normalizeTrimmedOptionalString(&value.String)
}

func deleteProbeOwnedTTSChannelTx(tx *sql.Tx, guildID string, probeChannelConfig *models.TTSChannel) (bool, error) {
	if probeChannelConfig == nil {
		return false, nil
	}

	normalizedChannelID := normalizeTrimmedOptionalString(probeChannelConfig.ChannelID)
	normalizedExternalBotUserID := normalizeTrimmedOptionalString(probeChannelConfig.ExternalBotUserID)
	normalizedChatRoleID := normalizeTrimmedOptionalString(probeChannelConfig.ChatRoleID)

	result, err := tx.Exec(`
		DELETE FROM tts_channels
		WHERE guild_id = $1
		  AND id = $2
		  AND channel_id IS NOT DISTINCT FROM $3
		  AND external_tts_bot_user_id IS NOT DISTINCT FROM $4
		  AND chat_role_id IS NOT DISTINCT FROM $5
		  AND config_generation = $6
		  AND enabled = $7
		  AND created_at = $8
		  AND updated_at = $9
	`,
		guildID,
		probeChannelConfig.ID,
		normalizedChannelID,
		normalizedExternalBotUserID,
		normalizedChatRoleID,
		probeChannelConfig.ConfigGeneration,
		probeChannelConfig.Enabled,
		probeChannelConfig.CreatedAt,
		probeChannelConfig.UpdatedAt,
	)
	if err != nil {
		return false, fmt.Errorf("delete matching probe-owned TTS channel config: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected > 0, nil
}

func restoreOrDeleteProbeTTSChannelTx(tx *sql.Tx, previousChannelConfig *models.TTSChannel) error {
	if previousChannelConfig == nil {
		return nil
	}

	normalizedChannelID := normalizeTrimmedOptionalString(previousChannelConfig.ChannelID)
	normalizedExternalBotUserID := normalizeTrimmedOptionalString(previousChannelConfig.ExternalBotUserID)
	normalizedChatRoleID := normalizeTrimmedOptionalString(previousChannelConfig.ChatRoleID)

	if _, err := tx.Exec(`
		INSERT INTO tts_channels (
			id,
			guild_id,
			channel_id,
			external_tts_bot_user_id,
			chat_role_id,
			config_generation,
			enabled,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`,
		previousChannelConfig.ID,
		previousChannelConfig.GuildID,
		normalizedChannelID,
		normalizedExternalBotUserID,
		normalizedChatRoleID,
		previousChannelConfig.ConfigGeneration,
		previousChannelConfig.Enabled,
		previousChannelConfig.CreatedAt,
		previousChannelConfig.UpdatedAt,
	); err != nil {
		return fmt.Errorf("insert restored TTS channel config: %w", err)
	}

	return nil
}

func deleteProbeOwnedTTSUserVoiceTx(tx *sql.Tx, guildID, userID string, probeUserVoice *models.TTSUserVoice) (bool, error) {
	if probeUserVoice == nil {
		return false, nil
	}

	normalizedVoiceKey := strings.TrimSpace(probeUserVoice.VoiceKey)
	if normalizedVoiceKey == "" {
		return false, fmt.Errorf("probe TTS user voice has empty voice key")
	}
	normalizedVoiceKey = tts.NormalizeVoiceKey(normalizedVoiceKey)

	result, err := tx.Exec(`
		DELETE FROM tts_user_voices
		WHERE guild_id = $1
		  AND user_id = $2
		  AND id = $3
		  AND voice_key = $4
		  AND created_at = $5
		  AND updated_at = $6
	`, guildID, userID, probeUserVoice.ID, normalizedVoiceKey, probeUserVoice.CreatedAt, probeUserVoice.UpdatedAt)
	if err != nil {
		return false, fmt.Errorf("delete matching probe-owned TTS user voice: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected > 0, nil
}

func restoreOrDeleteProbeTTSUserVoiceTx(tx *sql.Tx, previousUserVoice *models.TTSUserVoice) error {
	if previousUserVoice == nil {
		return nil
	}

	normalizedVoiceKey := strings.TrimSpace(previousUserVoice.VoiceKey)
	if normalizedVoiceKey == "" {
		return fmt.Errorf("tts user voice snapshot has empty voice key")
	}
	normalizedVoiceKey = tts.NormalizeVoiceKey(normalizedVoiceKey)

	if _, err := tx.Exec(`
		INSERT INTO tts_user_voices (id, guild_id, user_id, voice_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, previousUserVoice.ID, previousUserVoice.GuildID, previousUserVoice.UserID, normalizedVoiceKey, previousUserVoice.CreatedAt, previousUserVoice.UpdatedAt); err != nil {
		return fmt.Errorf("insert restored TTS user voice: %w", err)
	}

	return nil
}

func newMessageExpiryLeaseToken() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}

	return hex.EncodeToString(bytes), nil
}

func buildMessageExpiryLeaseMatchCTE(claimed []*models.MessageExpiry, statement string, extraArgs ...any) (string, []any, error) {
	if len(claimed) == 0 {
		return "", nil, nil
	}

	args := make([]any, 0, len(claimed)*2+len(extraArgs))
	values := make([]string, 0, len(claimed))
	for _, expiry := range claimed {
		if expiry == nil {
			return "", nil, fmt.Errorf("claimed message expiry is nil")
		}
		if expiry.LeaseToken == nil || strings.TrimSpace(*expiry.LeaseToken) == "" {
			return "", nil, fmt.Errorf("claimed message expiry %d has empty lease token", expiry.ID)
		}

		args = append(args, expiry.ID, *expiry.LeaseToken)
		values = append(values, fmt.Sprintf("($%d::bigint, $%d::text)", len(args)-1, len(args)))
	}

	formattedStatement := statement
	if len(extraArgs) > 0 {
		placeholderBase := len(args) + 1
		formatArgs := make([]any, 0, len(extraArgs))
		for i := range extraArgs {
			formatArgs = append(formatArgs, placeholderBase+i)
		}
		formattedStatement = fmt.Sprintf(statement, formatArgs...)
		args = append(args, extraArgs...)
	}

	query := fmt.Sprintf(`
		WITH claimed(id, lease_token) AS (VALUES %s)
		%s
	`, strings.Join(values, ", "), formattedStatement)

	return query, args, nil
}
