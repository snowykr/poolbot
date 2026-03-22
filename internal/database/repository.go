package database

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/models"
)

// GetChannelConfig returns the stored cleanup configuration for a channel.
func (d *Database) GetChannelConfig(guildID, channelID string) (*models.Channel, error) {
	query := `
		SELECT id, guild_id, channel_id, enabled, option, interval, config_generation, last_activity, created_at, updated_at
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`

	var ch models.Channel
	var lastActivity sql.NullTime

	err := d.db.QueryRow(query, guildID, channelID).Scan(
		&ch.ID,
		&ch.GuildID,
		&ch.ChannelID,
		&ch.Enabled,
		&ch.Option,
		&ch.Interval,
		&ch.ConfigGeneration,
		&lastActivity,
		&ch.CreatedAt,
		&ch.UpdatedAt,
	)

	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get channel config: %w", err)
	}

	if lastActivity.Valid {
		ch.LastActivity = &lastActivity.Time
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
func (d *Database) ReplaceChannelConfig(config *models.ChannelConfig, now time.Time) error {
	if config == nil {
		return fmt.Errorf("channel config is nil")
	}

	option := strings.TrimSpace(strings.ToLower(config.Option))
	normalizedNow := normalizeLastActivityTimestamp(now)
	if !config.Enabled || option == "off" {
		if _, err := d.db.Exec(
			`DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2`,
			config.GuildID,
			config.ChannelID,
		); err != nil {
			return fmt.Errorf("failed to replace channel config: %w", err)
		}

		return nil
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
			last_activity = excluded.last_activity,
			updated_at = CURRENT_TIMESTAMP
		RETURNING config_generation
	`

	var generation int64
	if err := d.db.QueryRow(query,
		config.GuildID,
		config.ChannelID,
		true,
		option,
		config.Interval,
		lastActivity,
	).Scan(&generation); err != nil {
		return fmt.Errorf("failed to replace channel config: %w", err)
	}

	config.ConfigGeneration = int64Ptr(generation)

	return nil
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

	tx, err := d.db.Begin()
	if err != nil {
		return nil, fmt.Errorf("failed to begin conditional last activity update: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	query := `
		UPDATE channels
		SET last_activity = $1, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = $2
		  AND channel_id = $3
		  AND enabled = true
		  AND LOWER(TRIM(option)) IN ('inactive', 'periodic')
		  AND (last_activity IS NULL OR last_activity < $1)
	`

	result, err := tx.Exec(query, lastActivity, guildID, channelID)
	if err != nil {
		return nil, fmt.Errorf("failed to conditionally update last activity: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("failed to get rows affected for conditional last activity update: %w", err)
	}
	if rowsAffected == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("failed to finalize no-op last activity update: %w", err)
		}
		committed = true
		return nil, nil
	}

	var decision models.InactiveRearmDecision
	// This follow-up read intentionally stays in the same PostgreSQL transaction.
	// Once the update above affects the row, same-row writers stay blocked until this transaction ends.
	err = tx.QueryRow(
		`SELECT option, interval FROM channels WHERE guild_id = $1 AND channel_id = $2`,
		guildID,
		channelID,
	).Scan(&decision.Option, &decision.Interval)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("failed to load rearm decision after last activity update: missing row")
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load rearm decision after last activity update: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit conditional last activity update: %w", err)
	}
	committed = true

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

func normalizeLastActivityTimestamp(ts time.Time) time.Time {
	return ts.UTC().Truncate(time.Microsecond)
}

func int64Ptr(value int64) *int64 {
	return &value
}

// RemoveChannelConfigIfMatches deletes a stored config only if the current row still matches the expected cleanup state.
func (d *Database) RemoveChannelConfigIfMatches(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time, expectedTimerGeneration ...int64) (bool, error) {
	if len(expectedTimerGeneration) > 1 {
		return false, fmt.Errorf("expected at most one timer generation, got %d", len(expectedTimerGeneration))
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
	if normalizedMode == "timer" && len(expectedTimerGeneration) == 1 {
		query += fmt.Sprintf(" AND config_generation = $%d", len(args)+1)
		args = append(args, expectedTimerGeneration[0])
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
func (d *Database) GetAllEnabledChannels() ([]*models.Channel, error) {
	query := `
		SELECT id, guild_id, channel_id, enabled, option, interval, config_generation, last_activity, created_at, updated_at
		FROM channels
		WHERE enabled = true
	`

	rows, err := d.db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("failed to get enabled channels: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var channels []*models.Channel
	for rows.Next() {
		var ch models.Channel
		var lastActivity sql.NullTime

		err := rows.Scan(
			&ch.ID,
			&ch.GuildID,
			&ch.ChannelID,
			&ch.Enabled,
			&ch.Option,
			&ch.Interval,
			&ch.ConfigGeneration,
			&lastActivity,
			&ch.CreatedAt,
			&ch.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan channel: %w", err)
		}

		if lastActivity.Valid {
			ch.LastActivity = &lastActivity.Time
		}

		channels = append(channels, &ch)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating channels: %w", err)
	}

	return channels, nil
}
