package database

import (
	"database/sql"
	"fmt"
	"time"

	"poolbot/internal/models"
)

func (d *Database) GetChannelConfig(guildID, channelID string) (*models.Channel, error) {
	query := `
		SELECT id, guild_id, channel_id, enabled, option, interval, last_activity,
		       cleanup_mode, batch_size, time_window_hours, created_at, updated_at
		FROM channels
		WHERE guild_id = ? AND channel_id = ?
	`

	var ch models.Channel
	var lastActivity sql.NullTime
	var timeWindowHours sql.NullInt64

	err := d.db.QueryRow(query, guildID, channelID).Scan(
		&ch.ID,
		&ch.GuildID,
		&ch.ChannelID,
		&ch.Enabled,
		&ch.Option,
		&ch.Interval,
		&lastActivity,
		&ch.CleanupMode,
		&ch.BatchSize,
		&timeWindowHours,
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

	if timeWindowHours.Valid {
		hours := int(timeWindowHours.Int64)
		ch.TimeWindowHours = &hours
	}

	return &ch, nil
}

func (d *Database) UpsertChannelConfig(config *models.ChannelConfig) error {
	// Set default values if not specified
	cleanupMode := config.CleanupMode
	if cleanupMode == "" {
		cleanupMode = models.CleanupModeBatch
	}

	batchSize := config.BatchSize
	if batchSize <= 0 || batchSize > models.MaxBatchSize {
		batchSize = models.MaxBatchSize
	}

	query := `
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity,
		                      cleanup_mode, batch_size, time_window_hours)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(guild_id, channel_id)
		DO UPDATE SET
			enabled = excluded.enabled,
			option = excluded.option,
			interval = excluded.interval,
			last_activity = CASE
				WHEN excluded.last_activity IS NOT NULL THEN excluded.last_activity
				ELSE channels.last_activity
			END,
			cleanup_mode = excluded.cleanup_mode,
			batch_size = excluded.batch_size,
			time_window_hours = excluded.time_window_hours,
			updated_at = CURRENT_TIMESTAMP
	`

	var timeWindowHours interface{}
	if config.TimeWindowHours != nil {
		timeWindowHours = *config.TimeWindowHours
	}

	_, err := d.db.Exec(query,
		config.GuildID,
		config.ChannelID,
		config.Enabled,
		config.Option,
		config.Interval,
		config.LastActivity,
		cleanupMode,
		batchSize,
		timeWindowHours,
	)

	if err != nil {
		return fmt.Errorf("failed to upsert channel config: %w", err)
	}

	return nil
}

func (d *Database) UpdateLastActivity(guildID, channelID string, lastActivity *time.Time) error {
	query := `
		UPDATE channels 
		SET last_activity = ?, updated_at = CURRENT_TIMESTAMP
		WHERE guild_id = ? AND channel_id = ?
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

func (d *Database) RemoveChannelConfig(guildID, channelID string) error {
	query := `DELETE FROM channels WHERE guild_id = ? AND channel_id = ?`

	result, err := d.db.Exec(query, guildID, channelID)
	if err != nil {
		return fmt.Errorf("failed to remove channel config: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("channel config not found")
	}

	return nil
}

func (d *Database) GetAllEnabledChannels() ([]*models.Channel, error) {
	query := `
		SELECT id, guild_id, channel_id, enabled, option, interval, last_activity,
		       cleanup_mode, batch_size, time_window_hours, created_at, updated_at
		FROM channels
		WHERE enabled = 1
	`

	rows, err := d.db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("failed to get enabled channels: %w", err)
	}
	defer rows.Close()

	var channels []*models.Channel
	for rows.Next() {
		var ch models.Channel
		var lastActivity sql.NullTime
		var timeWindowHours sql.NullInt64

		err := rows.Scan(
			&ch.ID,
			&ch.GuildID,
			&ch.ChannelID,
			&ch.Enabled,
			&ch.Option,
			&ch.Interval,
			&lastActivity,
			&ch.CleanupMode,
			&ch.BatchSize,
			&timeWindowHours,
			&ch.CreatedAt,
			&ch.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan channel: %w", err)
		}

		if lastActivity.Valid {
			ch.LastActivity = &lastActivity.Time
		}

		if timeWindowHours.Valid {
			hours := int(timeWindowHours.Int64)
			ch.TimeWindowHours = &hours
		}

		channels = append(channels, &ch)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating channels: %w", err)
	}

	return channels, nil
}
