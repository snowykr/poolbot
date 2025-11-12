package database

import (
	"database/sql"
	"fmt"
	"time"

	"poolbot/internal/models"
)

func (d *Database) GetChannelConfig(guildID, channelID string) (*models.Channel, error) {
	query := `
		SELECT id, guild_id, channel_id, enabled, option, interval, last_activity, created_at, updated_at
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

func (d *Database) UpsertChannelConfig(config *models.ChannelConfig) error {
	query := `
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT(guild_id, channel_id)
		DO UPDATE SET
			enabled = excluded.enabled,
			option = excluded.option,
			interval = excluded.interval,
			last_activity = CASE
				WHEN excluded.last_activity IS NOT NULL THEN excluded.last_activity
				ELSE channels.last_activity
			END,
			updated_at = CURRENT_TIMESTAMP
	`

	_, err := d.db.Exec(query,
		config.GuildID,
		config.ChannelID,
		config.Enabled,
		config.Option,
		config.Interval,
		config.LastActivity,
	)

	if err != nil {
		return fmt.Errorf("failed to upsert channel config: %w", err)
	}

	return nil
}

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

func (d *Database) RemoveChannelConfig(guildID, channelID string) error {
	query := `DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2`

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
		SELECT id, guild_id, channel_id, enabled, option, interval, last_activity, created_at, updated_at
		FROM channels
		WHERE enabled = true
	`

	rows, err := d.db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("failed to get enabled channels: %w", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			// rows.Close() errors are typically non-critical in read operations
			// The main function error will be returned if data retrieval failed
		}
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

// GetTTSChannel gets TTS channel configuration
func (d *Database) GetTTSChannel(guildID, channelID string) (*models.TTSChannel, error) {
	query := `
		SELECT id, guild_id, channel_id, enabled, created_at, updated_at
		FROM tts_channels
		WHERE guild_id = $1 AND channel_id = $2
	`

	var ch models.TTSChannel

	err := d.db.QueryRow(query, guildID, channelID).Scan(
		&ch.ID,
		&ch.GuildID,
		&ch.ChannelID,
		&ch.Enabled,
		&ch.CreatedAt,
		&ch.UpdatedAt,
	)

	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get TTS channel: %w", err)
	}

	return &ch, nil
}

// UpsertTTSChannel inserts or updates TTS channel configuration
func (d *Database) UpsertTTSChannel(config *models.TTSChannelConfig) error {
	query := `
		INSERT INTO tts_channels (guild_id, channel_id, enabled)
		VALUES ($1, $2, $3)
		ON CONFLICT(guild_id, channel_id)
		DO UPDATE SET
			enabled = excluded.enabled,
			updated_at = CURRENT_TIMESTAMP
	`

	_, err := d.db.Exec(query,
		config.GuildID,
		config.ChannelID,
		config.Enabled,
	)

	if err != nil {
		return fmt.Errorf("failed to upsert TTS channel: %w", err)
	}

	return nil
}

// GetUserVoice gets user's voice preference
func (d *Database) GetUserVoice(userID, guildID string) (*models.TTSUserVoice, error) {
	query := `
		SELECT id, user_id, guild_id, voice, created_at, updated_at
		FROM tts_user_voices
		WHERE user_id = $1 AND guild_id = $2
	`

	var voice models.TTSUserVoice

	err := d.db.QueryRow(query, userID, guildID).Scan(
		&voice.ID,
		&voice.UserID,
		&voice.GuildID,
		&voice.Voice,
		&voice.CreatedAt,
		&voice.UpdatedAt,
	)

	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get user voice: %w", err)
	}

	return &voice, nil
}

// UpsertUserVoice inserts or updates user's voice preference
func (d *Database) UpsertUserVoice(userID, guildID, voice string) error {
	query := `
		INSERT INTO tts_user_voices (user_id, guild_id, voice)
		VALUES ($1, $2, $3)
		ON CONFLICT(user_id, guild_id)
		DO UPDATE SET
			voice = excluded.voice,
			updated_at = CURRENT_TIMESTAMP
	`

	_, err := d.db.Exec(query, userID, guildID, voice)

	if err != nil {
		return fmt.Errorf("failed to upsert user voice: %w", err)
	}

	return nil
}
