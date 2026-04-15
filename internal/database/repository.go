package database

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

const (
	messageExpiryClaimLimit          = 100
	messageExpiryLeaseDuration       = 2 * time.Minute
	messageExpiryDeleteLeaseDuration = 10 * time.Minute
)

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

// ReplaceTimerConfigAndRequeueMessageExpiries atomically persists a timer config update and requeues active expiry rows.
func (d *Database) ReplaceTimerConfigAndRequeueMessageExpiries(config *models.ChannelConfig) error {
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

	tx, err := d.db.Begin()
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
			last_activity = excluded.last_activity,
			updated_at = CURRENT_TIMESTAMP
		RETURNING config_generation
	`

	var generation int64
	if err := tx.QueryRow(query,
		config.GuildID,
		config.ChannelID,
		true,
		option,
		config.Interval,
		nil,
	).Scan(&generation); err != nil {
		return fmt.Errorf("failed to replace timer config atomically: %w", err)
	}

	result, err := tx.Exec(`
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
	`, config.GuildID, config.ChannelID, (time.Duration(config.Interval) * time.Second).Microseconds(), generation)
	if err != nil {
		return fmt.Errorf("failed to atomically requeue message expiries for channel: %w", err)
	}
	if _, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("failed to get atomically requeued rows affected: %w", err)
	}

	if err := tx.Commit(); err != nil {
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

	result, err = tx.Exec(`DELETE FROM message_expiries WHERE guild_id = $1 AND channel_id = $2`, guildID, channelID)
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

	tx, err := d.db.Begin()
	if err != nil {
		return false, fmt.Errorf("failed to begin atomic timer config remove and expiry invalidation transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	result, err := tx.Exec(
		`DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2 AND enabled = true AND LOWER(TRIM(option)) = 'timer' AND interval = $3 AND config_generation = $4`,
		guildID,
		channelID,
		expectedInterval,
		expectedConfigGeneration,
	)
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

	result, err = tx.Exec(`DELETE FROM message_expiries WHERE guild_id = $1 AND channel_id = $2`, guildID, channelID)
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
	if expiry == nil {
		return false, fmt.Errorf("message expiry is nil")
	}
	normalizedExpiryGeneration := expiry.ConfigGeneration
	if normalizedExpiryGeneration < 1 {
		normalizedExpiryGeneration = 1
	}
	if expectedConfigGeneration < 1 {
		expectedConfigGeneration = 1
	}
	if normalizedExpiryGeneration != expectedConfigGeneration {
		return false, fmt.Errorf("message expiry config generation %d does not match expected timer config generation %d", normalizedExpiryGeneration, expectedConfigGeneration)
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
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, 0, 'pending', NULL, NULL, NULL, NULL
		WHERE EXISTS (
			SELECT 1
			FROM channels
			WHERE guild_id = $1
			  AND channel_id = $2
			  AND enabled = true
			  AND LOWER(TRIM(option)) = 'timer'
			  AND interval = $9
			  AND config_generation = $10
		)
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
		WHERE message_expiries.state = 'failed'
		   OR (message_expiries.state = 'pending' AND message_expiries.config_generation <> EXCLUDED.config_generation)
	`,
		expiry.GuildID,
		expiry.ChannelID,
		expiry.MessageID,
		expiry.Source,
		expiry.CreatedAt,
		expiry.ExpiresAt,
		expiry.AvailableAt,
		normalizedExpiryGeneration,
		expectedInterval,
		expectedConfigGeneration,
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
			SELECT id
			FROM message_expiries
			CROSS JOIN claim_now
			WHERE state = 'pending'
			  AND GREATEST(available_at, expires_at) <= claim_now.value
			ORDER BY GREATEST(available_at, expires_at), id
			LIMIT $3
			FOR UPDATE SKIP LOCKED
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

// AuthorizeClaimedMessageExpiriesForDelete moves or refreshes still-owned rows into deleting so Discord deletion can proceed safely.
func (d *Database) AuthorizeClaimedMessageExpiriesForDelete(claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
	query, args, err := buildMessageExpiryLeaseMatchCTE(claimed, `
		, authorized AS (
			UPDATE message_expiries AS message_expiries
			SET state = 'deleting',
			    lease_until = clock_timestamp() + ($%d * interval '1 microsecond'),
			    updated_at = CURRENT_TIMESTAMP
			FROM claimed, channels
			WHERE message_expiries.id = claimed.id
			  AND channels.guild_id = message_expiries.guild_id
			  AND channels.channel_id = message_expiries.channel_id
			  AND channels.enabled = true
			  AND LOWER(TRIM(channels.option)) = 'timer'
			  AND channels.interval > 0
			  AND message_expiries.expires_at = message_expiries.created_at + (channels.interval * interval '1 second')
			  AND message_expiries.config_generation = channels.config_generation
			  AND message_expiries.lease_token = claimed.lease_token
			  AND message_expiries.state IN ('leased', 'deleting')
			RETURNING message_expiries.id, message_expiries.guild_id, message_expiries.channel_id, message_expiries.message_id, message_expiries.source, message_expiries.created_at, message_expiries.expires_at, message_expiries.available_at, message_expiries.config_generation, message_expiries.attempts, message_expiries.state, message_expiries.lease_token, message_expiries.lease_until, message_expiries.worker_id, message_expiries.last_error, message_expiries.inserted_at, message_expiries.updated_at
		)
		SELECT id, guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, attempts, state, lease_token, lease_until, worker_id, last_error, inserted_at, updated_at
		FROM authorized
		ORDER BY expires_at, id
	`, messageExpiryDeleteLeaseDuration.Microseconds())
	if err != nil {
		return nil, fmt.Errorf("failed to authorize claimed message expiries for delete: %w", err)
	}
	if query == "" {
		return nil, nil
	}

	rows, err := d.db.Query(query, args...)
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

func nullableStringPtr(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}

	return normalizeTrimmedOptionalString(&value.String)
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
