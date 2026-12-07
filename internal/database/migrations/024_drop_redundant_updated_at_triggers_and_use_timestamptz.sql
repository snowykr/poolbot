DROP TRIGGER IF EXISTS update_tts_channels_timestamp ON tts_channels;
DROP FUNCTION IF EXISTS update_tts_channels_timestamp();

DROP TRIGGER IF EXISTS update_music_channels_updated_at ON music_channels;
DROP FUNCTION IF EXISTS update_music_channels_timestamp();

ALTER TABLE channels
    ALTER COLUMN last_activity TYPE TIMESTAMPTZ USING last_activity AT TIME ZONE 'UTC';

ALTER TABLE music_channels
    ALTER COLUMN panel_repost_after TYPE TIMESTAMPTZ USING panel_repost_after AT TIME ZONE 'UTC';
