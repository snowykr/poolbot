CREATE TABLE IF NOT EXISTS music_channels (
    id BIGSERIAL PRIMARY KEY,
    guild_id TEXT NOT NULL UNIQUE,
    channel_id TEXT,
    config_generation BIGINT NOT NULL DEFAULT 1,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_music_channels_enabled ON music_channels(enabled);

CREATE OR REPLACE FUNCTION update_music_channels_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS update_music_channels_updated_at ON music_channels;
CREATE TRIGGER update_music_channels_updated_at
    BEFORE UPDATE ON music_channels
    FOR EACH ROW
    EXECUTE FUNCTION update_music_channels_timestamp();
