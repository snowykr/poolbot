-- Initial schema for PoolBot
CREATE TABLE IF NOT EXISTS channels (
    id BIGSERIAL PRIMARY KEY,
    guild_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT true,
    option TEXT NOT NULL DEFAULT 'periodic',
    interval INTEGER NOT NULL DEFAULT 3600,
    last_activity TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(guild_id, channel_id)
);

CREATE INDEX IF NOT EXISTS idx_channels_guild_channel ON channels(guild_id, channel_id);
CREATE INDEX IF NOT EXISTS idx_channels_enabled ON channels(enabled);

-- Function to automatically update updated_at timestamp
CREATE OR REPLACE FUNCTION update_channels_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger to call the function before each update
CREATE TRIGGER update_channels_timestamp
BEFORE UPDATE ON channels
FOR EACH ROW
EXECUTE FUNCTION update_channels_timestamp();
