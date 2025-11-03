-- Initial schema for PoolBot
CREATE TABLE IF NOT EXISTS channels (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    guild_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT 1,
    option TEXT NOT NULL DEFAULT 'periodic',
    interval INTEGER NOT NULL DEFAULT 3600,
    last_activity DATETIME,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(guild_id, channel_id)
);

CREATE INDEX IF NOT EXISTS idx_channels_guild_channel ON channels(guild_id, channel_id);
CREATE INDEX IF NOT EXISTS idx_channels_enabled ON channels(enabled);

CREATE TRIGGER IF NOT EXISTS update_channels_timestamp 
AFTER UPDATE ON channels
FOR EACH ROW
BEGIN
    UPDATE channels SET updated_at = CURRENT_TIMESTAMP WHERE id = NEW.id;
END;
