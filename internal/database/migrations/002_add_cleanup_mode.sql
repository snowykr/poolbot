-- Add cleanup mode configuration to channels table
-- This migration adds fields to support different cleanup modes:
-- - cleanup_mode: "batch" (default, current behavior), "full", or "time-based"
-- - batch_size: Number of messages to delete per cleanup cycle (batch mode)
-- - time_window_hours: Time window for time-based cleanup (optional)

ALTER TABLE channels ADD COLUMN cleanup_mode TEXT NOT NULL DEFAULT 'batch';
ALTER TABLE channels ADD COLUMN batch_size INTEGER NOT NULL DEFAULT 100;
ALTER TABLE channels ADD COLUMN time_window_hours INTEGER;

-- Create index for cleanup mode queries
CREATE INDEX IF NOT EXISTS idx_channels_cleanup_mode ON channels(cleanup_mode);

-- Validate cleanup_mode values using CHECK constraint
-- Note: SQLite CHECK constraints are enforced at runtime
CREATE TABLE IF NOT EXISTS channels_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    guild_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT 1,
    option TEXT NOT NULL DEFAULT 'periodic',
    interval INTEGER NOT NULL DEFAULT 60,
    last_activity DATETIME,
    cleanup_mode TEXT NOT NULL DEFAULT 'batch' CHECK(cleanup_mode IN ('batch', 'full', 'time-based')),
    batch_size INTEGER NOT NULL DEFAULT 100 CHECK(batch_size > 0 AND batch_size <= 100),
    time_window_hours INTEGER CHECK(time_window_hours IS NULL OR (time_window_hours > 0 AND time_window_hours <= 336)),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(guild_id, channel_id),
    -- Ensure time-based mode has a valid time_window_hours value
    CHECK((cleanup_mode != 'time-based') OR (time_window_hours IS NOT NULL AND time_window_hours > 0))
);

-- Copy data from old table to new table
INSERT INTO channels_new (id, guild_id, channel_id, enabled, option, interval, last_activity, cleanup_mode, batch_size, time_window_hours, created_at, updated_at)
SELECT id, guild_id, channel_id, enabled, option, interval, last_activity, 'batch', 100, NULL, created_at, updated_at
FROM channels;

-- Drop old table and rename new table
DROP TABLE channels;
ALTER TABLE channels_new RENAME TO channels;

-- Recreate indexes
CREATE INDEX IF NOT EXISTS idx_channels_guild_channel ON channels(guild_id, channel_id);
CREATE INDEX IF NOT EXISTS idx_channels_enabled ON channels(enabled);
CREATE INDEX IF NOT EXISTS idx_channels_cleanup_mode ON channels(cleanup_mode);

-- Recreate trigger
CREATE TRIGGER IF NOT EXISTS update_channels_timestamp
AFTER UPDATE ON channels
FOR EACH ROW
BEGIN
    UPDATE channels SET updated_at = CURRENT_TIMESTAMP WHERE id = NEW.id;
END;
