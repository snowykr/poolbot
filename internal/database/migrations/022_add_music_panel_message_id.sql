ALTER TABLE music_channels
    ADD COLUMN IF NOT EXISTS panel_message_id TEXT,
    ADD COLUMN IF NOT EXISTS panel_repost_after TIMESTAMP;
