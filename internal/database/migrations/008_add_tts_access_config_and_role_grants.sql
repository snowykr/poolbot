WITH ranked_tts_channels AS (
    SELECT id,
           ROW_NUMBER() OVER (
               PARTITION BY guild_id
               ORDER BY updated_at DESC, id DESC
           ) AS row_number
    FROM tts_channels
), deleted_duplicate_tts_channels AS (
    DELETE FROM tts_channels
    WHERE id IN (
        SELECT id
        FROM ranked_tts_channels
        WHERE row_number > 1
    )
    RETURNING id
)
SELECT COUNT(*) FROM deleted_duplicate_tts_channels;

ALTER TABLE tts_channels
ALTER COLUMN channel_id DROP NOT NULL;

ALTER TABLE tts_channels
ADD COLUMN IF NOT EXISTS bot_role_id TEXT;

ALTER TABLE tts_channels
ADD COLUMN IF NOT EXISTS chat_role_id TEXT;

ALTER TABLE tts_channels
DROP CONSTRAINT IF EXISTS tts_channels_guild_id_channel_id_key;

DROP INDEX IF EXISTS idx_tts_channels_guild_channel;

CREATE UNIQUE INDEX IF NOT EXISTS idx_tts_channels_guild_id_unique
ON tts_channels(guild_id);

CREATE TABLE IF NOT EXISTS tts_role_grants (
    guild_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    role_id TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (guild_id, user_id, role_id)
);

CREATE INDEX IF NOT EXISTS idx_tts_role_grants_guild_user ON tts_role_grants(guild_id, user_id);
CREATE INDEX IF NOT EXISTS idx_tts_role_grants_role ON tts_role_grants(role_id);

CREATE OR REPLACE FUNCTION update_tts_role_grants_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS update_tts_role_grants_timestamp ON tts_role_grants;

CREATE TRIGGER update_tts_role_grants_timestamp
BEFORE UPDATE ON tts_role_grants
FOR EACH ROW
EXECUTE FUNCTION update_tts_role_grants_timestamp();
