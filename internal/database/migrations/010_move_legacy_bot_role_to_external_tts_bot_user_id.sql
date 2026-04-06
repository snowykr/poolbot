ALTER TABLE tts_channels
ADD COLUMN IF NOT EXISTS external_tts_bot_user_id TEXT;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'tts_channels'
          AND column_name = 'bot_role_id'
    ) THEN
        EXECUTE $sql$
            UPDATE tts_channels
            SET external_tts_bot_user_id = bot_role_id,
                updated_at = CURRENT_TIMESTAMP
            WHERE NULLIF(BTRIM(COALESCE(external_tts_bot_user_id, ''), E' \t\n\r\f\v'), '') IS NULL
              AND NULLIF(BTRIM(COALESCE(bot_role_id, ''), E' \t\n\r\f\v'), '') IS NOT NULL
        $sql$;
    END IF;
END
$$;

ALTER TABLE tts_channels
DROP CONSTRAINT IF EXISTS tts_channels_bot_chat_role_ids_must_differ;

ALTER TABLE tts_channels
DROP COLUMN IF EXISTS bot_role_id;
