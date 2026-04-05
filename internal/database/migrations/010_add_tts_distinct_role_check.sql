UPDATE tts_channels
SET chat_role_id = NULL,
    updated_at = CURRENT_TIMESTAMP
WHERE NULLIF(BTRIM(bot_role_id, E' \t\n\r\f\v'), '') IS NOT NULL
  AND NULLIF(BTRIM(chat_role_id, E' \t\n\r\f\v'), '') IS NOT NULL
  AND BTRIM(bot_role_id, E' \t\n\r\f\v') = BTRIM(chat_role_id, E' \t\n\r\f\v');

ALTER TABLE tts_channels
DROP CONSTRAINT IF EXISTS tts_channels_bot_chat_role_ids_must_differ;

ALTER TABLE tts_channels
ADD CONSTRAINT tts_channels_bot_chat_role_ids_must_differ
CHECK (
    NULLIF(BTRIM(bot_role_id, E' \t\n\r\f\v'), '') IS NULL
    OR NULLIF(BTRIM(chat_role_id, E' \t\n\r\f\v'), '') IS NULL
    OR BTRIM(bot_role_id, E' \t\n\r\f\v') <> BTRIM(chat_role_id, E' \t\n\r\f\v')
);
