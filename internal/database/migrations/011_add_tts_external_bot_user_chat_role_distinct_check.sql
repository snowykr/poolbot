UPDATE tts_channels
SET external_tts_bot_user_id = NULL,
    updated_at = CURRENT_TIMESTAMP
WHERE NULLIF(BTRIM(COALESCE(external_tts_bot_user_id, ''), E' \t\n\r\f\v'), '') IS NOT NULL
  AND NULLIF(BTRIM(COALESCE(chat_role_id, ''), E' \t\n\r\f\v'), '') IS NOT NULL
  AND NULLIF(BTRIM(COALESCE(external_tts_bot_user_id, ''), E' \t\n\r\f\v'), '')
      = NULLIF(BTRIM(COALESCE(chat_role_id, ''), E' \t\n\r\f\v'), '');

ALTER TABLE tts_channels
DROP CONSTRAINT IF EXISTS tts_channels_external_tts_bot_user_chat_role_ids_must_differ;

ALTER TABLE tts_channels
ADD CONSTRAINT tts_channels_external_tts_bot_user_chat_role_ids_must_differ
CHECK (
    NULLIF(BTRIM(COALESCE(external_tts_bot_user_id, ''), E' \t\n\r\f\v'), '') IS NULL
    OR NULLIF(BTRIM(COALESCE(chat_role_id, ''), E' \t\n\r\f\v'), '') IS NULL
    OR NULLIF(BTRIM(COALESCE(external_tts_bot_user_id, ''), E' \t\n\r\f\v'), '')
       <> NULLIF(BTRIM(COALESCE(chat_role_id, ''), E' \t\n\r\f\v'), '')
);
