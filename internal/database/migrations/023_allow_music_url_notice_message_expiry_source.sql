ALTER TABLE message_expiries
    DROP CONSTRAINT IF EXISTS message_expiries_source_check;

ALTER TABLE message_expiries
    ADD CONSTRAINT message_expiries_source_check
    CHECK (source IN ('user_message', 'bot_followup', 'music_url_notice'));
