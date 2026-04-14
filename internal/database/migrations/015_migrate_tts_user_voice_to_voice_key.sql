ALTER TABLE tts_user_voices
ADD COLUMN IF NOT EXISTS voice_key TEXT;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'tts_user_voices'
          AND column_name = 'voice'
    ) THEN
        UPDATE tts_user_voices
        SET voice_key = CASE
            WHEN voice IN ('male1', 'male2') THEN 'edge-male'
            ELSE 'edge-female'
        END
        WHERE voice_key IS NULL;
    END IF;
END $$;

UPDATE tts_user_voices
SET voice_key = 'edge-female'
WHERE voice_key IS NULL;

ALTER TABLE tts_user_voices
ALTER COLUMN voice_key SET DEFAULT 'edge-female';

ALTER TABLE tts_user_voices
ALTER COLUMN voice_key SET NOT NULL;

ALTER TABLE tts_user_voices
DROP CONSTRAINT IF EXISTS tts_user_voices_voice_check;

ALTER TABLE tts_user_voices
DROP COLUMN IF EXISTS voice;
