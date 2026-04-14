ALTER TABLE tts_user_voices
ADD COLUMN IF NOT EXISTS voice_key TEXT;

UPDATE tts_user_voices
SET voice_key = CASE
    WHEN voice IN ('male1', 'male2') THEN 'edge-male'
    ELSE 'edge-female'
END;

ALTER TABLE tts_user_voices
ALTER COLUMN voice_key SET DEFAULT 'edge-female';

ALTER TABLE tts_user_voices
ALTER COLUMN voice_key SET NOT NULL;

ALTER TABLE tts_user_voices
DROP CONSTRAINT IF EXISTS tts_user_voices_voice_check;

ALTER TABLE tts_user_voices
DROP COLUMN IF EXISTS voice;
