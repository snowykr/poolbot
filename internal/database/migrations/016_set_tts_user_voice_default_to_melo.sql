UPDATE tts_user_voices
SET voice_key = 'melo-female'
WHERE voice_key = 'kr-default';

ALTER TABLE tts_user_voices
ALTER COLUMN voice_key SET DEFAULT 'melo-female';
