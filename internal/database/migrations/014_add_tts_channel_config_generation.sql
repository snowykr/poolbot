ALTER TABLE tts_channels
ADD COLUMN IF NOT EXISTS config_generation BIGINT;

UPDATE tts_channels
SET config_generation = 1
WHERE config_generation IS NULL;

ALTER TABLE tts_channels
ALTER COLUMN config_generation SET DEFAULT 1;

ALTER TABLE tts_channels
ALTER COLUMN config_generation SET NOT NULL;
