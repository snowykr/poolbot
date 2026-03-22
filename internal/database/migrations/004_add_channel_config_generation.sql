ALTER TABLE channels
ADD COLUMN IF NOT EXISTS config_generation BIGINT;

UPDATE channels
SET config_generation = 1
WHERE config_generation IS NULL OR config_generation = 0;

ALTER TABLE channels
ALTER COLUMN config_generation SET DEFAULT 1;

ALTER TABLE channels
ALTER COLUMN config_generation SET NOT NULL;
