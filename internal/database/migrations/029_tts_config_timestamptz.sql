-- Check for legacy values after acquiring both locks, so a preceding writer cannot
-- commit between the check and the conversion. The migration runner holds the
-- locks through the schema history commit.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
LOCK TABLE tts_channels, tts_user_voices IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF current_setting('poolbot.migration_029_provenance', true) IS DISTINCT FROM 'verified-utc'
       AND (
           EXISTS (SELECT 1 FROM tts_channels WHERE created_at IS NOT NULL OR updated_at IS NOT NULL)
           OR EXISTS (SELECT 1 FROM tts_user_voices WHERE created_at IS NOT NULL OR updated_at IS NOT NULL)
       ) THEN
        RAISE EXCEPTION 'migration 029 requires verified UTC provenance for existing TTS timestamps'
            USING HINT = 'Keep legacy writers stopped and follow the migration 029 preflight in the PoolBot README.';
    END IF;
END
$$;

-- Interpret verified UTC wall times independently of the migration session time zone.
ALTER TABLE tts_channels
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING created_at AT TIME ZONE 'UTC',
    ALTER COLUMN updated_at TYPE TIMESTAMPTZ USING updated_at AT TIME ZONE 'UTC';

ALTER TABLE tts_user_voices
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING created_at AT TIME ZONE 'UTC',
    ALTER COLUMN updated_at TYPE TIMESTAMPTZ USING updated_at AT TIME ZONE 'UTC';
