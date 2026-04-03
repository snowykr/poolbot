ALTER TABLE tts_role_grants
ADD COLUMN IF NOT EXISTS state TEXT NOT NULL DEFAULT 'tracked';

ALTER TABLE tts_role_grants
DROP CONSTRAINT IF EXISTS tts_role_grants_state_check;

ALTER TABLE tts_role_grants
ADD CONSTRAINT tts_role_grants_state_check
CHECK (state IN ('pending', 'tracked'));
