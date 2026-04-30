ALTER TABLE tts_role_grants
DROP CONSTRAINT IF EXISTS tts_role_grants_state_check;

ALTER TABLE tts_role_grants
ADD CONSTRAINT tts_role_grants_state_check
CHECK (state IN ('pending', 'tracked', 'intent_only', 'unconfirmed', 'applied_unconfirmed'));
