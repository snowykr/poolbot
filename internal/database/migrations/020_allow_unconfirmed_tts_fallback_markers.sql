ALTER TABLE tts_role_grant_recoveries
DROP CONSTRAINT IF EXISTS tts_role_grant_recoveries_state_check;

ALTER TABLE tts_role_grant_recoveries
ADD CONSTRAINT tts_role_grant_recoveries_state_check
CHECK (state IN ('pending', 'unconfirmed', 'applied_unconfirmed'));

ALTER TABLE tts_role_grant_receipts
DROP CONSTRAINT IF EXISTS tts_role_grant_receipts_state_check;

ALTER TABLE tts_role_grant_receipts
ADD CONSTRAINT tts_role_grant_receipts_state_check
CHECK (state IN ('pending', 'unconfirmed', 'applied_unconfirmed'));
