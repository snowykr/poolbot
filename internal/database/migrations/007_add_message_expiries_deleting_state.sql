ALTER TABLE message_expiries
    DROP CONSTRAINT IF EXISTS message_expiries_state_check;

ALTER TABLE message_expiries
    ADD CONSTRAINT message_expiries_state_check
    CHECK (state IN ('pending', 'leased', 'deleting', 'failed'));

DROP INDEX IF EXISTS idx_message_expiries_leased_lease_until;

CREATE INDEX IF NOT EXISTS idx_message_expiries_active_lease_until
ON message_expiries(lease_until)
WHERE state IN ('leased', 'deleting');
