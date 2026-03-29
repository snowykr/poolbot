CREATE INDEX IF NOT EXISTS idx_message_expiries_pending_due_at_id
ON message_expiries ((GREATEST(available_at, expires_at)), id)
WHERE state = 'pending';
