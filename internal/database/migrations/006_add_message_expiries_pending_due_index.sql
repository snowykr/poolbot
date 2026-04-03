-- Supports due-queue polling and claiming paths that order/filter by
-- GREATEST(available_at, expires_at). The older pending index on
-- (available_at, expires_at, id) is retained intentionally in this migration
-- because this change does not prove it is unused across all query paths.
CREATE INDEX IF NOT EXISTS idx_message_expiries_pending_due_at_id
ON message_expiries ((GREATEST(available_at, expires_at)), id)
WHERE state = 'pending';
