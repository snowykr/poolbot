ALTER TABLE channels
    ADD COLUMN denied_attempts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN denied_retry_at TIMESTAMPTZ,
    ADD COLUMN permission_suspended_at TIMESTAMPTZ,
    ADD CONSTRAINT channels_cleanup_permission_state_check CHECK (
        (denied_attempts = 0 AND denied_retry_at IS NULL AND permission_suspended_at IS NULL)
        OR (denied_attempts BETWEEN 1 AND 2 AND denied_retry_at IS NOT NULL AND permission_suspended_at IS NULL)
        OR (denied_attempts = 3 AND denied_retry_at IS NULL AND permission_suspended_at IS NOT NULL)
    );
