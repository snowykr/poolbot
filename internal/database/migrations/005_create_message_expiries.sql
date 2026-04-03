CREATE TABLE IF NOT EXISTS message_expiries (
    id BIGSERIAL PRIMARY KEY,
    guild_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    message_id TEXT NOT NULL UNIQUE,
    source TEXT NOT NULL CHECK (source IN ('user_message', 'bot_followup')),
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    config_generation BIGINT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'leased', 'failed')),
    lease_token TEXT,
    lease_until TIMESTAMPTZ,
    worker_id TEXT,
    last_error TEXT,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_message_expiries_pending_available_expires_id
ON message_expiries(available_at, expires_at, id)
WHERE state = 'pending';

CREATE INDEX IF NOT EXISTS idx_message_expiries_leased_lease_until
ON message_expiries(lease_until)
WHERE state = 'leased';

CREATE INDEX IF NOT EXISTS idx_message_expiries_channel_expires_at
ON message_expiries(channel_id, expires_at);
