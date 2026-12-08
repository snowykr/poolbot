-- No foreign key: moving or disabling a music channel cannot retire a notice.
CREATE TABLE music_notice_intents (
    marker TEXT PRIMARY KEY CHECK (char_length(marker) BETWEEN 1 AND 128),
    guild_id TEXT NOT NULL CHECK (guild_id <> ''),
    channel_id TEXT NOT NULL CHECK (channel_id <> ''),
    bot_user_id TEXT NOT NULL CHECK (bot_user_id <> ''),
    config_generation BIGINT NOT NULL CHECK (config_generation > 0),
    armed_at TIMESTAMPTZ NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    before_message_id TEXT,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_token TEXT,
    lease_until TIMESTAMPTZ,
    CHECK ((lease_token IS NULL) = (lease_until IS NULL))
);

CREATE INDEX idx_music_notice_intents_guild_armed_at ON music_notice_intents (guild_id, armed_at);
CREATE INDEX idx_music_notice_intents_due ON music_notice_intents ((GREATEST(available_at, lease_until)), marker);
