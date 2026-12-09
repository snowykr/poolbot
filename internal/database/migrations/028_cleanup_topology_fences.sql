-- Existing scopes start active at version zero without a backfill.
CREATE TABLE cleanup_topology_guilds (
    guild_id TEXT PRIMARY KEY CHECK (guild_id <> ''),
    version BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    retired BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (NOT retired OR version > 0)
);

-- Only permanently deleted channels have rows; a guild retirement keeps them.
CREATE TABLE cleanup_topology_channels (
    guild_id TEXT NOT NULL REFERENCES cleanup_topology_guilds (guild_id),
    channel_id TEXT NOT NULL CHECK (channel_id <> ''),
    version BIGINT NOT NULL CHECK (version > 0),
    retired BOOLEAN NOT NULL CHECK (retired),
    PRIMARY KEY (guild_id, channel_id)
);

CREATE INDEX idx_message_expiries_guild_channel ON message_expiries (guild_id, channel_id);
