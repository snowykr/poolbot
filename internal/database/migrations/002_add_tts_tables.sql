-- Add TTS tables for Text-to-Speech functionality

-- TTS 채널 설정 테이블
CREATE TABLE IF NOT EXISTS tts_channels (
    id BIGSERIAL PRIMARY KEY,
    guild_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(guild_id, channel_id)
);

CREATE INDEX IF NOT EXISTS idx_tts_channels_guild_channel ON tts_channels(guild_id, channel_id);
CREATE INDEX IF NOT EXISTS idx_tts_channels_enabled ON tts_channels(enabled);

-- Function to automatically update tts_channels updated_at timestamp
CREATE OR REPLACE FUNCTION update_tts_channels_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger for tts_channels
CREATE TRIGGER update_tts_channels_timestamp
BEFORE UPDATE ON tts_channels
FOR EACH ROW
EXECUTE FUNCTION update_tts_channels_timestamp();

-- 사용자별 TTS 목소리 설정 테이블
CREATE TABLE IF NOT EXISTS tts_user_voices (
    id BIGSERIAL PRIMARY KEY,
    user_id TEXT NOT NULL,
    guild_id TEXT NOT NULL,
    voice TEXT NOT NULL CHECK(voice IN ('male1', 'male2', 'female1', 'female2')),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id, guild_id)
);

CREATE INDEX IF NOT EXISTS idx_tts_user_voices_user_guild ON tts_user_voices(user_id, guild_id);

-- Function to automatically update tts_user_voices updated_at timestamp
CREATE OR REPLACE FUNCTION update_tts_user_voices_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger for tts_user_voices
CREATE TRIGGER update_tts_user_voices_timestamp
BEFORE UPDATE ON tts_user_voices
FOR EACH ROW
EXECUTE FUNCTION update_tts_user_voices_timestamp();
