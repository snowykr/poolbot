-- Add TTS tables for Text-to-Speech functionality

-- TTS 채널 설정 테이블
CREATE TABLE IF NOT EXISTS tts_channels (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    guild_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT 1,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(guild_id, channel_id)
);

CREATE INDEX IF NOT EXISTS idx_tts_channels_guild_channel ON tts_channels(guild_id, channel_id);
CREATE INDEX IF NOT EXISTS idx_tts_channels_enabled ON tts_channels(enabled);

CREATE TRIGGER IF NOT EXISTS update_tts_channels_timestamp
AFTER UPDATE ON tts_channels
FOR EACH ROW
BEGIN
    UPDATE tts_channels SET updated_at = CURRENT_TIMESTAMP WHERE id = NEW.id;
END;

-- 사용자별 TTS 목소리 설정 테이블
CREATE TABLE IF NOT EXISTS tts_user_voices (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL,
    guild_id TEXT NOT NULL,
    voice TEXT NOT NULL CHECK(voice IN ('male1', 'male2', 'female1', 'female2')),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id, guild_id)
);

CREATE INDEX IF NOT EXISTS idx_tts_user_voices_user_guild ON tts_user_voices(user_id, guild_id);

CREATE TRIGGER IF NOT EXISTS update_tts_user_voices_timestamp
AFTER UPDATE ON tts_user_voices
FOR EACH ROW
BEGIN
    UPDATE tts_user_voices SET updated_at = CURRENT_TIMESTAMP WHERE id = NEW.id;
END;
