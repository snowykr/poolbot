package models

import (
	"time"
)

// TTSChannel은 TTS가 활성화된 채널 정보를 저장하는 DB 모델
type TTSChannel struct {
	ID        int64     `db:"id"`
	GuildID   string    `db:"guild_id"`
	ChannelID string    `db:"channel_id"`
	Enabled   bool      `db:"enabled"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

// TTSChannelConfig는 TTS 채널 설정을 위한 런타임 모델
type TTSChannelConfig struct {
	GuildID   string
	ChannelID string
	Enabled   bool
}

// TTSUserVoice는 사용자별 TTS 목소리 설정을 저장하는 DB 모델
type TTSUserVoice struct {
	ID        int64     `db:"id"`
	UserID    string    `db:"user_id"`
	GuildID   string    `db:"guild_id"`
	Voice     string    `db:"voice"` // male1, male2, female1, female2
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}
