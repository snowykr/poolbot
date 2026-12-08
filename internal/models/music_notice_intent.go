package models

import "time"

// MusicNoticeIntent is a claimed recovery obligation for a possibly posted music notice.
// It authorizes looking for the notice, never sending one.
type MusicNoticeIntent struct {
	GuildID          string
	ChannelID        string
	BotUserID        string
	Marker           string
	ConfigGeneration int64
	ArmedAt          time.Time
	AvailableAt      time.Time
	BeforeMessageID  string // Exclusive history cursor; empty starts a new pass.
	Attempts         int64
	LeaseToken       string
	LeaseUntil       time.Time
}
