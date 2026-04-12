package bot

import (
	"context"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/discordvoice"
)

type voiceAdapter interface {
	Join(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error)
}

type voiceConnection interface {
	GuildID() string
	ChannelID() string
	Speaking(bool) error
	SendOpusFrame(context.Context, []byte) error
	Disconnect() error
}

type internalSpeakingVoiceConnection interface {
	HandlesOwnSpeaking() bool
}

type discordVoiceAdapter struct {
	session discordvoice.Session
}

func newVoiceAdapter(session *discordgo.Session) voiceAdapter {
	return &discordVoiceAdapter{session: session}
}

func (a *discordVoiceAdapter) Join(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
	return discordvoice.Join(ctx, a.session, guildID, channelID, discordvoice.JoinConfig{
		Mute: mute,
		Deaf: deaf,
	})
}
