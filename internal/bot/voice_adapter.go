package bot

import (
	"context"
	"errors"
	"fmt"

	"poolbot/internal/disgovoice"
)

var (
	errTTSDisgoVoiceManagerUnavailable   = errors.New("tts disgo voice manager is unavailable")
	errMusicDisgoVoiceManagerUnavailable = errors.New("music disgo voice manager is unavailable")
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

type disgoWrappedVoiceConnection struct {
	inner disgovoice.Connection
}

type disgoVoiceAdapter struct {
	manager disgovoice.Manager
}

type unavailableVoiceAdapter struct {
	err error
}

func newDisgoVoiceAdapter(manager disgovoice.Manager) voiceAdapter {
	return &disgoVoiceAdapter{manager: manager}
}

func (a *disgoVoiceAdapter) Join(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
	if a == nil || a.manager == nil {
		return nil, errTTSDisgoVoiceManagerUnavailable
	}
	conn, err := a.manager.Join(ctx, guildID, channelID, disgovoice.JoinConfig{Mute: mute, Deaf: deaf})
	if err != nil {
		return nil, err
	}
	return &disgoWrappedVoiceConnection{inner: conn}, nil
}

func (a *unavailableVoiceAdapter) Join(context.Context, string, string, bool, bool) (voiceConnection, error) {
	if a == nil || a.err == nil {
		return nil, errTTSDisgoVoiceManagerUnavailable
	}
	return nil, a.err
}

func (c *disgoWrappedVoiceConnection) GuildID() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.GuildID()
}

func (c *disgoWrappedVoiceConnection) ChannelID() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.ChannelID()
}

func (c *disgoWrappedVoiceConnection) Speaking(state bool) error {
	if c == nil || c.inner == nil {
		return fmt.Errorf("tts disgo voice connection is unavailable")
	}
	return c.inner.Speaking(state)
}

func (c *disgoWrappedVoiceConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	if c == nil || c.inner == nil {
		return fmt.Errorf("tts disgo voice connection is unavailable")
	}
	return c.inner.SendOpusFrame(ctx, frame)
}

func (c *disgoWrappedVoiceConnection) Disconnect() error {
	if c == nil || c.inner == nil {
		return nil
	}
	return c.inner.Disconnect()
}

func (c *disgoWrappedVoiceConnection) PendingOpusFrames() int {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.PendingOpusFrames()
}

func (c *disgoWrappedVoiceConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	if c == nil || c.inner == nil {
		return false
	}
	return c.inner.ForcePreSignalTTSPlaybackSpeaking()
}

func (c *disgoWrappedVoiceConnection) DelaySpeakingUntilFirstOpusSend() bool {
	if c == nil || c.inner == nil {
		return false
	}
	return c.inner.DelaySpeakingUntilFirstOpusSend()
}

func (c *disgoWrappedVoiceConnection) ResetTTSPlaybackObservability() {
	if c == nil || c.inner == nil {
		return
	}
	c.inner.ResetPlaybackObservability()
}

func (c *disgoWrappedVoiceConnection) TTSTransportTimingSnapshot() ttsTransportTimingSnapshot {
	if c == nil || c.inner == nil {
		return ttsTransportTimingSnapshot{}
	}
	snapshot := c.inner.PlaybackObservabilitySnapshot()
	return ttsTransportTimingSnapshot{
		SpeakingSignaledAt:     snapshot.SpeakingSignaledAt,
		SpeakingStoppedAt:      snapshot.SpeakingStoppedAt,
		FirstTransportEgressAt: snapshot.FirstTransportEgressAt,
		LastTransportEgressAt:  snapshot.LastTransportEgressAt,
	}
}
