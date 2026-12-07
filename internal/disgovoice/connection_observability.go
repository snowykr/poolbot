package disgovoice

import (
	"context"
	"fmt"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"

	"poolbot/internal/logger"
)

func (c *transportConnection) PendingOpusFrames() int {
	return 0
}

func (c *transportConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	return true
}

func (c *transportConnection) DelaySpeakingUntilFirstOpusSend() bool {
	return true
}

func (c *transportConnection) ResetPlaybackObservability() {
	if c == nil {
		return
	}
	c.stateMu.Lock()
	c.speakingSignaledAt = time.Time{}
	c.speakingStoppedAt = time.Time{}
	c.firstTransportEgressAt = time.Time{}
	c.lastTransportEgressAt = time.Time{}
	c.stateMu.Unlock()
}

func (c *transportConnection) PlaybackObservabilitySnapshot() PlaybackObservabilitySnapshot {
	if c == nil {
		return PlaybackObservabilitySnapshot{}
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return PlaybackObservabilitySnapshot{
		SpeakingSignaledAt:     c.speakingSignaledAt,
		SpeakingStoppedAt:      c.speakingStoppedAt,
		FirstTransportEgressAt: c.firstTransportEgressAt,
		LastTransportEgressAt:  c.lastTransportEgressAt,
	}
}

func (c *transportConnection) ensureSpeaking(ctx context.Context, mediaKey mediaKeyGeneration) error {
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	select {
	case <-c.closedCh:
		return wrapRecoverableVoiceTransportError("speaking_transport_not_ready", ErrVoiceTransportNotReady)
	default:
	}
	if c.speakingAnnouncedFor(mediaKey) {
		return nil
	}
	speakCtx, cancel := speakingContext(ctx)
	defer cancel()
	if err := c.conn.SetSpeaking(speakCtx, disgovoice.SpeakingFlagMicrophone); err != nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q speaking=%q error_class=%q error_detail=%q error_fingerprint=%q", c.owner.transportLogEvent(), "ensure_speaking", "failure", c.guildID, c.channelID, fmt.Sprintf("%t", true), voiceTransportSpeakingErrorClass(err), voiceTransportSafeErrorDetail(err), voiceTransportErrorFingerprint(err))
		return err
	}
	c.stateMu.Lock()
	c.recordSpeakingSignalLocked(time.Now())
	c.speaking = true
	c.speakingMediaKeyGeneration = mediaKey.sequence
	c.stateMu.Unlock()
	return nil
}

func (c *transportConnection) recordTransportEgress(at time.Time) {
	if c == nil || at.IsZero() {
		return
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.firstTransportEgressAt.IsZero() {
		c.firstTransportEgressAt = at
	}
	c.lastTransportEgressAt = at
}

func (c *transportConnection) recordSpeakingSignalLocked(at time.Time) {
	if c == nil || at.IsZero() || !c.speakingSignaledAt.IsZero() {
		return
	}
	c.speakingSignaledAt = at
}

func (c *transportConnection) speakingAnnouncedFor(mediaKey mediaKeyGeneration) bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.speaking && c.speakingMediaKeyGeneration == mediaKey.sequence
}

func (c *transportConnection) isSpeaking() bool {
	if c == nil || c.conn == nil {
		return false
	}
	return c.speakingAnnouncedFor(currentMediaKeyGeneration(c.conn.UDP()))
}

func speakingContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), defaultSpeakingTimeout)
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultSpeakingTimeout)
}
