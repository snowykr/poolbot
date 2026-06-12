package bot

import (
	"context"
	"errors"
	"sync"
	"time"
)

type recordingMusicVoiceAdapter struct {
	conn      voiceConnection
	joinErr   error
	joinCalls int
	guildID   string
	channelID string
}

func (a *recordingMusicVoiceAdapter) Join(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
	if ctx == nil {
		return nil, errors.New("join context is nil")
	}
	a.joinCalls++
	a.guildID = guildID
	a.channelID = channelID
	if a.joinErr != nil {
		return nil, a.joinErr
	}
	return a.conn, nil
}

type recordingMusicVoiceConnection struct {
	mu                sync.Mutex
	guildID           string
	channelID         string
	speakingStates    []bool
	frames            [][]byte
	disconnectCalls   int
	cancelAfterFrames int
	cancel            context.CancelFunc
	sendErr           error
	speakingErr       error
}

func (c *recordingMusicVoiceConnection) GuildID() string {
	return c.guildID
}

func (c *recordingMusicVoiceConnection) ChannelID() string {
	return c.channelID
}

func (c *recordingMusicVoiceConnection) Speaking(state bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.speakingStates = append(c.speakingStates, state)
	if c.speakingErr != nil {
		return c.speakingErr
	}
	return nil
}

func (c *recordingMusicVoiceConnection) SendOpusFrame(_ context.Context, frame []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sendErr != nil {
		return c.sendErr
	}
	c.frames = append(c.frames, append([]byte(nil), frame...))
	shouldCancel := c.cancel != nil && c.cancelAfterFrames > 0 && len(c.frames) >= c.cancelAfterFrames
	cancel := c.cancel
	if shouldCancel {
		cancel()
	}
	return nil
}

func (c *recordingMusicVoiceConnection) Disconnect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.disconnectCalls++
	return nil
}

func setMusicPlaybackFrameWaitForTest(wait func(context.Context, time.Duration) error) func() {
	musicPlaybackFrameWaitMu.Lock()
	previous := musicPlaybackFrameWait
	musicPlaybackFrameWait = wait
	musicPlaybackFrameWaitMu.Unlock()
	return func() {
		musicPlaybackFrameWaitMu.Lock()
		musicPlaybackFrameWait = previous
		musicPlaybackFrameWaitMu.Unlock()
	}
}
