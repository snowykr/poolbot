package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

const musicPlaybackFrameDuration = 20 * time.Millisecond

var (
	errMusicPlaybackNoPackets = errors.New("music playback produced no opus packets")
	musicPlaybackFrameWait    = waitForTTSPlaybackFrame
	musicPlaybackFrameWaitMu  sync.RWMutex
)

type musicPlaybackRequest struct {
	GuildID        string
	VoiceChannelID string
	OggOpus        io.Reader
}

func currentMusicPlaybackFrameWait() func(context.Context, time.Duration) error {
	musicPlaybackFrameWaitMu.RLock()
	defer musicPlaybackFrameWaitMu.RUnlock()
	return musicPlaybackFrameWait
}

func (b *Bot) runMusicPlayback(ctx context.Context, req musicPlaybackRequest) error {
	if ctx == nil {
		return fmt.Errorf("music playback context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	guildID := strings.TrimSpace(req.GuildID)
	if guildID == "" {
		return fmt.Errorf("music playback guild id is empty")
	}
	voiceChannelID := strings.TrimSpace(req.VoiceChannelID)
	if voiceChannelID == "" {
		return fmt.Errorf("music playback voice channel id is empty")
	}
	if req.OggOpus == nil {
		return fmt.Errorf("music playback opus stream is nil")
	}

	adapter := b.ttsVoiceAdapter()
	if adapter == nil {
		return fmt.Errorf("music voice adapter is unavailable")
	}
	conn, err := adapter.Join(ctx, guildID, voiceChannelID, false, false)
	if err != nil {
		return fmt.Errorf("music voice join: %w", err)
	}
	disconnectOnFailure := true
	defer func() {
		if disconnectOnFailure {
			_ = conn.Disconnect()
		}
	}()

	if err := sendMusicOggOpus(ctx, conn, req.OggOpus); err != nil {
		return err
	}
	disconnectOnFailure = false
	return nil
}

func sendMusicOggOpus(ctx context.Context, conn voiceConnection, opusStream io.Reader) error {
	if ctx == nil {
		return fmt.Errorf("music playback context is nil")
	}
	if conn == nil {
		return fmt.Errorf("music voice connection is unavailable")
	}
	if opusStream == nil {
		return fmt.Errorf("music playback opus stream is nil")
	}

	parser := newOggOpusStreamParser()
	buffer := make([]byte, 4096)
	sentPackets := 0
	speaking := false
	handlesOwnSpeaking := false
	if managedConn, ok := conn.(internalSpeakingVoiceConnection); ok && managedConn.HandlesOwnSpeaking() {
		handlesOwnSpeaking = true
	}
	defer func() {
		if speaking && !handlesOwnSpeaking {
			_ = conn.Speaking(false)
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := opusStream.Read(buffer)
		if n > 0 {
			packets, parseErr := parser.Feed(buffer[:n])
			if parseErr != nil {
				return fmt.Errorf("parse music opus stream: %w", parseErr)
			}
			sentNow, sendErr := sendMusicOpusPackets(ctx, conn, packets, sentPackets, handlesOwnSpeaking, &speaking)
			sentPackets += sentNow
			if sendErr != nil {
				return sendErr
			}
		}
		if readErr == nil {
			continue
		}
		if errors.Is(readErr, io.EOF) {
			if err := parser.Finish(); err != nil {
				return fmt.Errorf("parse music opus stream: %w", err)
			}
			break
		}
		return fmt.Errorf("read music opus stream: %w", readErr)
	}
	if sentPackets == 0 {
		return errMusicPlaybackNoPackets
	}
	return nil
}

func sendMusicOpusPackets(ctx context.Context, conn voiceConnection, packets [][]byte, sentPackets int, handlesOwnSpeaking bool, speaking *bool) (int, error) {
	sentNow := 0
	for _, packet := range packets {
		if isOggOpusHeaderPacket(packet) {
			continue
		}
		if sentPackets+sentNow > 0 {
			if err := currentMusicPlaybackFrameWait()(ctx, musicPlaybackFrameDuration); err != nil {
				return sentNow, err
			}
		}
		if sentPackets+sentNow == 0 && !handlesOwnSpeaking {
			if err := conn.Speaking(true); err != nil {
				return sentNow, fmt.Errorf("music voice speaking start: %w", err)
			}
			*speaking = true
		}
		if err := conn.SendOpusFrame(ctx, packet); err != nil {
			return sentNow, fmt.Errorf("send music opus packet %d: %w", sentPackets+sentNow, err)
		}
		if sentPackets+sentNow == 0 {
			*speaking = true
		}
		sentNow++
	}
	return sentNow, nil
}
