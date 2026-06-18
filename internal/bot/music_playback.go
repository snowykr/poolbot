package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"poolbot/internal/logger"

	"poolbot/internal/disgovoice"

	"poolbot/internal/music"
)

const (
	musicPlaybackFrameDuration       = 20 * time.Millisecond
	musicPlaybackJitterBufferFrames  = 150
	musicPlaybackInitialBufferFrames = 50
)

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

type musicOpusPacketReadResult struct {
	err error
}

type musicPlaybackLogDiagnosticError struct {
	err error
}

func (e musicPlaybackLogDiagnosticError) Error() string {
	return e.err.Error()
}

func (e musicPlaybackLogDiagnosticError) Unwrap() error {
	return e.err
}

func (e musicPlaybackLogDiagnosticError) SafeDetail() string {
	return sanitizeMusicOperatorDiagnosticRaw(e.err.Error())
}

func (e musicPlaybackLogDiagnosticError) Fingerprint() string {
	return operatorErrorFingerprint(e.err.Error())
}

type musicOpusFrameScheduler struct {
	next time.Time
	wait func(context.Context, time.Duration) error
}

func currentMusicPlaybackFrameWait() func(context.Context, time.Duration) error {
	musicPlaybackFrameWaitMu.RLock()
	defer musicPlaybackFrameWaitMu.RUnlock()
	return musicPlaybackFrameWait
}

func appendMusicPlaybackOperatorErrorFields(message string, args []interface{}, err error, errorOperation string) (string, []interface{}) {
	if err == nil {
		return appendMusicOperatorErrorFields(message, args, err, "music_playback", errorOperation)
	}
	return appendMusicOperatorErrorFields(message, args, musicPlaybackLogDiagnosticError{err: err}, "music_playback", errorOperation)
}

func musicResumeMSFromSentPackets(sentPackets int) int {
	if sentPackets <= 0 {
		return 0
	}
	playedMS := int((time.Duration(sentPackets) * musicPlaybackFrameDuration).Milliseconds())
	resumeMS := playedMS - 3000
	if resumeMS < 0 {
		return 0
	}
	return resumeMS
}

func musicRecoverablePlaybackError(ctx context.Context, sentPackets int, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if !disgovoice.IsRecoverableVoiceTransportSendError(err) {
		return err
	}
	var transportErr *disgovoice.RecoverableVoiceTransportError
	classification := "voice_transport"
	if errors.As(err, &transportErr) && strings.TrimSpace(transportErr.Op) != "" {
		classification = transportErr.Op
	}
	attempt, _ := music.PlaybackAttemptFromContext(ctx)
	resumeMS := musicResumeMSFromSentPackets(sentPackets)
	message := "event=%q action=%q outcome=%q classification=%q sent_packets=%q resume_from_ms=%q resume_attempt=%q"
	args := []interface{}{"music_playback", "classify_transport_failure", "recoverable", classification, fmt.Sprintf("%d", sentPackets), fmt.Sprintf("%d", resumeMS), fmt.Sprintf("%d", attempt.ResumeAttempt)}
	message, args = appendMusicPlaybackOperatorErrorFields(message, args, err, "classify_transport_failure")
	logger.Warn(message, args...)
	return &music.RecoverableTransportPlaybackError{
		SentPackets:    sentPackets,
		ResumeMS:       resumeMS,
		ResumeAttempt:  attempt.ResumeAttempt,
		Classification: classification,
		Err:            err,
	}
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

	adapter := b.musicVoiceAdapter()
	if adapter == nil {
		return fmt.Errorf("music voice adapter is unavailable")
	}
	conn, err := adapter.Join(ctx, guildID, voiceChannelID, false, false)
	if err != nil {
		return fmt.Errorf("music voice join: %w", err)
	}
	defer func() {
		_ = conn.Disconnect()
	}()

	return sendMusicOggOpus(ctx, conn, req.OggOpus)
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

	readCtx, cancelReader := context.WithCancel(ctx)
	defer cancelReader()
	packetStream, packetReadResult := startMusicOpusPacketReader(readCtx, opusStream)
	initialPackets, err := collectInitialMusicOpusPackets(ctx, packetStream, packetReadResult)
	if err != nil {
		return err
	}

	scheduler := musicOpusFrameScheduler{wait: currentMusicPlaybackFrameWait()}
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

	for _, packet := range initialPackets {
		sent, err := sendMusicOpusPacket(ctx, conn, packet, sentPackets, handlesOwnSpeaking, &speaking, &scheduler)
		if err != nil {
			return musicRecoverablePlaybackError(ctx, sentPackets, err)
		}
		if sent {
			sentPackets++
		}
	}
	for packet := range packetStream {
		sent, err := sendMusicOpusPacket(ctx, conn, packet, sentPackets, handlesOwnSpeaking, &speaking, &scheduler)
		if err != nil {
			return musicRecoverablePlaybackError(ctx, sentPackets, err)
		}
		if sent {
			sentPackets++
		}
	}
	if result := <-packetReadResult; result.err != nil {
		return result.err
	}
	if sentPackets == 0 {
		return errMusicPlaybackNoPackets
	}
	return nil
}

func startMusicOpusPacketReader(ctx context.Context, opusStream io.Reader) (<-chan []byte, <-chan musicOpusPacketReadResult) {
	packets := make(chan []byte, musicPlaybackJitterBufferFrames)
	result := make(chan musicOpusPacketReadResult, 1)
	go func() {
		defer close(packets)
		defer close(result)

		parser := newOggOpusStreamParser()
		buffer := make([]byte, 4096)
		for {
			if err := ctx.Err(); err != nil {
				result <- musicOpusPacketReadResult{err: err}
				return
			}
			n, readErr := opusStream.Read(buffer)
			if n > 0 {
				parsedPackets, parseErr := parser.Feed(buffer[:n])
				if parseErr != nil {
					result <- musicOpusPacketReadResult{err: fmt.Errorf("parse music opus stream: %w", parseErr)}
					return
				}
				for _, packet := range parsedPackets {
					select {
					case packets <- packet:
					case <-ctx.Done():
						result <- musicOpusPacketReadResult{err: ctx.Err()}
						return
					}
				}
			}
			if readErr == nil {
				continue
			}
			if errors.Is(readErr, io.EOF) {
				if err := parser.Finish(); err != nil {
					result <- musicOpusPacketReadResult{err: fmt.Errorf("parse music opus stream: %w", err)}
					return
				}
				result <- musicOpusPacketReadResult{}
				return
			}
			result <- musicOpusPacketReadResult{err: fmt.Errorf("read music opus stream: %w", readErr)}
			return
		}
	}()
	return packets, result
}

func collectInitialMusicOpusPackets(ctx context.Context, packetStream <-chan []byte, packetReadResult <-chan musicOpusPacketReadResult) ([][]byte, error) {
	packets := make([][]byte, 0, musicPlaybackInitialBufferFrames)
	audioPackets := 0
	for audioPackets < musicPlaybackInitialBufferFrames {
		select {
		case packet, ok := <-packetStream:
			if !ok {
				if result := <-packetReadResult; result.err != nil {
					return nil, result.err
				}
				return packets, nil
			}
			packets = append(packets, packet)
			if !isOggOpusHeaderPacket(packet) {
				audioPackets++
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return packets, nil
}

func sendMusicOpusPacket(ctx context.Context, conn voiceConnection, packet []byte, sentPackets int, handlesOwnSpeaking bool, speaking *bool, scheduler *musicOpusFrameScheduler) (bool, error) {
	if isOggOpusHeaderPacket(packet) {
		return false, nil
	}
	if err := waitForMusicPlaybackControlAndShiftScheduler(ctx, scheduler); err != nil {
		return false, err
	}
	if sentPackets > 0 {
		if err := scheduler.Wait(ctx); err != nil {
			return false, err
		}
		if err := waitForMusicPlaybackControlAndShiftScheduler(ctx, scheduler); err != nil {
			return false, err
		}
	}
	if sentPackets == 0 && !handlesOwnSpeaking {
		if err := conn.Speaking(true); err != nil {
			message := "event=%q action=%q outcome=%q packet_index=%q"
			args := []interface{}{"music_playback", "speaking", "failure", fmt.Sprintf("%d", sentPackets)}
			message, args = appendMusicPlaybackOperatorErrorFields(message, args, err, "speaking_start")
			logger.Warn(message, args...)
			return false, fmt.Errorf("music voice speaking start: %w", &disgovoice.RecoverableVoiceTransportError{Op: "speaking_start", Err: err})
		}
		*speaking = true
	}
	if err := conn.SendOpusFrame(ctx, packet); err != nil {
		message := "event=%q action=%q outcome=%q packet_index=%q"
		args := []interface{}{"music_playback", "send_opus", "failure", fmt.Sprintf("%d", sentPackets)}
		message, args = appendMusicPlaybackOperatorErrorFields(message, args, err, "send_opus")
		logger.Warn(message, args...)
		return false, fmt.Errorf("send music opus packet %d: %w", sentPackets, err)
	}
	if sentPackets == 0 {
		*speaking = true
	}
	if scheduler != nil {
		scheduler.MarkSent()
	}
	return true, nil
}

func waitForMusicPlaybackControlAndShiftScheduler(ctx context.Context, scheduler *musicOpusFrameScheduler) error {
	pausedFor, err := waitForMusicPlaybackControl(ctx)
	if err != nil {
		return err
	}
	scheduler.Shift(pausedFor)
	return nil
}

func waitForMusicPlaybackControl(ctx context.Context) (time.Duration, error) {
	control := music.PlaybackControlFromContext(ctx)
	if control == nil {
		return 0, nil
	}
	startedAt := time.Now()
	if err := control.WaitIfPaused(ctx); err != nil {
		return 0, err
	}
	return time.Since(startedAt), nil
}

func (s *musicOpusFrameScheduler) Wait(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if s.wait == nil {
		s.wait = currentMusicPlaybackFrameWait()
	}
	if s.next.IsZero() {
		s.next = time.Now().Add(musicPlaybackFrameDuration)
	}
	delay := time.Until(s.next)
	if delay <= 0 {
		s.next = time.Now()
		return nil
	}
	return s.wait(ctx, delay)
}

func (s *musicOpusFrameScheduler) MarkSent() {
	if s == nil {
		return
	}
	if s.next.IsZero() {
		s.next = time.Now().Add(musicPlaybackFrameDuration)
		return
	}
	s.next = s.next.Add(musicPlaybackFrameDuration)
}

func (s *musicOpusFrameScheduler) Shift(duration time.Duration) {
	if s == nil || duration <= 0 || s.next.IsZero() {
		return
	}
	s.next = s.next.Add(duration)
}
