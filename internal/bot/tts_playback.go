package bot

import (
	"bytes"
	"context"
	stdErrors "errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/tts"
)

const ttsPlaybackFrameDuration = 20 * time.Millisecond
const ttsPlaybackFirstSendTimeout = 5 * time.Second

var ttsPlaybackFrameWait = waitForTTSPlaybackFrame

var (
	errTTSPlaybackSidecarNotReady        = stdErrors.New("tts playback sidecar not ready")
	errTTSPlaybackSelectedBotUnavailable = stdErrors.New("tts playback selected bot is not poolbot self")
	errTTSPlaybackConfigGeneration       = stdErrors.New("tts playback config generation changed")
	errTTSPlaybackVoiceChannelChanged    = stdErrors.New("tts playback voice channel changed")
	errTTSPlaybackAuthorUnavailable      = stdErrors.New("tts playback author is unavailable in target voice channel")
	errTTSPlaybackAuthorLeft             = stdErrors.New("tts playback author left target voice channel")
	errTTSPlaybackAuthorMoved            = stdErrors.New("tts playback author moved out of target voice channel")
	errTTSPlaybackVoiceStateUnavailable  = stdErrors.New("tts playback guild voice state is unavailable")
	errTTSPlaybackConnectPermission      = stdErrors.New("tts playback connect permission denied")
	errTTSPlaybackSpeakPermission        = stdErrors.New("tts playback speak permission denied")
	errTTSPlaybackConnectFailed          = stdErrors.New("tts playback connect failed")
	errTTSPlaybackSpeakFailed            = stdErrors.New("tts playback speaking failed")
	errTTSPlaybackSynthFailed            = stdErrors.New("tts playback synth failed")
	errTTSPlaybackFFmpegFailed           = stdErrors.New("tts playback ffmpeg failed")
	errTTSPlaybackPacketReadFailed       = stdErrors.New("tts playback packet read failed")
	errTTSPlaybackNoPackets              = stdErrors.New("tts playback produced no opus packets")
)

type ttsSynthClient interface {
	WaitReady(ctx context.Context, voiceKey string) error
	Synthesize(ctx context.Context, req tts.SynthesizeRequest) ([]byte, error)
}

type ttsFFmpegRunner interface {
	EncodeWAVToOggOpus(ctx context.Context, wav []byte) ([]byte, error)
}

type execCommandContextFunc func(ctx context.Context, name string, arg ...string) *exec.Cmd

type ffmpegOpusRunner struct {
	commandContext execCommandContextFunc
}

func (b *Bot) runTTSPlaybackJob(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
	if ctx == nil {
		ctx = context.Background()
	}
	job = cloneTTSIngressJob(job)
	if job == nil {
		return fmt.Errorf("tts playback job is nil")
	}

	if err := b.revalidateTTSPlaybackJob(nil, job); err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return err
	}

	synthClient := b.ttsSynthClient()
	if synthClient == nil {
		return fmt.Errorf("tts synth client is unavailable")
	}
	readyCtx, readyCancel := context.WithTimeout(ctx, b.ttsReadyTimeout())
	synthReq := ttsPlaybackSynthesizeRequest(job)
	err := synthClient.WaitReady(readyCtx, synthReq.VoiceKey)
	readyCancel()
	if err != nil {
		if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
			return err
		}
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsLogReasonSidecarNotReady, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return fmt.Errorf("%w: %w", errTTSPlaybackSidecarNotReady, err)
	}

	conn := control.VoiceConnection()
	if conn == nil {
		if err := b.ensureTTSPlaybackPermissions(nil, job.GuildID, job.TargetVoiceChannelID); err != nil {
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
			return err
		}
		adapter := b.ttsVoiceAdapter(nil)
		if adapter == nil {
			return fmt.Errorf("tts voice adapter is unavailable")
		}
		control.SetConnecting()
		conn, err = adapter.Join(ctx, job.GuildID, job.TargetVoiceChannelID, false, false)
		if err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonConnectFailure, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
			return fmt.Errorf("%w: %w", errTTSPlaybackConnectFailed, err)
		}
		control.SetConnected(conn)
	} else if strings.TrimSpace(conn.ChannelID()) != job.TargetVoiceChannelID {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsLogReasonVoiceChannelChanged, ttsPlaybackLogFields(job, map[string]string{"current_channel_id": strings.TrimSpace(conn.ChannelID())}))
		return fmt.Errorf("%w: locked voice connection moved to %s", errTTSPlaybackVoiceChannelChanged, strings.TrimSpace(conn.ChannelID()))
	}

	wav, err := synthClient.Synthesize(ctx, synthReq)
	if err != nil {
		if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
			return err
		}
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSynthFailure, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, err)
	}
	logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonSynthSuccess, ttsPlaybackLogFields(job, map[string]string{"wav_bytes": fmt.Sprintf("%d", len(wav))}))

	encoded, err := b.encodeTTSAudio(ctx, wav)
	if err != nil {
		if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
			return err
		}
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return err
	}
	packets, err := b.parseTTSOpusPackets(encoded)
	if err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return err
	}
	audioPackets := make([][]byte, 0, len(packets))
	for _, packet := range packets {
		if isOggOpusHeaderPacket(packet) {
			continue
		}
		audioPackets = append(audioPackets, packet)
	}
	if len(audioPackets) == 0 {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonNoPackets, ttsPlaybackLogFields(job, nil))
		return errTTSPlaybackNoPackets
	}

	if err := b.revalidateTTSPlaybackJob(nil, job); err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return err
	}
	handlesOwnSpeaking := false
	if managedConn, ok := conn.(internalSpeakingVoiceConnection); ok && managedConn.HandlesOwnSpeaking() {
		handlesOwnSpeaking = true
	}
	if !handlesOwnSpeaking {
		if err := conn.Speaking(true); err != nil {
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSpeakFailure, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
			return fmt.Errorf("%w: %w", errTTSPlaybackSpeakFailed, err)
		}
	}
	control.SetPlaying()
	defer func() {
		if !handlesOwnSpeaking {
			_ = conn.Speaking(false)
		}
		control.SetConnected(conn)
	}()

	sentPackets := 0
	for index, packet := range audioPackets {
		if sentPackets > 0 {
			if err := ttsPlaybackFrameWait(ctx, ttsPlaybackFrameDuration); err != nil {
				if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
					return err
				}
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
				return err
			}
		}
		sendCtx := ctx
		var cancel context.CancelFunc
		if sentPackets == 0 {
			sendCtx, cancel = context.WithTimeout(ctx, ttsPlaybackFirstSendTimeout)
		}
		if err := conn.SendOpusFrame(sendCtx, packet); err != nil {
			if cancel != nil {
				cancel()
			}
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSendFailure, ttsPlaybackLogFields(job, map[string]string{"error": err.Error(), "packet_index": fmt.Sprintf("%d", index)}))
			return fmt.Errorf("send opus packet %d: %w", index, err)
		}
		if cancel != nil {
			cancel()
		}
		sentPackets++
	}
	if sentPackets > 0 {
		if err := ttsPlaybackFrameWait(ctx, ttsPlaybackFrameDuration); err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
			return err
		}
	}
	logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonPlaybackCompletion, ttsPlaybackLogFields(job, map[string]string{"packets_sent": fmt.Sprintf("%d", sentPackets)}))

	return nil
}

func logTTSPlaybackCancellationIfNeeded(ctx context.Context, job *ttsIngressJob, err error) bool {
	if !stdErrors.Is(err, context.Canceled) && (ctx == nil || !stdErrors.Is(ctx.Err(), context.Canceled)) {
		return false
	}
	logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsLogReasonPlaybackCanceled, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
	return true
}

func (b *Bot) revalidateTTSPlaybackJob(session *discordgo.Session, job *ttsIngressJob) error {
	job = cloneTTSIngressJob(job)
	if job == nil {
		return fmt.Errorf("tts playback job is nil")
	}
	lockedVoiceChannelID := strings.TrimSpace(b.currentTTSTargetVoiceChannelID(job.GuildID))
	if lockedVoiceChannelID != job.TargetVoiceChannelID {
		return fmt.Errorf("%w: expected %s, got %s", errTTSPlaybackVoiceChannelChanged, job.TargetVoiceChannelID, lockedVoiceChannelID)
	}

	config, err := b.getTTSChannelConfig(job.GuildID)
	if err != nil {
		return fmt.Errorf("load TTS playback config: %w", err)
	}
	if config == nil || config.ConfigGeneration != job.ConfigGeneration {
		return fmt.Errorf("%w: expected %d", errTTSPlaybackConfigGeneration, job.ConfigGeneration)
	}

	selfUserID := b.currentBotUserID(session)
	selectedBotUserID := normalizeOptionalString(config.ExternalBotUserID)
	if selfUserID == "" || selectedBotUserID != selfUserID {
		return fmt.Errorf("%w: selected=%s self=%s", errTTSPlaybackSelectedBotUnavailable, selectedBotUserID, selfUserID)
	}

	resolved := b.resolveDiscordSession(session)
	if resolved == nil || resolved.State == nil {
		return errTTSPlaybackVoiceStateUnavailable
	}
	guild, err := resolved.State.Guild(job.GuildID)
	if err != nil || guild == nil {
		return errTTSPlaybackVoiceStateUnavailable
	}
	voiceState := ttsIngressFindVoiceState(guild.VoiceStates, job.AuthorID)
	if voiceState == nil || strings.TrimSpace(voiceState.ChannelID) == "" {
		return fmt.Errorf("%w: author=%s", errTTSPlaybackAuthorLeft, job.AuthorID)
	}
	if strings.TrimSpace(voiceState.ChannelID) != job.TargetVoiceChannelID {
		return fmt.Errorf("%w: author=%s current_channel=%s", errTTSPlaybackAuthorMoved, job.AuthorID, strings.TrimSpace(voiceState.ChannelID))
	}
	channel, err := b.getCachedChannel(job.TargetVoiceChannelID)
	if err != nil || channel == nil || channel.Type != discordgo.ChannelTypeGuildVoice {
		return fmt.Errorf("%w: channel=%s", errTTSPlaybackAuthorUnavailable, job.TargetVoiceChannelID)
	}

	return nil
}

func (b *Bot) ttsReadyTimeout() time.Duration {
	if b != nil && b.config != nil && b.config.TTSReadyTimeout > 0 {
		return b.config.TTSReadyTimeout
	}
	return 60 * time.Second
}

func (b *Bot) ttsVoiceAdapter(session *discordgo.Session) voiceAdapter {
	if b != nil && b.newTTSVoiceAdapterFn != nil {
		return b.newTTSVoiceAdapterFn(b.resolveDiscordSession(session))
	}
	resolved := b.resolveDiscordSession(session)
	if resolved == nil {
		return nil
	}
	return newVoiceAdapter(resolved)
}

func (b *Bot) ttsSynthClient() ttsSynthClient {
	if b != nil && b.newTTSSynthClientFn != nil {
		return b.newTTSSynthClientFn()
	}
	baseURL := ""
	synthTimeout := 30 * time.Second
	if b != nil && b.config != nil {
		baseURL = b.config.TTSSynthBaseURL
		if b.config.TTSSynthTimeout > 0 {
			synthTimeout = b.config.TTSSynthTimeout
		}
	}
	return tts.NewSynthClient(baseURL, synthTimeout, nil)
}

func ttsPlaybackSynthesizeRequest(job *ttsIngressJob) tts.SynthesizeRequest {
	voiceKey := tts.DefaultCanonicalVoiceKey
	text := ""
	if job != nil {
		voiceKey = tts.NormalizeVoiceKey(job.VoiceKey)
		text = job.NormalizedText
	}
	return tts.SynthesizeRequest{
		Text:     text,
		VoiceKey: voiceKey,
		Speed:    1.0,
	}
}

func (b *Bot) ttsFFmpegRunner() ttsFFmpegRunner {
	return &ffmpegOpusRunner{commandContext: exec.CommandContext}
}

func (b *Bot) encodeTTSAudio(ctx context.Context, wav []byte) ([]byte, error) {
	if b != nil && b.encodeTTSAudioFn != nil {
		encoded, err := b.encodeTTSAudioFn(ctx, append([]byte(nil), wav...))
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errTTSPlaybackFFmpegFailed, err)
		}
		return encoded, nil
	}
	encoderCtx := ctx
	if timeout := b.ttsEncoderTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		encoderCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	encoded, err := b.ttsFFmpegRunner().EncodeWAVToOggOpus(encoderCtx, wav)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errTTSPlaybackFFmpegFailed, err)
	}
	return encoded, nil
}

func (b *Bot) parseTTSOpusPackets(ogg []byte) ([][]byte, error) {
	if b != nil && b.parseTTSOpusPacketsFn != nil {
		packets, err := b.parseTTSOpusPacketsFn(append([]byte(nil), ogg...))
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errTTSPlaybackPacketReadFailed, err)
		}
		return packets, nil
	}
	packets, err := readOggOpusPackets(ogg)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errTTSPlaybackPacketReadFailed, err)
	}
	return packets, nil
}

func (b *Bot) ttsEncoderTimeout() time.Duration {
	if b != nil && b.config != nil && b.config.OpusEncoderTimeout > 0 {
		return b.config.OpusEncoderTimeout
	}
	return 10 * time.Second
}

func (b *Bot) ensureTTSPlaybackPermissions(session *discordgo.Session, guildID, channelID string) error {
	if b != nil && b.checkTTSPlaybackPermissionsFn != nil {
		return b.checkTTSPlaybackPermissionsFn(b.resolveDiscordSession(session), guildID, channelID)
	}
	resolved := b.resolveDiscordSession(session)
	if resolved == nil || resolved.State == nil || resolved.State.User == nil {
		return fmt.Errorf("tts playback discord session state is unavailable")
	}
	permissions, err := resolved.State.UserChannelPermissions(strings.TrimSpace(resolved.State.User.ID), channelID)
	if err != nil {
		return fmt.Errorf("resolve TTS playback channel permissions: %w", err)
	}
	if permissions&discordgo.PermissionVoiceConnect == 0 {
		return errTTSPlaybackConnectPermission
	}
	if permissions&discordgo.PermissionVoiceSpeak == 0 {
		return errTTSPlaybackSpeakPermission
	}
	return nil
}

func (r *ffmpegOpusRunner) EncodeWAVToOggOpus(ctx context.Context, wav []byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || r.commandContext == nil {
		return nil, fmt.Errorf("ffmpeg command runner is unavailable")
	}
	cmd := r.commandContext(ctx, "ffmpeg",
		"-hide_banner",
		"-loglevel", "error",
		"-i", "pipe:0",
		"-ac", "2",
		"-ar", "48000",
		"-c:a", "libopus",
		"-frame_duration", "20",
		"-f", "ogg",
		"pipe:1",
	)
	cmd.Stdin = bytes.NewReader(wav)
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		message := strings.TrimSpace(stderr.String())
		if message == "" {
			message = err.Error()
		}
		return nil, fmt.Errorf("%s", message)
	}
	return stdout.Bytes(), nil
}

func readOggOpusPackets(data []byte) ([][]byte, error) {
	var packets [][]byte
	var partial []byte
	for offset := 0; offset < len(data); {
		if len(data)-offset < 27 {
			return nil, fmt.Errorf("truncated ogg page header at byte %d", offset)
		}
		if string(data[offset:offset+4]) != "OggS" {
			return nil, fmt.Errorf("invalid ogg capture pattern at byte %d", offset)
		}
		segmentCount := int(data[offset+26])
		headerEnd := offset + 27 + segmentCount
		if len(data) < headerEnd {
			return nil, fmt.Errorf("truncated ogg lacing table at byte %d", offset)
		}
		segments := data[offset+27 : headerEnd]
		dataStart := headerEnd
		cursor := dataStart
		for _, segmentLen := range segments {
			nextCursor := cursor + int(segmentLen)
			if nextCursor > len(data) {
				return nil, fmt.Errorf("truncated ogg packet data at byte %d", cursor)
			}
			partial = append(partial, data[cursor:nextCursor]...)
			cursor = nextCursor
			if segmentLen < 255 {
				packets = append(packets, append([]byte(nil), partial...))
				partial = partial[:0]
			}
		}
		offset = cursor
	}
	if len(partial) > 0 {
		return nil, fmt.Errorf("unterminated ogg opus packet")
	}
	return packets, nil
}

func isOggOpusHeaderPacket(packet []byte) bool {
	return bytes.HasPrefix(packet, []byte("OpusHead")) || bytes.HasPrefix(packet, []byte("OpusTags"))
}

func waitForTTSPlaybackFrame(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
