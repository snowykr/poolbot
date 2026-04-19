package bot

import (
	"bytes"
	"context"
	stdErrors "errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/tts"
)

const ttsPlaybackFrameDuration = 20 * time.Millisecond
const ttsPlaybackFirstSendTimeout = 5 * time.Second
const defaultTTSStreamReadIdleTimeout = 30 * time.Second
const defaultTTSPlaybackTransportDrainTimeout = 500 * time.Millisecond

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
	errTTSPlaybackStreamNeedsFallback    = stdErrors.New("tts playback streaming path needs buffered fallback")
)

type ttsSynthClient interface {
	WaitReady(ctx context.Context, voiceKey string) error
	Synthesize(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeResponse, error)
	SynthesizeStream(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error)
}

type ttsFFmpegRunner interface {
	EncodeWAVToOggOpus(ctx context.Context, wav []byte) ([]byte, error)
}

type execCommandContextFunc func(ctx context.Context, name string, arg ...string) *exec.Cmd

type ffmpegOpusRunner struct {
	commandContext execCommandContextFunc
}

type ttsPreparedPlayback struct {
	job          *ttsIngressJob
	audioPackets [][]byte
}

type pendingOpusFramesVoiceConnection interface {
	PendingOpusFrames() int
}

type delayedSpeakingVoiceConnection interface {
	DelaySpeakingUntilFirstOpusSend() bool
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
	if !ttsTextHasLetterOrNumber(job.NormalizedText) {
		logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeDrop, string(ttsIngressDropReasonNormalizedEmpty), ttsPlaybackLogFields(job, nil))
		return nil
	}

	synthClient := b.ttsSynthClient()
	if synthClient == nil {
		return fmt.Errorf("tts synth client is unavailable")
	}
	readyCtx, readyCancel := context.WithTimeout(ctx, b.ttsReadyTimeout())
	synthReq := ttsPlaybackSynthesizeRequest(job)
	readyStartedAt := time.Now()
	err := synthClient.WaitReady(readyCtx, synthReq.VoiceKey)
	job.ReadyMS = durationMillis(readyStartedAt)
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
		joinStartedAt := time.Now()
		conn, err = adapter.Join(ctx, job.GuildID, job.TargetVoiceChannelID, false, false)
		job.JoinMS = durationMillis(joinStartedAt)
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

	synthStartedAt := time.Now()
	synthReq.AcceptOgg = true
	if canStreamTTSVoice(synthReq.VoiceKey) {
		streamed, streamErr := b.streamTTSPlayback(ctx, control, conn, synthClient, job, synthReq, synthStartedAt)
		if streamErr == nil && streamed {
			return nil
		}
		if streamErr != nil && !stdErrors.Is(streamErr, errTTSPlaybackStreamNeedsFallback) {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, streamErr) {
				return streamErr
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(streamErr), ttsPlaybackLogFields(job, map[string]string{"error": streamErr.Error()}))
			return streamErr
		}
		synthReq.AcceptOgg = false
	}
	prepared, consumedPrepared, err := control.ConsumeBufferedLookahead(ctx)
	if err != nil {
		if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
			return err
		}
		return err
	}
	if consumedPrepared {
		applyPreparedPlaybackMetrics(job, prepared.job)
	} else {
		prepared, err = b.prepareBufferedTTSPlaybackWithRequest(ctx, synthClient, job, synthReq)
		if err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			if stdErrors.Is(err, errTTSPlaybackSynthFailed) {
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSynthFailure, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
			} else {
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
			}
			return err
		}
	}
	audioPackets := cloneTTSAudioPackets(prepared.audioPackets)

	if err := b.revalidateTTSPlaybackJob(nil, job); err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
		return err
	}
	handlesOwnSpeaking := false
	if managedConn, ok := conn.(internalSpeakingVoiceConnection); ok && managedConn.HandlesOwnSpeaking() {
		handlesOwnSpeaking = true
	}
	speakingEnabled := false
	defer func() {
		if speakingEnabled && !handlesOwnSpeaking {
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
			if !handlesOwnSpeaking && shouldPreSignalTTSPlaybackSpeaking(conn) {
				if err := conn.Speaking(true); err != nil {
					logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSpeakFailure, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
					return fmt.Errorf("%w: %w", errTTSPlaybackSpeakFailed, err)
				}
				speakingEnabled = true
			}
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
		if sentPackets == 0 {
			speakingEnabled = true
			control.SetPlaying()
			job.TimeToFirstSendMS = durationMillis(job.IngressStartedAt)
			if job.TimeToFirstSendMS == 0 {
				job.TimeToFirstSendMS = durationMillis(job.PlaybackStartedAt)
			}
			control.StartBufferedLookahead()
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
		if err := waitForTTSPlaybackTransportDrain(ctx, conn, ttsPlaybackFrameDuration); err != nil {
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

func (b *Bot) synthesizeAndPrepareTTSOpusPackets(ctx context.Context, synthClient ttsSynthClient, job *ttsIngressJob, synthReq tts.SynthesizeRequest, synthResp *tts.SynthesizeResponse) ([][]byte, error) {
	if synthResp == nil {
		return nil, fmt.Errorf("tts synth response is nil")
	}
	contentType := normalizeTTSAudioContentType(synthResp.ContentType)
	logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonSynthSuccess, ttsPlaybackLogFields(job, map[string]string{"content_type": contentType, "audio_bytes": fmt.Sprintf("%d", len(synthResp.Audio))}))
	if contentType == "audio/ogg" {
		parseStartedAt := time.Now()
		packets, err := b.parseTTSOpusPackets(synthResp.Audio)
		job.PacketParseMS = durationMillis(parseStartedAt)
		if err == nil {
			job.EncodeMS = 0
			return packets, nil
		}

		fallbackReq := synthReq
		fallbackReq.AcceptOgg = false
		fallbackStartedAt := time.Now()
		fallbackResp, fallbackErr := synthClient.Synthesize(ctx, fallbackReq)
		job.SynthMS += durationMillis(fallbackStartedAt)
		if fallbackResp != nil {
			job.SidecarTranscodeMS = fallbackResp.SidecarTranscodeMS
		}
		if fallbackErr != nil {
			var statusErr *tts.HTTPStatusError
			if stdErrors.As(fallbackErr, &statusErr) {
				job.SidecarTranscodeMS = statusErr.SidecarTranscodeMS
			}
			return nil, fmt.Errorf("fast-path ogg parse failed (%w); wav fallback synth failed: %w", err, fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, fallbackErr))
		}
		contentType = normalizeTTSAudioContentType(fallbackResp.ContentType)
		if contentType == "audio/ogg" {
			return nil, fmt.Errorf("fast-path ogg parse failed (%w); wav fallback returned unexpected content type %q", err, contentType)
		}
		synthResp = fallbackResp
	}

	encodeStartedAt := time.Now()
	encoded, err := b.encodeTTSAudio(ctx, synthResp.Audio)
	job.EncodeMS = durationMillis(encodeStartedAt)
	if err != nil {
		return nil, err
	}
	parseStartedAt := time.Now()
	packets, err := b.parseTTSOpusPackets(encoded)
	job.PacketParseMS = durationMillis(parseStartedAt)
	if err != nil {
		return nil, err
	}
	return packets, nil
}

func (b *Bot) prepareBufferedTTSPlayback(ctx context.Context, job *ttsIngressJob) (*ttsPreparedPlayback, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if job == nil {
		return nil, fmt.Errorf("tts playback job is nil")
	}
	synthClient := b.ttsSynthClient()
	if synthClient == nil {
		return nil, fmt.Errorf("tts synth client is unavailable")
	}
	return b.prepareBufferedTTSPlaybackWithRequest(ctx, synthClient, cloneTTSIngressJob(job), ttsPlaybackSynthesizeRequest(job))
}

func (b *Bot) prepareBufferedTTSPlaybackWithRequest(ctx context.Context, synthClient ttsSynthClient, job *ttsIngressJob, synthReq tts.SynthesizeRequest) (*ttsPreparedPlayback, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if job == nil {
		return nil, fmt.Errorf("tts playback job is nil")
	}
	if synthClient == nil {
		return nil, fmt.Errorf("tts synth client is unavailable")
	}

	if strings.TrimSpace(synthReq.VoiceKey) == "" {
		synthReq = ttsPlaybackSynthesizeRequest(job)
	}
	synthStartedAt := time.Now()
	synthResp, err := synthClient.Synthesize(ctx, synthReq)
	job.SynthMS += durationMillis(synthStartedAt)
	if synthResp != nil {
		job.SidecarTranscodeMS = synthResp.SidecarTranscodeMS
	}
	if err != nil {
		var statusErr *tts.HTTPStatusError
		if stdErrors.As(err, &statusErr) {
			job.SidecarTranscodeMS = statusErr.SidecarTranscodeMS
		}
		return nil, fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, err)
	}
	packets, err := b.synthesizeAndPrepareTTSOpusPackets(ctx, synthClient, job, synthReq, synthResp)
	if err != nil {
		return nil, err
	}
	audioPackets := make([][]byte, 0, len(packets))
	for _, packet := range packets {
		if isOggOpusHeaderPacket(packet) {
			continue
		}
		audioPackets = append(audioPackets, append([]byte(nil), packet...))
	}
	if len(audioPackets) == 0 {
		return nil, errTTSPlaybackNoPackets
	}

	return &ttsPreparedPlayback{job: cloneTTSIngressJob(job), audioPackets: audioPackets}, nil
}

func applyPreparedPlaybackMetrics(job *ttsIngressJob, preparedJob *ttsIngressJob) {
	if job == nil || preparedJob == nil {
		return
	}
	job.SynthMS += preparedJob.SynthMS
	job.SidecarTranscodeMS = preparedJob.SidecarTranscodeMS
	job.EncodeMS += preparedJob.EncodeMS
	job.PacketParseMS += preparedJob.PacketParseMS
}

func cloneTTSPreparedPlayback(prepared *ttsPreparedPlayback) *ttsPreparedPlayback {
	if prepared == nil {
		return nil
	}
	return &ttsPreparedPlayback{job: cloneTTSIngressJob(prepared.job), audioPackets: cloneTTSAudioPackets(prepared.audioPackets)}
}

func cloneTTSAudioPackets(packets [][]byte) [][]byte {
	if len(packets) == 0 {
		return nil
	}
	cloned := make([][]byte, 0, len(packets))
	for _, packet := range packets {
		cloned = append(cloned, append([]byte(nil), packet...))
	}
	return cloned
}

func (b *Bot) streamTTSPlayback(ctx context.Context, control *ttsSessionPlaybackControl, conn voiceConnection, synthClient ttsSynthClient, job *ttsIngressJob, synthReq tts.SynthesizeRequest, synthStartedAt time.Time) (bool, error) {
	streamResp, err := synthClient.SynthesizeStream(ctx, synthReq)
	job.SynthMS += durationMillis(synthStartedAt)
	if err != nil {
		if ctx.Err() != nil || stdErrors.Is(err, context.Canceled) {
			return false, err
		}
		var statusErr *tts.HTTPStatusError
		if stdErrors.As(err, &statusErr) {
			job.SidecarTranscodeMS = statusErr.SidecarTranscodeMS
		}
		return false, errTTSPlaybackStreamNeedsFallback
	}
	if streamResp == nil || streamResp.Body == nil {
		return false, errTTSPlaybackStreamNeedsFallback
	}
	job.SidecarTranscodeMS = streamResp.SidecarTranscodeMS
	defer closeTTSStreamBody(streamResp.Body)
	stopClosingBody := closeStreamBodyOnContextDone(ctx, streamResp.Body)
	defer stopClosingBody()

	contentType := normalizeTTSAudioContentType(streamResp.ContentType)
	if contentType != "audio/ogg" {
		return false, errTTSPlaybackStreamNeedsFallback
	}
	logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonSynthSuccess, ttsPlaybackLogFields(job, map[string]string{"content_type": contentType, "audio_bytes": "stream"}))

	parser := newOggOpusStreamParser()
	handlesOwnSpeaking := false
	if managedConn, ok := conn.(internalSpeakingVoiceConnection); ok && managedConn.HandlesOwnSpeaking() {
		handlesOwnSpeaking = true
	}
	speakingEnabled := false
	defer func() {
		if speakingEnabled && !handlesOwnSpeaking {
			_ = conn.Speaking(false)
		}
		if speakingEnabled {
			control.SetConnected(conn)
		}
	}()

	buffer := make([]byte, 4096)
	sentPackets := 0
	streamReadIdleTimeout := b.ttsStreamReadIdleTimeout()
	for {
		n, readErr := readTTSStreamChunkWithIdleTimeout(streamResp.Body, buffer, streamReadIdleTimeout)
		if n > 0 {
			parseStartedAt := time.Now()
			packets, parseErr := parser.Feed(buffer[:n])
			job.PacketParseMS += durationMillis(parseStartedAt)
			if parseErr != nil {
				if sentPackets == 0 {
					return false, errTTSPlaybackStreamNeedsFallback
				}
				return true, fmt.Errorf("%w: %w", errTTSPlaybackPacketReadFailed, parseErr)
			}
			sentCount, sendErr := b.sendStreamingTTSOpusPackets(ctx, control, conn, job, packets, sentPackets, handlesOwnSpeaking, &speakingEnabled)
			sentPackets += sentCount
			if sendErr != nil {
				return sentPackets > 0, sendErr
			}
		}
		if readErr == nil {
			continue
		}
		if stdErrors.Is(readErr, io.EOF) {
			parseStartedAt := time.Now()
			if err := parser.Finish(); err != nil {
				job.PacketParseMS += durationMillis(parseStartedAt)
				if sentPackets == 0 {
					return false, errTTSPlaybackStreamNeedsFallback
				}
				return true, fmt.Errorf("%w: %w", errTTSPlaybackPacketReadFailed, err)
			}
			job.PacketParseMS += durationMillis(parseStartedAt)
			break
		}
		if ctx.Err() != nil || stdErrors.Is(readErr, context.Canceled) {
			if ctx.Err() != nil {
				return sentPackets > 0, ctx.Err()
			}
			return sentPackets > 0, readErr
		}
		if stdErrors.Is(readErr, context.DeadlineExceeded) {
			if sentPackets == 0 {
				return false, errTTSPlaybackStreamNeedsFallback
			}
			return true, fmt.Errorf("read tts synth stream: %w", readErr)
		}
		if sentPackets == 0 {
			return false, errTTSPlaybackStreamNeedsFallback
		}
		return true, fmt.Errorf("read tts synth stream: %w", readErr)
	}

	if sentPackets == 0 {
		return false, errTTSPlaybackStreamNeedsFallback
	}
	if err := ttsPlaybackFrameWait(ctx, ttsPlaybackFrameDuration); err != nil {
		return true, err
	}
	if err := waitForTTSPlaybackTransportDrain(ctx, conn, ttsPlaybackFrameDuration); err != nil {
		return true, err
	}
	logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonPlaybackCompletion, ttsPlaybackLogFields(job, map[string]string{"packets_sent": fmt.Sprintf("%d", sentPackets)}))
	return true, nil
}

func (b *Bot) sendStreamingTTSOpusPackets(ctx context.Context, control *ttsSessionPlaybackControl, conn voiceConnection, job *ttsIngressJob, packets [][]byte, sentPackets int, handlesOwnSpeaking bool, speakingEnabled *bool) (int, error) {
	sentNow := 0
	for _, packet := range packets {
		if isOggOpusHeaderPacket(packet) {
			continue
		}
		if sentPackets+sentNow > 0 {
			if err := ttsPlaybackFrameWait(ctx, ttsPlaybackFrameDuration); err != nil {
				return sentNow, err
			}
		}
		if sentPackets+sentNow == 0 {
			if err := b.revalidateTTSPlaybackJob(nil, job); err != nil {
				return sentNow, err
			}
			if !handlesOwnSpeaking && shouldPreSignalTTSPlaybackSpeaking(conn) {
				if err := conn.Speaking(true); err != nil {
					return sentNow, fmt.Errorf("%w: %w", errTTSPlaybackSpeakFailed, err)
				}
				*speakingEnabled = true
			}
		}
		sendCtx := ctx
		var cancel context.CancelFunc
		if sentPackets+sentNow == 0 {
			sendCtx, cancel = context.WithTimeout(ctx, ttsPlaybackFirstSendTimeout)
		}
		if err := conn.SendOpusFrame(sendCtx, packet); err != nil {
			if cancel != nil {
				cancel()
			}
			return sentNow, fmt.Errorf("send opus packet %d: %w", sentPackets+sentNow, err)
		}
		if cancel != nil {
			cancel()
		}
		if sentPackets+sentNow == 0 {
			*speakingEnabled = true
			control.SetPlaying()
			job.TimeToFirstSendMS = durationMillis(job.IngressStartedAt)
			if job.TimeToFirstSendMS == 0 {
				job.TimeToFirstSendMS = durationMillis(job.PlaybackStartedAt)
			}
			control.StartBufferedLookahead()
		}
		sentNow++
	}
	return sentNow, nil
}

func canStreamTTSVoice(voiceKey string) bool {
	switch tts.NormalizeVoiceKey(voiceKey) {
	case tts.VoiceKeyGTTSKo, tts.VoiceKeyEdgeFemale, tts.VoiceKeyEdgeMale:
		return true
	default:
		return false
	}
}

func normalizeTTSAudioContentType(contentType string) string {
	contentType = strings.TrimSpace(strings.ToLower(contentType))
	if contentType == "" {
		return "audio/wav"
	}
	if index := strings.Index(contentType, ";"); index >= 0 {
		contentType = strings.TrimSpace(contentType[:index])
	}
	if contentType == "application/ogg" {
		return "audio/ogg"
	}
	return contentType
}

func logTTSPlaybackCancellationIfNeeded(ctx context.Context, job *ttsIngressJob, err error) bool {
	if !stdErrors.Is(err, context.Canceled) && (ctx == nil || !stdErrors.Is(ctx.Err(), context.Canceled)) {
		return false
	}
	logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsLogReasonPlaybackCanceled, ttsPlaybackLogFields(job, map[string]string{"error": err.Error()}))
	return true
}

func (b *Bot) revalidateTTSPlaybackJob(session *discordgo.Session, job *ttsIngressJob) error {
	if job == nil {
		return fmt.Errorf("tts playback job is nil")
	}
	lockedVoiceChannelID := strings.TrimSpace(b.currentTTSTargetVoiceChannelID(job.GuildID))
	if lockedVoiceChannelID != job.TargetVoiceChannelID {
		return fmt.Errorf("%w: expected %s, got %s", errTTSPlaybackVoiceChannelChanged, job.TargetVoiceChannelID, lockedVoiceChannelID)
	}

	config, lookupSource, err := b.getTTSChannelConfigForRevalidation(job.GuildID, job.ConfigGeneration)
	job.ConfigLookupSource = lookupSource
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

func (b *Bot) ttsStreamReadIdleTimeout() time.Duration {
	if b != nil && b.config != nil && b.config.TTSSynthTimeout > 0 {
		return b.config.TTSSynthTimeout
	}
	return defaultTTSStreamReadIdleTimeout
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
	return newCachedTTSSynthClient(tts.NewSynthClient(baseURL, synthTimeout, nil), baseURL, b.ttsReadinessCache)
}

func ttsPlaybackSynthesizeRequest(job *ttsIngressJob) tts.SynthesizeRequest {
	voiceKey := tts.DefaultCanonicalVoiceKey
	text := ""
	guildID := ""
	messageID := ""
	jobID := ""
	if job != nil {
		voiceKey = tts.NormalizeVoiceKey(job.VoiceKey)
		text = job.NormalizedText
		guildID = strings.TrimSpace(job.GuildID)
		messageID = strings.TrimSpace(job.MessageID)
		jobID = strings.TrimSpace(job.JobID)
	}
	return tts.SynthesizeRequest{
		Text:      text,
		VoiceKey:  voiceKey,
		Speed:     1.0,
		GuildID:   guildID,
		MessageID: messageID,
		JobID:     jobID,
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
	parser := newOggOpusStreamParser()
	packets, err := parser.Feed(data)
	if err != nil {
		return nil, err
	}
	if err := parser.Finish(); err != nil {
		return nil, err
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

func waitForTTSPlaybackTransportDrain(ctx context.Context, conn voiceConnection, frameDuration time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if frameDuration <= 0 {
		frameDuration = ttsPlaybackFrameDuration
	}
	pendingConn, ok := conn.(pendingOpusFramesVoiceConnection)
	if !ok {
		return nil
	}
	initialPending := pendingConn.PendingOpusFrames()
	if initialPending <= 0 {
		return nil
	}
	maxDrainWait := time.Duration(initialPending)*frameDuration + defaultTTSPlaybackTransportDrainTimeout
	if maxDrainWait < defaultTTSPlaybackTransportDrainTimeout {
		maxDrainWait = defaultTTSPlaybackTransportDrainTimeout
	}
	drainCtx, cancel := context.WithTimeout(ctx, maxDrainWait)
	defer cancel()
	for {
		pending := pendingConn.PendingOpusFrames()
		if pending <= 0 {
			return nil
		}
		if err := waitForTTSPlaybackFrame(drainCtx, time.Duration(pending)*frameDuration); err != nil {
			return err
		}
	}
}

func shouldPreSignalTTSPlaybackSpeaking(conn voiceConnection) bool {
	if conn == nil {
		return true
	}
	delayedConn, ok := conn.(delayedSpeakingVoiceConnection)
	if !ok {
		return true
	}
	return !delayedConn.DelaySpeakingUntilFirstOpusSend()
}

type ttsStreamReadResult struct {
	n   int
	err error
}

func readTTSStreamChunkWithIdleTimeout(body io.ReadCloser, buffer []byte, timeout time.Duration) (int, error) {
	if body == nil {
		return 0, io.EOF
	}
	if timeout <= 0 {
		return body.Read(buffer)
	}
	resultCh := make(chan ttsStreamReadResult, 1)
	go func() {
		n, err := body.Read(buffer)
		resultCh <- ttsStreamReadResult{n: n, err: err}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-resultCh:
		return result.n, result.err
	case <-timer.C:
		_ = body.Close()
		result := <-resultCh
		if result.n > 0 {
			return result.n, result.err
		}
		return 0, context.DeadlineExceeded
	}
}

func closeStreamBodyOnContextDone(ctx context.Context, body io.Closer) func() {
	if ctx == nil || body == nil {
		return func() {}
	}
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = body.Close()
		case <-stop:
		}
	}()
	return func() {
		close(stop)
	}
}

func closeTTSStreamBody(body io.Closer) {
	if body != nil {
		_ = body.Close()
	}
}
