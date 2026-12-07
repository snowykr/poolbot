package bot

import (
	"bytes"
	"context"
	stdErrors "errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/tts"
)

const ttsPlaybackFrameDuration = 20 * time.Millisecond
const ttsPlaybackPacingResyncThreshold = 3 * ttsPlaybackFrameDuration
const defaultTTSPlaybackFirstSendTimeout = 5 * time.Second
const defaultTTSPlaybackVoiceJoinTimeout = 15 * time.Second
const ttsPlaybackSpeakingLeadDuration = 60 * time.Millisecond
const ttsPlaybackTerminalSilenceFrameCount = 5
const ttsDeferredSpeakingBridgeStopTimeout = 250 * time.Millisecond

const ttsPlaybackSpeakingStopDwellDuration = 0 * time.Second
const defaultTTSStreamReadIdleTimeout = 30 * time.Second
const defaultTTSPlaybackTransportDrainTimeout = 500 * time.Millisecond

const (
	discordPermissionVoiceConnect int64 = 1 << 20
	discordPermissionVoiceSpeak   int64 = 1 << 21
)

var ttsPlaybackFrameWait = waitForTTSPlaybackFrame
var ttsPlaybackFrameWaitMu sync.RWMutex
var ttsPlaybackFirstSendTimeout = defaultTTSPlaybackFirstSendTimeout
var ttsPlaybackFirstSendTimeoutMu sync.RWMutex
var ttsPlaybackSpeakingBoundaryWait = waitForTTSPlaybackFrame
var ttsPlaybackSpeakingBoundaryWaitMu sync.RWMutex
var ttsPlaybackVoiceJoinTimeout = defaultTTSPlaybackVoiceJoinTimeout
var ttsPlaybackVoiceJoinTimeoutMu sync.RWMutex
var ttsPlaybackPacingNow = time.Now
var ttsPlaybackPacingNowMu sync.RWMutex

func currentTTSPlaybackFrameWait() func(context.Context, time.Duration) error {
	ttsPlaybackFrameWaitMu.RLock()
	defer ttsPlaybackFrameWaitMu.RUnlock()
	return ttsPlaybackFrameWait
}

func currentTTSPlaybackFirstSendTimeout() time.Duration {
	ttsPlaybackFirstSendTimeoutMu.RLock()
	defer ttsPlaybackFirstSendTimeoutMu.RUnlock()
	return ttsPlaybackFirstSendTimeout
}

func currentTTSPlaybackSpeakingBoundaryWait() func(context.Context, time.Duration) error {
	ttsPlaybackSpeakingBoundaryWaitMu.RLock()
	defer ttsPlaybackSpeakingBoundaryWaitMu.RUnlock()
	return ttsPlaybackSpeakingBoundaryWait
}

func currentTTSPlaybackPacingNow() time.Time {
	ttsPlaybackPacingNowMu.RLock()
	now := ttsPlaybackPacingNow
	ttsPlaybackPacingNowMu.RUnlock()
	return now()
}

func currentTTSPlaybackVoiceJoinTimeout() time.Duration {
	ttsPlaybackVoiceJoinTimeoutMu.RLock()
	defer ttsPlaybackVoiceJoinTimeoutMu.RUnlock()
	return ttsPlaybackVoiceJoinTimeout
}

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
	errTTSPlaybackSpeakStopFailed        = stdErrors.New("tts playback speaking stop failed")
	errTTSPlaybackSpeakingBridgeStop     = stdErrors.New("tts playback speaking bridge did not stop")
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

type ttsReadyWaitResult struct {
	err         error
	completedAt time.Time
}

type pendingOpusFramesVoiceConnection interface {
	PendingOpusFrames() int
}

type delayedSpeakingVoiceConnection interface {
	DelaySpeakingUntilFirstOpusSend() bool
}

type preSignalCapableVoiceConnection interface {
	ForcePreSignalTTSPlaybackSpeaking() bool
}

type ttsTransportTimingSnapshot struct {
	SpeakingSignaledAt     time.Time
	SpeakingStoppedAt      time.Time
	FirstTransportEgressAt time.Time
	LastTransportEgressAt  time.Time
}

type playbackObservabilityVoiceConnection interface {
	ResetTTSPlaybackObservability()
	TTSTransportTimingSnapshot() ttsTransportTimingSnapshot
}

func (b *Bot) runTTSPlaybackJob(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
	if ctx == nil {
		ctx = context.Background()
	}
	job = cloneTTSIngressJob(job)
	if job == nil {
		return fmt.Errorf("tts playback job is nil")
	}

	if err := b.revalidateTTSPlaybackJob(job); err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
		return err
	}
	if strings.TrimSpace(job.NormalizedText) == "" {
		logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeDrop, string(ttsIngressDropReasonNormalizedEmpty), ttsPlaybackLogFields(job, nil))
		return nil
	}

	synthClient := b.ttsSynthClient()
	if synthClient == nil {
		return fmt.Errorf("tts synth client is unavailable")
	}
	synthReq := ttsPlaybackSynthesizeRequest(job)
	readyStartedAt := time.Now()
	var readyResultCh <-chan ttsReadyWaitResult
	shouldWaitForReady := false

	conn := control.VoiceConnection()
	if conn != nil && b.shouldForceTTSVoiceReconnect() && strings.TrimSpace(conn.ChannelID()) == job.TargetVoiceChannelID {
		priorChannelID := strings.TrimSpace(conn.ChannelID())
		conn = control.DetachVoiceConnectionForDiagnosticReconnect()
		if conn == nil {
			return fmt.Errorf("diagnostic TTS voice reconnect lost active connection")
		}
		if err := conn.Disconnect(); err != nil {
			control.RestoreVoiceConnectionAfterDiagnosticReconnect(conn)
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonDiagnosticVoiceReconnect, ttsPlaybackErrorLogFields(job, err, map[string]string{"prior_channel_id": priorChannelID}))
			return fmt.Errorf("diagnostic TTS voice reconnect disconnect failed: %w", err)
		}
		job.DiagnosticVoiceReconnectBeforeAttempt = true
		conn = nil
		logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonDiagnosticVoiceReconnect, ttsPlaybackLogFields(job, map[string]string{"prior_channel_id": priorChannelID}))
	}
	if conn != nil {
		job.WarmVoiceConnectionReused = true
		job.VoiceConnectionGeneration = control.VoiceConnectionGeneration()
	}
	var err error
	if conn == nil {
		shouldWaitForReady = true
		if err := b.ensureTTSPlaybackPermissions(job.GuildID, job.TargetVoiceChannelID); err != nil {
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
			return err
		}
		adapter := b.ttsVoiceAdapter()
		if adapter == nil {
			return fmt.Errorf("tts voice adapter is unavailable")
		}
		readyCtx, cancel := context.WithTimeout(ctx, b.ttsReadyTimeout())
		readyResultCh = waitForTTSSynthReadyAsync(readyCtx, synthClient, synthReq.VoiceKey)
		defer cancel()
		control.SetConnecting()
		joinStartedAt := time.Now()
		joinCtx, cancelJoin := context.WithTimeout(ctx, currentTTSPlaybackVoiceJoinTimeout())
		conn, err = adapter.Join(joinCtx, job.GuildID, job.TargetVoiceChannelID, false, false)
		cancelJoin()
		job.JoinMS = durationMillis(joinStartedAt)
		if err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonConnectFailure, ttsPlaybackErrorLogFields(job, err, nil))
			return fmt.Errorf("%w: %w", errTTSPlaybackConnectFailed, err)
		}
		if !control.SetConnected(conn) {
			return disconnectTTSVoiceConnectionJoinedAfterSessionEnd(ctx, job, conn)
		}
		job.VoiceConnectionGeneration = control.VoiceConnectionGeneration()
	} else if strings.TrimSpace(conn.ChannelID()) != job.TargetVoiceChannelID {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsLogReasonVoiceChannelChanged, ttsPlaybackLogFields(job, map[string]string{"current_channel_id": strings.TrimSpace(conn.ChannelID())}))
		return fmt.Errorf("%w: locked voice connection moved to %s", errTTSPlaybackVoiceChannelChanged, strings.TrimSpace(conn.ChannelID()))
	}
	if conn != nil {
		shouldWaitForReady = true
	}
	control.StartDeferredSpeakingBridge()
	defer func() { _ = control.StopDeferredSpeakingBridge() }()
	if shouldWaitForReady && readyResultCh == nil {
		readyCtx, cancel := context.WithTimeout(ctx, b.ttsReadyTimeout())
		readyResultCh = waitForTTSSynthReadyAsync(readyCtx, synthClient, synthReq.VoiceKey)
		defer cancel()
	}

	if shouldWaitForReady {
		readyResult := <-readyResultCh
		job.ReadyMS = durationMillisBetween(readyStartedAt, readyResult.completedAt)
		if readyResult.err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, readyResult.err) {
				return readyResult.err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsLogReasonSidecarNotReady, ttsPlaybackErrorLogFields(job, readyResult.err, nil))
			return fmt.Errorf("%w: %w", errTTSPlaybackSidecarNotReady, readyResult.err)
		}
	}
	resetTTSPlaybackObservability(conn)

	synthStartedAt := time.Now()
	streamableVoice := tts.CanStreamVoice(synthReq.VoiceKey)
	synthReq.AcceptOgg = streamableVoice
	prepared, consumedPrepared, err := control.ConsumeBufferedLookahead(ctx)
	if err != nil {
		if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
			return err
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.revalidateTTSPlaybackJob(job); err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
		return err
	}
	if !consumedPrepared && streamableVoice {
		streamed, streamErr := b.streamTTSPlayback(ctx, control, conn, synthClient, job, synthReq, synthStartedAt)
		if streamErr == nil && streamed {
			return nil
		}
		if streamErr != nil && !stdErrors.Is(streamErr, errTTSPlaybackStreamNeedsFallback) {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, streamErr) {
				return streamErr
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(streamErr), ttsPlaybackErrorLogFields(job, streamErr, nil))
			return streamErr
		}
		resetTTSPlaybackStreamStartupMetrics(job)
		synthReq.AcceptOgg = false
	}
	if consumedPrepared {
		applyPreparedPlaybackMetrics(job, prepared.job)
	} else {
		prepared, err = b.prepareBufferedTTSPlaybackWithRequest(ctx, synthClient, job, synthReq)
		for err != nil {
			retry, stopErr := b.waitToRetryTTSSynthAfterOverload(ctx, control, job, err)
			if stopErr != nil {
				err = stopErr
				break
			}
			if !retry {
				break
			}
			prepared, err = b.prepareBufferedTTSPlaybackWithRequest(ctx, synthClient, job, synthReq)
		}
		if err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			if stdErrors.Is(err, errTTSPlaybackSynthFailed) {
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSynthFailure, ttsPlaybackErrorLogFields(job, err, nil))
			} else {
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
			}
			return err
		}
	}
	audioPackets := cloneTTSAudioPackets(prepared.audioPackets)

	if err := b.revalidateTTSPlaybackJob(job); err != nil {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
		return err
	}
	handlesOwnSpeaking := false
	if managedConn, ok := conn.(internalSpeakingVoiceConnection); ok && managedConn.HandlesOwnSpeaking() {
		handlesOwnSpeaking = true
	}
	speakingEnabled := false
	connectionReusable := true
	defer func() {
		if speakingEnabled && !handlesOwnSpeaking {
			_ = conn.Speaking(false)
		}
		if connectionReusable {
			control.SetConnected(conn)
		}
	}()

	sentPackets := 0
	var pacer ttsPlaybackFramePacer
	for index, packet := range audioPackets {
		if index == 0 {
			if err := control.StopDeferredSpeakingBridge(); err != nil {
				return fmt.Errorf("%w: %w", errTTSPlaybackSpeakStopFailed, err)
			}
		}
		if sentPackets > 0 {
			if err := pacer.WaitForNextFrame(ctx); err != nil {
				if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
					return err
				}
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
				return err
			}
		}
		sendCtx := ctx
		var cancel context.CancelFunc
		if sentPackets == 0 {
			if !handlesOwnSpeaking && shouldPreSignalTTSPlaybackSpeaking(conn, job) {
				speakingSignaledAt := time.Now()
				if err := conn.Speaking(true); err != nil {
					logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSpeakFailure, ttsPlaybackErrorLogFields(job, err, nil))
					return fmt.Errorf("%w: %w", errTTSPlaybackSpeakFailed, err)
				}
				setTTSPlaybackSpeakingSignalMetrics(job, speakingSignaledAt)
				speakingEnabled = true
				if shouldApplyTTSSpeakingLead(job) {
					if err := waitForTTSSpeakingLead(ctx, ttsPlaybackSpeakingLeadDuration); err != nil {
						if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
							return err
						}
						logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
						return err
					}
				}
			}
			sendCtx, cancel = context.WithTimeout(ctx, currentTTSPlaybackFirstSendTimeout())
		}
		if err := conn.SendOpusFrame(sendCtx, packet); err != nil {
			if cancel != nil {
				cancel()
			}
			if sentPackets == 0 && delayedSpeakingMayBeActiveAfterFirstSendFailure(conn, handlesOwnSpeaking) {
				speakingEnabled = true
			}
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsLogReasonSendFailure, ttsPlaybackErrorLogFields(job, err, map[string]string{"packet_index": fmt.Sprintf("%d", index)}))
			return fmt.Errorf("send opus packet %d: %w", index, err)
		}
		if cancel != nil {
			cancel()
		}
		if sentPackets == 0 {
			pacer.Start()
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
		if err := pacer.WaitForNextFrame(ctx); err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
			return err
		}
		drainStartedAt := time.Now()
		initialPendingFrames, err := waitForTTSPlaybackTransportDrain(ctx, conn, ttsPlaybackFrameDuration)
		job.TransportDrainMS = durationMillisBetween(drainStartedAt, time.Now())
		job.TransportInitialPendingFrames = int64(initialPendingFrames)
		applyTTSPlaybackTransportMetrics(job, conn)
		if err != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, err) {
				return err
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, ttsPlaybackFailureReason(err), ttsPlaybackErrorLogFields(job, err, nil))
			return err
		}
		if control.DeferTTSPlaybackSpeakingStop(handlesOwnSpeaking) {
			speakingEnabled = false
		} else {
			var finalizeErr error
			connectionReusable, finalizeErr = finalizeTTSPlaybackSpeakingCycle(ctx, conn, &speakingEnabled, handlesOwnSpeaking)
			if finalizeErr != nil {
				if logTTSPlaybackCancellationIfNeeded(ctx, job, finalizeErr) {
					return finalizeErr
				}
				failureReason := ttsPlaybackFailureReason(finalizeErr)
				if stdErrors.Is(finalizeErr, errTTSPlaybackSpeakStopFailed) {
					failureReason = ttsLogReasonSpeakFailure
				}
				logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, failureReason, ttsPlaybackErrorLogFields(job, finalizeErr, nil))
				if stdErrors.Is(finalizeErr, errTTSPlaybackSpeakStopFailed) {
					connectionReusable = false
					control.ClearVoiceConnection()
					if conn != nil {
						if disconnectErr := conn.Disconnect(); disconnectErr != nil {
							logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, failureReason, ttsPlaybackErrorLogFields(job, disconnectErr, nil))
						}
						conn = nil
					}
					return nil
				}
				return finalizeErr
			}
		}
		applyTTSPlaybackTransportMetrics(job, conn)
	}
	logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonPlaybackSenderCompletion, ttsPlaybackLogFields(job, map[string]string{"completion_boundary": "sender_local", "packets_sent": fmt.Sprintf("%d", sentPackets)}))

	return nil
}

func disconnectTTSVoiceConnectionJoinedAfterSessionEnd(ctx context.Context, job *ttsIngressJob, conn voiceConnection) error {
	if conn != nil {
		if err := conn.Disconnect(); err != nil {
			logTTSEvent(ttsLogLevelWarn, ttsLogEventSession, ttsLogOutcomeFailure, ttsLogReasonDisconnectFailure, ttsPlaybackErrorLogFields(job, err, nil))
		}
	}
	err := fmt.Errorf("tts session ended during voice join: %w", context.Canceled)
	logTTSPlaybackCancellationIfNeeded(ctx, job, err)
	return err
}

func (b *Bot) shouldForceTTSVoiceReconnect() bool {
	return b != nil && b.config != nil && b.config.TTSForceVoiceReconnect
}

func (b *Bot) synthesizeAndPrepareTTSOpusPackets(ctx context.Context, synthClient ttsSynthClient, job *ttsIngressJob, synthReq tts.SynthesizeRequest, synthResp *tts.SynthesizeResponse) ([][]byte, error) {
	if synthResp == nil {
		return nil, fmt.Errorf("tts synth response is nil")
	}
	contentType := normalizeTTSAudioContentType(synthResp.ContentType)
	logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonSynthSuccess, ttsPlaybackLogFields(job, map[string]string{"content_type": contentType, "audio_bytes": fmt.Sprintf("%d", len(synthResp.Audio))}))
	if contentType == "audio/ogg" {
		parseStartedAt := time.Now()
		packets, err := b.parseTTSOpusPackets(synthResp.Audio)
		job.PacketParseMS = durationMillis(parseStartedAt)
		if err == nil {
			job.EncodeMS = 0
			return packets, nil
		}

		if tts.IsCartesiaVoice(synthReq.VoiceKey) {
			return nil, fmt.Errorf("unexpected ogg response for buffered-only voice: %w", err)
		}
		fallbackReq := synthReq
		fallbackReq.AcceptOgg = false
		fallbackStartedAt := time.Now()
		fallbackResp, fallbackErr := synthClient.Synthesize(ctx, fallbackReq)
		job.SynthMS += durationMillis(fallbackStartedAt)
		if fallbackResp != nil {
			job.SidecarTranscodeMS = fallbackResp.SidecarTranscodeMS
			logTTSSynthProviderFallback(job, fallbackResp.Provider, fallbackResp.FallbackFrom)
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
		job.SidecarFirstAudibleMS = synthResp.FirstAudibleMS
		job.SidecarInitialLowEnergyFrames = synthResp.InitialLowEnergyFrames
		logTTSSynthProviderFallback(job, synthResp.Provider, synthResp.FallbackFrom)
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

const ttsLogReasonSynthProviderFallback = "synth_provider_fallback"

func logTTSSynthProviderFallback(job *ttsIngressJob, provider, fallbackFrom string) {
	if fallbackFrom == "" {
		return
	}
	logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonSynthProviderFallback, ttsPlaybackLogFields(job, map[string]string{
		"provider":      provider,
		"fallback_from": fallbackFrom,
	}))
}

func applyPreparedPlaybackMetrics(job *ttsIngressJob, preparedJob *ttsIngressJob) {
	if job == nil || preparedJob == nil {
		return
	}
	job.SynthMS += preparedJob.SynthMS
	job.SidecarTranscodeMS = preparedJob.SidecarTranscodeMS
	job.SidecarFirstAudibleMS = preparedJob.SidecarFirstAudibleMS
	job.SidecarInitialLowEnergyFrames = preparedJob.SidecarInitialLowEnergyFrames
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

func waitForTTSSynthReadyAsync(ctx context.Context, synthClient ttsSynthClient, voiceKey string) <-chan ttsReadyWaitResult {
	resultCh := make(chan ttsReadyWaitResult, 1)
	go func() {
		err := runTTSAsyncWithPanicRecovery("tts readiness wait panicked", func() error {
			if synthClient == nil {
				return nil
			}
			return synthClient.WaitReady(ctx, voiceKey)
		})
		resultCh <- ttsReadyWaitResult{err: err, completedAt: time.Now()}
	}()
	return resultCh
}

func (b *Bot) streamTTSPlayback(ctx context.Context, control *ttsSessionPlaybackControl, conn voiceConnection, synthClient ttsSynthClient, job *ttsIngressJob, synthReq tts.SynthesizeRequest, synthStartedAt time.Time) (bool, error) {
	streamResp, err := synthClient.SynthesizeStream(ctx, synthReq)
	for err != nil {
		retry, stopErr := b.waitToRetryTTSSynthAfterOverload(ctx, control, job, err)
		if stopErr != nil {
			return false, stopErr
		}
		if !retry {
			break
		}
		streamResp, err = synthClient.SynthesizeStream(ctx, synthReq)
	}
	job.SynthMS += durationMillis(synthStartedAt)
	if err != nil {
		if ctx.Err() != nil || stdErrors.Is(err, context.Canceled) {
			return false, err
		}
		var statusErr *tts.HTTPStatusError
		if stdErrors.As(err, &statusErr) {
			job.SidecarTranscodeMS = statusErr.SidecarTranscodeMS
			if isTTSJobScopedTextModelRejection(err) || isTTSJobScopedSidecarSynthFailure(err) || stdErrors.Is(err, tts.ErrSynthCapacityExhausted) {
				return false, fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, err)
			}
		}
		return false, errTTSPlaybackStreamNeedsFallback
	}
	if streamResp == nil || streamResp.Body == nil {
		return false, errTTSPlaybackStreamNeedsFallback
	}
	streamOpenedAt := time.Now()
	setTTSPlaybackStreamOpenMetrics(job, streamOpenedAt)
	job.SidecarTranscodeMS = streamResp.SidecarTranscodeMS
	job.SidecarFirstAudibleMS = streamResp.FirstAudibleMS
	job.SidecarInitialLowEnergyFrames = streamResp.InitialLowEnergyFrames
	logTTSSynthProviderFallback(job, streamResp.Provider, streamResp.FallbackFrom)
	defer closeTTSStreamBody(streamResp.Body)
	stopClosingBody := closeStreamBodyOnContextDone(ctx, streamResp.Body)
	defer stopClosingBody()

	contentType := normalizeTTSAudioContentType(streamResp.ContentType)
	if contentType != "audio/ogg" {
		return false, errTTSPlaybackStreamNeedsFallback
	}
	logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonSynthSuccess, ttsPlaybackLogFields(job, map[string]string{"content_type": contentType, "audio_bytes": "stream"}))

	parser := newOggOpusStreamParser()
	handlesOwnSpeaking := false
	if managedConn, ok := conn.(internalSpeakingVoiceConnection); ok && managedConn.HandlesOwnSpeaking() {
		handlesOwnSpeaking = true
	}
	speakingEnabled := false
	connectionReusable := true
	defer func() {
		if speakingEnabled && !handlesOwnSpeaking {
			_ = conn.Speaking(false)
		}
		if connectionReusable {
			control.SetConnected(conn)
		}
	}()

	buffer := make([]byte, 4096)
	sentPackets := 0
	var pacer ttsPlaybackFramePacer
	streamReadIdleTimeout := b.ttsStreamReadIdleTimeout()
	for {
		n, readErr := readTTSStreamChunkWithIdleTimeout(streamResp.Body, buffer, streamReadIdleTimeout)
		if n > 0 {
			recordTTSPlaybackFirstStreamBodyByte(job, time.Now())
			parseStartedAt := time.Now()
			packets, parseErr := parser.Feed(buffer[:n])
			job.PacketParseMS += durationMillis(parseStartedAt)
			if parseErr != nil {
				if sentPackets == 0 {
					return false, errTTSPlaybackStreamNeedsFallback
				}
				return true, fmt.Errorf("%w: %w", errTTSPlaybackPacketReadFailed, parseErr)
			}
			audioPackets := filterTTSAudioPackets(packets)
			sentCount, sendErr := b.sendStreamingTTSOpusPackets(ctx, control, conn, job, audioPackets, sentPackets, handlesOwnSpeaking, &speakingEnabled, &pacer)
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
		if sentPackets == 0 {
			return false, errTTSPlaybackStreamNeedsFallback
		}
		return true, fmt.Errorf("%w: %w: read tts synth stream: %w", errTTSPlaybackSynthFailed, tts.ErrSynthTransport, readErr)
	}

	if sentPackets == 0 {
		return false, errTTSPlaybackStreamNeedsFallback
	}
	if err := pacer.WaitForNextFrame(ctx); err != nil {
		return true, err
	}
	drainStartedAt := time.Now()
	initialPendingFrames, err := waitForTTSPlaybackTransportDrain(ctx, conn, ttsPlaybackFrameDuration)
	job.TransportDrainMS = durationMillisBetween(drainStartedAt, time.Now())
	job.TransportInitialPendingFrames = int64(initialPendingFrames)
	applyTTSPlaybackTransportMetrics(job, conn)
	if err != nil {
		return true, err
	}
	if control.DeferTTSPlaybackSpeakingStop(handlesOwnSpeaking) {
		speakingEnabled = false
	} else {
		var finalizeErr error
		connectionReusable, finalizeErr = finalizeTTSPlaybackSpeakingCycle(ctx, conn, &speakingEnabled, handlesOwnSpeaking)
		if finalizeErr != nil {
			if logTTSPlaybackCancellationIfNeeded(ctx, job, finalizeErr) {
				return true, finalizeErr
			}
			failureReason := ttsPlaybackFailureReason(finalizeErr)
			if stdErrors.Is(finalizeErr, errTTSPlaybackSpeakStopFailed) {
				failureReason = ttsLogReasonSpeakFailure
			}
			logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, failureReason, ttsPlaybackErrorLogFields(job, finalizeErr, nil))
			if stdErrors.Is(finalizeErr, errTTSPlaybackSpeakStopFailed) {
				connectionReusable = false
				control.ClearVoiceConnection()
				if conn != nil {
					if disconnectErr := conn.Disconnect(); disconnectErr != nil {
						logTTSEvent(ttsLogLevelWarn, ttsLogEventPlayback, ttsLogOutcomeFailure, failureReason, ttsPlaybackErrorLogFields(job, disconnectErr, nil))
					}
					conn = nil
				}
				return true, nil
			}
			return true, finalizeErr
		}
	}
	applyTTSPlaybackTransportMetrics(job, conn)
	logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonPlaybackSenderCompletion, ttsPlaybackLogFields(job, map[string]string{"completion_boundary": "sender_local", "packets_sent": fmt.Sprintf("%d", sentPackets)}))
	return true, nil
}

func (b *Bot) sendStreamingTTSOpusPackets(ctx context.Context, control *ttsSessionPlaybackControl, conn voiceConnection, job *ttsIngressJob, packets [][]byte, sentPackets int, handlesOwnSpeaking bool, speakingEnabled *bool, pacer *ttsPlaybackFramePacer) (int, error) {
	sentNow := 0
	for _, packet := range packets {
		if isOggOpusHeaderPacket(packet) {
			continue
		}
		if sentPackets+sentNow == 0 {
			if err := control.StopDeferredSpeakingBridge(); err != nil {
				return sentNow, fmt.Errorf("%w: %w", errTTSPlaybackSpeakStopFailed, err)
			}
		}
		packetObservedAt := time.Now()
		if sentPackets+sentNow == 0 {
			recordTTSPlaybackFirstCompleteOpusPacket(job, packetObservedAt)
		}
		recordTTSPlaybackInitialDTXMetrics(job, packet, packetObservedAt, sentPackets+sentNow == 0)
		if sentPackets+sentNow > 0 {
			if err := pacer.WaitForNextFrame(ctx); err != nil {
				return sentNow, err
			}
		}
		if sentPackets+sentNow == 0 {
			if err := b.revalidateTTSPlaybackJob(job); err != nil {
				return sentNow, err
			}
			if !handlesOwnSpeaking && shouldPreSignalTTSPlaybackSpeaking(conn, job) {
				speakingSignaledAt := time.Now()
				if err := conn.Speaking(true); err != nil {
					return sentNow, fmt.Errorf("%w: %w", errTTSPlaybackSpeakFailed, err)
				}
				setTTSPlaybackSpeakingSignalMetrics(job, speakingSignaledAt)
				*speakingEnabled = true
				if shouldApplyTTSSpeakingLead(job) {
					if err := waitForTTSSpeakingLead(ctx, ttsPlaybackSpeakingLeadDuration); err != nil {
						return sentNow, err
					}
				}
			}
		}
		sendCtx := ctx
		var cancel context.CancelFunc
		if sentPackets+sentNow == 0 {
			sendCtx, cancel = context.WithTimeout(ctx, currentTTSPlaybackFirstSendTimeout())
		}
		sendStartedAt := time.Time{}
		if sentPackets+sentNow == 0 {
			sendStartedAt = time.Now()
		}
		if err := conn.SendOpusFrame(sendCtx, packet); err != nil {
			if cancel != nil {
				cancel()
			}
			if sentPackets+sentNow == 0 && delayedSpeakingMayBeActiveAfterFirstSendFailure(conn, handlesOwnSpeaking) {
				*speakingEnabled = true
			}
			return sentNow, fmt.Errorf("send opus packet %d: %w", sentPackets+sentNow, err)
		}
		if cancel != nil {
			cancel()
		}
		if sentPackets+sentNow == 0 {
			pacer.Start()
			setTTSPlaybackFirstSendDuration(job, sendStartedAt, time.Now())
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

func filterTTSAudioPackets(packets [][]byte) [][]byte {
	if len(packets) == 0 {
		return nil
	}
	audioPackets := make([][]byte, 0, len(packets))
	for _, packet := range packets {
		if isOggOpusHeaderPacket(packet) {
			continue
		}
		audioPackets = append(audioPackets, append([]byte(nil), packet...))
	}
	return audioPackets
}

func waitForTTSSpeakingLead(ctx context.Context, delay time.Duration) error {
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

func shouldApplyTTSSpeakingLead(job *ttsIngressJob) bool {
	if job == nil {
		return false
	}
	return tts.NormalizeVoiceKey(job.VoiceKey) == tts.VoiceKeyGTTSKo
}

func setTTSPlaybackStreamOpenMetrics(job *ttsIngressJob, openedAt time.Time) {
	if job == nil || openedAt.IsZero() {
		return
	}
	job.streamOpenedAt = openedAt
	job.TimeToStreamOpenMS = durationMillisBetween(job.IngressStartedAt, openedAt)
	if job.TimeToStreamOpenMS == 0 {
		job.TimeToStreamOpenMS = durationMillisBetween(job.PlaybackStartedAt, openedAt)
	}
}

func recordTTSPlaybackFirstStreamBodyByte(job *ttsIngressJob, at time.Time) {
	if job == nil || at.IsZero() || !job.firstStreamBodyByteAt.IsZero() {
		return
	}
	job.firstStreamBodyByteAt = at
	if !job.streamOpenedAt.IsZero() {
		job.StreamOpenToFirstBodyByteMS = durationMillisBetween(job.streamOpenedAt, at)
	}
}

func recordTTSPlaybackFirstCompleteOpusPacket(job *ttsIngressJob, at time.Time) {
	if job == nil || at.IsZero() || !job.firstCompleteOpusPacketAt.IsZero() {
		return
	}
	job.firstCompleteOpusPacketAt = at
	if !job.firstStreamBodyByteAt.IsZero() {
		job.FirstBodyByteToFirstOpusPacketMS = durationMillisBetween(job.firstStreamBodyByteAt, at)
	}
}

func setTTSPlaybackFirstSendDuration(job *ttsIngressJob, startedAt, completedAt time.Time) {
	if job == nil || startedAt.IsZero() || completedAt.IsZero() || completedAt.Before(startedAt) {
		return
	}
	job.FirstSendOpusFrameMS = durationMillisBetween(startedAt, completedAt)
}

func isDTXOpusPacket(packet []byte) bool {
	return len(packet) > 0 && len(packet) <= 2
}

func recordTTSPlaybackInitialDTXMetrics(job *ttsIngressJob, packet []byte, at time.Time, isFirst bool) {
	if job == nil || at.IsZero() || len(packet) == 0 {
		return
	}
	isDTX := isDTXOpusPacket(packet)
	if isFirst {
		job.FirstPacketWasDTX = isDTX
	}
	if !job.firstNonDTXOpusPacketAt.IsZero() {
		return
	}
	if isDTX {
		job.InitialDTXPacketCount++
		return
	}
	job.firstNonDTXOpusPacketAt = at
	job.TimeToFirstNonDTXOpusPacketMS = durationMillisBetween(job.IngressStartedAt, at)
	if job.TimeToFirstNonDTXOpusPacketMS == 0 {
		job.TimeToFirstNonDTXOpusPacketMS = durationMillisBetween(job.PlaybackStartedAt, at)
	}
	if !job.speakingSignaledAt.IsZero() {
		job.SpeakingToFirstNonDTXOpusPacketMS = durationMillisBetween(job.speakingSignaledAt, at)
	}
}

func resetTTSPlaybackStreamStartupMetrics(job *ttsIngressJob) {
	if job == nil {
		return
	}
	job.streamOpenedAt = time.Time{}
	job.firstStreamBodyByteAt = time.Time{}
	job.firstCompleteOpusPacketAt = time.Time{}
	job.firstNonDTXOpusPacketAt = time.Time{}
	job.TimeToStreamOpenMS = 0
	job.StreamOpenToFirstBodyByteMS = 0
	job.FirstBodyByteToFirstOpusPacketMS = 0
	job.FirstSendOpusFrameMS = 0
	job.TimeToFirstNonDTXOpusPacketMS = 0
	job.SpeakingToFirstNonDTXOpusPacketMS = 0
	job.InitialDTXPacketCount = 0
	job.FirstPacketWasDTX = false
}

func canStreamTTSVoice(voiceKey string) bool {
	return tts.CanStreamVoice(voiceKey)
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
	logTTSEvent(ttsLogLevelDebug, ttsLogEventPlayback, ttsLogOutcomeDrop, ttsLogReasonPlaybackCanceled, ttsPlaybackErrorLogFields(job, err, nil))
	return true
}

func (b *Bot) revalidateTTSPlaybackJob(job *ttsIngressJob) error {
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

	selfUserID := b.ownedBotUserID()
	selectedBotUserID := normalizeOptionalString(config.ExternalBotUserID)
	if selfUserID == "" || selectedBotUserID != selfUserID {
		return fmt.Errorf("%w: selected=%s self=%s", errTTSPlaybackSelectedBotUnavailable, selectedBotUserID, selfUserID)
	}

	guild := b.ownedGuildState(job.GuildID)
	if guild == nil {
		return errTTSPlaybackVoiceStateUnavailable
	}
	voiceState := ttsIngressFindVoiceState(guildVoiceStates(guild), job.AuthorID)
	if voiceState == nil {
		return fmt.Errorf("%w: author=%s", errTTSPlaybackAuthorLeft, job.AuthorID)
	}
	currentChannelID := voiceStateChannelID(voiceState)
	if currentChannelID == "" {
		return fmt.Errorf("%w: author=%s", errTTSPlaybackAuthorLeft, job.AuthorID)
	}
	if currentChannelID != job.TargetVoiceChannelID {
		return fmt.Errorf("%w: author=%s current_channel=%s", errTTSPlaybackAuthorMoved, job.AuthorID, currentChannelID)
	}
	channel, err := b.getCachedChannel(job.TargetVoiceChannelID)
	if err != nil || !channelIsGuildVoice(channel) {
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

func (b *Bot) ttsVoiceAdapter() voiceAdapter {
	if b != nil && b.newTTSVoiceAdapterFn != nil {
		return b.newTTSVoiceAdapterFn()
	}
	if b == nil {
		return nil
	}
	if manager := b.getTTSDisgoVoiceManager(); manager != nil {
		return newDisgoVoiceAdapter(manager)
	}
	logger.Warn("TTS disgo voice manager unavailable; voice playback disabled")
	return &unavailableVoiceAdapter{err: errTTSDisgoVoiceManagerUnavailable}
}

func (b *Bot) musicVoiceAdapter() voiceAdapter {
	if b != nil && b.newMusicVoiceAdapterFn != nil {
		return b.newMusicVoiceAdapterFn()
	}
	if b == nil {
		return nil
	}
	if manager := b.getMusicDisgoVoiceManager(); manager != nil {
		return newDisgoVoiceAdapter(manager)
	}
	logger.Warn("Music disgo voice manager unavailable; music playback disabled")
	return &unavailableVoiceAdapter{err: errMusicDisgoVoiceManagerUnavailable}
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

func (b *Bot) ensureTTSPlaybackPermissions(guildID, channelID string) error {
	if b != nil && b.checkTTSPlaybackPermissionsFn != nil {
		return b.checkTTSPlaybackPermissionsFn(guildID, channelID)
	}
	permissions, err := b.ownedBotChannelPermissions(channelID)
	if err != nil {
		return fmt.Errorf("resolve TTS playback channel permissions: %w", err)
	}
	if permissions&discordPermissionVoiceConnect == 0 {
		return errTTSPlaybackConnectPermission
	}
	if permissions&discordPermissionVoiceSpeak == 0 {
		return errTTSPlaybackSpeakPermission
	}
	return nil
}

func (b *Bot) ownedBotChannelPermissions(channelID string) (int64, error) {
	cache, err := b.ownedDiscordStateCacheOrError()
	if err != nil {
		return 0, err
	}
	botUserID := b.ownedBotUserID()
	if botUserID == "" {
		return 0, fmt.Errorf("tts playback discord state cache is unavailable")
	}
	return cache.UserChannelPermissions(botUserID, channelID)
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

type ttsPlaybackFramePacer struct {
	nextFrameDueAt time.Time
}

func (p *ttsPlaybackFramePacer) Start() {
	p.nextFrameDueAt = currentTTSPlaybackPacingNow().Add(ttsPlaybackFrameDuration)
}

func (p *ttsPlaybackFramePacer) WaitForNextFrame(ctx context.Context) error {
	now := currentTTSPlaybackPacingNow()
	if now.Sub(p.nextFrameDueAt) > ttsPlaybackPacingResyncThreshold {
		p.nextFrameDueAt = now
	}
	delay := max(p.nextFrameDueAt.Sub(now), 0)
	p.nextFrameDueAt = p.nextFrameDueAt.Add(ttsPlaybackFrameDuration)
	return currentTTSPlaybackFrameWait()(ctx, delay)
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

func finalizeTTSPlaybackSpeakingCycle(ctx context.Context, conn voiceConnection, speakingEnabled *bool, handlesOwnSpeaking bool) (connectionReusable bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	connectionReusable = true
	if speakingEnabled == nil || !*speakingEnabled {
		return connectionReusable, nil
	}
	if conn == nil {
		*speakingEnabled = false
		return false, fmt.Errorf("%w: voice connection is nil", errTTSPlaybackSpeakStopFailed)
	}
	if ctx.Err() == nil {
		var pacer ttsPlaybackFramePacer
		pacer.Start()
		for range ttsPlaybackTerminalSilenceFrameCount {
			if err := conn.SendOpusFrame(ctx, []byte{0xF8, 0xFF, 0xFE}); err != nil {
				if ctx.Err() != nil || stdErrors.Is(err, context.Canceled) || stdErrors.Is(err, context.DeadlineExceeded) {
					return connectionReusable, err
				}
				*speakingEnabled = false
				return false, fmt.Errorf("%w: send terminal silence frame: %w", errTTSPlaybackSpeakStopFailed, err)
			}
			if err := pacer.WaitForNextFrame(ctx); err != nil {
				return connectionReusable, err
			}
		}
	}
	if !handlesOwnSpeaking {
		if err := conn.Speaking(false); err != nil {
			*speakingEnabled = false
			return false, fmt.Errorf("%w: %w", errTTSPlaybackSpeakStopFailed, err)
		}
	}
	*speakingEnabled = false
	if err := currentTTSPlaybackSpeakingBoundaryWait()(ctx, ttsPlaybackSpeakingStopDwellDuration); err != nil {
		return connectionReusable, err
	}
	return connectionReusable, nil
}

func waitForTTSPlaybackTransportDrain(ctx context.Context, conn voiceConnection, frameDuration time.Duration) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if frameDuration <= 0 {
		frameDuration = ttsPlaybackFrameDuration
	}
	pendingConn, ok := conn.(pendingOpusFramesVoiceConnection)
	if !ok {
		return 0, nil
	}
	initialPending := pendingConn.PendingOpusFrames()
	if initialPending <= 0 {
		return 0, nil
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
			return initialPending, nil
		}
		if err := waitForTTSPlaybackFrame(drainCtx, time.Duration(pending)*frameDuration); err != nil {
			return initialPending, err
		}
	}
}

func setTTSPlaybackSpeakingSignalMetrics(job *ttsIngressJob, signaledAt time.Time) {
	if job == nil || signaledAt.IsZero() {
		return
	}
	job.speakingSignaledAt = signaledAt
	job.TimeToSpeakingSignalMS = durationMillisBetween(job.IngressStartedAt, signaledAt)
	if job.TimeToSpeakingSignalMS == 0 {
		job.TimeToSpeakingSignalMS = durationMillisBetween(job.PlaybackStartedAt, signaledAt)
	}
}

func resetTTSPlaybackObservability(conn voiceConnection) {
	if observableConn, ok := conn.(playbackObservabilityVoiceConnection); ok {
		observableConn.ResetTTSPlaybackObservability()
	}
}

func applyTTSPlaybackTransportMetrics(job *ttsIngressJob, conn voiceConnection) {
	if job == nil || conn == nil {
		return
	}
	observableConn, ok := conn.(playbackObservabilityVoiceConnection)
	if !ok {
		return
	}
	snapshot := observableConn.TTSTransportTimingSnapshot()
	if job.speakingSignaledAt.IsZero() && !snapshot.SpeakingSignaledAt.IsZero() {
		setTTSPlaybackSpeakingSignalMetrics(job, snapshot.SpeakingSignaledAt)
	}
	if !snapshot.SpeakingStoppedAt.IsZero() {
		job.TimeToSpeakingStopMS = durationMillisBetween(job.IngressStartedAt, snapshot.SpeakingStoppedAt)
		if job.TimeToSpeakingStopMS == 0 {
			job.TimeToSpeakingStopMS = durationMillisBetween(job.PlaybackStartedAt, snapshot.SpeakingStoppedAt)
		}
	}
	if snapshot.FirstTransportEgressAt.IsZero() {
		return
	}
	job.TimeToFirstTransportEgressMS = durationMillisBetween(job.IngressStartedAt, snapshot.FirstTransportEgressAt)
	if job.TimeToFirstTransportEgressMS == 0 {
		job.TimeToFirstTransportEgressMS = durationMillisBetween(job.PlaybackStartedAt, snapshot.FirstTransportEgressAt)
	}
	if !job.speakingSignaledAt.IsZero() {
		job.SpeakingToFirstTransportEgressMS = durationMillisBetween(job.speakingSignaledAt, snapshot.FirstTransportEgressAt)
	}
	if !snapshot.LastTransportEgressAt.IsZero() {
		job.TimeToLastTransportEgressMS = durationMillisBetween(job.IngressStartedAt, snapshot.LastTransportEgressAt)
		if job.TimeToLastTransportEgressMS == 0 {
			job.TimeToLastTransportEgressMS = durationMillisBetween(job.PlaybackStartedAt, snapshot.LastTransportEgressAt)
		}
	}
}

func shouldPreSignalTTSPlaybackSpeaking(conn voiceConnection, job *ttsIngressJob) bool {
	if shouldApplyTTSSpeakingLead(job) {
		if preSignalConn, ok := conn.(preSignalCapableVoiceConnection); ok {
			return preSignalConn.ForcePreSignalTTSPlaybackSpeaking()
		}
		return false
	}
	if conn == nil {
		return true
	}
	delayedConn, ok := conn.(delayedSpeakingVoiceConnection)
	if !ok {
		return true
	}
	return !delayedConn.DelaySpeakingUntilFirstOpusSend()
}

func delayedSpeakingMayBeActiveAfterFirstSendFailure(conn voiceConnection, handlesOwnSpeaking bool) bool {
	if handlesOwnSpeaking || conn == nil {
		return false
	}
	delayedConn, ok := conn.(delayedSpeakingVoiceConnection)
	return ok && delayedConn.DelaySpeakingUntilFirstOpusSend()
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
		<-resultCh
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
