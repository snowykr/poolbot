package bot

import (
	"bytes"
	"context"
	stdErrors "errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestTTSSessionManagerSerializesJobsPerGuild(t *testing.T) {
	logs := captureBotLogs(t, func() {
		testTTSSessionManagerSerializesJobsPerGuild(t)
	})
	requireTTSTimingFields(t, logs, `event="tts_playback"`, `inter_job_gap_ms="`, `message_id="job-2"`, `job_id="guild-1:job-2"`)
}

func TestTTSSessionManagerStreamsQueuedSuccessorAfterDrainAndSpeakingStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
		first := []byte{0x11, 0x22, 0x33}
		second := []byte{0x44, 0x55, 0x66}
		eofWaiting, releaseEOF := make(chan struct{}), make(chan struct{})
		drainWaiting := make(chan struct{})
		stopWaiting, releaseStop := make(chan struct{}), make(chan struct{})
		notifyEOF := sync.OnceFunc(func() { close(eofWaiting) })
		notifyStop := sync.OnceFunc(func() { close(stopWaiting) })
		unblockStop := sync.OnceFunc(func() { close(releaseStop) })

		var mu sync.Mutex
		var trace []string
		var firstAudioPending, drainObserved, drainReleased bool
		record := func(event string) {
			mu.Lock()
			defer mu.Unlock()
			trace = append(trace, event)
		}
		assertTrace := func(phase string, want []string) {
			t.Helper()
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(trace, want) {
				t.Fatalf("%s: trace = %q, want %q", phase, trace, want)
			}
		}
		await := func(phase string, ready <-chan struct{}) {
			t.Helper()
			select {
			case <-ready:
			case <-time.After(time.Second):
				mu.Lock()
				defer mu.Unlock()
				t.Fatalf("%s: barrier was not reached; trace = %q", phase, trace)
			}
		}

		// gTTS is both streamable and eligible for eager buffered lookahead.
		// Reject that speculative request so the manager must discard the failed
		// future and open a real successor stream when the first job finishes.
		synth.synthErr = stdErrors.New("speculative buffered synthesis unavailable")
		synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			record("stream:" + req.MessageID)
			switch req.MessageID {
			case "job-1":
				body := newScriptedStreamBody(streamChunk{data: sessionTestOpusStream(first)})
				body.onEOF = func() {
					record("eof:waiting")
					notifyEOF()
					select {
					case <-releaseEOF:
						record("eof:return")
					case <-ctx.Done():
					}
				}
				return &tts.SynthesizeStreamResponse{Body: body, ContentType: "audio/ogg"}, nil
			case "job-2":
				body := io.NopCloser(bytes.NewReader(sessionTestOpusStream(second)))
				return &tts.SynthesizeStreamResponse{Body: body, ContentType: "audio/ogg"}, nil
			default:
				return nil, fmt.Errorf("unexpected streaming job %q", req.MessageID)
			}
		}
		conn.forcePreSignalFn = func() bool { return true }
		conn.speakingFn = func(active bool) error {
			if active {
				record("speaking:start")
				return nil
			}
			record("stop:attempt")
			notifyStop()
			<-releaseStop
			record("stop:return")
			return nil
		}
		conn.sendFrameFn = func(_ context.Context, frame []byte) error {
			mu.Lock()
			defer mu.Unlock()
			trace = append(trace, fmt.Sprintf("send:%x", frame))
			if bytes.Equal(frame, first) {
				firstAudioPending = true
			}
			return nil
		}
		conn.pendingFramesFn = func() int {
			mu.Lock()
			defer mu.Unlock()
			if !firstAudioPending {
				return 0
			}
			if !drainObserved {
				drainObserved = true
				trace = append(trace, "drain:pending")
				close(drainWaiting)
			}
			if !drainReleased {
				return 1
			}
			firstAudioPending = false
			trace = append(trace, "drain:empty")
			return 0
		}
		conn.disconnectFn = func() error {
			record("disconnect")
			return nil
		}

		completed := make(chan error, 2)
		b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
			record("run:" + job.MessageID)
			err := b.runTTSPlaybackJob(ctx, control, job)
			record("complete:" + job.MessageID)
			completed <- err
			return err
		}
		manager := b.getTTSSessionManager()
		defer manager.Shutdown()
		defer unblockStop()
		enqueue := func(id string) {
			t.Helper()
			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: id, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
				t.Fatalf("enqueue %s: %v", id, err)
			}
		}

		enqueue("job-1")
		await("first stream awaiting EOF", eofWaiting)
		enqueue("job-2")
		want := []string{"run:job-1", "stream:job-1", "speaking:start", "send:112233", "eof:waiting"}
		assertTrace("first packet sent but EOF held", want)
		_, _, bufferedCalls, buffered := synth.snapshot()
		if bufferedCalls != 1 || buffered[0].MessageID != "job-2" || buffered[0].AcceptOgg {
			t.Fatalf("while EOF is held: buffered requests = %+v, want one WAV lookahead for job-2", buffered)
		}

		close(releaseEOF)
		await("first transport drain", drainWaiting)
		want = append(want, "eof:return", "drain:pending")
		assertTrace("first audio still pending", want)
		mu.Lock()
		drainReleased = true
		mu.Unlock()

		await("first speaking stop", stopWaiting)
		terminal := slices.Repeat([]string{"send:f8fffe"}, 5)
		want = append(want, "drain:empty")
		want = append(want, terminal...)
		want = append(want, "stop:attempt")
		assertTrace("first speaking stop has not returned", want)
		unblockStop()

		for _, id := range []string{"job-1", "job-2"} {
			select {
			case err := <-completed:
				if err != nil {
					t.Fatalf("playback of %s: %v", id, err)
				}
			case <-time.After(time.Second):
				t.Fatalf("playback of %s did not complete", id)
			}
		}
		want = append(want, "stop:return", "complete:job-1", "run:job-2", "stream:job-2", "speaking:start", "send:445566")
		want = append(want, terminal...)
		want = append(want, "stop:attempt", "stop:return", "complete:job-2")
		assertTrace("both jobs drained", want)
		manager.Shutdown()
		assertTrace("session shut down", append(want, "disconnect"))

		streamCalls, streams := synth.streamSnapshot()
		if streamCalls != 2 || streams[0].MessageID != "job-1" || streams[1].MessageID != "job-2" || !streams[0].AcceptOgg || !streams[1].AcceptOgg {
			t.Fatalf("stream requests = %+v, want one Ogg stream per job in order", streams)
		}
		if _, _, calls, requests := synth.snapshot(); calls != 1 {
			t.Fatalf("buffered requests = %+v, want only the rejected lookahead", requests)
		}
		if joins := adapter.joinCallCount(); joins != 1 {
			t.Fatalf("voice joins = %d, want the same connection for both streams", joins)
		}
	})
}

func sessionTestOpusStream(packet []byte) []byte {
	return append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{byte(len(packet))}, packet)...)
}

func TestTTSSessionManagerStopsSpeakingImmediatelyWithoutBlockingNextJob(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	completed := make(chan string, 2)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		control.SetPlaying()
		if control.DeferTTSPlaybackSpeakingStop(false) {
			t.Fatal("completed audio must stop speaking instead of scheduling a bridge")
		}
		speakingEnabled := true
		if _, err := finalizeTTSPlaybackSpeakingCycle(ctx, conn, &speakingEnabled, false); err != nil {
			return err
		}
		completed <- job.MessageID
		return nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	first := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}
	second := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}
	if err := manager.Enqueue(first); err != nil {
		t.Fatalf("enqueue first job: %v", err)
	}
	select {
	case got := <-completed:
		if got != first.MessageID {
			t.Fatalf("expected first completion, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first completion")
	}

	framesAfterFirst := conn.sentFrames.Load()
	if want := int32(ttsPlaybackTerminalSilenceFrameCount); framesAfterFirst != want {
		t.Fatalf("expected only %d terminal frames after the first job, got %d", want, framesAfterFirst)
	}
	time.Sleep(250 * time.Millisecond)
	if got := conn.sentFrames.Load(); got != framesAfterFirst {
		t.Fatalf("unexpected synthetic bridge frames during the idle gap: before=%d after=%d", framesAfterFirst, got)
	}
	if got := conn.speakingFalseCalls.Load(); got != 1 {
		t.Fatalf("expected the first job to stop speaking immediately, got %d stops", got)
	}
	if err := manager.Enqueue(second); err != nil {
		t.Fatalf("enqueue second job: %v", err)
	}
	select {
	case got := <-completed:
		if got != second.MessageID {
			t.Fatalf("expected second completion, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second completion")
	}

	if got := conn.speakingFalseCalls.Load(); got != 2 {
		t.Fatalf("expected each completed job to stop speaking, got %d stops", got)
	}
	if got, want := conn.sentFrames.Load(), int32(2*ttsPlaybackTerminalSilenceFrameCount); got != want {
		t.Fatalf("expected only terminal frames from the completed jobs, got %d want %d", got, want)
	}
}

func TestTTSSessionManagerStopsSpeakingWhenSuccessorDoesNotPlayAudio(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	firstFinished := make(chan struct{})
	secondFinished := make(chan struct{})
	b.runTTSPlaybackJobFn = func(_ context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID == "job-1" {
			control.SetConnected(conn)
			control.SetPlaying()
			if control.DeferTTSPlaybackSpeakingStop(false) {
				t.Fatal("completed audio must stop speaking instead of scheduling a bridge")
			}
			speakingEnabled := true
			if _, err := finalizeTTSPlaybackSpeakingCycle(context.Background(), conn, &speakingEnabled, false); err != nil {
				return err
			}
			close(firstFinished)
			return nil
		}
		close(secondFinished)
		return nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	first := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}
	second := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}
	if err := manager.Enqueue(first); err != nil {
		t.Fatalf("enqueue first job: %v", err)
	}
	select {
	case <-firstFinished:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first job")
	}
	if err := manager.Enqueue(second); err != nil {
		t.Fatalf("enqueue no-audio successor: %v", err)
	}
	select {
	case <-secondFinished:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for no-audio successor")
	}

	if got := conn.speakingFalseCalls.Load(); got != 1 {
		t.Fatalf("expected the audio-producing job to stop speaking immediately, got %d stops", got)
	}
	if got, want := conn.sentFrames.Load(), int32(ttsPlaybackTerminalSilenceFrameCount); got != want {
		t.Fatalf("expected only terminal frames from the first job, got %d want %d", got, want)
	}
}

func TestTTSSessionManagerDoesNotBridgeA900MillisecondInterJobGap(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	completed := make(chan string, 2)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		control.SetPlaying()
		if control.DeferTTSPlaybackSpeakingStop(false) {
			t.Fatal("completed audio must stop speaking instead of scheduling a bridge")
		}
		speakingEnabled := true
		if _, err := finalizeTTSPlaybackSpeakingCycle(ctx, conn, &speakingEnabled, false); err != nil {
			return err
		}
		completed <- job.MessageID
		return nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	first := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "안녕하세요"}
	second := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "안녕하세요"}
	if err := manager.Enqueue(first); err != nil {
		t.Fatalf("enqueue first job: %v", err)
	}
	select {
	case got := <-completed:
		if got != first.MessageID {
			t.Fatalf("expected first completion, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first job")
	}

	framesAfterFirst := conn.sentFrames.Load()
	time.Sleep(900 * time.Millisecond)
	if got := conn.sentFrames.Load(); got != framesAfterFirst {
		t.Fatalf("unexpected synthetic bridge frames during the 900ms idle gap: before=%d after=%d", framesAfterFirst, got)
	}
	if err := manager.Enqueue(second); err != nil {
		t.Fatalf("enqueue successor: %v", err)
	}
	select {
	case got := <-completed:
		if got != second.MessageID {
			t.Fatalf("expected second completion, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second job")
	}

	if got, want := conn.sentFrames.Load(), int32(2*ttsPlaybackTerminalSilenceFrameCount); got != want {
		t.Fatalf("expected only terminal frames from the completed jobs, got %d want %d", got, want)
	}
}

func TestTTSSessionPlaybackControlBridgesWhileSuccessorPrepares(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-1", TargetVoiceChannelID: "voice-1"}
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	session := &guildTTSSession{
		guildID:                "guild-1",
		ctx:                    ctx,
		currentJob:             cloneTTSIngressJob(job),
		voiceConn:              conn,
		deferredSpeakingStopAt: time.Now().Add(100 * time.Millisecond),
	}
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{"guild-1": session}}
	control := &ttsSessionPlaybackControl{manager: manager, guildID: "guild-1", job: cloneTTSIngressJob(job)}

	control.StartDeferredSpeakingBridge()
	time.Sleep(300 * time.Millisecond)
	if err := control.StopDeferredSpeakingBridge(); err != nil {
		t.Fatalf("stop deferred speaking bridge: %v", err)
	}

	frameTimes := conn.frameTimesSnapshot()
	if len(frameTimes) < 8 {
		t.Fatalf("expected bridge frames while successor prepares, got %d", len(frameTimes))
	}
	for index := 1; index < len(frameTimes); index++ {
		if gap := frameTimes[index].Sub(frameTimes[index-1]); gap >= time.Second {
			t.Fatalf("successor preparation left a >=1s bridge gap at frame %d: %s", index, gap)
		}
	}
}

func TestTTSSessionPlaybackControlDoesNotKeepSpeakingWarmAfterAudioCompletes(t *testing.T) {
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1"}
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{
		"guild-1": {
			guildID:           "guild-1",
			currentJob:        cloneTTSIngressJob(job),
			voiceConn:         conn,
			playedAudioForJob: true,
		},
	}}
	control := &ttsSessionPlaybackControl{manager: manager, guildID: "guild-1", job: cloneTTSIngressJob(job)}

	if control.DeferTTSPlaybackSpeakingStop(false) {
		t.Fatal("completed audio must stop speaking instead of scheduling synthetic silence frames")
	}
	if got := manager.sessions["guild-1"].deferredSpeakingStopAt; !got.IsZero() {
		t.Fatalf("unexpected deferred speaking deadline: %s", got)
	}
}

func TestTTSSessionPlaybackControlTimesOutBlockedBridgeHandoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-1", TargetVoiceChannelID: "voice-1"}
	bridgeStarted := make(chan struct{}, 1)
	releaseBridge := make(chan struct{})
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1", sendStarted: bridgeStarted, blockSend: releaseBridge}
	session := &guildTTSSession{
		guildID:                "guild-1",
		ctx:                    ctx,
		currentJob:             cloneTTSIngressJob(job),
		voiceConn:              conn,
		deferredSpeakingStopAt: time.Now().Add(time.Second),
	}
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{"guild-1": session}}
	control := &ttsSessionPlaybackControl{manager: manager, guildID: "guild-1", job: cloneTTSIngressJob(job)}

	control.StartDeferredSpeakingBridge()
	select {
	case <-bridgeStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked bridge send")
	}
	err := control.StopDeferredSpeakingBridge()
	close(releaseBridge)
	if !stdErrors.Is(err, errTTSPlaybackSpeakingBridgeStop) {
		t.Fatalf("expected bounded bridge handoff error, got %v", err)
	}
	if got := control.VoiceConnection(); got != nil {
		t.Fatalf("expected blocked bridge handoff to clear voice connection, got %T", got)
	}
	awaitTTSVoiceDisconnectCount(t, conn, 1)
}

func TestTTSSessionManagerDeferredSpeakingWakeUsesFrameCadenceBeforeIdleTimeout(t *testing.T) {
	manager := &ttsSessionManager{idleTimeout: time.Millisecond}
	session := &guildTTSSession{deferredSpeakingStopAt: time.Now().Add(time.Second)}

	if got := manager.nextSessionWakeWaitLocked(session); got != ttsPlaybackFrameDuration {
		t.Fatalf("expected deferred speaking wake to use the %s frame cadence, got %s", ttsPlaybackFrameDuration, got)
	}
}

func TestTTSSessionManagerClearsDeferredSpeakingAfterBridgeSendFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1", sendErr: stdErrors.New("udp write failed")}
	session := &guildTTSSession{
		guildID:                "guild-1",
		ctx:                    ctx,
		voiceConn:              conn,
		deferredSpeakingStopAt: time.Now().Add(time.Second),
		state:                  ttsSessionStateConnected,
	}
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{"guild-1": session}}

	if !manager.handleDeferredSpeakingTimer("guild-1", session) {
		t.Fatal("expected deferred speaking timer to handle bridge send failure")
	}

	manager.mux.Lock()
	deferredStopAt := session.deferredSpeakingStopAt
	deferredOwnsState := session.deferredSpeakingOwnsState
	voiceConn := session.voiceConn
	manager.mux.Unlock()
	if !deferredStopAt.IsZero() || deferredOwnsState || voiceConn != nil {
		t.Fatalf("expected failed bridge to clear deferred state and connection, stop_at=%s owns_state=%t conn=%T", deferredStopAt, deferredOwnsState, voiceConn)
	}
	if manager.handleDeferredSpeakingTimer("guild-1", session) {
		t.Fatal("expected cleared deferred state to skip a second bridge send")
	}
}

func testTTSSessionManagerSerializesJobsPerGuild(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 7, Enabled: true}, nil
	}

	starts := make(chan string, 2)
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if control.State() != ttsSessionStateReserved {
			t.Fatalf("expected reserved state before playback work begins, got %s", control.State())
		}
		starts <- job.MessageID
		switch job.MessageID {
		case "job-1":
			<-releaseFirst
		case "job-2":
			<-releaseSecond
		default:
			t.Fatalf("unexpected job execution order for %s", job.MessageID)
		}
		logTTSEvent(ttsLogLevelInfo, ttsLogEventPlayback, ttsLogOutcomeSuccess, ttsLogReasonPlaybackSenderCompletion, ttsPlaybackLogFields(job, map[string]string{"completion_boundary": "sender_local", "packets_sent": "1"}))
		return nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 7, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case got := <-starts:
		if got != "job-1" {
			t.Fatalf("expected job-1 to start first, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first job to start")
	}

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 7, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}

	state, targetVoiceChannelID, queueLen, configGeneration, ok := manager.sessionSnapshot("guild-1")
	if !ok {
		t.Fatal("expected guild session snapshot to exist")
	}
	if state != ttsSessionStateReserved {
		t.Fatalf("expected reserved state while first job is active, got %s", state)
	}
	if targetVoiceChannelID != "voice-1" || queueLen != 1 || configGeneration != 7 {
		t.Fatalf("unexpected active session snapshot: state=%s target=%s queue=%d generation=%d", state, targetVoiceChannelID, queueLen, configGeneration)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "voice-1" {
		t.Fatalf("expected locked voice channel voice-1, got %q", got)
	}

	select {
	case got := <-starts:
		t.Fatalf("second job should stay queued until first completes, but %s started early", got)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)
	select {
	case got := <-starts:
		if got != "job-2" {
			t.Fatalf("expected job-2 to start after job-1 finished, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second job to start")
	}
	close(releaseSecond)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		state, targetVoiceChannelID, queueLen, _, ok = manager.sessionSnapshot("guild-1")
		if ok && state == ttsSessionStateIdle && targetVoiceChannelID == "" && queueLen == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected session without a voice connection to settle idle with released guild lock, got state=%s target=%s queue=%d exists=%t", state, targetVoiceChannelID, queueLen, ok)
}

func TestTTSSessionManagerDropsNewJobsWhenQueueIsFull(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 1}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnecting()
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active job to start")
	}

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-3", AuthorID: "user-3", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "세번째"}); !stdErrors.Is(err, errTTSQueueFull) {
		t.Fatalf("expected queue-full error for job-3, got %v", err)
	}

	close(release)
}

func TestTTSSessionManagerLocksGuildVoiceChannelAtEnqueue(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 4}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))

	selectedBotUserID := "poolbot"
	configGeneration := int64(9)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild config lookup: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: configGeneration, Enabled: true}, nil
	}

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID == "job-1" {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: configGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first job to start")
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "voice-1" {
		t.Fatalf("expected enqueue-time lock on voice-1, got %q", got)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-2", VoiceKey: "kr-default", ConfigGeneration: configGeneration, NormalizedText: "두번째"}); !stdErrors.Is(err, errTTSVoiceChannelConflict) {
		t.Fatalf("expected conflicting enqueue to be rejected, got %v", err)
	}
	close(release)
}

func TestJobMatchesLiveSelfModeUsesReadyBotIdentityWhenDisgoSelfUserMissing(t *testing.T) {
	b := newTestBot()
	b.stateCache = newDisgoStateCache(&disgobot.Client{})
	b.rememberReadyBotUserID("poolbot")
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild config lookup: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 7, Enabled: true}, nil
	}

	manager := &ttsSessionManager{bot: b}
	if err := manager.jobMatchesLiveSelfMode(&ttsIngressJob{GuildID: "guild-1", ConfigGeneration: 7}); err != nil {
		t.Fatalf("expected ready identity fallback to preserve self-mode match, got %v", err)
	}
}

func TestStopTTSSessionTimerDoesNotBlockAfterExpiredTimerIsDrained(t *testing.T) {
	timer := time.NewTimer(time.Nanosecond)
	<-timer.C

	done := make(chan struct{})
	go func() {
		stopTTSSessionTimer(timer)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stopTTSSessionTimer blocked after timer channel was already drained")
	}
}

func TestTTSSessionManagerEnqueuePrewarmsSynthReadiness(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 4}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	b.ttsReadinessCache = newTTSReadinessCache()

	selectedBotUserID := "poolbot"
	configGeneration := int64(9)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: configGeneration, Enabled: true}, nil
	}

	started := make(chan string, 1)
	release := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID == "job-1" {
			started <- job.MessageID
			<-release
		}
		return nil
	}

	synth := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	b.newTTSSynthClientFn = func() ttsSynthClient {
		return newCachedTTSSynthClient(synth, "http://tts-server.local", b.ttsReadinessCache)
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: configGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first job to start")
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: configGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		waitReadyCalls, waitReadyVoices, _, _ := synth.snapshot()
		if waitReadyCalls >= 1 {
			if len(waitReadyVoices) < 1 {
				t.Fatalf("expected readiness probe to be recorded, got %#v", waitReadyVoices)
			}
			if waitReadyVoices[0] != tts.VoiceKeyEdgeFemale {
				t.Fatalf("expected enqueue-time readiness prewarm for queued job, got %#v", waitReadyVoices)
			}
			close(release)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	waitReadyCalls, waitReadyVoices, _, _ := synth.snapshot()
	t.Fatalf("expected enqueue-time readiness prewarm for queued job, got calls=%d voices=%#v", waitReadyCalls, waitReadyVoices)
}

func TestTTSSessionManagerRejectsStaleJobWhenSelfModeIsDeselectedBeforeEnqueue(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 4}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))

	selectedBotUserID := "poolbot"
	configGeneration := int64(5)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: configGeneration, Enabled: true}, nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	selectedBotUserID = "external-bot"
	configGeneration = 6
	err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 5, NormalizedText: "첫번째"})
	if !stdErrors.Is(err, errTTSJobStale) {
		t.Fatalf("expected stale self-mode job rejection, got %v", err)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("expected stale enqueue to leave no guild lock, got %q", got)
	}
}

func TestTTSSessionManagerConsumeBufferedLookaheadCancelsCompletedFuture(t *testing.T) {
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default"}
	prepared := &ttsPreparedPlayback{job: cloneTTSIngressJob(job), audioPackets: [][]byte{{0x01, 0x02, 0x03}}}
	var cancelCalls atomic.Int32
	done := make(chan struct{})
	close(done)
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{
		"guild-1": {
			lookahead: &ttsPreparedPlaybackFuture{
				job:      cloneTTSIngressJob(job),
				done:     done,
				prepared: prepared,
				cancel: func() {
					cancelCalls.Add(1)
				},
			},
		},
	}}

	consumed, usedLookahead, err := manager.consumeBufferedLookahead(context.Background(), "guild-1", job)
	if err != nil {
		t.Fatalf("consumeBufferedLookahead returned error: %v", err)
	}
	if !usedLookahead || consumed == nil {
		t.Fatalf("expected completed lookahead to be consumed, got used=%t prepared=%+v", usedLookahead, consumed)
	}
	if cancelCalls.Load() != 1 {
		t.Fatalf("expected completed lookahead consumption to cancel future once, got %d", cancelCalls.Load())
	}
	if manager.sessions["guild-1"].lookahead != nil {
		t.Fatal("expected completed lookahead to be cleared from session after consumption")
	}
}

func TestTTSSessionManagerDisconnectLogRedactsTransportError(t *testing.T) {
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{
		"guild-1": {
			guildID: "guild-1",
			wakeCh:  make(chan struct{}, 1),
			voiceConn: &fakeTTSVoiceConnection{
				guildID:       "guild-1",
				channelID:     "voice-1",
				disconnectErr: stdErrors.New("disconnect failed https://voice.example/connect?token=SECRET path=/tmp/poolbot/voice.sock"),
			},
		},
	}}

	logs := captureBotLogsAtLevel(t, "debug", func() {
		manager.clearSessionResources("guild-1", manager.sessions["guild-1"], true)
	})

	for _, leaked := range []string{"token=SECRET", "voice.example/connect", "/tmp/poolbot/voice.sock"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected TTS disconnect log to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	if !strings.Contains(logs, "Failed to disconnect active TTS voice connection") {
		t.Fatalf("expected disconnect failure log, got logs:\n%s", logs)
	}
}

func TestTTSSessionManagerDisconnectDiagnosticLog(t *testing.T) {
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{
		"guild-1": {
			guildID: "guild-1",
			wakeCh:  make(chan struct{}, 1),
			voiceConn: &fakeTTSVoiceConnection{
				guildID:       "guild-1",
				channelID:     "voice-1",
				disconnectErr: stdErrors.New("disconnect failed https://voice.example/connect?token=SECRET path=/tmp/poolbot/voice.sock"),
			},
		},
	}}

	logs := captureBotLogsAtLevel(t, "debug", func() {
		manager.clearSessionResources("guild-1", manager.sessions["guild-1"], true)
	})

	for _, want := range []string{
		`event="tts_session"`,
		`outcome="failure"`,
		`reason="disconnect_failure"`,
		`guild_id="guild-1"`,
		`error_class="tts_disconnect_failure"`,
		`error_detail="disconnect failed http://<redacted_url> path=<path>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected disconnect diagnostic log to include %q, got logs:\n%s", want, logs)
		}
	}
	for _, leaked := range []string{"SECRET", "voice.example/connect", "/tmp/poolbot/voice.sock"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected disconnect diagnostic log to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	assertNoLegacyTTSErrorField(t, logs)
}

func TestTTSSessionManagerLookaheadDiscardDiagnosticLog(t *testing.T) {
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "message-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default"}
	done := make(chan struct{})
	close(done)
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{
		"guild-1": {
			lookahead: &ttsPreparedPlaybackFuture{
				job:  cloneTTSIngressJob(job),
				done: done,
				err:  stdErrors.New("ffmpeg failed https://tts.example/audio?token=SECRET at /tmp/poolbot/audio.wav"),
			},
		},
	}}

	logs := captureBotLogsAtLevel(t, "debug", func() {
		_, _, err := manager.consumeBufferedLookahead(context.Background(), "guild-1", job)
		if err != nil {
			t.Fatalf("consumeBufferedLookahead returned error: %v", err)
		}
	})

	for _, leaked := range []string{"token=SECRET", "tts.example/audio", "/tmp/poolbot/audio.wav"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected TTS lookahead discard log to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{
		`Discarding failed TTS lookahead`,
		`error_class="tts_audio_failure"`,
		`error_detail="ffmpeg failed http://<redacted_url> at <path>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected lookahead discard diagnostic log to include %q, got logs:\n%s", want, logs)
		}
	}
	assertNoLegacyTTSErrorField(t, logs)
}

func TestTTSSessionManagerDoesNotSpeculativelyPrepareCartesiaJobs(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if tts.CanStreamVoice(tts.VoiceKeyCartesiaHaeun) {
		t.Fatal("Cartesia voice must use buffered synthesis")
	}
	if tts.CanSpeculativelySynthesize(tts.VoiceKeyCartesiaHaeun) {
		t.Fatal("Cartesia voice must not allow speculative synthesis")
	}

	currentJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-current", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo}
	cartesiaJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-cartesia-next", AuthorID: "author-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyCartesiaHaeun, NormalizedText: "다음"}
	manager.sessions = map[string]*guildTTSSession{
		"guild-1": {
			guildID:    "guild-1",
			ctx:        context.Background(),
			wakeCh:     make(chan struct{}, 1),
			queue:      []*ttsIngressJob{cloneTTSIngressJob(cartesiaJob)},
			currentJob: cloneTTSIngressJob(currentJob),
			state:      ttsSessionStatePlaying,
		},
	}

	manager.startBufferedLookahead("guild-1", currentJob)

	manager.mux.Lock()
	lookahead := manager.sessions["guild-1"].lookahead
	manager.mux.Unlock()
	if lookahead != nil {
		t.Fatal("Cartesia jobs must not install speculative buffered lookahead")
	}
	_, _, synthCalls, _ := synth.snapshot()
	if synthCalls != 0 {
		t.Fatalf("expected no upstream synth request for queued Cartesia job, got %d", synthCalls)
	}
}

func TestTTSSessionManagerBufferedLookaheadRecoversPanic(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	manager := b.getTTSSessionManager()
	defer manager.Shutdown()

	playingJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-current", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo}
	edgeJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-edge-next", AuthorID: "author-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, NormalizedText: "다음"}
	manager.sessions = map[string]*guildTTSSession{
		"guild-1": {
			guildID:    "guild-1",
			ctx:        context.Background(),
			wakeCh:     make(chan struct{}, 1),
			queue:      []*ttsIngressJob{cloneTTSIngressJob(edgeJob)},
			currentJob: cloneTTSIngressJob(playingJob),
			state:      ttsSessionStatePlaying,
		},
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}
	encodeStarted := make(chan struct{})
	releaseEncode := make(chan struct{})
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		close(encodeStarted)
		<-releaseEncode
		panic(context.Canceled)
	}

	manager.startBufferedLookahead("guild-1", playingJob)

	var future *ttsPreparedPlaybackFuture
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		manager.mux.Lock()
		if session := manager.sessions["guild-1"]; session != nil {
			future = session.lookahead
		}
		manager.mux.Unlock()
		if future != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if future == nil {
		t.Fatal("expected buffered lookahead future to be installed")
	}
	select {
	case <-encodeStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for buffered lookahead encode to start")
	}

	type consumeResult struct {
		prepared *ttsPreparedPlayback
		used     bool
		err      error
	}
	consumeDone := make(chan consumeResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		prepared, used, err := manager.consumeBufferedLookahead(ctx, "guild-1", edgeJob)
		consumeDone <- consumeResult{prepared: prepared, used: used, err: err}
	}()

	select {
	case result := <-consumeDone:
		t.Fatalf("expected consumeBufferedLookahead to wait for pending lookahead, got prepared=%+v used=%t err=%v", result.prepared, result.used, result.err)
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseEncode)

	select {
	case <-future.done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for panic-recovered lookahead to close done")
	}
	if future.err == nil || !strings.Contains(future.err.Error(), "panic preparing buffered TTS playback") {
		t.Fatalf("expected recovered lookahead panic error, got %v", future.err)
	}
	if !stdErrors.Is(future.err, errTTSPanicRecovered) {
		t.Fatalf("expected recovered lookahead panic to wrap panic sentinel, got %v", future.err)
	}
	if stdErrors.Is(future.err, context.Canceled) {
		t.Fatalf("expected recovered lookahead panic not to unwrap panic payload as cancellation, got %v", future.err)
	}

	var result consumeResult
	select {
	case result = <-consumeDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked consumeBufferedLookahead after recovered panic")
	}
	if result.err != nil {
		t.Fatalf("consumeBufferedLookahead returned error after recovered panic: %v", result.err)
	}
	if result.used || result.prepared != nil {
		t.Fatalf("expected failed lookahead to be discarded, got used=%t prepared=%+v", result.used, result.prepared)
	}
	if manager.sessions["guild-1"].lookahead != nil {
		t.Fatal("expected failed lookahead to be cleared after consumption")
	}
}

func TestTTSSessionManagerPrewarmSynthReadinessRecoversPanic(t *testing.T) {
	b := newTestBot()
	defer b.Stop()
	b.config = &config.Config{TTSReadyTimeout: time.Second}
	waitReadyStarted := make(chan struct{})
	b.newTTSSynthClientFn = func() ttsSynthClient {
		return &stubTTSSynthClient{waitReadyFn: func(context.Context, string) error {
			close(waitReadyStarted)
			panic(context.Canceled)
		}}
	}

	manager := &ttsSessionManager{bot: b}
	manager.prewarmSynthReadiness(&ttsIngressJob{VoiceKey: tts.VoiceKeyGTTSKo, NormalizedText: "다음"})

	select {
	case <-waitReadyStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for readiness prewarm to start")
	}
}

func TestWaitForTTSSynthReadyAsyncRecoversPanic(t *testing.T) {
	client := &stubTTSSynthClient{waitReadyFn: func(context.Context, string) error {
		panic(context.Canceled)
	}}

	resultCh := waitForTTSSynthReadyAsync(context.Background(), client, tts.VoiceKeyGTTSKo)

	select {
	case result := <-resultCh:
		if result.err == nil || !strings.Contains(result.err.Error(), "tts readiness wait panicked") {
			t.Fatalf("expected recovered readiness wait panic error, got %v", result.err)
		}
		if !stdErrors.Is(result.err, errTTSPanicRecovered) {
			t.Fatalf("expected recovered readiness wait panic to wrap panic sentinel, got %v", result.err)
		}
		if stdErrors.Is(result.err, context.Canceled) {
			t.Fatalf("expected recovered readiness wait panic not to unwrap panic payload as cancellation, got %v", result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for recovered readiness wait panic")
	}
}

func TestTTSSessionManagerClearsSessionOnIdleTimeout(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: 30 * time.Millisecond, TTSQueueCapacityPerGuild: 1}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		return nil
	}

	manager := b.getTTSSessionManager()

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, ok := manager.sessionSnapshot("guild-1")
		if !ok {
			if conn.disconnectCalls.Load() != 1 {
				t.Fatalf("expected one disconnect during idle clear, got %d", conn.disconnectCalls.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected idle timeout to clear the guild TTS session")
}

func TestTTSSessionManagerResetsIdleTimeoutAfterLaterPlayback(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: 80 * time.Millisecond, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	completed := make(chan string, 2)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		control.SetPlaying()
		completed <- job.MessageID
		return nil
	}

	manager := b.getTTSSessionManager()

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case got := <-completed:
		if got != "job-1" {
			t.Fatalf("expected first completion job-1, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first playback completion")
	}

	time.Sleep(40 * time.Millisecond)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}
	select {
	case got := <-completed:
		if got != "job-2" {
			t.Fatalf("expected second completion job-2, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second playback completion")
	}

	time.Sleep(50 * time.Millisecond)
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected second playback to reset idle timeout")
	}

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after extended idle period, got %d", conn.disconnectCalls.Load())
	}
}

func TestTTSSessionManagerDoesNotResetIdleTimeoutAfterLaterNoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const idleTimeout = 2 * time.Second
		b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
		b.config.TTSPlaybackIdleTimeout = idleTimeout
		packet := []byte{0x11, 0x22, 0x33}
		synth.synthErr = stdErrors.New("unexpected buffered synthesis")
		synth.streamResponseFn = func(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			body := io.NopCloser(bytes.NewReader(sessionTestOpusStream(packet)))
			return &tts.SynthesizeStreamResponse{Body: body, ContentType: "audio/ogg"}, nil
		}
		type playbackResult struct {
			id  string
			err error
		}
		completed := make(chan playbackResult, 2)
		b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
			err := b.runTTSPlaybackJob(ctx, control, job)
			completed <- playbackResult{id: job.MessageID, err: err}
			return err
		}
		manager := b.getTTSSessionManager()
		defer manager.Shutdown()
		play := func(id, text string) {
			t.Helper()
			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: id, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: text}); err != nil {
				t.Fatalf("enqueue %s: %v", id, err)
			}
			select {
			case got := <-completed:
				if got.id != id || got.err != nil {
					t.Fatalf("playback completion = %+v, want successful %s", got, id)
				}
			case <-time.After(time.Second):
				t.Fatalf("playback of %s did not complete", id)
			}
			synctest.Wait() // The worker has finished the job and re-armed its idle timer.
		}

		play("job-1", "첫번째")
		firstFrames, firstSpeaking, _ := conn.snapshot()
		if len(firstFrames) == 0 || !bytes.Equal(firstFrames[0], packet) {
			t.Fatalf("job-1 frames = %x, want first audio packet %x", firstFrames, packet)
		}

		time.Sleep(idleTimeout / 2)
		// Directly enqueue an empty normalized job to exercise playback's no-op,
		// not the ingress normalization that ordinarily rejects it earlier.
		play("job-2", "")
		frames, speaking, disconnects := conn.snapshot()
		if !slices.EqualFunc(frames, firstFrames, bytes.Equal) || !slices.Equal(speaking, firstSpeaking) || disconnects != 0 {
			t.Fatalf("no-audio successor changed the connection: frames=%x speaking=%v disconnects=%d", frames, speaking, disconnects)
		}
		streamCalls, streams := synth.streamSnapshot()
		if streamCalls != 1 || streams[0].MessageID != "job-1" {
			t.Fatalf("stream requests = %+v, want only job-1", streams)
		}
		if _, _, calls, requests := synth.snapshot(); calls != 0 {
			t.Fatalf("unexpected buffered requests: %+v", requests)
		}
		if joins := adapter.joinCallCount(); joins != 1 {
			t.Fatalf("voice joins = %d, want only job-1's join", joins)
		}

		// The original deadline is still half an idle period earlier than a
		// deadline refreshed by job-2. Check both sides of the original one.
		time.Sleep(idleTimeout/2 - time.Nanosecond)
		synctest.Wait()
		if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok || conn.disconnectCount() != 0 {
			t.Fatal("session disconnected before the original idle deadline")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); ok || conn.disconnectCount() != 1 {
			t.Fatalf("at original idle deadline: session exists = %t, disconnects = %d; want cleared with one disconnect", ok, conn.disconnectCount())
		}
	})
}

func TestTTSSessionManagerDoesNotClearIdleSessionWithQueuedWork(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	manager.mux.Lock()
	session := &guildTTSSession{
		guildID:              "guild-1",
		ctx:                  ctx,
		cancel:               cancel,
		wakeCh:               make(chan struct{}, 1),
		state:                ttsSessionStateIdle,
		targetVoiceChannelID: "voice-1",
		queue: []*ttsIngressJob{{
			GuildID:              "guild-1",
			MessageID:            "job-queued",
			AuthorID:             "user-1",
			TargetVoiceChannelID: "voice-1",
			VoiceKey:             "edge-female",
			ConfigGeneration:     1,
			NormalizedText:       "queued",
		}},
	}
	manager.sessions["guild-1"] = session
	manager.mux.Unlock()

	manager.clearIdleSession("guild-1", session)

	state, targetVoiceChannelID, queueLen, _, ok := manager.sessionSnapshot("guild-1")
	if !ok {
		t.Fatal("expected queued guild session to survive idle clear attempt")
	}
	if state != ttsSessionStateIdle {
		t.Fatalf("expected queued guild session to remain idle, got %s", state)
	}
	if targetVoiceChannelID != "voice-1" {
		t.Fatalf("expected queued guild session to keep target voice-1, got %q", targetVoiceChannelID)
	}
	if queueLen != 1 {
		t.Fatalf("expected queued guild session to retain one queued job, got %d", queueLen)
	}
}

func TestTTSSessionManagerClearsSessionOnTerminalFailure(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 1}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		control.SetPlaying()
		return stdErrors.New("terminal failure")
	}

	manager := b.getTTSSessionManager()

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, ok := manager.sessionSnapshot("guild-1")
		if !ok {
			if conn.disconnectCalls.Load() != 1 {
				t.Fatalf("expected one disconnect after terminal failure, got %d", conn.disconnectCalls.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected terminal failure to clear the guild TTS session")
}

func TestTTSSessionManagerTerminalFailureDiagnosticLog(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 1}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		control.SetPlaying()
		return stdErrors.New("send failed https://stream.example/videoplayback?token=SECRET path=/tmp/poolbot/SECRET.sock 첫번째")
	}
	manager := b.getTTSSessionManager()

	logs := captureBotLogsAtLevel(t, "debug", func() {
		if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
			t.Fatalf("enqueue returned error: %v", err)
		}
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("expected terminal failure to clear the guild TTS session")
	})

	for _, want := range []string{
		`event="tts_playback"`,
		`outcome="failure"`,
		`reason="terminal_playback_failure"`,
		`guild_id="guild-1"`,
		`message_id="job-1"`,
		`error_class="tts_send_failure"`,
		`error_detail="send failed http://<redacted_url> path=<path> <redacted>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected terminal playback diagnostic log to include %q, got logs:\n%s", want, logs)
		}
	}
	for _, leaked := range []string{"SECRET", "stream.example/videoplayback", "/tmp/poolbot/SECRET.sock", "첫번째"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected terminal playback diagnostic log to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	assertNoLegacyTTSErrorField(t, logs)
}

func TestTTSSessionManagerVoiceChannelChangedClearReason(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 1}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-2"}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		control.SetPlaying()
		return errTTSPlaybackVoiceChannelChanged
	}
	manager := b.getTTSSessionManager()

	logs := captureBotLogsAtLevel(t, "debug", func() {
		if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-voice-moved", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
			t.Fatalf("enqueue returned error: %v", err)
		}
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("expected voice-channel-changed failure to clear the guild TTS session")
	})

	requireLogLineWithFragments(t, logs, []string{
		`event="tts_session"`,
		`outcome="success"`,
		`reason="voice_channel_changed"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="voice-1"`,
	})
}

func TestTTSSessionCancelGuildLogsTerminalReason(t *testing.T) {
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	manager.sessions["guild-1"] = &guildTTSSession{
		guildID:              "guild-1",
		ctx:                  ctx,
		cancel:               cancel,
		wakeCh:               make(chan struct{}, 1),
		queue:                []*ttsIngressJob{{GuildID: "guild-1", MessageID: "job-queued", TargetVoiceChannelID: "voice-1"}},
		currentJob:           &ttsIngressJob{GuildID: "guild-1", MessageID: "job-active", TargetVoiceChannelID: "voice-1"},
		state:                ttsSessionStateConnected,
		targetVoiceChannelID: "voice-1",
		voiceConn:            conn,
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		manager.CancelGuild("guild-1")
	})

	for _, want := range []string{
		`event="tts_session"`,
		`outcome="success"`,
		`reason="manual_cancel"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="voice-1"`,
		`state="connected"`,
		`queue_depth="1"`,
		`current_job_present="true"`,
		`voice_connection_attached="true"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %s in terminal TTS clear log before resources were deleted, got logs:\n%s", want, logs)
		}
	}
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); ok {
		t.Fatal("expected CancelGuild to delete the guild TTS session after logging")
	}
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected CancelGuild to disconnect the attached voice connection once, got %d", conn.disconnectCalls.Load())
	}
}

func TestTTSSessionActiveSnapshotsCopyState(t *testing.T) {
	manager := &ttsSessionManager{sessions: map[string]*guildTTSSession{}}
	manager.mux.Lock()
	manager.sessions["guild-1"] = &guildTTSSession{
		guildID:              "guild-1",
		queue:                []*ttsIngressJob{{GuildID: "guild-1", MessageID: "job-queued", TargetVoiceChannelID: "voice-1"}},
		currentJob:           &ttsIngressJob{GuildID: "guild-1", MessageID: "job-active", TargetVoiceChannelID: "voice-1"},
		state:                ttsSessionStatePlaying,
		targetVoiceChannelID: "voice-1",
		voiceConn:            &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"},
	}
	manager.mux.Unlock()

	snapshotter, ok := any(manager).(interface {
		activeSessionSnapshots() []map[string]string
	})
	if !ok {
		t.Fatal("expected ttsSessionManager to expose activeSessionSnapshots() []map[string]string")
	}
	snapshots := snapshotter.activeSessionSnapshots()
	if len(snapshots) != 1 {
		t.Fatalf("expected one active TTS snapshot, got %d: %#v", len(snapshots), snapshots)
	}
	snapshot := snapshots[0]

	manager.mux.Lock()
	session := manager.sessions["guild-1"]
	session.state = ttsSessionStateIdle
	session.targetVoiceChannelID = "voice-mutated"
	session.queue = nil
	session.currentJob = nil
	session.voiceConn = nil
	manager.mux.Unlock()

	wants := map[string]string{
		"guild_id":                  "guild-1",
		"target_voice_channel_id":   "voice-1",
		"state":                     "playing",
		"queue_depth":               "1",
		"current_job_present":       "true",
		"voice_connection_attached": "true",
	}
	for key, want := range wants {
		if got := snapshot[key]; got != want {
			t.Fatalf("expected copied active TTS snapshot field %s=%q, got %q in %#v", key, want, got, snapshot)
		}
	}
	for _, forbidden := range []string{"author_id", "message_id", "job_id", "text", "normalized_text"} {
		if got := snapshot[forbidden]; got != "" {
			t.Fatalf("expected active TTS snapshot to omit private field %s, got %q", forbidden, got)
		}
	}
}

func TestTTSSessionManagerSkipsTypedTextRejectionAndKeepsSessionAlive(t *testing.T) {
	tests := []struct {
		name      string
		operation string
		body      string
	}{
		{
			name:      "text rejected synthesize",
			operation: "synthesize",
			body:      `{"code":"text_rejected"}`,
		},
		{
			name:      "model rejected synthesize stream",
			operation: "synthesize-stream",
			body:      `{"code":"model_rejected"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
			bindTestDiscordSession(b, newSessionWithUser("poolbot"))
			selectedBotUserID := "poolbot"
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
			}

			conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
			firstStarted := make(chan struct{})
			releaseFirst := make(chan struct{})
			completed := make(chan string, 1)
			b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
				switch job.MessageID {
				case "job-rejected":
					close(firstStarted)
					<-releaseFirst
					return stdErrors.Join(
						errTTSPlaybackSynthFailed,
						&tts.HTTPStatusError{Operation: tt.operation, StatusCode: 400, Body: tt.body},
					)
				case "job-next":
					control.SetConnected(conn)
					control.SetPlaying()
					completed <- job.MessageID
					return nil
				default:
					t.Fatalf("unexpected job %s", job.MessageID)
					return nil
				}
			}

			manager := b.getTTSSessionManager()
			t.Cleanup(manager.Shutdown)

			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-rejected", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "bad text"}); err != nil {
				t.Fatalf("enqueue rejected job returned error: %v", err)
			}
			select {
			case <-firstStarted:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for rejected job to start")
			}
			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-next", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "다음"}); err != nil {
				t.Fatalf("enqueue next job returned error: %v", err)
			}
			close(releaseFirst)

			select {
			case got := <-completed:
				if got != "job-next" {
					t.Fatalf("expected next job to complete after typed rejection, got %s", got)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for next job after typed rejection")
			}

			deadline := time.Now().Add(time.Second)
			var state ttsSessionState
			var targetVoiceChannelID string
			var queueLen int
			var ok bool
			for time.Now().Before(deadline) {
				state, targetVoiceChannelID, queueLen, _, ok = manager.sessionSnapshot("guild-1")
				if ok && state == ttsSessionStateConnected && targetVoiceChannelID == "voice-1" && queueLen == 0 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !ok {
				t.Fatal("expected typed rejection to keep guild TTS session alive")
			}
			if state != ttsSessionStateConnected || targetVoiceChannelID != "voice-1" || queueLen != 0 {
				t.Fatalf("unexpected session after typed rejection skip: state=%s target=%s queue=%d", state, targetVoiceChannelID, queueLen)
			}
			if conn.disconnectCalls.Load() != 0 {
				t.Fatalf("expected live connection to remain reusable after typed rejection skip, got %d disconnects", conn.disconnectCalls.Load())
			}
		})
	}
}

func TestTTSSessionPlaybackControlTracksVoiceConnectionGenerationAcrossReplacement(t *testing.T) {
	b := newTestBot()
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "edge-female", ConfigGeneration: 1, NormalizedText: "hello"}
	session := manager.ensureSessionLocked(job.GuildID)
	manager.mux.Lock()
	session.currentJob = cloneTTSIngressJob(job)
	session.targetVoiceChannelID = job.TargetVoiceChannelID
	session.configGeneration = job.ConfigGeneration
	manager.mux.Unlock()

	control := &ttsSessionPlaybackControl{manager: manager, guildID: job.GuildID, job: cloneTTSIngressJob(job)}
	conn1 := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	conn2 := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}

	if got := control.VoiceConnectionGeneration(); got != 0 {
		t.Fatalf("expected no generation before attach, got %d", got)
	}
	control.SetConnected(conn1)
	if got := control.VoiceConnectionGeneration(); got != 1 {
		t.Fatalf("expected first attachment generation 1, got %d", got)
	}
	control.SetConnected(conn1)
	if got := control.VoiceConnectionGeneration(); got != 1 {
		t.Fatalf("expected same connection to preserve generation 1, got %d", got)
	}
	control.SetConnected(conn2)
	if got := control.VoiceConnectionGeneration(); got != 2 {
		t.Fatalf("expected replacement connection to increment generation to 2, got %d", got)
	}
}

func awaitTTSSessionClear(t *testing.T, manager *ttsSessionManager, guildID string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, ok := manager.sessionSnapshot(guildID)
		if !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected guild %s TTS session to clear", guildID)
}

func awaitTTSVoiceDisconnectCount(t *testing.T, conn *fakeTTSVoiceConnection, want int32) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if got := conn.disconnectCalls.Load(); got == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("expected %d disconnect calls, got %d", want, conn.disconnectCalls.Load())
}

type fakeTTSVoiceConnection struct {
	guildID            string
	channelID          string
	disconnectCalls    atomic.Int32
	disconnectErr      error
	sendErr            error
	sendStarted        chan<- struct{}
	blockSend          <-chan struct{}
	speakingFalseCalls atomic.Int32
	sentFrames         atomic.Int32
	frameTimesMu       sync.Mutex
	frameTimes         []time.Time
}

func (c *fakeTTSVoiceConnection) GuildID() string {
	return c.guildID
}

func (c *fakeTTSVoiceConnection) ChannelID() string {
	return c.channelID
}

func (c *fakeTTSVoiceConnection) Speaking(speaking bool) error {
	if !speaking {
		c.speakingFalseCalls.Add(1)
	}
	return nil
}

func (c *fakeTTSVoiceConnection) SendOpusFrame(context.Context, []byte) error {
	c.sentFrames.Add(1)
	c.frameTimesMu.Lock()
	c.frameTimes = append(c.frameTimes, time.Now())
	c.frameTimesMu.Unlock()
	if c.sendStarted != nil {
		select {
		case c.sendStarted <- struct{}{}:
		default:
		}
	}
	if c.blockSend != nil {
		<-c.blockSend
	}
	return c.sendErr
}

func (c *fakeTTSVoiceConnection) frameTimesSnapshot() []time.Time {
	c.frameTimesMu.Lock()
	defer c.frameTimesMu.Unlock()
	return append([]time.Time(nil), c.frameTimes...)
}

func (c *fakeTTSVoiceConnection) Disconnect() error {
	c.disconnectCalls.Add(1)
	return c.disconnectErr
}
