package bot

import (
	"context"
	stdErrors "errors"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

type ttsJoinLifecycleVoiceAdapter func(ctx context.Context) (voiceConnection, error)

func (join ttsJoinLifecycleVoiceAdapter) Join(ctx context.Context, _, _ string, _, _ bool) (voiceConnection, error) {
	return join(ctx)
}

func setTTSPlaybackVoiceJoinTimeoutForTest(t *testing.T, timeout time.Duration) {
	t.Helper()
	ttsPlaybackVoiceJoinTimeoutMu.Lock()
	previous := ttsPlaybackVoiceJoinTimeout
	ttsPlaybackVoiceJoinTimeout = timeout
	ttsPlaybackVoiceJoinTimeoutMu.Unlock()
	t.Cleanup(func() {
		ttsPlaybackVoiceJoinTimeoutMu.Lock()
		ttsPlaybackVoiceJoinTimeout = previous
		ttsPlaybackVoiceJoinTimeoutMu.Unlock()
	})
}

func twoPacketTTSOggForTest() []byte {
	return append(buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), buildTestOggPage(1, 1, 0, []byte{2}, []byte{0x04, 0x05})...)
}

func newTTSSessionLifecycleTestBot() *Bot {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 4}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	return b
}

func TestTTSVoiceJoinThatNeverCompletesFailsConnectAndReleasesSession(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
	setTTSPlaybackVoiceJoinTimeoutForTest(t, 20*time.Millisecond)
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) { return twoPacketTTSOggForTest(), nil }

	var joinNeverCompletes atomic.Bool
	joinNeverCompletes.Store(true)
	b.newTTSVoiceAdapterFn = func() voiceAdapter {
		return ttsJoinLifecycleVoiceAdapter(func(ctx context.Context) (voiceConnection, error) {
			if !joinNeverCompletes.Load() {
				return conn, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		})
	}
	playbackErrs := make(chan error, 2)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		err := b.runTTSPlaybackJob(ctx, control, job)
		playbackErrs <- err
		return err
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	stuckJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-join-stuck", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	if err := manager.Enqueue(stuckJob); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case err := <-playbackErrs:
		if !stdErrors.Is(err, errTTSPlaybackConnectFailed) || !stdErrors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected join deadline to surface as a connect failure, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected a voice join that never completes to be bounded by a deadline")
	}
	awaitTTSSessionClear(t, manager, "guild-1")

	joinNeverCompletes.Store(false)
	nextJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-after-join-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "다음"}
	if err := manager.Enqueue(nextJob); err != nil {
		t.Fatalf("expected a later message to be accepted after the join timeout, got %v", err)
	}
	select {
	case err := <-playbackErrs:
		if err != nil {
			t.Fatalf("expected the later message to play, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the later message to play")
	}
	if frames, _, _ := conn.snapshot(); len(frames) != 2+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected the later message to send its frames, got %d", len(frames))
	}
}

func TestTTSVoiceConnectionJoinedAfterSessionCancelIsDisconnected(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	joinStarted := make(chan struct{})
	releaseJoin := make(chan struct{})
	disconnected := make(chan struct{}, 1)
	conn.disconnectFn = func() error {
		disconnected <- struct{}{}
		return nil
	}
	b.newTTSVoiceAdapterFn = func() voiceAdapter {
		return ttsJoinLifecycleVoiceAdapter(func(context.Context) (voiceConnection, error) {
			close(joinStarted)
			<-releaseJoin
			return conn, nil
		})
	}
	playbackErrs := make(chan error, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		err := b.runTTSPlaybackJob(ctx, control, job)
		playbackErrs <- err
		return err
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-cancel-during-join", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	if err := manager.Enqueue(job); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-joinStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the voice join to start")
	}
	manager.CancelGuild("guild-1")
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); ok {
		t.Fatal("expected cancel to clear the guild TTS session")
	}
	close(releaseJoin)

	select {
	case <-disconnected:
	case <-time.After(time.Second):
		t.Fatal("expected the voice connection joined after session cancel to be disconnected")
	}
	select {
	case err := <-playbackErrs:
		if !stdErrors.Is(err, context.Canceled) {
			t.Fatalf("expected playback to report cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback to return")
	}
	if frames, _, disconnects := conn.snapshot(); len(frames) != 0 || disconnects != 1 {
		t.Fatalf("expected no frames and one disconnect, got frames=%d disconnects=%d", len(frames), disconnects)
	}
}

func TestTTSSessionReleasesVoiceChannelLockAfterSpeakStopFailure(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) { return twoPacketTTSOggForTest(), nil }
	conn.speakingFn = func(state bool) error {
		if state {
			return nil
		}
		return stdErrors.New("speaking stop rejected")
	}
	playbackReturned := make(chan error, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID != "job-speak-stop-fails" {
			return nil
		}
		err := b.runTTSPlaybackJob(ctx, control, job)
		playbackReturned <- err
		return err
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-speak-stop-fails", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	if err := manager.Enqueue(job); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case err := <-playbackReturned:
		if err != nil {
			t.Fatalf("expected speak-stop failure to finish the job without a session failure, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for playback to return")
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateIdle)
	if got := conn.disconnectCount(); got != 1 {
		t.Fatalf("expected the failed voice connection to be dropped once, got %d disconnects", got)
	}

	otherChannelJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-other-channel", AuthorID: "author-2", TargetVoiceChannelID: "voice-2", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "다른 채널"}
	if err := manager.Enqueue(otherChannelJob); err != nil {
		t.Fatalf("expected a session without a voice connection to accept another voice channel, got %v", err)
	}
}

func TestTTSSessionManagerFailsOnlyTheSessionWhenPlaybackPanics(t *testing.T) {
	b := newTTSSessionLifecycleTestBot()
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	completed := make(chan string, 1)
	b.runTTSPlaybackJobFn = func(_ context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID == "job-panics" {
			control.SetConnected(conn)
			panic("playback exploded")
		}
		completed <- job.MessageID
		return nil
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-panics", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSVoiceDisconnectCount(t, conn, 1)
	awaitTTSSessionClear(t, manager, "guild-1")

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-after-panic", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "다음"}); err != nil {
		t.Fatalf("expected a later message to be accepted after a playback panic, got %v", err)
	}
	select {
	case got := <-completed:
		if got != "job-after-panic" {
			t.Fatalf("expected the later message to play, got %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the later message after a playback panic")
	}
}

func TestTTSGuildWorkerOfClearedSessionDoesNotCancelReplacementSession(t *testing.T) {
	b := newTTSSessionLifecycleTestBot()
	replacementStarted := make(chan struct{})
	finishReplacement := make(chan struct{})
	replacementResult := make(chan error, 1)
	var manager *ttsSessionManager
	b.runTTSPlaybackJobFn = func(ctx context.Context, _ *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID == "job-replacement" {
			close(replacementStarted)
			<-finishReplacement
			replacementResult <- ctx.Err()
			return ctx.Err()
		}
		manager.CancelGuild(job.GuildID)
		if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-replacement", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "다음"}); err != nil {
			t.Errorf("enqueue into the replacement session returned error: %v", err)
		}
		<-replacementStarted
		return context.Canceled
	}
	manager = b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	clearedCtx, cancelCleared := context.WithCancel(context.Background())
	clearedSession := &guildTTSSession{
		guildID: "guild-1",
		ctx:     clearedCtx,
		cancel:  cancelCleared,
		wakeCh:  make(chan struct{}, 1),
		state:   ttsSessionStateIdle,
		queue:   []*ttsIngressJob{{GuildID: "guild-1", MessageID: "job-cleared", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "첫번째"}},
	}
	manager.mux.Lock()
	manager.sessions["guild-1"] = clearedSession
	manager.mux.Unlock()

	manager.runGuildWorker("guild-1", clearedSession)

	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected the replacement session to survive the cleared session's worker exit")
	}
	close(finishReplacement)
	if err := <-replacementResult; err != nil {
		t.Fatalf("expected the replacement session context to stay live, got %v", err)
	}
}
