package bot

import (
	"context"
	stdErrors "errors"
	"sync/atomic"
	"testing"
	"time"
)

type ttsBotAloneTestPlayback struct {
	bot           *Bot
	manager       *ttsSessionManager
	conn          *playbackVoiceConnection
	generation    int64
	results       chan error
	paused        chan struct{}
	resume        chan struct{}
	pauseNextWork atomic.Bool
}

func newTTSBotAloneTestPlayback(t *testing.T) *ttsBotAloneTestPlayback {
	t.Helper()
	b, _, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
	playback := &ttsBotAloneTestPlayback{
		bot:        b,
		conn:       conn,
		generation: currentConfig.ConfigGeneration,
		results:    make(chan error, 4),
		paused:     make(chan struct{}),
		resume:     make(chan struct{}),
	}
	pauseIfArmed := func() {
		if playback.pauseNextWork.CompareAndSwap(true, false) {
			close(playback.paused)
			<-playback.resume
		}
	}
	adapter.joinFn = func(context.Context, string, string, bool, bool) (voiceConnection, error) {
		pauseIfArmed()
		return conn, nil
	}
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		pauseIfArmed()
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if job.MessageID == "job-other-channel" {
			return nil
		}
		err := b.runTTSPlaybackJob(ctx, control, job)
		playback.results <- err
		return err
	}
	playback.manager = b.getTTSSessionManager()
	t.Cleanup(playback.manager.Shutdown)
	return playback
}

func (p *ttsBotAloneTestPlayback) enqueue(t *testing.T, messageID, authorID, voiceChannelID string) {
	t.Helper()
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: messageID, AuthorID: authorID, TargetVoiceChannelID: voiceChannelID, VoiceKey: "kr-default", ConfigGeneration: p.generation, NormalizedText: "안녕하세요"}
	if err := p.manager.Enqueue(job); err != nil {
		t.Fatalf("enqueue %s returned error: %v", messageID, err)
	}
}

func (p *ttsBotAloneTestPlayback) awaitResult(t *testing.T, messageID string) error {
	t.Helper()
	select {
	case err := <-p.results:
		return err
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s to finish", messageID)
		return nil
	}
}

func (p *ttsBotAloneTestPlayback) warmUp(t *testing.T) {
	t.Helper()
	p.enqueue(t, "job-warm-up", "author-1", "voice-1")
	if err := p.awaitResult(t, "job-warm-up"); err != nil {
		t.Fatalf("warm-up job returned error: %v", err)
	}
}

func (p *ttsBotAloneTestPlayback) awaitPausedIn(t *testing.T, want ttsSessionState) {
	t.Helper()
	select {
	case <-p.paused:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the job to reach its paused phase")
	}
	if state, _, _, _, _ := p.manager.sessionSnapshot("guild-1"); state != want {
		t.Fatalf("expected the job to be paused in state %s, got %s", want, state)
	}
}

func (p *ttsBotAloneTestPlayback) lastHumanLeavesVoiceChannel(t *testing.T, movedTo string) {
	t.Helper()
	voiceStates := []*discordVoiceState{{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1"}}
	if movedTo != "" {
		voiceStates = append(voiceStates, &discordVoiceState{GuildID: "guild-1", UserID: "author-1", ChannelID: movedTo})
	}
	setSessionGuildVoiceStates(t, testRuntimeSession(p.bot.runtime), "guild-1", voiceStates...)
	p.bot.disconnectTTSSessionIfBotLeftAloneHandle(liveVoiceStateHandle{guildID: "guild-1", userID: "author-1", previousChannelID: "voice-1", currentChannelID: movedTo})
}

func TestTTSSessionLeavesVoiceChannelWhenAuthorFailureLeavesBotAlone(t *testing.T) {
	tests := []struct {
		name          string
		coldJoin      bool
		authorMovesTo string
		pausedState   ttsSessionState
		wantErr       error
	}{
		{name: "author leaves during synth on a warm connection", pausedState: ttsSessionStateReserved, wantErr: errTTSPlaybackAuthorLeft},
		{name: "author moves during synth on a warm connection", authorMovesTo: "voice-2", pausedState: ttsSessionStateReserved, wantErr: errTTSPlaybackAuthorMoved},
		{name: "author leaves during a cold join", coldJoin: true, pausedState: ttsSessionStateConnecting, wantErr: errTTSPlaybackAuthorLeft},
		{name: "author moves during a cold join", coldJoin: true, authorMovesTo: "voice-2", pausedState: ttsSessionStateConnecting, wantErr: errTTSPlaybackAuthorMoved},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			playback := newTTSBotAloneTestPlayback(t)
			if !tt.coldJoin {
				playback.warmUp(t)
			}

			playback.pauseNextWork.Store(true)
			playback.enqueue(t, "job-last-human", "author-1", "voice-1")
			playback.awaitPausedIn(t, tt.pausedState)
			playback.lastHumanLeavesVoiceChannel(t, tt.authorMovesTo)
			close(playback.resume)

			if err := playback.awaitResult(t, "job-last-human"); !stdErrors.Is(err, tt.wantErr) {
				t.Fatalf("expected %v, got %v", tt.wantErr, err)
			}
			awaitTTSSessionClear(t, playback.manager, "guild-1")
			if got := playback.conn.disconnectCount(); got != 1 {
				t.Fatalf("expected the bot to leave the empty voice channel once, got %d disconnects", got)
			}
			playback.enqueue(t, "job-other-channel", "author-1", "voice-2")
		})
	}
}

func TestTTSSessionAloneInVoiceChannelStillRunsQueuedJobsBeforeLeaving(t *testing.T) {
	playback := newTTSBotAloneTestPlayback(t)
	playback.warmUp(t)

	playback.pauseNextWork.Store(true)
	playback.enqueue(t, "job-last-human", "author-1", "voice-1")
	playback.awaitPausedIn(t, ttsSessionStateReserved)
	playback.enqueue(t, "job-queued", "author-2", "voice-1")
	playback.lastHumanLeavesVoiceChannel(t, "")
	close(playback.resume)

	for _, messageID := range []string{"job-last-human", "job-queued"} {
		if err := playback.awaitResult(t, messageID); !stdErrors.Is(err, errTTSPlaybackAuthorLeft) {
			t.Fatalf("expected %s to run and fail with author-left, got %v", messageID, err)
		}
	}
	awaitTTSSessionClear(t, playback.manager, "guild-1")
	if got := playback.conn.disconnectCount(); got != 1 {
		t.Fatalf("expected the bot to leave once the queue drained, got %d disconnects", got)
	}
}
