package bot

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"poolbot/internal/music"
)

type stallFirstJoinMusicVoiceAdapter struct {
	conn         voiceConnection
	stallOnce    sync.Once
	stalledJoins chan struct{}
}

func (a *stallFirstJoinMusicVoiceAdapter) Join(ctx context.Context, _, _ string, _, _ bool) (voiceConnection, error) {
	stalled := false
	a.stallOnce.Do(func() { stalled = true })
	if stalled {
		<-ctx.Done()
		a.stalledJoins <- struct{}{}
		return nil, ctx.Err()
	}
	return a.conn, nil
}

func TestMusicSessionVoiceJoinThatNeverCompletesFailsAndQueueContinues(t *testing.T) {
	adapter := &stallFirstJoinMusicVoiceAdapter{
		conn:         &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"},
		stalledJoins: make(chan struct{}, 1),
	}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}
	started := make(chan music.Track, 2)
	joinFailures := make(chan error, 2)
	manager := music.NewSessionManager(nil,
		music.WithVoiceLifecycle(musicSessionVoiceLifecycle{bot: b, joinTimeout: time.Millisecond}, music.TrackPlayerFunc(func(ctx context.Context, _ music.VoiceConnection, track music.Track) error {
			started <- track
			<-ctx.Done()
			return ctx.Err()
		})),
		music.WithLogCallback(func(event music.SessionLogEvent) {
			if event.Action == "join" && event.Outcome == "failure" {
				joinFailures <- event.Error
			}
		}),
	)
	t.Cleanup(manager.Shutdown)

	for _, title := range []string{"stalled", "next"} {
		if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: "voice-1"}); err != nil {
			t.Fatalf("enqueue %s returned error: %v", title, err)
		}
	}

	select {
	case <-adapter.stalledJoins:
	case <-time.After(time.Second):
		t.Fatal("voice join without a deadline was never abandoned")
	}
	select {
	case err := <-joinFailures:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("join failure = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the stalled join to be reported as a join failure")
	}
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "next" {
		t.Fatalf("started track = %q, want next", got)
	}
}

func TestMusicPlaybackVoiceJoinIsBoundedByJoinTimeout(t *testing.T) {
	adapter := &stallFirstJoinMusicVoiceAdapter{stalledJoins: make(chan struct{}, 1)}

	_, err := joinMusicVoice(context.Background(), adapter, "guild-1", "voice-1", time.Millisecond)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("joinMusicVoice error = %v, want context.DeadlineExceeded", err)
	}
}
