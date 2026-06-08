package bot

import (
	"context"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestTTSEnqueueAllowsActiveMusicVoiceOwnershipEvenWhenSameChannel(t *testing.T) {
	b := newMusicTTSVoiceLockBot()
	defer b.Stop()

	started := make(chan struct{}, 1)
	b.playMusicTrackFn = func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}

	if err := b.enqueueMusicTrack(context.Background(), "guild-1", music.Track{
		URL:            "https://www.youtube.com/watch?v=music",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("music enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music playback")
	}

	err := b.getTTSSessionManager().Enqueue(&ttsIngressJob{
		GuildID:              "guild-1",
		MessageID:            "tts-same-voice",
		AuthorID:             "user-1",
		TargetVoiceChannelID: "voice-1",
		VoiceKey:             "kr-default",
		ConfigGeneration:     1,
		NormalizedText:       "hello",
	})
	if err != nil {
		t.Fatalf("TTS enqueue returned error while music uses a separate bot: %v", err)
	}
}

func TestBotStopCancelsMusicSessionManager(t *testing.T) {
	b := &Bot{}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	b.playMusicTrackFn = func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	}
	manager := b.getMusicSessionManager()
	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{
		URL:            "https://www.youtube.com/watch?v=track",
		VoiceChannelID: "voice-1",
	}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback to start")
	}

	b.Stop()

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("music playback was not cancelled by Bot.Stop")
	}
	if b.musicSessionManager != nil {
		t.Fatal("expected Bot.Stop to clear music session manager")
	}
}
