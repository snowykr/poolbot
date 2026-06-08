package bot

import (
	"context"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestConcurrentMusicAndTTSVoiceReservationsAllowBothSides(t *testing.T) {
	b := newMusicTTSVoiceLockBot()
	defer b.Stop()

	start := make(chan struct{})
	var wg sync.WaitGroup
	var musicErr error
	var ttsErr error

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		musicErr = b.enqueueMusicTrack(context.Background(), "guild-1", music.Track{
			URL:            "https://www.youtube.com/watch?v=music",
			VoiceChannelID: "music-voice",
		})
	}()
	go func() {
		defer wg.Done()
		<-start
		ttsErr = b.getTTSSessionManager().Enqueue(&ttsIngressJob{
			GuildID:              "guild-1",
			MessageID:            "tts-1",
			AuthorID:             "user-1",
			TargetVoiceChannelID: "tts-voice",
			VoiceKey:             "kr-default",
			ConfigGeneration:     1,
			NormalizedText:       "hello",
		})
	}()
	close(start)
	wg.Wait()

	if musicErr != nil {
		t.Fatalf("music enqueue returned error: %v", musicErr)
	}
	if ttsErr != nil {
		t.Fatalf("TTS enqueue returned error: %v", ttsErr)
	}
}

func TestBotStopKeepsMusicOwnershipVisibleUntilCleanup(t *testing.T) {
	b := newMusicTTSVoiceLockBot()
	_ = b.getTTSSessionManager()

	started := make(chan struct{}, 1)
	cleanupEntered := make(chan struct{}, 1)
	releaseCleanup := make(chan struct{})
	b.playMusicTrackFn = func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		cleanupEntered <- struct{}{}
		<-releaseCleanup
		return ctx.Err()
	}

	if err := b.enqueueMusicTrack(context.Background(), "guild-1", music.Track{
		URL:            "https://www.youtube.com/watch?v=music",
		VoiceChannelID: "music-voice",
	}); err != nil {
		t.Fatalf("music enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music playback")
	}

	stopped := make(chan struct{})
	go func() {
		b.Stop()
		close(stopped)
	}()
	select {
	case <-cleanupEntered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music cleanup")
	}

	if got := b.currentMusicTargetVoiceChannelID("guild-1"); got != "music-voice" {
		t.Fatalf("music target during Bot.Stop cleanup = %q, want music-voice", got)
	}
	close(releaseCleanup)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Bot.Stop did not finish after music cleanup completed")
	}
}

func newMusicTTSVoiceLockBot() *Bot {
	selectedBotUserID := "poolbot"
	b := &Bot{readyBotUserID: selectedBotUserID}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{
			GuildID:           guildID,
			ExternalBotUserID: &selectedBotUserID,
			Enabled:           true,
			ConfigGeneration:  1,
		}, nil
	}
	b.playMusicTrackFn = func(ctx context.Context, _ music.Track) error {
		<-ctx.Done()
		return ctx.Err()
	}
	b.runTTSPlaybackJobFn = func(ctx context.Context, _ *ttsSessionPlaybackControl, _ *ttsIngressJob) error {
		<-ctx.Done()
		return ctx.Err()
	}
	return b
}
