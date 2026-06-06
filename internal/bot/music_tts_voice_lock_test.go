package bot

import (
	"context"
	"errors"
	"sync"
	"testing"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestConcurrentMusicAndTTSVoiceReservationsRejectOneSide(t *testing.T) {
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

	if musicErr == nil && ttsErr == nil {
		t.Fatal("music and TTS both reserved different voice channels")
	}
	if musicErr != nil && !errors.Is(musicErr, music.ErrVoiceChannelConflict) {
		t.Fatalf("music error = %v, want nil or ErrVoiceChannelConflict", musicErr)
	}
	if ttsErr != nil && !errors.Is(ttsErr, errTTSVoiceChannelConflict) {
		t.Fatalf("TTS error = %v, want nil or errTTSVoiceChannelConflict", ttsErr)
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
