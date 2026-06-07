package bot

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestMusicCommandPlayKeepsPlaybackAliveAfterCommandContextReturns(t *testing.T) {
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	defer lifecycleCancel()

	b := &Bot{lifecycleCtx: lifecycleCtx}
	started := make(chan context.Context, 1)
	release := make(chan struct{})
	b.playMusicTrackFn = func(ctx context.Context, _ music.Track) error {
		started <- ctx
		<-release
		return nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(_ context.Context, _ musicResolveRequest) (music.Track, error) {
		return music.Track{URL: "https://www.youtube.com/watch?v=track", Title: "track"}, nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}
	b.followUpWithEmbedHandleFn = func(commandInteractionHandle, string, string, int) {}
	defer b.shutdownMusicSessionManager()

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{
		GuildID:      "guild-1",
		MemberUserID: "user-1",
	}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "재생",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newStringOption("검색어", "lofi radio"),
		}),
	})

	var playbackCtx context.Context
	select {
	case playbackCtx = <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback to start")
	}
	if err := playbackCtx.Err(); err != nil {
		t.Fatalf("playback context was canceled after command returned: %v", err)
	}
	close(release)
}

func TestMusicCommandPlayRejectsActiveTTSVoiceChannelConflict(t *testing.T) {
	b := &Bot{}
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-2" }
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(_ context.Context, _ musicResolveRequest) (music.Track, error) {
		return music.Track{URL: "https://www.youtube.com/watch?v=track", Title: "track"}, nil
	}
	b.playMusicTrackFn = func(context.Context, music.Track) error {
		t.Fatal("playback must not start for a TTS voice-channel conflict")
		return nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}

	title, description := runMusicPolicyCommand(t, b)
	if title != "❌ 오류" || !strings.Contains(description, "다른 음성 채널") {
		t.Fatalf("expected voice-channel conflict rejection, got %q %q", title, description)
	}
}

func TestMusicCommandPlayRejectsActiveTTSVoiceChannelEvenWhenSameChannel(t *testing.T) {
	b := &Bot{}
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(_ context.Context, _ musicResolveRequest) (music.Track, error) {
		t.Fatal("metadata resolution must not start while TTS owns voice")
		return music.Track{}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("music enqueue must not run while TTS owns voice")
		return nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}

	title, description := runMusicPolicyCommand(t, b)
	if title != "❌ 오류" || !strings.Contains(description, "다른 음성 채널") {
		t.Fatalf("expected voice ownership rejection, got %q %q", title, description)
	}
}

func TestTTSEnqueueRejectsActiveMusicVoiceOwnershipEvenWhenSameChannel(t *testing.T) {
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
	if !errors.Is(err, errTTSVoiceChannelConflict) {
		t.Fatalf("TTS enqueue error = %v, want errTTSVoiceChannelConflict", err)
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
