package bot

import (
	"context"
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

func TestMusicCommandPlayAllowsActiveTTSVoiceChannelConflict(t *testing.T) {
	b := &Bot{}
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-2" }
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	b.resolveMusicTrackFn = func(_ context.Context, _ musicResolveRequest) (music.Track, error) {
		return music.Track{URL: "https://www.youtube.com/watch?v=track", Title: "track"}, nil
	}
	var enqueued bool
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		enqueued = true
		return nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}

	title, description := runMusicPolicyCommand(t, b)
	if title != "🎵 대기열 추가" || description != "track" {
		t.Fatalf("expected queue confirmation, got %q %q", title, description)
	}
	if !enqueued {
		t.Fatal("expected music enqueue while TTS uses a separate bot")
	}
}

func TestMusicCommandPlayAllowsActiveTTSVoiceChannelEvenWhenSameChannel(t *testing.T) {
	b := &Bot{}
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
	b.currentMusicUserVoiceChannelIDFn = func(_, _ string) string {
		return "voice-1"
	}
	var resolved bool
	b.resolveMusicTrackFn = func(_ context.Context, _ musicResolveRequest) (music.Track, error) {
		resolved = true
		return music.Track{URL: "https://www.youtube.com/watch?v=track", Title: "track"}, nil
	}
	var enqueued bool
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		enqueued = true
		return nil
	}
	b.interactionRespondHandleFn = func(commandInteractionHandle, commandMessageSpec, commandInteractionResponseType) error {
		return nil
	}

	title, description := runMusicPolicyCommand(t, b)
	if title != "🎵 대기열 추가" || description != "track" {
		t.Fatalf("expected queue confirmation, got %q %q", title, description)
	}
	if !resolved || !enqueued {
		t.Fatalf("expected resolve/enqueue while TTS uses a separate bot, resolved=%t enqueued=%t", resolved, enqueued)
	}
}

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
