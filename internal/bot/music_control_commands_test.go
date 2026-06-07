package bot

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestMusicCommandShowsCurrentTrackAndQueue(t *testing.T) {
	b, cancel, started := newMusicControlBot(t)
	defer cancel()
	enqueueMusicControlTrack(t, b, "guild-1", music.Track{URL: "https://example.test/1", Title: "first song"})
	if got := waitMusicControlTrackTitle(t, started); got != "first song" {
		t.Fatalf("started track = %q, want first song", got)
	}
	enqueueMusicControlTrack(t, b, "guild-1", music.Track{URL: "https://example.test/2", Title: "second song"})

	embeds := captureMusicControlEmbeds(b)
	invokeMusicControlCommand(b, "현재곡")
	invokeMusicControlCommand(b, "대기열")

	if len(*embeds) != 2 {
		t.Fatalf("response count = %d, want 2", len(*embeds))
	}
	if (*embeds)[0].Title != "🎵 현재곡" || !strings.Contains((*embeds)[0].Description, "first song") {
		t.Fatalf("current response = %+v, want first song", (*embeds)[0])
	}
	if (*embeds)[1].Title != "🎵 대기열" || !strings.Contains((*embeds)[1].Description, "second song") {
		t.Fatalf("queue response = %+v, want second song", (*embeds)[1])
	}
}

func TestMusicCommandQueueReportsEmptyQueueWhileCurrentTrackPlays(t *testing.T) {
	b, cancel, started := newMusicControlBot(t)
	defer cancel()
	enqueueMusicControlTrack(t, b, "guild-1", music.Track{URL: "https://example.test/1", Title: "first song"})
	if got := waitMusicControlTrackTitle(t, started); got != "first song" {
		t.Fatalf("started track = %q, want first song", got)
	}

	embeds := captureMusicControlEmbeds(b)
	invokeMusicControlCommand(b, "대기열")

	if len(*embeds) != 1 {
		t.Fatalf("response count = %d, want 1", len(*embeds))
	}
	if (*embeds)[0].Title != "🎵 대기열" {
		t.Fatalf("queue response title = %q, want queue title", (*embeds)[0].Title)
	}
	if strings.Contains((*embeds)[0].Description, musicCommandIdleMessage) {
		t.Fatalf("queue response = %q, must not claim playback is idle", (*embeds)[0].Description)
	}
	if !strings.Contains((*embeds)[0].Description, "비어") {
		t.Fatalf("queue response = %q, want empty queue message", (*embeds)[0].Description)
	}
}

func TestMusicCommandStopCancelsPlaybackAndClearsQueue(t *testing.T) {
	b, cancel, started := newMusicControlBot(t)
	defer cancel()
	enqueueMusicControlTrack(t, b, "guild-1", music.Track{URL: "https://example.test/1", Title: "first song"})
	if got := waitMusicControlTrackTitle(t, started); got != "first song" {
		t.Fatalf("started track = %q, want first song", got)
	}
	enqueueMusicControlTrack(t, b, "guild-1", music.Track{URL: "https://example.test/2", Title: "second song"})

	embeds := captureMusicControlEmbeds(b)
	invokeMusicControlCommand(b, "정지")

	if len(*embeds) != 1 {
		t.Fatalf("response count = %d, want 1", len(*embeds))
	}
	if (*embeds)[0].Title != "⏹️ 정지" {
		t.Fatalf("stop response title = %q, want stop confirmation", (*embeds)[0].Title)
	}
	snapshot := b.getMusicSessionManager().Snapshot("guild-1")
	if snapshot.Playing || snapshot.Current != nil || len(snapshot.Queue) != 0 {
		t.Fatalf("snapshot after stop = %+v, want idle empty session", snapshot)
	}
}

func TestMusicCommandStopDefersBeforeWaitingForPlaybackCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	started := make(chan struct{}, 1)
	cleanupEntered := make(chan struct{}, 1)
	releaseCleanup := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseCleanup) })
	}

	b := &Bot{lifecycleCtx: ctx}
	b.musicSessionManager = music.NewSessionManager(func(playCtx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-playCtx.Done()
		cleanupEntered <- struct{}{}
		<-releaseCleanup
		return playCtx.Err()
	})
	defer b.shutdownMusicSessionManager()
	defer release()

	enqueueMusicControlTrack(t, b, "guild-1", music.Track{
		URL:   "https://example.test/1",
		Title: "first song",
	})
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for music playback")
	}

	deferred := make(chan struct{}, 1)
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseDeferredMessage {
			t.Fatalf("stop command response type = %s, want deferred response before cleanup", responseType)
		}
		if len(spec.Embeds) != 0 {
			t.Fatalf("deferred response embeds = %+v, want none", spec.Embeds)
		}
		deferred <- struct{}{}
		return nil
	}
	followups := make(chan commandEmbedSpec, 1)
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, color int) {
		followups <- commandEmbedSpec{Title: title, Description: description, Color: color}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		invokeMusicControlCommand(b, "정지")
	}()

	select {
	case <-deferred:
	case <-ctx.Done():
		t.Fatal("timed out waiting for stop command to defer before cleanup")
	}
	select {
	case <-cleanupEntered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for playback cleanup")
	}
	select {
	case embed := <-followups:
		t.Fatalf("stop follow-up arrived before cleanup finished: %+v", embed)
	case <-time.After(20 * time.Millisecond):
	}

	release()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("timed out waiting for stop command after cleanup release")
	}
	select {
	case embed := <-followups:
		if embed.Title != "⏹️ 정지" {
			t.Fatalf("stop follow-up title = %q, want stop confirmation", embed.Title)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for stop follow-up")
	}
}

func TestMusicCommandSkipStartsNextQueuedTrack(t *testing.T) {
	b, cancel, started := newMusicControlBot(t)
	defer cancel()
	enqueueMusicControlTrack(t, b, "guild-1", music.Track{URL: "https://example.test/1", Title: "first song"})
	if got := waitMusicControlTrackTitle(t, started); got != "first song" {
		t.Fatalf("started track = %q, want first song", got)
	}
	enqueueMusicControlTrack(t, b, "guild-1", music.Track{URL: "https://example.test/2", Title: "second song"})

	embeds := captureMusicControlEmbeds(b)
	invokeMusicControlCommand(b, "건너뛰기")

	if len(*embeds) != 1 {
		t.Fatalf("response count = %d, want 1", len(*embeds))
	}
	if (*embeds)[0].Title != "⏭️ 건너뛰기" {
		t.Fatalf("skip response title = %q, want skip confirmation", (*embeds)[0].Title)
	}
	if got := waitMusicControlTrackTitle(t, started); got != "second song" {
		t.Fatalf("next started track = %q, want second song", got)
	}
}

func newMusicControlBot(t *testing.T) (*Bot, context.CancelFunc, <-chan music.Track) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	started := make(chan music.Track, 2)
	b := &Bot{lifecycleCtx: ctx}
	b.musicSessionManager = music.NewSessionManager(func(playCtx context.Context, track music.Track) error {
		started <- track
		<-playCtx.Done()
		return playCtx.Err()
	})
	return b, cancel, started
}

func enqueueMusicControlTrack(t *testing.T, b *Bot, guildID string, track music.Track) {
	t.Helper()
	if err := b.getMusicSessionManager().Enqueue(b.musicCommandContext(), guildID, track); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
}

func captureMusicControlEmbeds(b *Bot) *[]commandEmbedSpec {
	embeds := []commandEmbedSpec{}
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, _ commandInteractionResponseType) error {
		if len(spec.Embeds) == 1 {
			embeds = append(embeds, spec.Embeds[0])
		}
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, color int) {
		embeds = append(embeds, commandEmbedSpec{Title: title, Description: description, Color: color})
	}
	return &embeds
}

func invokeMusicControlCommand(b *Bot, leaf string) {
	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{
		GuildID:      "guild-1",
		MemberUserID: "user-1",
	}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    leaf,
	})
}

func waitMusicControlTrackTitle(t *testing.T, tracks <-chan music.Track) string {
	t.Helper()
	select {
	case track := <-tracks:
		return track.Title
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for track")
		return ""
	}
}
