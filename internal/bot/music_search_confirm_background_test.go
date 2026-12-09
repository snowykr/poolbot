package bot

import (
	"context"
	"slices"
	"sync"
	"testing"

	"poolbot/internal/music"
)

func TestMusicPanelSearchConfirmReturnsWhileEnqueueIsBlocked(t *testing.T) {
	f := newMusicGuildOrderFixture(t)
	session := f.storeSearchSession()
	enqueueStarted := make(chan struct{})
	releaseEnqueue := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseEnqueue) }) }
	t.Cleanup(release)
	f.bot.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		close(enqueueStarted)
		<-releaseEnqueue
		return nil
	}
	handle := f.interactionHandle()
	responses := make(chan discordMessageSpec, 2)
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseUpdateMessage {
			t.Errorf("confirm response type = %s, want update message", responseType)
		}
		responses <- spec
		return nil
	}

	requireReturnsWhileWorkIsBlocked(t, "search confirm handler", func() {
		f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})
	})
	requireSignal(t, enqueueStarted, "enqueue to start in the background")
	select {
	case ack := <-responses:
		if len(ack.Embeds) != 1 || ack.Embeds[0].Title != "🎵 대기열 등록 중" {
			t.Fatalf("confirm acknowledgement = %+v, want the loading message", ack)
		}
	default:
		t.Fatal("confirm was not acknowledged before the enqueue finished")
	}
	if early := drainMusicFollowUps(f.followUps); len(early) != 0 {
		t.Fatalf("confirm result sent before the enqueue finished: %+v", early)
	}

	release()
	waitForBackgroundWork(t, f.bot)

	results := drainMusicFollowUps(f.followUps)
	if len(results) != 1 || len(results[0].Embeds) != 1 || results[0].Embeds[0].Title != "🎵 대기열 추가" {
		t.Fatalf("confirm results = %+v, want one queued confirmation", results)
	}
}

func TestMusicPanelSearchConfirmQueuedBehindGuildWorkStillEnqueues(t *testing.T) {
	f := newMusicGuildOrderFixture(t)
	session := f.storeSearchSession()
	f.postURL(1)
	requireSignal(t, f.lookupStarted, "first metadata lookup to block the guild lane")

	f.bot.handleMusicPanelComponent(f.interactionHandle(), musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})

	if stored := f.bot.musicPanelSearchSession(session.id); stored != nil {
		t.Fatalf("search session after confirm admission = %+v, want it consumed", stored)
	}
	if enqueued, _, _ := f.snapshot(); len(enqueued) != 0 {
		t.Fatalf("enqueued while the guild lane was blocked = %v, want none", enqueued)
	}
	if early := drainMusicFollowUps(f.followUps); len(early) != 0 {
		t.Fatalf("confirm completed while the guild lane was blocked: %+v", early)
	}

	f.releaseLookup()
	waitForBackgroundWork(t, f.bot)

	wantEnqueued := []string{musicGuildOrderTrackURL(1), session.results[session.selectedIndex].URL}
	if enqueued, _, _ := f.snapshot(); !slices.Equal(enqueued, wantEnqueued) {
		t.Fatalf("enqueued = %v, want %v in arrival order", enqueued, wantEnqueued)
	}
	results := drainMusicFollowUps(f.followUps)
	if len(results) != 1 || len(results[0].Embeds) != 1 || results[0].Embeds[0].Title != "🎵 대기열 추가" {
		t.Fatalf("confirm results = %+v, want one queued confirmation", results)
	}
}

func TestMusicPanelSearchConfirmRefusedDuringShutdownReplacesLoadingMessage(t *testing.T) {
	f := newMusicGuildOrderFixture(t)
	session := f.storeSearchSession()
	handle := f.interactionHandle()
	f.bot.Stop()

	f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})

	answers := drainMusicFollowUps(f.followUps)
	if len(answers) != 1 {
		t.Fatalf("answers after a refused confirm = %+v, want exactly one shutdown notice", answers)
	}
	requireMusicErrorSpec(t, answers[0], musicShutdownMessage)
	if enqueued, _, _ := f.snapshot(); len(enqueued) != 0 {
		t.Fatalf("refused confirm still enqueued: %v", enqueued)
	}
}
