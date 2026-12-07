package bot

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"poolbot/internal/music"
)

const musicStoppedRequestTestMessage = "재생 정지로 요청이 취소되었습니다. 다시 시도해 주세요."

func (f *musicGuildOrderFixture) pressStop() []commandInteractionResponseType {
	handle := f.interactionHandle()
	handle.inner = &discordInteraction{Member: &discordMember{User: &discordUser{ID: "admin-1"}, Permissions: discordPermissionAdministrator}}
	var responseTypes []commandInteractionResponseType
	handle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		responseTypes = append(responseTypes, responseType)
		return nil
	}
	f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelControlPrefix + "stop", MessageID: f.panelID})
	return responseTypes
}

func (f *musicGuildOrderFixture) confirmSearchSelection(session *musicPanelSearchSession) {
	f.bot.handleMusicPanelComponent(f.interactionHandle(), musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})
}

func countMusicErrorSpecs(specs []discordMessageSpec, description string) int {
	count := 0
	for _, spec := range specs {
		if len(spec.Embeds) == 1 && spec.Embeds[0].Title == "❌ 오류" && spec.Embeds[0].Description == description {
			count++
		}
	}
	return count
}

func TestMusicStopCancelsRequestsReservedBeforeIt(t *testing.T) {
	tests := []struct {
		name                 string
		beforeStop           []func(f *musicGuildOrderFixture)
		wantLookups          []string
		wantUntouched        []string
		wantCancelledNotices int
		wantCancelledAnswers int
	}{
		{
			name:                 "raw URL being resolved",
			beforeStop:           []func(f *musicGuildOrderFixture){func(f *musicGuildOrderFixture) { f.postURL(1) }},
			wantLookups:          []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(9)},
			wantCancelledNotices: 1,
		},
		{
			name: "raw URL queued behind a resolving one",
			beforeStop: []func(f *musicGuildOrderFixture){
				func(f *musicGuildOrderFixture) { f.postURL(1) },
				func(f *musicGuildOrderFixture) { f.postURL(2) },
			},
			wantLookups:          []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(9)},
			wantUntouched:        []string{"message-2"},
			wantCancelledNotices: 1,
		},
		{
			name: "panel URL modal being resolved",
			beforeStop: []func(f *musicGuildOrderFixture){
				func(f *musicGuildOrderFixture) { f.submitPanelModal(musicGuildOrderTrackURL(1)) },
			},
			wantLookups:          []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(9)},
			wantCancelledAnswers: 1,
		},
		{
			name: "search confirm queued behind a resolving URL",
			beforeStop: []func(f *musicGuildOrderFixture){
				func(f *musicGuildOrderFixture) { f.postURL(1) },
				func(f *musicGuildOrderFixture) { f.confirmSearchSelection(f.storeSearchSession()) },
			},
			wantLookups:          []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(9)},
			wantCancelledNotices: 1,
			wantCancelledAnswers: 1,
		},
		{
			name: "keyword search queued behind a resolving URL",
			beforeStop: []func(f *musicGuildOrderFixture){
				func(f *musicGuildOrderFixture) { f.postURL(1) },
				func(f *musicGuildOrderFixture) { f.submitPanelModal("lofi") },
			},
			wantLookups:          []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(9)},
			wantCancelledNotices: 1,
			wantCancelledAnswers: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicGuildOrderFixture(t)
			for index, request := range test.beforeStop {
				request(f)
				if index == 0 {
					requireSignal(t, f.lookupStarted, "first metadata lookup to start")
				}
			}

			stopResponses := f.pressStop()
			f.postURL(9)
			f.releaseLookup()
			waitForBackgroundWork(t, f.bot)

			enqueued, deleted, lookups := f.snapshot()
			for _, messageID := range test.wantUntouched {
				if slices.Contains(deleted, messageID) {
					t.Fatalf("preauthorization message %s was deleted after stop: %v", messageID, deleted)
				}
			}
			if test.wantCancelledNotices > 0 && !slices.Contains(deleted, "message-1") {
				t.Fatalf("authorized message was not deleted after stop: %v", deleted)
			}
			if !slices.Equal(enqueued, []string{musicGuildOrderTrackURL(9)}) {
				t.Fatalf("enqueued = %v, want only the request made after the stop", enqueued)
			}
			if !slices.Equal(lookups, test.wantLookups) {
				t.Fatalf("lookups = %v, want %v", lookups, test.wantLookups)
			}
			var notices []discordMessageSpec
			for len(f.notices) > 0 {
				notices = append(notices, <-f.notices)
			}
			if got := countMusicErrorSpecs(notices, musicStoppedRequestTestMessage); got != test.wantCancelledNotices || len(notices) != test.wantCancelledNotices {
				t.Fatalf("notices = %+v, want %d cancelled-by-stop notices", notices, test.wantCancelledNotices)
			}
			if got := countMusicErrorSpecs(drainMusicFollowUps(f.followUps), musicStoppedRequestTestMessage); got != test.wantCancelledAnswers {
				t.Fatalf("cancelled-by-stop answers = %d, want %d", got, test.wantCancelledAnswers)
			}
			if !slices.Equal(stopResponses, []commandInteractionResponseType{commandInteractionResponseDeferredUpdateMessage}) {
				t.Fatalf("stop responses = %v, want one deferred update", stopResponses)
			}
		})
	}
}

func TestMusicStopReleasesQueuedCapacityBeforeActiveCallbackSettles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		t.Cleanup(b.Stop)
		release, unblock := musicCapacityBarrier(t)
		active := reserveMusicCapacitySlot(t, b, "stopped")
		var activeSettled atomic.Bool
		active.start(musicGuildWork{run: func(ctx context.Context) {
			<-ctx.Done()
			<-release
			activeSettled.Store(true)
		}})
		synctest.Wait()

		var canceledRuns atomic.Int32
		reasons := make(chan error, maxMusicGuildWorkDepth-1)
		var canceled []*musicGuildWorkSlot
		for range maxMusicGuildWorkDepth - 1 {
			slot := reserveMusicCapacitySlot(t, b, "stopped")
			canceled = append(canceled, slot)
			slot.start(musicGuildWork{
				run:       func(context.Context) { canceledRuns.Add(1) },
				abandoned: func(reason error) { reasons <- reason },
			})
		}
		var reserved []*musicGuildWorkSlot
		for index := maxMusicGuildWorkDepth; index < maxMusicGuildWorkAccepted; index++ {
			reserved = append(reserved, reserveMusicCapacitySlot(t, b, fmt.Sprintf("reserved-%d", index)))
		}
		requireMusicCapacity(t, b, maxMusicGuildWorkAccepted, 1, len(reserved)+1)
		if slot, ok := b.reserveMusicGuildWork("overflow"); ok || slot != nil {
			t.Fatal("full runtime admitted another request")
		}

		if !b.cancelMusicGuildWorkForStop("stopped") {
			t.Fatal("stop did not find the active guild")
		}
		requireMusicCapacity(t, b, len(reserved)+1, 1, len(reserved)+1)
		b.musicGuildWork.mu.Lock()
		lane := b.musicGuildWork.lanes["stopped"]
		detached := len(lane.slots) == 1 && lane.slots[0] == active && len(lane.notices) == len(canceled)
		for _, slot := range canceled {
			detached = detached && slot.released && !slot.running
		}
		b.musicGuildWork.mu.Unlock()
		if !detached {
			t.Fatal("stop did not detach exactly the nonrunning slots and their live admission")
		}
		if slot, ok := b.reserveMusicGuildWork("stopped"); ok || slot != nil {
			t.Fatal("guild depth ignored its pending cancellation notifications")
		}
		for _, slot := range canceled {
			slot.cancelUnlessStarted()
			slot.cancel(errMusicRequestStopped)
		}
		synctest.Wait()
		var unrelatedRan atomic.Bool
		reserveMusicCapacitySlot(t, b, "unrelated").start(musicGuildWork{run: func(context.Context) { unrelatedRan.Store(true) }})
		synctest.Wait()
		if !unrelatedRan.Load() || activeSettled.Load() || canceledRuns.Load() != 0 || len(reasons) != 0 {
			t.Fatal("unrelated admission waited for canceled active work, or canceled work escaped its drain")
		}
		requireMusicCapacity(t, b, len(reserved)+1, 1, len(reserved)+1)

		var replacements []*musicGuildWorkSlot
		for index := range len(canceled) {
			replacements = append(replacements, reserveMusicCapacitySlot(t, b, fmt.Sprintf("replacement-%d", index)))
		}
		if slot, ok := b.reserveMusicGuildWork("overflow"); ok || slot != nil {
			t.Fatal("repeated cancellation released admission more than once")
		}
		for _, slot := range append(reserved, replacements...) {
			slot.cancelUnlessStarted()
		}
		unblock()
		synctest.Wait()
		if !activeSettled.Load() || canceledRuns.Load() != 0 || len(reasons) != len(canceled) {
			t.Fatal("canceled FIFO callbacks ran or failed to notify exactly once")
		}
		for range canceled {
			if reason := <-reasons; !errors.Is(reason, errMusicRequestStopped) {
				t.Fatalf("cancellation reason = %v, want stopped", reason)
			}
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireMusicCapacityRecovered(t, b)
	})
}

func TestMusicStopDuringEnqueueStopsTheTrackItRacedWith(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newMusicGuildOrderFixture(t)
		f.releaseLookup()
		b := f.bot
		b.playMusicTrackFn = func(ctx context.Context, _ music.Track) error {
			<-ctx.Done()
			return ctx.Err()
		}
		manager := b.getMusicSessionManager()
		b.enqueueMusicTrackFn = func(ctx context.Context, guildID string, track music.Track) error {
			f.pressStop()
			return manager.Enqueue(ctx, guildID, track)
		}

		f.postURL(1)
		synctest.Wait()

		select {
		case notice := <-f.notices:
			requireMusicErrorSpec(t, notice, musicStoppedRequestTestMessage)
		default:
			t.Fatal("request that raced with stop was not answered as cancelled")
		}
		if snapshot := manager.Snapshot("guild-1"); snapshot.Current != nil || len(snapshot.Queue) != 0 {
			t.Fatalf("session after a stop raced with enqueue = %+v, want nothing playing or queued", snapshot)
		}
	})
}
