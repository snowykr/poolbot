package bot

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"poolbot/internal/music"
)

func TestMusicRequestUsesRequesterVoiceChannelWhenItsTurnComes(t *testing.T) {
	requests := []struct {
		name     string
		invoke   func(f *musicGuildOrderFixture)
		trackURL string
		viaURL   bool
	}{
		{
			name:     "raw URL message",
			invoke:   func(f *musicGuildOrderFixture) { f.postURL(1) },
			trackURL: musicGuildOrderTrackURL(1),
			viaURL:   true,
		},
		{
			name:     "panel URL modal",
			invoke:   func(f *musicGuildOrderFixture) { f.submitPanelModal(musicGuildOrderTrackURL(1)) },
			trackURL: musicGuildOrderTrackURL(1),
		},
		{
			name:     "search confirm button",
			invoke:   func(f *musicGuildOrderFixture) { f.confirmSearchSelection(f.storeSearchSession()) },
			trackURL: musicGuildOrderTrackURL(0),
		},
	}
	moves := []struct {
		name           string
		voiceChannelID string
	}{
		{name: "requester moved to another voice channel", voiceChannelID: "voice-2"},
		{name: "requester left voice", voiceChannelID: ""},
	}

	for _, request := range requests {
		for _, move := range moves {
			t.Run(request.name+"/"+move.name, func(t *testing.T) {
				f := newMusicGuildOrderFixture(t)
				var currentVoiceChannelID atomic.Value
				currentVoiceChannelID.Store("voice-1")
				f.bot.currentMusicUserVoiceChannelIDFn = func(string, string) string {
					return currentVoiceChannelID.Load().(string)
				}
				var mu sync.Mutex
				var enqueued []string
				f.bot.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
					mu.Lock()
					enqueued = append(enqueued, track.URL+"@"+track.VoiceChannelID)
					mu.Unlock()
					return nil
				}
				blocker := musicGuildOrderTrackURL(5)
				f.postURL(5)
				requireSignal(t, f.lookupStarted, "first metadata lookup to start")

				request.invoke(f)
				currentVoiceChannelID.Store(move.voiceChannelID)
				f.releaseLookup()
				waitForBackgroundWork(t, f.bot)

				want := []string{blocker + "@voice-1"}
				if move.voiceChannelID != "" {
					want = append(want, request.trackURL+"@"+move.voiceChannelID)
				}
				mu.Lock()
				got := slices.Clone(enqueued)
				mu.Unlock()
				if !slices.Equal(got, want) {
					t.Fatalf("enqueued = %v, want %v", got, want)
				}
				if move.voiceChannelID != "" {
					return
				}
				if request.viaURL {
					select {
					case notice := <-f.notices:
						requireMusicErrorSpec(t, notice, musicPanelMissingVoiceMessage)
					default:
						t.Fatal("requester who left voice was not told to join a voice channel")
					}
					return
				}
				if got := countMusicErrorSpecs(drainMusicFollowUps(f.followUps), musicPanelMissingVoiceMessage); got != 1 {
					t.Fatalf("join-a-voice-channel answers = %d, want 1", got)
				}
			})
		}
	}
}
