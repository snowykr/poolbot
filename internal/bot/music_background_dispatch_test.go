package bot

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

type musicBackgroundDispatchFixture struct {
	bot       *Bot
	channelID string
	panelID   string
	followUps chan discordMessageSpec
	deleted   chan string
	enqueued  chan music.Track
}

func newMusicBackgroundDispatchFixture(t *testing.T) *musicBackgroundDispatchFixture {
	t.Helper()
	fixture := &musicBackgroundDispatchFixture{
		bot:       newTestBot(),
		channelID: "music-text",
		panelID:   "panel-1",
		followUps: make(chan discordMessageSpec, 8),
		deleted:   make(chan string, 8),
		enqueued:  make(chan music.Track, 8),
	}
	b := fixture.bot
	t.Cleanup(b.Stop)
	session := &discordSession{}
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		fixture.deleted <- messageID
		return nil
	}
	b.runtime = newDiscordRuntime(session)
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &fixture.channelID, PanelMessageID: &fixture.panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
		fixture.enqueued <- track
		return nil
	}
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		fixture.followUps <- spec.toDiscordMessageSpec()
		return &discordMessage{ID: "followup-1"}, nil
	}
	return fixture
}

func (f *musicBackgroundDispatchFixture) interactionHandle() commandInteractionHandle {
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: f.channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		f.followUps <- spec
		return &discordMessage{ID: "search-message-1"}, nil
	}
	handle.updateOriginalResponseFn = func(spec discordMessageSpec) (*discordMessage, error) {
		f.followUps <- spec
		return &discordMessage{ID: "search-message-1"}, nil
	}
	return handle
}

func drainMusicFollowUps(followUps <-chan discordMessageSpec) []discordMessageSpec {
	var specs []discordMessageSpec
	for {
		select {
		case spec := <-followUps:
			specs = append(specs, spec)
		default:
			return specs
		}
	}
}

func TestMusicHandlersReturnWhileMetadataLookupIsBlocked(t *testing.T) {
	const trackURL = "https://www.youtube.com/watch?v=track"

	tests := []struct {
		name       string
		blockOn    string
		invoke     func(f *musicBackgroundDispatchFixture)
		wantQueued bool
		wantTitle  string
	}{
		{
			name:    "raw URL message",
			blockOn: "resolve",
			invoke: func(f *musicBackgroundDispatchFixture) {
				result := f.bot.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
					guildID:     "guild-1",
					channelID:   f.channelID,
					messageID:   "message-1",
					authorID:    "user-1",
					content:     trackURL,
					messageType: discordMessageTypeDefaultRaw,
				})
				if !result.consumed {
					panic("raw URL message was not consumed")
				}
			},
			wantQueued: true,
		},
		{
			name:    "panel URL modal",
			blockOn: "resolve",
			invoke: func(f *musicBackgroundDispatchFixture) {
				f.bot.handleMusicPanelModalSubmit(f.interactionHandle(), musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": trackURL}, MessageID: f.panelID})
			},
			wantQueued: true,
			wantTitle:  "🎵 대기열 추가",
		},
		{
			name:    "panel keyword modal",
			blockOn: "search",
			invoke: func(f *musicBackgroundDispatchFixture) {
				f.bot.handleMusicPanelModalSubmit(f.interactionHandle(), musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "lofi"}, MessageID: f.panelID})
			},
			wantTitle: "🔎 음악 검색 결과",
		},
		{
			name:    "panel keyword change modal",
			blockOn: "search",
			invoke: func(f *musicBackgroundDispatchFixture) {
				f.bot.storeMusicPanelSearchSession(&musicPanelSearchSession{id: "session-1", guildID: "guild-1", panelMessageID: f.panelID, userID: "user-1", keyword: "first", selectedIndex: -1, messageID: "search-message-1"})
				f.bot.handleMusicPanelModalSubmit(f.interactionHandle(), musicPanelModalData{CustomID: musicPanelSearchModalPrefix + "session-1", Values: map[string]string{"query": "lofi"}, MessageID: "search-message-1"})
			},
			wantTitle: "🔎 음악 검색 결과",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicBackgroundDispatchFixture(t)
			lookupStarted := make(chan struct{})
			releaseLookup := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseLookup) }) }
			t.Cleanup(release)
			f.bot.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
				if test.blockOn != "resolve" {
					t.Error("metadata resolve must not run for a keyword search")
				}
				close(lookupStarted)
				<-releaseLookup
				return music.Track{URL: req.Query, Title: "track"}, nil
			}
			f.bot.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) {
				if test.blockOn != "search" {
					t.Error("keyword search must not run for a URL")
				}
				close(lookupStarted)
				<-releaseLookup
				return []music.Track{{URL: trackURL, Title: "track"}}, nil
			}

			requireReturnsWhileWorkIsBlocked(t, test.name+" handler", func() { test.invoke(f) })
			requireSignal(t, lookupStarted, "metadata lookup to start in the background")
			select {
			case track := <-f.enqueued:
				t.Fatalf("track enqueued before metadata lookup finished: %+v", track)
			default:
			}

			release()
			waitForBackgroundWork(t, f.bot)

			if test.wantQueued {
				select {
				case track := <-f.enqueued:
					if track.URL != trackURL || track.GuildID != "guild-1" || track.VoiceChannelID != "voice-1" {
						t.Fatalf("unexpected enqueued track: %+v", track)
					}
				default:
					t.Fatal("expected the track to be enqueued after metadata lookup finished")
				}
			}
			if test.wantTitle != "" {
				specs := drainMusicFollowUps(f.followUps)
				if len(specs) == 0 {
					t.Fatal("expected a result message after metadata lookup finished")
				}
				final := specs[len(specs)-1]
				if len(final.Embeds) != 1 || final.Embeds[0].Title != test.wantTitle {
					t.Fatalf("final result message = %+v, want title %q", final, test.wantTitle)
				}
			}
		})
	}
}

func TestMusicPanelKeywordSearchSharesGuildMetadataAdmission(t *testing.T) {
	tests := []struct {
		name       string
		holdWith   string
		secondKind string
	}{
		{name: "second keyword search while a search is running", holdWith: "search", secondKind: "search"},
		{name: "keyword search while a URL add is resolving", holdWith: "resolve", secondKind: "search"},
		{name: "URL add while a keyword search is running", holdWith: "search", secondKind: "resolve"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicBackgroundDispatchFixture(t)
			lookupStarted := make(chan struct{}, 4)
			releaseLookup := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseLookup) }) }
			t.Cleanup(release)
			var lookups atomic.Int32
			f.bot.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
				lookups.Add(1)
				lookupStarted <- struct{}{}
				<-releaseLookup
				return music.Track{URL: req.Query, Title: "track"}, nil
			}
			f.bot.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) {
				lookups.Add(1)
				lookupStarted <- struct{}{}
				<-releaseLookup
				return []music.Track{{URL: "https://www.youtube.com/watch?v=track", Title: "track"}}, nil
			}
			submit := func(kind string, handle commandInteractionHandle) {
				query := "lofi"
				if kind == "resolve" {
					query = "https://www.youtube.com/watch?v=track"
				}
				f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": query}, MessageID: f.panelID})
			}

			requireReturnsWhileWorkIsBlocked(t, "first music panel request", func() { submit(test.holdWith, f.interactionHandle()) })
			requireReceive(t, lookupStarted, "first metadata lookup to start")

			rejected := make(chan discordMessageSpec, 4)
			secondHandle := f.interactionHandle()
			secondHandle.inner = &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-2"}}}
			secondHandle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
				rejected <- spec
				return &discordMessage{ID: "search-message-2"}, nil
			}
			f.bot.createFollowupMessageHandleFn = func(handle commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
				if handle.guildMemberUserID() == "user-2" {
					rejected <- spec.toDiscordMessageSpec()
				}
				return &discordMessage{ID: "followup-2"}, nil
			}
			submit(test.secondKind, secondHandle)

			var rejection discordMessageSpec
			select {
			case rejection = <-rejected:
			case <-lookupStarted:
				t.Fatal("second metadata lookup started while the guild already had one in flight")
			case <-time.After(backgroundWorkTestTimeout):
				t.Fatal("timed out waiting for the second request to be rejected")
			}
			if len(rejection.Embeds) != 1 || rejection.Embeds[0].Title != "❌ 오류" || rejection.Embeds[0].Description != musicAddTrackErrorMessage(errMusicMetadataResolutionPending) {
				t.Fatalf("second request result = %+v, want metadata-pending rejection", rejection)
			}

			release()
			waitForBackgroundWork(t, f.bot)
			if got := lookups.Load(); got != 1 {
				t.Fatalf("metadata lookups = %d, want only the first request to reach yt-dlp", got)
			}
		})
	}
}

func TestMusicPanelStopButtonReturnsWhilePlaybackTeardownIsBlocked(t *testing.T) {
	f := newMusicBackgroundDispatchFixture(t)
	b := f.bot
	b.enqueueMusicTrackFn = nil
	playbackStarted := make(chan struct{})
	teardownStarted := make(chan struct{})
	releaseTeardown := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTeardown) }) }
	t.Cleanup(release)
	b.playMusicTrackFn = func(ctx context.Context, _ music.Track) error {
		close(playbackStarted)
		<-ctx.Done()
		close(teardownStarted)
		<-releaseTeardown
		return ctx.Err()
	}
	manager := b.getMusicSessionManager()
	panelEdits := make(chan discordMessageSpec, 16)
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: f.panelID}, nil }
	session.EditChannelMessageFn = func(_ string, _ string, spec discordMessageSpec) (*discordMessage, error) {
		panelEdits <- spec
		return &discordMessage{ID: f.panelID}, nil
	}
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", RequestedByID: "user-1", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	requireSignal(t, playbackStarted, "playback to start")

	handle := f.interactionHandle()
	responses := make(chan commandInteractionResponseType, 2)
	handle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		responses <- responseType
		return nil
	}

	requireReturnsWhileWorkIsBlocked(t, "music stop button handler", func() {
		b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelControlPrefix + "stop", MessageID: f.panelID})
	})
	requireSignal(t, teardownStarted, "playback teardown to start")
	select {
	case responseType := <-responses:
		if responseType != commandInteractionResponseDeferredUpdateMessage {
			t.Fatalf("stop response type = %s, want deferred update", responseType)
		}
	default:
		t.Fatal("expected the stop button to acknowledge the interaction before teardown finished")
	}

	release()
	idlePanel := renderMusicPanelMessage(music.SessionSnapshot{})
	for {
		select {
		case edit := <-panelEdits:
			if len(edit.Embeds) == 1 && edit.Embeds[0].Description == idlePanel.Embeds[0].Description {
				return
			}
		case <-time.After(backgroundWorkTestTimeout):
			t.Fatal("expected the event-driven panel refresh to render the idle panel after teardown")
		}
	}
}
