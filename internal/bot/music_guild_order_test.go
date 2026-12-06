package bot

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"poolbot/internal/music"
)

type musicGuildOrderFixture struct {
	*musicBackgroundDispatchFixture

	mu       sync.Mutex
	enqueued []string
	deleted  []string
	lookups  []string
	notices  chan discordMessageSpec

	lookupStarted chan struct{}
	releaseLookup func()
}

func newMusicGuildOrderFixture(t *testing.T) *musicGuildOrderFixture {
	t.Helper()
	f := &musicGuildOrderFixture{
		musicBackgroundDispatchFixture: newMusicBackgroundDispatchFixture(t),
		notices:                        make(chan discordMessageSpec, 4*maxMusicGuildWorkDepth),
		lookupStarted:                  make(chan struct{}),
	}
	release := make(chan struct{})
	var releaseOnce sync.Once
	var firstLookupSeen atomic.Bool
	f.releaseLookup = func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(f.releaseLookup)
	lookup := func(query string) {
		f.mu.Lock()
		f.lookups = append(f.lookups, query)
		f.mu.Unlock()
		if firstLookupSeen.CompareAndSwap(false, true) {
			close(f.lookupStarted)
			<-release
		}
	}

	b := f.bot
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		f.mu.Lock()
		f.deleted = append(f.deleted, messageID)
		f.mu.Unlock()
		return nil
	}
	session.CreateChannelMessageFn = func(_ string, spec discordMessageSpec) (*discordMessage, error) {
		f.notices <- spec
		return nil, nil
	}
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		lookup(req.Query)
		return music.Track{URL: req.Query, Title: req.Query}, nil
	}
	b.searchMusicTracksFn = func(_ context.Context, query string) ([]music.Track, error) {
		lookup(query)
		return []music.Track{{URL: musicGuildOrderTrackURL(0), Title: "result"}}, nil
	}
	b.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
		f.mu.Lock()
		f.enqueued = append(f.enqueued, track.URL)
		f.mu.Unlock()
		return nil
	}
	return f
}

func musicGuildOrderTrackURL(index int) string {
	return fmt.Sprintf("https://www.youtube.com/watch?v=track%d", index)
}

func (f *musicGuildOrderFixture) postURL(index int) {
	f.bot.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   f.channelID,
		messageID:   fmt.Sprintf("message-%d", index),
		authorID:    "user-1",
		content:     musicGuildOrderTrackURL(index),
		messageType: discordMessageTypeDefaultRaw,
	})
}

func (f *musicGuildOrderFixture) submitPanelModal(query string) {
	f.bot.handleMusicPanelModalSubmit(f.interactionHandle(), musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": query}, MessageID: f.panelID})
}

func (f *musicGuildOrderFixture) storeSearchSession() *musicPanelSearchSession {
	session := &musicPanelSearchSession{
		id:             "session-1",
		guildID:        "guild-1",
		panelMessageID: f.panelID,
		userID:         "user-1",
		keyword:        "first",
		results:        []music.Track{{URL: musicGuildOrderTrackURL(0), Title: "result"}},
		selectedIndex:  0,
		messageID:      "search-message-1",
	}
	f.bot.storeMusicPanelSearchSession(session)
	return session
}

func (f *musicGuildOrderFixture) snapshot() (enqueued, deleted, lookups []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.enqueued), slices.Clone(f.deleted), slices.Clone(f.lookups)
}

func requireMusicErrorSpec(t *testing.T, spec discordMessageSpec, wantDescription string) {
	t.Helper()
	if len(spec.Embeds) != 1 || spec.Embeds[0].Title != "❌ 오류" || spec.Embeds[0].Description != wantDescription {
		t.Fatalf("message = %+v, want error %q", spec, wantDescription)
	}
}

func TestMusicRequestsForOneGuildRunInArrivalOrder(t *testing.T) {
	postURLs := func(indexes ...int) []func(f *musicGuildOrderFixture) {
		posts := make([]func(f *musicGuildOrderFixture), 0, len(indexes))
		for _, index := range indexes {
			posts = append(posts, func(f *musicGuildOrderFixture) { f.postURL(index) })
		}
		return posts
	}
	keywordSearch := func(f *musicGuildOrderFixture) { f.submitPanelModal("lofi") }

	tests := []struct {
		name         string
		requests     []func(f *musicGuildOrderFixture)
		wantLookups  []string
		wantEnqueued []string
	}{
		{
			name:         "raw URLs posted back-to-back while the first is resolving",
			requests:     postURLs(1, 2, 3, 4),
			wantLookups:  []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(2), musicGuildOrderTrackURL(3), musicGuildOrderTrackURL(4)},
			wantEnqueued: []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(2), musicGuildOrderTrackURL(3), musicGuildOrderTrackURL(4)},
		},
		{
			name:         "raw URL posted while a keyword search is running",
			requests:     append([]func(f *musicGuildOrderFixture){keywordSearch}, postURLs(1)...),
			wantLookups:  []string{"lofi", musicGuildOrderTrackURL(1)},
			wantEnqueued: []string{musicGuildOrderTrackURL(1)},
		},
		{
			name: "panel URL modal submitted while a raw URL is resolving",
			requests: append(postURLs(1), func(f *musicGuildOrderFixture) {
				f.submitPanelModal(musicGuildOrderTrackURL(2))
			}),
			wantLookups:  []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(2)},
			wantEnqueued: []string{musicGuildOrderTrackURL(1), musicGuildOrderTrackURL(2)},
		},
		{
			name:         "keyword search submitted while a raw URL is resolving",
			requests:     append(postURLs(1), keywordSearch),
			wantLookups:  []string{musicGuildOrderTrackURL(1), "lofi"},
			wantEnqueued: []string{musicGuildOrderTrackURL(1)},
		},
		{
			name:        "keyword search submitted while another keyword search is running",
			requests:    []func(f *musicGuildOrderFixture){keywordSearch, func(f *musicGuildOrderFixture) { f.submitPanelModal("jazz") }},
			wantLookups: []string{"lofi", "jazz"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newMusicGuildOrderFixture(t)

				for _, request := range test.requests {
					request(f)
					synctest.Wait()
				}
				if _, _, lookups := f.snapshot(); len(lookups) != 1 {
					t.Fatalf("lookups while the first is blocked = %v, want only the first to have started", lookups)
				}

				f.releaseLookup()
				synctest.Wait()

				enqueued, _, lookups := f.snapshot()
				if !slices.Equal(lookups, test.wantLookups) {
					t.Fatalf("lookups = %v, want %v", lookups, test.wantLookups)
				}
				if !slices.Equal(enqueued, test.wantEnqueued) {
					t.Fatalf("enqueued = %v, want %v", enqueued, test.wantEnqueued)
				}
				select {
				case notice := <-f.notices:
					t.Fatalf("a queued request was rejected: %+v", notice)
				default:
				}
				for _, spec := range drainMusicFollowUps(f.followUps) {
					if len(spec.Embeds) == 1 && spec.Embeds[0].Title == "❌ 오류" {
						t.Fatalf("a queued request was answered with an error: %+v", spec)
					}
				}
			})
		})
	}
}

func TestMusicGuildRejectsRequestsBeyondQueueDepth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newMusicGuildOrderFixture(t)
		var wantEnqueued []string
		for index := range maxMusicGuildWorkDepth {
			f.postURL(index)
			synctest.Wait()
			wantEnqueued = append(wantEnqueued, musicGuildOrderTrackURL(index))
		}
		select {
		case notice := <-f.notices:
			t.Fatalf("a request within the queue depth was rejected: %+v", notice)
		default:
		}

		f.postURL(maxMusicGuildWorkDepth)
		synctest.Wait()

		select {
		case notice := <-f.notices:
			requireMusicErrorSpec(t, notice, musicAddTrackErrorMessage(errMusicMetadataResolutionPending))
		default:
			t.Fatal("the request beyond the queue depth was not rejected")
		}
		overflow := fmt.Sprintf("message-%d", maxMusicGuildWorkDepth)
		if _, deleted, _ := f.snapshot(); !slices.Equal(deleted, []string{overflow}) {
			t.Fatalf("deleted messages = %v, want only the rejected %s removed", deleted, overflow)
		}

		f.releaseLookup()
		synctest.Wait()

		if enqueued, _, _ := f.snapshot(); !slices.Equal(enqueued, wantEnqueued) {
			t.Fatalf("enqueued = %v, want %v", enqueued, wantEnqueued)
		}
		select {
		case extra := <-f.notices:
			t.Fatalf("unexpected extra rejection notice: %+v", extra)
		default:
		}
	})
}

func TestMusicPanelKeywordChangeKeepsResultsWhenGuildIsBusy(t *testing.T) {
	f := newMusicGuildOrderFixture(t)
	session := f.storeSearchSession()
	f.postURL(0)
	requireSignal(t, f.lookupStarted, "first metadata lookup to start")
	for index := 1; index < maxMusicGuildWorkDepth; index++ {
		f.postURL(index)
	}

	handle := f.interactionHandle()
	type response struct {
		spec         discordMessageSpec
		responseType commandInteractionResponseType
	}
	responses := make(chan response, 2)
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		responses <- response{spec: spec, responseType: responseType}
		return nil
	}
	originalDeleted := make(chan struct{}, 2)
	handle.deleteOriginalResponseFn = func() error {
		originalDeleted <- struct{}{}
		return nil
	}

	f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + session.id, Values: map[string]string{"query": "jazz"}, MessageID: session.messageID})

	select {
	case got := <-responses:
		if got.responseType != commandInteractionResponseCreateMessage {
			t.Fatalf("busy keyword change response type = %s, want a separate message", got.responseType)
		}
		requireMusicErrorSpec(t, got.spec, musicAddTrackErrorMessage(errMusicMetadataResolutionPending))
	default:
		t.Fatal("busy keyword change was not answered")
	}

	f.releaseLookup()
	waitForBackgroundWork(t, f.bot)

	if stored := f.bot.musicPanelSearchSession(session.id); stored == nil || stored.keyword != "first" || len(stored.results) != 1 {
		t.Fatalf("search session after a rejected keyword change = %+v, want the existing results kept", stored)
	}
	select {
	case <-originalDeleted:
		t.Fatal("rejected keyword change deleted the existing results message")
	default:
	}
	if _, _, lookups := f.snapshot(); slices.Contains(lookups, "jazz") {
		t.Fatalf("lookups = %v, want the rejected keyword change not to search", lookups)
	}
}

func TestMusicPanelRequestsRefusedDuringShutdownAnswerTheInteraction(t *testing.T) {
	tests := []struct {
		name   string
		invoke func(f *musicGuildOrderFixture, handle commandInteractionHandle, session *musicPanelSearchSession)
	}{
		{
			name: "panel URL modal",
			invoke: func(f *musicGuildOrderFixture, handle commandInteractionHandle, _ *musicPanelSearchSession) {
				f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": musicGuildOrderTrackURL(1)}, MessageID: f.panelID})
			},
		},
		{
			name: "panel keyword modal",
			invoke: func(f *musicGuildOrderFixture, handle commandInteractionHandle, _ *musicPanelSearchSession) {
				f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "lofi"}, MessageID: f.panelID})
			},
		},
		{
			name: "panel keyword change modal",
			invoke: func(f *musicGuildOrderFixture, handle commandInteractionHandle, session *musicPanelSearchSession) {
				f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + session.id, Values: map[string]string{"query": "jazz"}, MessageID: session.messageID})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicGuildOrderFixture(t)
			session := f.storeSearchSession()
			handle := f.interactionHandle()
			originalDeleted := make(chan struct{}, 2)
			handle.deleteOriginalResponseFn = func() error {
				originalDeleted <- struct{}{}
				return nil
			}
			f.bot.Stop()

			test.invoke(f, handle, session)

			answers := drainMusicFollowUps(f.followUps)
			if len(answers) != 1 {
				t.Fatalf("answers after a refused request = %+v, want exactly one shutdown notice", answers)
			}
			requireMusicErrorSpec(t, answers[0], musicShutdownMessage)
			enqueued, _, lookups := f.snapshot()
			if len(enqueued) != 0 || len(lookups) != 0 {
				t.Fatalf("refused request still ran: lookups=%v enqueued=%v", lookups, enqueued)
			}
			if f.bot.musicPanelSearchSession(session.id) == nil {
				t.Fatal("refused request discarded the existing search results")
			}
			select {
			case <-originalDeleted:
				t.Fatal("refused request deleted the existing results message")
			default:
			}
		})
	}
}
