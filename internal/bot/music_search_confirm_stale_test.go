package bot

import (
	"slices"
	"testing"
)

func (f *musicGuildOrderFixture) submitKeywordChange(session *musicPanelSearchSession, query string) {
	f.bot.handleMusicPanelModalSubmit(f.interactionHandle(), musicPanelModalData{CustomID: musicPanelSearchModalPrefix + session.id, Values: map[string]string{"query": query}, MessageID: session.messageID})
}

func TestMusicPanelSearchConfirmBehindKeywordChangeGetsStaleReply(t *testing.T) {
	f := newMusicGuildOrderFixture(t)
	session := f.storeSearchSession()
	f.postURL(1)
	requireSignal(t, f.lookupStarted, "first metadata lookup to start")
	f.submitKeywordChange(session, "jazz")

	handle := f.interactionHandle()
	type response struct {
		spec         discordMessageSpec
		responseType commandInteractionResponseType
	}
	var responses []response
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		responses = append(responses, response{spec: spec, responseType: responseType})
		return nil
	}
	f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})

	f.releaseLookup()
	waitForBackgroundWork(t, f.bot)

	if enqueued, _, _ := f.snapshot(); !slices.Equal(enqueued, []string{musicGuildOrderTrackURL(1)}) {
		t.Fatalf("enqueued = %v, want the outdated search selection not to be queued", enqueued)
	}
	stale := renderMusicPanelSearchStaleMessage()
	if len(responses) != 1 || responses[0].responseType != commandInteractionResponseUpdateMessage {
		t.Fatalf("confirm responses = %+v, want one stale update", responses)
	}
	requireMusicErrorSpec(t, responses[0].spec, stale.Embeds[0].Description)
}

func TestMusicPanelSearchConfirmQueuedBeforePanelReplacementGetsStaleReply(t *testing.T) {
	f := newMusicGuildOrderFixture(t)
	session := f.storeSearchSession()
	f.postURL(1)
	requireSignal(t, f.lookupStarted, "first metadata lookup to block the guild lane")

	handle := f.interactionHandle()
	var responses []discordMessageSpec
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseUpdateMessage {
			t.Errorf("confirm response type = %s, want update message", responseType)
		}
		responses = append(responses, spec)
		return nil
	}
	f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})

	if len(responses) != 1 || len(responses[0].Embeds) != 1 || responses[0].Embeds[0].Title != "🎵 대기열 등록 중" {
		t.Fatalf("confirm responses = %+v, want one loading acknowledgement", responses)
	}
	if stored := f.bot.musicPanelSearchSession(session.id); stored != nil {
		t.Fatalf("search session after confirm admission = %+v, want it consumed", stored)
	}
	if early := drainMusicFollowUps(f.followUps); len(early) != 0 {
		t.Fatalf("confirm completed while the guild lane was blocked: %+v", early)
	}

	f.panelID = "replacement-panel"
	f.releaseLookup()
	waitForBackgroundWork(t, f.bot)

	if enqueued, _, _ := f.snapshot(); !slices.Equal(enqueued, []string{musicGuildOrderTrackURL(1)}) {
		t.Fatalf("enqueued = %v, want only the earlier URL and no stale search selection", enqueued)
	}
	results := drainMusicFollowUps(f.followUps)
	if len(results) != 1 {
		t.Fatalf("confirm results = %+v, want one stale update", results)
	}
	requireMusicErrorSpec(t, results[0], renderMusicPanelSearchStaleMessage().Embeds[0].Description)
	if len(results[0].Components) != 0 {
		t.Fatalf("stale result components = %+v, want no search controls", results[0].Components)
	}
}

func TestMusicPanelKeywordChangeRestoresResultsWhenItNeverRuns(t *testing.T) {
	tests := []struct {
		name         string
		interrupt    func(t *testing.T, f *musicGuildOrderFixture)
		wantRestored bool
		wantMessage  string
	}{
		{
			name:        "cancelled by stop",
			interrupt:   func(_ *testing.T, f *musicGuildOrderFixture) { f.pressStop() },
			wantMessage: musicStoppedRequestTestMessage,
		},
		{
			name:         "refused by shutdown",
			wantRestored: true,
			wantMessage:  musicShutdownMessage,
			interrupt: func(t *testing.T, f *musicGuildOrderFixture) {
				stopped := make(chan struct{})
				go func() {
					defer close(stopped)
					f.bot.Stop()
				}()
				<-f.bot.backgroundContext().Done()
				f.releaseLookup()
				requireSignal(t, stopped, "Stop to return")
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicGuildOrderFixture(t)
			session := f.storeSearchSession()
			f.postURL(1)
			requireSignal(t, f.lookupStarted, "first metadata lookup to start")
			f.submitKeywordChange(session, "jazz")

			test.interrupt(t, f)
			f.releaseLookup()
			waitForBackgroundWork(t, f.bot)

			stored := f.bot.musicPanelSearchSession(session.id)
			if test.wantRestored {
				if stored == nil || stored.keyword != "first" {
					t.Fatalf("search session after a refused keyword change = %+v, want the existing results kept", stored)
				}
			} else if stored != nil {
				t.Fatalf("search session after Stop = %+v, want no restored results", stored)
			}
			answers := drainMusicFollowUps(f.followUps)
			if len(answers) != 1 {
				t.Fatalf("abandoned keyword change answers = %+v, want exactly one", answers)
			}
			requireMusicErrorSpec(t, answers[0], test.wantMessage)
			if len(answers[0].Components) != 0 {
				t.Fatalf("abandoned keyword change controls = %+v, want none", answers[0].Components)
			}
			if _, _, lookups := f.snapshot(); slices.Contains(lookups, "jazz") {
				t.Fatalf("lookups = %v, want the abandoned keyword change not to search", lookups)
			}
		})
	}
}
