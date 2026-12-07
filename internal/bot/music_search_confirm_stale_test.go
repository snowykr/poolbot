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

func TestMusicPanelKeywordChangeRestoresResultsWhenItNeverRuns(t *testing.T) {
	tests := []struct {
		name      string
		interrupt func(t *testing.T, f *musicGuildOrderFixture)
	}{
		{
			name:      "cancelled by stop",
			interrupt: func(_ *testing.T, f *musicGuildOrderFixture) { f.pressStop() },
		},
		{
			name: "refused by shutdown",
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

			if stored := f.bot.musicPanelSearchSession(session.id); stored == nil || stored.keyword != "first" {
				t.Fatalf("search session after an abandoned keyword change = %+v, want the existing results kept", stored)
			}
			if _, _, lookups := f.snapshot(); slices.Contains(lookups, "jazz") {
				t.Fatalf("lookups = %v, want the abandoned keyword change not to search", lookups)
			}
		})
	}
}
