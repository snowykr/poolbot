package bot

import (
	"slices"
	"testing"
)

func TestMusicGuildLaneKeepsRunningAfterHandlerPanicsBeforeStartingItsJob(t *testing.T) {
	tests := []struct {
		name   string
		invoke func(f *musicGuildOrderFixture, handle commandInteractionHandle, session *musicPanelSearchSession)
	}{
		{
			name: "panel URL modal",
			invoke: func(f *musicGuildOrderFixture, handle commandInteractionHandle, _ *musicPanelSearchSession) {
				f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": musicGuildOrderTrackURL(9)}, MessageID: f.panelID})
			},
		},
		{
			name: "panel keyword change modal",
			invoke: func(f *musicGuildOrderFixture, handle commandInteractionHandle, session *musicPanelSearchSession) {
				f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + session.id, Values: map[string]string{"query": "jazz"}, MessageID: session.messageID})
			},
		},
		{
			name: "search confirm button",
			invoke: func(f *musicGuildOrderFixture, handle commandInteractionHandle, session *musicPanelSearchSession) {
				f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicGuildOrderFixture(t)
			f.releaseLookup()
			session := f.storeSearchSession()
			handle := f.interactionHandle()
			handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error {
				panic("acknowledgement failed")
			}

			func() {
				defer func() {
					if recover() == nil {
						t.Error("expected the handler to panic while acknowledging")
					}
				}()
				test.invoke(f, handle, session)
			}()
			waitForBackgroundWork(t, f.bot)

			f.postURL(1)
			waitForBackgroundWork(t, f.bot)

			if enqueued, _, _ := f.snapshot(); !slices.Equal(enqueued, []string{musicGuildOrderTrackURL(1)}) {
				t.Fatalf("enqueued after a panicking handler = %v, want the next request to run", enqueued)
			}
		})
	}
}
