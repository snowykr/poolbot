package bot

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"poolbot/internal/music"
)

func TestMusicPanelActiveSearchCancellationRejectsLateProviderResults(t *testing.T) {
	paths := []struct {
		name              string
		keywordChange     bool
		deleteOriginal    bool
		lifecycleShutdown bool
	}{
		{name: "initial search"},
		{name: "keyword change updates original", keywordChange: true},
		{name: "keyword change replaces original", keywordChange: true, deleteOriginal: true},
		{name: "initial search shutdown", lifecycleShutdown: true},
		{name: "keyword change updates original shutdown", keywordChange: true, lifecycleShutdown: true},
		{name: "keyword change replaces original shutdown", keywordChange: true, deleteOriginal: true, lifecycleShutdown: true},
	}
	for _, path := range paths {
		for _, outcome := range []string{"success", "error", "panic"} {
			t.Run(path.name+"/"+outcome, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newMusicGuildOrderFixture(t)
					handle := f.interactionHandle()
					updates := make(chan discordMessageSpec, 8)
					handle.updateOriginalResponseFn = func(spec discordMessageSpec) (*discordMessage, error) {
						updates <- spec
						return &discordMessage{ID: "search-message-1"}, nil
					}
					if path.deleteOriginal {
						handle.deleteOriginalResponseFn = func() error { return nil }
					}
					var acknowledgements []commandInteractionResponseType
					handle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
						acknowledgements = append(acknowledgements, responseType)
						return nil
					}
					providerContexts := make(chan context.Context, 1)
					lateReturn, release := musicCapacityBarrier(t)
					f.bot.searchMusicTracksFn = func(ctx context.Context, query string) ([]music.Track, error) {
						if query != "jazz" {
							t.Errorf("search query = %q, want jazz", query)
						}
						providerContexts <- ctx
						<-ctx.Done()
						<-lateReturn
						switch outcome {
						case "error":
							return nil, ctx.Err()
						case "panic":
							panic("search failed after cancellation")
						default:
							return []music.Track{{URL: musicGuildOrderTrackURL(1), Title: "late result"}}, nil
						}
					}
					data := musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "jazz"}, MessageID: f.panelID}
					var oldSession *musicPanelSearchSession
					wantAck := commandInteractionResponseDeferredMessage
					if path.keywordChange {
						oldSession = f.storeSearchSession()
						data.CustomID = musicPanelSearchModalPrefix + oldSession.id
						data.MessageID = oldSession.messageID
						wantAck = commandInteractionResponseDeferredUpdateMessage
					}

					f.bot.handleMusicPanelModalSubmit(handle, data)
					synctest.Wait()
					var providerCtx context.Context
					select {
					case providerCtx = <-providerContexts:
					default:
						t.Fatal("search did not become active")
					}
					if _, ok := providerCtx.Deadline(); !ok {
						t.Fatal("provider context has no metadata timeout")
					}
					if providerCtx.Err() != nil {
						t.Fatalf("provider context before Stop = %v", providerCtx.Err())
					}
					requireMusicCapacity(t, f.bot, 1, 1, 1)
					if !slices.Equal(acknowledgements, []commandInteractionResponseType{wantAck}) {
						t.Fatalf("search acknowledgements = %v, want [%s]", acknowledgements, wantAck)
					}

					wantMessage := musicStoppedRequestTestMessage
					if path.lifecycleShutdown {
						wantMessage = musicShutdownMessage
						f.bot.lifecycleCancel()
					} else {
						stopResponses := f.pressStop()
						if !slices.Equal(stopResponses, []commandInteractionResponseType{commandInteractionResponseDeferredUpdateMessage}) {
							t.Fatalf("Stop responses = %v, want one deferred update", stopResponses)
						}
						if f.bot.musicCommandContext().Err() != nil {
							t.Fatal("Stop cancelled the bot lifecycle instead of the search request")
						}
					}
					synctest.Wait()
					if providerCtx.Err() != context.Canceled || musicRequestStopped(providerCtx) == path.lifecycleShutdown {
						t.Fatalf("provider context after cancellation = %v, cause %v", providerCtx.Err(), context.Cause(providerCtx))
					}
					release()
					synctest.Wait()

					followUps := drainMusicFollowUps(f.followUps)
					originalUpdates := drainMusicFollowUps(updates)
					answers := append(slices.Clone(followUps), originalUpdates...)
					if got := countMusicErrorSpecs(answers, wantMessage); got != 1 {
						t.Fatalf("cancellation answers = %d, want exactly one: %+v", got, answers)
					}
					loadingTitle := renderMusicPanelSearchLoadingMessage("jazz").Embeds[0].Title
					for _, spec := range answers {
						if len(spec.Embeds) != 1 || len(spec.Components) != 0 {
							t.Fatalf("late usable search response after Stop: %+v", spec)
						}
						if spec.Embeds[0].Title != loadingTitle && spec.Embeds[0].Description != wantMessage {
							t.Fatalf("unexpected final search response after Stop: %+v", spec)
						}
					}
					if path.keywordChange && !path.deleteOriginal {
						if countMusicErrorSpecs(originalUpdates, wantMessage) != 1 || len(followUps) != 0 {
							t.Fatalf("original response cancellation used a followup: updates=%+v followups=%+v", originalUpdates, followUps)
						}
					}
					f.bot.musicPanelSearchSessionsMux.Lock()
					storedSessions := len(f.bot.musicPanelSearchSessions)
					f.bot.musicPanelSearchSessionsMux.Unlock()
					if storedSessions != 0 {
						t.Fatalf("stored search sessions after Stop = %d, want none", storedSessions)
					}
					if oldSession != nil {
						var staleResponses []discordMessageSpec
						handle.respondMessageSpecFn = func(spec discordMessageSpec, _ commandInteractionResponseType) error {
							staleResponses = append(staleResponses, spec)
							return nil
						}
						f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + oldSession.id, MessageID: oldSession.messageID})
						if len(staleResponses) != 1 || len(staleResponses[0].Embeds) != 1 || staleResponses[0].Embeds[0].Description != renderMusicPanelSearchStaleMessage().Embeds[0].Description {
							t.Fatalf("confirmation of replaced session = %+v, want stale response", staleResponses)
						}
					}
					if enqueued, _, _ := f.snapshot(); len(enqueued) != 0 {
						t.Fatalf("tracks enqueued by stopped search = %v", enqueued)
					}
					requireMusicCapacity(t, f.bot, 0, 0, 0)
					if !path.lifecycleShutdown {
						requireMusicCapacityRecovered(t, f.bot)
					}
				})
			})
		}
	}
}

func TestMusicPanelSearchWithoutStopKeepsUsableResults(t *testing.T) {
	for _, keywordChange := range []bool{false, true} {
		name := "initial search"
		if keywordChange {
			name = "keyword change"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newMusicGuildOrderFixture(t)
				f.releaseLookup()
				data := musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "jazz"}, MessageID: f.panelID}
				if keywordChange {
					oldSession := f.storeSearchSession()
					data.CustomID = musicPanelSearchModalPrefix + oldSession.id
					data.MessageID = oldSession.messageID
				}
				f.bot.handleMusicPanelModalSubmit(f.interactionHandle(), data)
				synctest.Wait()
				answers := drainMusicFollowUps(f.followUps)
				if len(answers) == 0 {
					t.Fatal("successful search sent no results")
				}
				final := answers[len(answers)-1]
				if len(final.Components) != 2 || final.Components[0].StringSelect == nil {
					t.Fatalf("successful search has no selection: %+v", final)
				}
				id := musicPanelSearchSessionID(final.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)
				session := f.bot.musicPanelSearchSession(id)
				if session == nil || session.keyword != "jazz" || len(session.results) != 1 {
					t.Fatalf("successful search session = %+v", session)
				}
				f.bot.handleMusicPanelComponent(f.interactionHandle(), musicPanelComponentData{CustomID: musicPanelSearchSelectPrefix + id, MessageID: session.messageID, Values: []string{"0"}})
				f.confirmSearchSelection(f.bot.musicPanelSearchSession(id))
				synctest.Wait()
				if enqueued, _, _ := f.snapshot(); !slices.Equal(enqueued, []string{musicGuildOrderTrackURL(0)}) {
					t.Fatalf("confirmed search tracks = %v, want the selected result", enqueued)
				}
				requireMusicCapacity(t, f.bot, 0, 0, 0)
			})
		})
	}
}
