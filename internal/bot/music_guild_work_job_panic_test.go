package bot

import (
	"context"
	"testing"

	"poolbot/internal/music"
)

func TestMusicGuildWorkPanicAnswersTheRequest(t *testing.T) {
	const (
		urlNoticeMessage   = "노래를 대기열에 추가하지 못했습니다. 잠시 후 다시 시도해 주세요."
		interactionMessage = "요청을 처리하는 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요."
	)

	tests := []struct {
		name       string
		invoke     func(f *musicGuildOrderFixture, session *musicPanelSearchSession)
		wantNotice bool
	}{
		{
			name:       "raw URL message",
			invoke:     func(f *musicGuildOrderFixture, _ *musicPanelSearchSession) { f.postURL(1) },
			wantNotice: true,
		},
		{
			name: "panel URL modal",
			invoke: func(f *musicGuildOrderFixture, _ *musicPanelSearchSession) {
				f.submitPanelModal(musicGuildOrderTrackURL(1))
			},
		},
		{
			name:   "panel keyword modal",
			invoke: func(f *musicGuildOrderFixture, _ *musicPanelSearchSession) { f.submitPanelModal("lofi") },
		},
		{
			name: "panel keyword change modal",
			invoke: func(f *musicGuildOrderFixture, session *musicPanelSearchSession) {
				f.bot.handleMusicPanelModalSubmit(f.interactionHandle(), musicPanelModalData{CustomID: musicPanelSearchModalPrefix + session.id, Values: map[string]string{"query": "jazz"}, MessageID: session.messageID})
			},
		},
		{
			name: "search confirm button",
			invoke: func(f *musicGuildOrderFixture, session *musicPanelSearchSession) {
				f.bot.handleMusicPanelComponent(f.interactionHandle(), musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicGuildOrderFixture(t)
			session := f.storeSearchSession()
			f.bot.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
				panic("resolve exploded")
			}
			f.bot.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) {
				panic("search exploded")
			}
			f.bot.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
				panic("enqueue exploded")
			}

			test.invoke(f, session)
			waitForBackgroundWork(t, f.bot)

			if test.wantNotice {
				select {
				case notice := <-f.notices:
					requireMusicErrorSpec(t, notice, urlNoticeMessage)
				default:
					t.Fatal("panicking request left its URL message unanswered")
				}
				return
			}
			answers := drainMusicFollowUps(f.followUps)
			if len(answers) == 0 {
				t.Fatal("panicking request left its interaction unanswered")
			}
			requireMusicErrorSpec(t, answers[len(answers)-1], interactionMessage)
		})
	}
}
