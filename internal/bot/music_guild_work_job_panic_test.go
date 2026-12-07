package bot

import (
	"context"
	"sync/atomic"
	"testing"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestMusicGuildWorkQueuedURLPanicBeforeAuthorizationLeavesMessageUntouched(t *testing.T) {
	tests := []struct {
		name              string
		panicInConfig     bool
		wantContinuations int32
	}{
		{name: "config lookup panic", panicInConfig: true},
		{name: "ordinary continuation panic", wantContinuations: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicBackgroundDispatchFixture(t)
			var configLookups, continuations, voiceLookups, metadataLookups, deletes, notices atomic.Int32
			f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
				configLookups.Add(1)
				if test.panicInConfig {
					panic("config exploded")
				}
				return nil, nil
			}
			f.bot.currentMusicUserVoiceChannelIDFn = func(string, string) string {
				voiceLookups.Add(1)
				return "voice-1"
			}
			f.bot.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
				metadataLookups.Add(1)
				return music.Track{}, nil
			}
			session := testRuntimeSession(f.bot.runtime)
			session.ChannelMessageDeleteFn = func(string, string) error {
				deletes.Add(1)
				return nil
			}
			session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
				notices.Add(1)
				return nil, nil
			}

			first := reserveMusicCapacitySlot(t, f.bot, "guild-1")
			defer first.cancelUnlessStarted()
			admission := f.bot.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
				guildID:     "guild-1",
				channelID:   f.channelID,
				messageID:   "message-1",
				authorID:    "user-1",
				content:     musicGuildOrderTrackURL(1),
				messageType: discordMessageTypeDefaultRaw,
			}, func(config *models.MusicChannel) {
				continuations.Add(1)
				if config != nil {
					t.Error("ordinary continuation received a config not returned by lookup")
				}
				panic("ordinary route exploded")
			})
			if admission != musicURLIngressScheduled {
				t.Fatalf("queued URL admission = %v, want scheduled", admission)
			}
			if configLookups.Load() != 0 || continuations.Load() != 0 || voiceLookups.Load() != 0 || metadataLookups.Load() != 0 || deletes.Load() != 0 || notices.Load() != 0 {
				t.Fatal("queued URL ran routing or music effects before its reserved predecessor started")
			}

			first.start(musicGuildWork{run: func(context.Context) {}})
			waitForBackgroundWork(t, f.bot)

			if got := configLookups.Load(); got != 1 {
				t.Fatalf("config lookups = %d, want one", got)
			}
			if got := continuations.Load(); got != test.wantContinuations {
				t.Fatalf("ordinary continuations = %d, want %d with no retry after panic", got, test.wantContinuations)
			}
			if voiceLookups.Load() != 0 || metadataLookups.Load() != 0 || len(f.enqueued) != 0 {
				t.Fatal("unauthorized URL reached music voice, metadata, or enqueue work")
			}
			if deletes.Load() != 0 || notices.Load() != 0 {
				t.Fatalf("unauthorized panicking URL deletes/notices = %d/%d, want 0/0", deletes.Load(), notices.Load())
			}
			requireMusicCapacity(t, f.bot, 0, 0, 0)
		})
	}
}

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
			name:       "raw URL after authorization",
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
				notices := drainMusicFollowUps(f.notices)
				if len(notices) != 1 {
					t.Fatalf("authorized panicking URL notices = %d, want exactly one", len(notices))
				}
				requireMusicErrorSpec(t, notices[0], urlNoticeMessage)
				_, deleted, _ := f.snapshot()
				if len(deleted) != 1 || deleted[0] != "message-1" {
					t.Fatalf("authorized panicking URL deletes = %v, want [message-1]", deleted)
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
