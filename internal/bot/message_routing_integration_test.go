package bot

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

type messageRoutingIntegrationFixture struct {
	bot       *Bot
	jobs      []string
	activity  []string
	metadata  int
	deletions int
	notices   int
}

func newMessageRoutingIntegrationFixture(t *testing.T) *messageRoutingIntegrationFixture {
	t.Helper()
	b, session := newTTSIngressTestBot(t)
	f := &messageRoutingIntegrationFixture{bot: b}
	t.Cleanup(b.lifecycleCancel)
	channelID, selectedBot := "tts-text", "poolbot"
	b.getChannelConfigFn = func(_ string, channel string) (*models.Channel, error) {
		f.activity = append(f.activity, channel)
		return nil, nil
	}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBot, Enabled: true}, nil
	}
	b.getTTSUserVoiceFn = func(string, string) (*models.TTSUserVoice, error) { return nil, nil }
	b.getCachedChannelFn = func(id string) (*discordChannel, error) {
		kind := discordChannelTypeGuildText
		if id == "voice-1" {
			kind = discordChannelTypeGuildVoice
		}
		return &discordChannel{ID: id, GuildID: "guild-1", Type: kind}, nil
	}
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		f.jobs = append(f.jobs, job.MessageID)
		return nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Error("metadata failure must not enqueue music")
		return errors.New("unexpected music enqueue")
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		f.metadata++
		return music.Track{}, errors.New("metadata unavailable")
	}
	session.ChannelMessageDeleteFn = func(string, string) error { f.deletions++; return nil }
	installMusicURLNoticeTestRuntime(t, b, channelID, func(string, discordMessageSpec) (*discordMessage, error) {
		f.notices++
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})
	return f
}

func (f *messageRoutingIntegrationFixture) post(id, content string) {
	f.bot.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID: id, GuildID: "guild-1", ChannelID: "tts-text", Content: content,
		Author: &discordUser{ID: "user-1", Username: "author"}, Type: discordMessageTypeDefaultRaw,
	}})
}

func (f *messageRoutingIntegrationFixture) requireUntouched(t *testing.T) {
	t.Helper()
	if f.metadata != 0 || f.deletions != 0 || f.notices != 0 {
		t.Fatalf("unauthorized effects: metadata=%d deletions=%d notices=%d", f.metadata, f.deletions, f.notices)
	}
}

func TestMessageRoutingIntegrationOverlappingCandidatesPreserveSourceOrder(t *testing.T) {
	for _, blocker := range []string{"music lane", "config lookup", "config error"} {
		t.Run(blocker, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newMessageRoutingIntegrationFixture(t)
				blocked, release := musicCapacityBarrier(t)
				var lookups atomic.Int32
				f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
					count := lookups.Add(1)
					if blocker != "music lane" && count == 1 {
						<-blocked
					}
					if blocker == "config error" {
						return nil, errors.New("lookup failed")
					}
					return nil, nil
				}
				if blocker == "music lane" {
					slot, ok := f.bot.reserveMusicGuildWork("guild-1")
					if !ok {
						t.Fatal("could not reserve blocking music job")
					}
					slot.start(musicGuildWork{run: func(context.Context) { <-blocked }})
					synctest.Wait()
				}
				f.post("url-1", "https://youtu.be/first")
				synctest.Wait()
				f.post("text-2", "second")
				f.post("url-3", "https://youtu.be/third")
				f.post("text-4", "fourth")
				synctest.Wait()
				if len(f.jobs) != 0 || len(f.activity) != 4 {
					t.Fatalf("blocked route: TTS=%v activity=%v, want no TTS and all activity handled", f.jobs, f.activity)
				}
				release()
				synctest.Wait()
				if want := []string{"url-1", "text-2", "url-3", "text-4"}; !slices.Equal(f.jobs, want) {
					t.Fatalf("TTS admissions=%v, want source order %v", f.jobs, want)
				}
				f.requireUntouched(t)
			})
		})
	}
}

func TestMessageRoutingIntegrationConsumedURLReleasesBeforeMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newMessageRoutingIntegrationFixture(t)
		channelID := "tts-text"
		f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			return &models.MusicChannel{ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
		}
		blocked, release := musicCapacityBarrier(t)
		f.bot.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
			f.metadata++
			<-blocked
			return music.Track{}, errors.New("metadata unavailable")
		}
		f.post("url-1", "https://youtu.be/first")
		synctest.Wait()
		f.post("text-2", "second")
		synctest.Wait()
		if !slices.Equal(f.jobs, []string{"text-2"}) || f.metadata != 1 || f.deletions != 0 {
			t.Fatalf("blocked metadata: TTS=%v metadata=%d deletions=%d, want ordinary TTS before consumption finishes", f.jobs, f.metadata, f.deletions)
		}
		release()
		synctest.Wait()
		if f.deletions != 1 || f.notices != 1 {
			t.Fatalf("authorized effects: deletions=%d notices=%d, want 1/1", f.deletions, f.notices)
		}
	})
}

func TestMessageRoutingIntegrationCancellationSettlesBeforeUncooperativeWorkReturns(t *testing.T) {
	for _, blocker := range []string{"music lane", "config lookup"} {
		for _, cancellation := range []string{"guild stop", "process shutdown"} {
			t.Run(blocker+"/"+cancellation, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newMessageRoutingIntegrationFixture(t)
					blocked, release := musicCapacityBarrier(t)
					var lookups atomic.Int32
					f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
						count := lookups.Add(1)
						if blocker == "config lookup" && count == 1 {
							<-blocked
							// Late authorization must not revive a canceled URL.
							channelID := "tts-text"
							return &models.MusicChannel{ChannelID: &channelID, Enabled: true, ConfigGeneration: 1}, nil
						}
						return nil, nil
					}
					if blocker == "music lane" {
						slot, ok := f.bot.reserveMusicGuildWork("guild-1")
						if !ok {
							t.Fatal("could not reserve blocking music job")
						}
						slot.start(musicGuildWork{run: func(context.Context) { <-blocked }})
						synctest.Wait()
					}
					f.post("url-1", "https://youtu.be/first")
					synctest.Wait()
					f.post("text-2", "second")
					synctest.Wait()
					if cancellation == "guild stop" {
						if !f.bot.cancelMusicGuildWorkForStop("guild-1") {
							t.Fatal("stop did not find pending URL")
						}
					} else {
						f.bot.lifecycleCancel()
					}
					synctest.Wait()
					var want []string
					if cancellation == "guild stop" {
						want = []string{"text-2"}
					}
					if !slices.Equal(f.jobs, want) {
						t.Fatalf("TTS before blocked provider returns=%v, want %v", f.jobs, want)
					}
					f.requireUntouched(t)
					release()
					synctest.Wait()
					if !slices.Equal(f.jobs, want) {
						t.Fatalf("late config changed TTS=%v, want %v", f.jobs, want)
					}
					f.requireUntouched(t)
				})
			})
		}
	}
}

func TestMessageRoutingIntegrationPreauthorizationPanicSkipsWithoutReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newMessageRoutingIntegrationFixture(t)
		var lookups atomic.Int32
		f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			count := lookups.Add(1)
			if count == 1 {
				panic("config panic")
			}
			return nil, nil
		}
		f.post("url-1", "https://youtu.be/first")
		f.post("text-2", "second")
		synctest.Wait()
		if !slices.Equal(f.jobs, []string{"text-2"}) {
			t.Fatalf("TTS after panic=%v, want later ordinary only", f.jobs)
		}
		f.requireUntouched(t)
	})
}

func TestMessageRoutingIntegrationOverloadRejectsNewWithoutMusicEffects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newMessageRoutingIntegrationFixture(t)
		f.bot.config.TTSQueueCapacityPerGuild = 2
		blocked, release := musicCapacityBarrier(t)
		var lookups atomic.Int32
		f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			count := lookups.Add(1)
			if count == 1 {
				<-blocked
			}
			return nil, nil
		}
		f.post("url-1", "https://youtu.be/first")
		synctest.Wait()
		f.post("text-2", "second")
		f.post("url-rejected", "https://youtu.be/rejected")
		f.post("text-rejected", "rejected")
		synctest.Wait()
		if lookups.Load() != 1 || len(f.jobs) != 0 || len(f.activity) != 4 {
			t.Fatalf("overloaded route: lookups=%d TTS=%v activity=%v", lookups.Load(), f.jobs, f.activity)
		}
		requireMusicCapacity(t, f.bot, 1, 1, 1)
		f.requireUntouched(t)
		release()
		synctest.Wait()
		if !slices.Equal(f.jobs, []string{"url-1", "text-2"}) || lookups.Load() != 2 {
			t.Fatalf("retained routing: TTS=%v config lookups=%d, want only older URL and text", f.jobs, lookups.Load())
		}
		f.requireUntouched(t)
	})
}
