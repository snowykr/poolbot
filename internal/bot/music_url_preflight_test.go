package bot

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestMusicURLPreflightAuthorizationSettlesDecisionAndOwnsEffects(t *testing.T) {
	channelID, otherChannelID := "channel-1", "other-channel"
	matched := &models.MusicChannel{ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}
	lookupErr := errors.New("config lookup failed")
	for _, test := range []struct {
		name       string
		config     *models.MusicChannel
		err        error
		authorized bool
	}{
		{name: "matched", config: matched, authorized: true},
		{name: "mismatch", config: &models.MusicChannel{ChannelID: &otherChannelID, ConfigGeneration: 1, Enabled: true}},
		{name: "disabled", config: &models.MusicChannel{ChannelID: &channelID}},
		{name: "unconfigured channel", config: &models.MusicChannel{Enabled: true}},
		{name: "nil"},
		{name: "lookup error", err: lookupErr},
		{name: "lookup error discards config", config: matched, err: lookupErr},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
				var lookups, voiceChecks, resolutions, deletions, notices int
				completions := make(chan struct {
					config   *models.MusicChannel
					nonMusic bool
				}, 2)
				b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
					lookups++
					return test.config, test.err
				}
				b.currentMusicUserVoiceChannelIDFn = func(string, string) string {
					voiceChecks++
					if lookups != 1 {
						t.Errorf("config lookups before voice check = %d, want one routing decision", lookups)
					}
					return "voice-1"
				}
				b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
					resolutions++
					return music.Track{}, errors.New("metadata failed")
				}
				b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error { return nil }
				session := testRuntimeSession(b.runtime)
				session.ChannelMessageDeleteFn = func(string, string) error { deletions++; return nil }
				session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
					t.Error("URL preflight unexpectedly created an unguarded channel message")
					return nil, nil
				}
				noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(string, discordMessageSpec) (*discordMessage, error) {
					notices++
					return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
				})
				admission := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
					guildID: "guild-1", channelID: channelID, messageID: "message-1", authorID: "user-1",
					content: "https://youtu.be/track", messageType: discordMessageTypeDefaultRaw,
				}, func(config *models.MusicChannel, nonMusic bool) {
					completions <- struct {
						config   *models.MusicChannel
						nonMusic bool
					}{config: config, nonMusic: nonMusic}
				})
				if admission != musicURLIngressScheduled {
					t.Fatalf("admission = %v, want scheduled", admission)
				}
				synctest.Wait()
				wantLookups := 1
				if test.authorized {
					wantLookups++ // failure notice revalidates the destination after history
				}
				if lookups != wantLookups {
					t.Fatalf("config lookups = %d, want %d", lookups, wantLookups)
				}
				if got := len(completions); got != 1 {
					t.Fatalf("preflight completions = %d, want exactly one", got)
				}
				completion := <-completions
				if completion.nonMusic != !test.authorized {
					t.Fatalf("preflight nonMusic = %v, want %v", completion.nonMusic, !test.authorized)
				}
				if test.authorized {
					if voiceChecks != 1 || resolutions != 1 || deletions != 1 || notices != 1 {
						t.Fatalf("authorized effects = voice:%d metadata:%d delete:%d notice:%d, want 1/1/1/1", voiceChecks, resolutions, deletions, notices)
					}
					requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
				} else {
					wantConfig := test.config
					if test.err != nil {
						wantConfig = nil
					}
					if completion.config != wantConfig {
						t.Fatalf("nonmusic completion config = %p, want observed config %p", completion.config, wantConfig)
					}
					if voiceChecks != 0 || resolutions != 0 || deletions != 0 || notices != 0 || len(noticeFixture.expiries) != 0 {
						t.Fatalf("unauthorized effects = voice:%d metadata:%d delete:%d notice:%d expiry:%d, want none", voiceChecks, resolutions, deletions, notices, len(noticeFixture.expiries))
					}
				}
				requireMusicCapacity(t, b, 0, 0, 0)
			})
		})
	}
}

func TestMusicURLPreflightCancellationDuringLookupLeavesMessageUntouched(t *testing.T) {
	for _, cancellation := range []string{"stop", "shutdown"} {
		for _, matched := range []bool{false, true} {
			name := cancellation + "/mismatch"
			if matched {
				name = cancellation + "/matched"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					blocked, release := musicCapacityBarrier(t)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					b := &Bot{lifecycleCtx: ctx, runtime: newDiscordRuntime(&discordSession{})}
					var lookups, voiceChecks, resolutions, deletions, notices int
					completions := make(chan bool, 2)
					b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
						lookups++
						<-blocked
						channelID := "other-channel"
						if matched {
							channelID = "channel-1"
						}
						return &models.MusicChannel{ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
					}
					b.currentMusicUserVoiceChannelIDFn = func(string, string) string { voiceChecks++; return "voice-1" }
					b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
						resolutions++
						return music.Track{}, nil
					}
					session := testRuntimeSession(b.runtime)
					session.ChannelMessageDeleteFn = func(string, string) error { deletions++; return nil }
					session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
						t.Error("cancelled URL preflight unexpectedly created an unguarded channel message")
						return nil, nil
					}
					noticeFixture := installMusicURLNoticeTestRuntime(t, b, "channel-1", func(string, discordMessageSpec) (*discordMessage, error) {
						notices++
						return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
					})
					admission := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
						guildID: "guild-1", channelID: "channel-1", messageID: "message-1", authorID: "user-1",
						content: "https://youtu.be/track", messageType: discordMessageTypeDefaultRaw,
					}, func(_ *models.MusicChannel, nonMusic bool) { completions <- nonMusic })
					if admission != musicURLIngressScheduled {
						t.Fatalf("admission = %v, want scheduled", admission)
					}
					synctest.Wait()
					if lookups != 1 {
						t.Fatalf("blocked config lookups = %d, want 1", lookups)
					}
					if cancellation == "stop" {
						if !b.cancelMusicGuildWorkForStop("guild-1") {
							t.Fatal("stop did not find admitted preflight")
						}
					} else {
						cancel()
					}
					synctest.Wait()
					if got := len(completions); got != 1 {
						t.Fatalf("cancelled preflight completions = %d, want exactly one", got)
					}
					if nonMusic := <-completions; nonMusic {
						t.Fatal("cancelled preflight completed as nonmusic, want skipped routing")
					}
					release()
					synctest.Wait()
					if got := len(completions); got != 0 {
						t.Fatalf("late config lookup repeated cancellation completion %d times", got)
					}
					if voiceChecks != 0 || resolutions != 0 || deletions != 0 || notices != 0 || len(noticeFixture.expiries) != 0 {
						t.Fatalf("cancelled preflight effects = voice:%d metadata:%d delete:%d notice:%d expiry:%d, want none", voiceChecks, resolutions, deletions, notices, len(noticeFixture.expiries))
					}
					requireMusicCapacity(t, b, 0, 0, 0)
				})
			})
		}
	}
}
