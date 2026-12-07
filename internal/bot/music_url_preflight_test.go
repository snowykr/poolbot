package bot

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestMusicURLPreflightAuthorizationOwnsContinuationAndEffects(t *testing.T) {
	channelID, otherChannelID := "channel-1", "other-channel"
	matched := &models.MusicChannel{ChannelID: &channelID, Enabled: true}
	lookupErr := errors.New("config lookup failed")
	for _, test := range []struct {
		name       string
		config     *models.MusicChannel
		err        error
		authorized bool
	}{
		{name: "matched", config: matched, authorized: true},
		{name: "mismatch", config: &models.MusicChannel{ChannelID: &otherChannelID, Enabled: true}},
		{name: "disabled", config: &models.MusicChannel{ChannelID: &channelID}},
		{name: "unconfigured channel", config: &models.MusicChannel{Enabled: true}},
		{name: "nil"},
		{name: "lookup error", err: lookupErr},
		{name: "lookup error discards config", config: matched, err: lookupErr},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
				var lookups, continuations, voiceChecks, resolutions, deletions, notices int
				var observed *models.MusicChannel
				b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
					lookups++
					return test.config, test.err
				}
				b.currentMusicUserVoiceChannelIDFn = func(string, string) string {
					voiceChecks++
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
					notices++
					return nil, nil
				}
				admission := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
					guildID: "guild-1", channelID: channelID, messageID: "message-1", authorID: "user-1",
					content: "https://youtu.be/track", messageType: discordMessageTypeDefaultRaw,
				}, func(config *models.MusicChannel) {
					continuations++
					observed = config
				})
				if admission != musicURLIngressScheduled {
					t.Fatalf("admission = %v, want scheduled", admission)
				}
				synctest.Wait()
				if lookups != 1 {
					t.Fatalf("config lookups = %d, want 1", lookups)
				}
				if test.authorized {
					if continuations != 0 || voiceChecks != 1 || resolutions != 1 || deletions != 1 || notices != 1 {
						t.Fatalf("authorized effects = continuation:%d voice:%d metadata:%d delete:%d notice:%d, want 0/1/1/1/1", continuations, voiceChecks, resolutions, deletions, notices)
					}
				} else {
					wantConfig := test.config
					if test.err != nil {
						wantConfig = nil
					}
					if continuations != 1 || observed != wantConfig {
						t.Fatalf("continuation = calls:%d config:%p, want 1/%p", continuations, observed, wantConfig)
					}
					if voiceChecks != 0 || resolutions != 0 || deletions != 0 || notices != 0 {
						t.Fatalf("unauthorized effects = voice:%d metadata:%d delete:%d notice:%d, want none", voiceChecks, resolutions, deletions, notices)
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
					var lookups, continuations, voiceChecks, resolutions, deletions, notices int
					b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
						lookups++
						<-blocked
						channelID := "other-channel"
						if matched {
							channelID = "channel-1"
						}
						return &models.MusicChannel{ChannelID: &channelID, Enabled: true}, nil
					}
					b.currentMusicUserVoiceChannelIDFn = func(string, string) string { voiceChecks++; return "voice-1" }
					b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
						resolutions++
						return music.Track{}, nil
					}
					session := testRuntimeSession(b.runtime)
					session.ChannelMessageDeleteFn = func(string, string) error { deletions++; return nil }
					session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
						notices++
						return nil, nil
					}
					admission := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
						guildID: "guild-1", channelID: "channel-1", messageID: "message-1", authorID: "user-1",
						content: "https://youtu.be/track", messageType: discordMessageTypeDefaultRaw,
					}, func(*models.MusicChannel) { continuations++ })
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
					release()
					synctest.Wait()
					if continuations != 0 || voiceChecks != 0 || resolutions != 0 || deletions != 0 || notices != 0 {
						t.Fatalf("cancelled preflight effects = continuation:%d voice:%d metadata:%d delete:%d notice:%d, want none", continuations, voiceChecks, resolutions, deletions, notices)
					}
					requireMusicCapacity(t, b, 0, 0, 0)
				})
			})
		}
	}
}
