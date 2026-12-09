package bot

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"

	"poolbot/internal/database"
	"poolbot/internal/models"
	"poolbot/internal/music"
)

func installMusicURLNoticeTestRuntime(t *testing.T, b *Bot, channelID string, create func(string, discordMessageSpec) (*discordMessage, error)) *panelFailureNoticeFixture {
	t.Helper()
	f := &panelFailureNoticeFixture{
		musicGuildOrderFixture: &musicGuildOrderFixture{musicBackgroundDispatchFixture: &musicBackgroundDispatchFixture{bot: b, channelID: channelID}},
		guildID:                "guild-1",
		botUserID:              ownBotUserID,
		topologyVersion:        database.CleanupTopologyVersion{Guild: 2},
		createNotice:           create,
	}
	b.runtime = panelNoticeFixtureRuntime{discordRuntime: b.runtime, fixture: f, t: t}
	b.musicNoticeIntentStoreOverride = panelNoticeFixtureStore{fixture: f, t: t}
	return f
}

const (
	urlNoticeIngressTestGuild      = "guild-1"
	urlNoticeIngressTestChannel    = "6001"
	urlNoticeIngressTestBot        = "7001"
	urlNoticeIngressTestRequester  = "7002"
	urlNoticeIngressTestMessage    = "8003"
	urlNoticeIngressTestGeneration = 7
)

func newMusicURLNoticeIngressFixture(t *testing.T) (*panelFailureNoticeFixture, <-chan string) {
	t.Helper()
	b := newTestBot()
	t.Cleanup(b.Stop)
	channel, panelID := urlNoticeIngressTestChannel, "8000"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: guildID, ChannelID: &channel, PanelMessageID: &panelID, Enabled: true, ConfigGeneration: urlNoticeIngressTestGeneration}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	deleted := make(chan string, 4)
	b.runtime = newDiscordRuntime(&discordSession{
		ChannelMessageDeleteFn: func(channelID, messageID string) error {
			if channelID != channel {
				t.Errorf("delete channel = %q, want %q", channelID, channel)
			}
			deleted <- messageID
			return nil
		},
		ChannelMessageFn: func(string, string) (*discordMessage, error) {
			return &discordMessage{ID: panelID}, nil
		},
		EditChannelMessageFn: func(string, string, discordMessageSpec) (*discordMessage, error) {
			return &discordMessage{ID: panelID}, nil
		},
		CreateChannelMessageFn: func(string, discordMessageSpec) (*discordMessage, error) {
			t.Error("URL failure must not fall back to an unguarded channel create")
			return nil, nil
		},
	})

	f := installMusicURLNoticeTestRuntime(t, b, channel, nil)
	f.botUserID = urlNoticeIngressTestBot
	return f, deleted
}

func submitMusicURLNoticeIngress(b *Bot) {
	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID: urlNoticeIngressTestGuild, ChannelID: urlNoticeIngressTestChannel,
		ID: urlNoticeIngressTestMessage, Author: &discordUser{ID: urlNoticeIngressTestRequester},
		Content: "https://youtu.be/track", Type: discordMessageTypeDefaultRaw,
	}})
}

func requireMusicURLNoticeSourceDeleted(t *testing.T, deleted <-chan string) {
	t.Helper()
	if len(deleted) != 1 || <-deleted != urlNoticeIngressTestMessage {
		t.Fatal("URL ingress must delete only its consumed source message once")
	}
}

func rejoinMusicURLNoticeTestGuild(t *testing.T, f *panelFailureNoticeFixture) {
	t.Helper()
	key := urlNoticeIngressTestGuild + ":" + urlNoticeIngressTestChannel
	old := requireOpenCleanupTopology(t, f.bot, key)
	for _, removed := range []bool{true, false} {
		settleMusicNoticeTestTopology(t, f.bot, urlNoticeIngressTestGuild, removed)
		f.topologyVersion.Guild++
	}
	if requireOpenCleanupTopology(t, f.bot, key) == old {
		t.Fatal("test did not reopen a successor topology")
	}
}

// Use the actual SDK-backed notice adapter while keeping unrelated Discord
// effects such as source deletion on the existing runtime fixture.
type musicURLNoticeSDKFixture struct {
	discordRuntime
	discordMusicNoticeRuntime
}

func TestMusicURLIngressFailureNoticeAtDispatchAcrossRejoin(t *testing.T) {
	for _, test := range []struct {
		name string
		veto bool
		lost bool
	}{
		{name: "leave and rejoin in POST limiter", veto: true},
		{name: "accepted POST finishes after rejoin"},
		{name: "ambiguous POST finishes after rejoin", lost: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, deleted := newMusicURLNoticeIngressFixture(t)
				b := f.bot
				b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
				var attemptedMarker, postedMarker string
				b.runtime = musicURLNoticeSDKFixture{b.runtime, musicNoticeTestRuntime(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != "/channels/"+urlNoticeIngressTestChannel+"/messages" {
						t.Fatalf("notice targeted %s, want original channel", req.URL.Path)
					}
					switch req.Method {
					case http.MethodGet:
						f.calls = append(f.calls, "history")
						return musicNoticeTestResponse(http.StatusOK, `[{"id":"8003","channel_id":"6001"}]`)
					case http.MethodPost:
						if test.veto || postedMarker != "" || attemptedMarker == "" || attemptedMarker != f.armedMarker {
							t.Fatal("unexpected, repeated, or unarmed notice POST")
						}
						f.calls = append(f.calls, "post")
						postedMarker = attemptedMarker
						var body disgodiscord.MessageCreate
						if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
							t.Fatal(err)
						}
						wantContent := requesterMention(urlNoticeIngressTestRequester, "") + "\n" + musicNoticeDiscordMarkerLine(postedMarker)
						if body.Content != wantContent || len(body.Embeds) != 1 || body.Embeds[0].Title != "❌ 오류" || body.Embeds[0].Description != musicPanelMissingVoiceMessage || body.Embeds[0].Color != musicCommandErrorColor {
							t.Fatalf("POST did not carry the original marker, requester, and Korean error copy: %+v", body)
						}
						rejoinMusicURLNoticeTestGuild(t, f)
						if test.lost {
							return nil, errors.New("response lost after POST dispatch")
						}
						return musicNoticeTestResponse(http.StatusOK, musicNoticeTestMessage(snowflakeID(panelNoticeTestCreatedAt), urlNoticeIngressTestChannel, urlNoticeIngressTestBot, body.Content))
					default:
						t.Fatalf("unexpected notice request %s", req.Method)
						return nil, nil
					}
				}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{
					RateLimiter: disgorest.NewNoopRateLimiter(),
					wait: func(_ context.Context, endpoint *disgorest.CompiledEndpoint) error {
						if endpoint.Endpoint.Method != http.MethodPost {
							return nil
						}
						if attemptedMarker != "" || f.armedMarker == "" || f.armedGeneration != urlNoticeIngressTestGeneration {
							t.Fatal("POST did not wait with a single intent armed under the ingress config")
						}
						attemptedMarker = f.armedMarker
						f.calls = append(f.calls, "post wait")
						if test.veto {
							rejoinMusicURLNoticeTestGuild(t, f)
						}
						return nil
					},
				}))}

				submitMusicURLNoticeIngress(b)
				synctest.Wait()
				requireMusicURLNoticeSourceDeleted(t, deleted)
				wantCalls := []string{"topology", "arm", "history", "topology", "post wait", "post"}
				if test.veto {
					wantCalls[5] = "abandon"
				}
				if !slices.Equal(f.calls, wantCalls) || len(f.expiries) != 0 || f.armedMarker != postedMarker || (postedMarker != "") == test.veto {
					t.Fatalf("calls=%v, marker retained=%t, POST dispatched=%t, expiries=%d; want %v and only dispatched marker retained", f.calls, f.armedMarker != "", postedMarker != "", len(f.expiries), wantCalls)
				}
			})
		})
	}
}

func TestMusicURLIngressFailureNoticeRechecksAfterHistory(t *testing.T) {
	for _, test := range []struct {
		name      string
		change    func(*testing.T, *panelFailureNoticeFixture)
		wantCalls []string
	}{
		{name: "destination changes", change: func(_ *testing.T, f *panelFailureNoticeFixture) {
			moved := "6002"
			f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
				return &models.MusicChannel{ChannelID: &moved, Enabled: true, ConfigGeneration: urlNoticeIngressTestGeneration}, nil
			}
		}, wantCalls: []string{"topology", "arm", "history", "abandon"}},
		{name: "generation changes", change: func(_ *testing.T, f *panelFailureNoticeFixture) {
			f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
				return &models.MusicChannel{ChannelID: &f.channelID, Enabled: true, ConfigGeneration: urlNoticeIngressTestGeneration + 1}, nil
			}
		}, wantCalls: []string{"topology", "arm", "history", "abandon"}},
		{name: "durable topology changes", change: func(_ *testing.T, f *panelFailureNoticeFixture) {
			f.topologyVersion.Guild++
		}, wantCalls: []string{"topology", "arm", "history", "topology", "abandon"}},
		{name: "local topology changes", change: rejoinMusicURLNoticeTestGuild, wantCalls: []string{"topology", "arm", "history", "abandon"}},
		{name: "context canceled", change: func(_ *testing.T, f *panelFailureNoticeFixture) {
			f.bot.lifecycleCancel()
		}, wantCalls: []string{"topology", "arm", "history", "abandon"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, deleted := newMusicURLNoticeIngressFixture(t)
				b := f.bot
				b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
				f.abandon = func(ctx context.Context) error {
					if ctx.Err() != nil {
						t.Error("the exact unsent arm must be released even after cancellation")
					}
					return ctx.Err()
				}
				b.runtime = musicURLNoticeSDKFixture{b.runtime, musicNoticeTestRuntime(func(req *http.Request) (*http.Response, error) {
					if req.Method != http.MethodGet || f.armedMarker == "" {
						t.Errorf("expected an armed, read-only preflight, got %s", req.Method)
						return nil, errors.New("unexpected request")
					}
					f.calls = append(f.calls, "history")
					test.change(t, f)
					return musicNoticeTestResponse(http.StatusOK, `[{"id":"8003","channel_id":"6001"}]`)
				})}

				submitMusicURLNoticeIngress(b)
				synctest.Wait()
				requireMusicURLNoticeSourceDeleted(t, deleted)
				if !slices.Equal(f.calls, test.wantCalls) || f.armedMarker != "" || len(f.expiries) != 0 {
					t.Fatalf("calls=%v marker retained=%t expiries=%d; want %v with no retained notice state", f.calls, f.armedMarker != "", len(f.expiries), test.wantCalls)
				}
			})
		})
	}
}

func TestMusicURLIngressFailureNoticeDoesNotAdoptSuccessor(t *testing.T) {
	for _, test := range []struct {
		name      string
		queued    bool
		playback  bool
		durable   bool
		wantCalls []string
	}{
		{name: "queued before leave", queued: true},
		{name: "metadata failure after rejoin", wantCalls: []string{"topology"}},
		{name: "playback failure after rejoin", playback: true, wantCalls: []string{"topology"}},
		{name: "playback failure after durable change", playback: true, durable: true, wantCalls: []string{"topology", "arm"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, deleted := newMusicURLNoticeIngressFixture(t)
				b := f.bot
				var track music.Track
				b.enqueueMusicTrackFn = func(_ context.Context, _ string, queued music.Track) error {
					track = queued
					return nil
				}
				if test.queued {
					first := reserveMusicCapacitySlot(t, b, urlNoticeIngressTestGuild)
					defer first.cancelUnlessStarted()
					b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
					submitMusicURLNoticeIngress(b)
					synctest.Wait()
					rejoinMusicURLNoticeTestGuild(t, f)
					first.start(musicGuildWork{run: func(context.Context) {}})
				} else {
					if !test.playback {
						b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
							rejoinMusicURLNoticeTestGuild(t, f)
							return music.Track{}, errors.New("metadata failure")
						}
					}
					submitMusicURLNoticeIngress(b)
				}
				synctest.Wait()
				if test.playback {
					if track.QueueItemID == "" {
						t.Fatal("ingress did not enqueue a track with playback identity")
					}
					if test.durable {
						// Model a durable fence advanced externally without a local receipt.
						f.topologyVersion.Guild++
					} else {
						rejoinMusicURLNoticeTestGuild(t, f)
					}
					b.notifyMusicPlaybackFailure(urlNoticePlaybackFailure(track))
				}
				requireMusicURLNoticeSourceDeleted(t, deleted)
				if !slices.Equal(f.calls, test.wantCalls) || len(f.notices) != 0 || f.armedMarker != "" || len(f.expiries) != 0 {
					t.Fatalf("stale failure crossed lifetime: calls=%v, armed=%t, notices=%d, expiries=%d; want %v", f.calls, f.armedMarker != "", len(f.notices), len(f.expiries), test.wantCalls)
				}
			})
		})
	}
}

func urlNoticePlaybackFailure(track music.Track) music.SessionLogEvent {
	return music.SessionLogEvent{
		GuildID: track.GuildID, RequestedByID: track.RequestedByID, TrackURL: track.URL,
		QueueItemID: track.QueueItemID, Error: errors.New("playback failure"),
	}
}

func TestMusicURLIngressPlaybackAndAdmissionShareOneNoticeAttempt(t *testing.T) {
	for _, test := range []struct {
		name       string
		historyErr error
		wantCalls  []string
		wantNotice int
	}{
		{name: "failed history", historyErr: errMusicNoticeDiscordHistory, wantCalls: []string{"topology", "arm", "history", "abandon"}},
		{name: "ambiguous create", wantCalls: []string{"topology", "arm", "history", "topology", "channel"}, wantNotice: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, deleted := newMusicURLNoticeIngressFixture(t)
				f.historyErr = test.historyErr
				f.channelSendErr = context.DeadlineExceeded
				f.bot.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
					event := urlNoticePlaybackFailure(track)
					f.bot.notifyMusicPlaybackFailure(event)
					f.bot.notifyMusicPlaybackFailure(event)
					return music.ErrQueueFull
				}
				submitMusicURLNoticeIngress(f.bot)
				synctest.Wait()
				requireMusicURLNoticeSourceDeleted(t, deleted)
				if !slices.Equal(f.calls, test.wantCalls) || len(f.notices) != test.wantNotice || (f.armedMarker != "") != (test.wantNotice != 0) || len(f.expiries) != 0 {
					t.Fatalf("playback notice attempt must not retry via admission: calls=%v notices=%d armed=%t expiries=%d", f.calls, len(f.notices), f.armedMarker != "", len(f.expiries))
				}
			})
		})
	}
}
