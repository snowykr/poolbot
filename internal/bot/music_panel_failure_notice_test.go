package bot

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	disgorest "github.com/disgoorg/disgo/rest"

	"poolbot/internal/logger"
	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

const (
	panelNoticeTestURL   = "https://youtu.be/panel-track?secret=PRIVATE_PANEL_QUERY"
	panelNoticeTestTitle = "PRIVATE_PANEL_TITLE @everyone"
	panelNoticeTestToken = "PRIVATE_INTERACTION_TOKEN"
	panelNoticeTestBody  = "UNSAFE_DISCORD_BODY"
)

var panelNoticeTestCreatedAt = time.Date(2026, time.July, 7, 9, 30, 0, 123000000, time.UTC)

func panelNoticeTestRESTError(status int, code disgorest.JSONErrorCode) error {
	unsafeBody := panelNoticeTestBody + " " + panelNoticeTestToken
	err := disgoRESTError(status, int(code), unsafeBody)
	err.Request = &http.Request{URL: &url.URL{Scheme: "https", Host: "discord.com", Path: "/api/v10/webhooks/application/" + panelNoticeTestToken}}
	err.RsBody = []byte(unsafeBody)
	return fmt.Errorf("interaction result: %w", err)
}

type panelFailureNoticeFixture struct {
	*musicGuildOrderFixture
	calls             []string
	replies           []discordMessageSpec
	notices           []discordMessageSpec
	expiries          []models.MessageExpiry
	responseErr       error
	channelSendErr    error
	historyErr        error
	armErr            error
	afterArm          func()
	abandon           func(context.Context) error
	promoteErr        error
	armedMarker       string
	moveAfterResponse bool
}

func newPanelFailureNoticeFixture(t *testing.T) *panelFailureNoticeFixture {
	t.Helper()
	f := &panelFailureNoticeFixture{musicGuildOrderFixture: newMusicGuildOrderFixture(t)}
	f.bot.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: panelNoticeTestTitle}, nil
	}
	runtime := testRuntimeSession(f.bot.runtime)
	runtime.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: f.panelID}, nil }
	runtime.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: f.panelID}, nil
	}
	f.bot.runtime = panelNoticeFixtureRuntime{discordRuntime: f.bot.runtime, fixture: f, t: t}
	f.bot.musicNoticeIntentStoreOverride = panelNoticeFixtureStore{fixture: f, t: t}
	return f
}

type panelNoticeFixtureRuntime struct {
	discordRuntime
	fixture *panelFailureNoticeFixture
	t       *testing.T
}

func (panelNoticeFixtureRuntime) MusicNoticeBotUserID() string { return ownBotUserID }

func (r panelNoticeFixtureRuntime) VerifyMusicNoticeHistory(context.Context, string) error {
	r.fixture.calls = append(r.fixture.calls, "history")
	return r.fixture.historyErr
}

func (r panelNoticeFixtureRuntime) CreateMarkedMusicNotice(_ context.Context, channelID, userID string, message commandMessageSpec, marker string) (string, error) {
	f, t := r.fixture, r.t
	if marker == "" || marker != f.armedMarker {
		t.Errorf("channel send did not use its durably armed marker")
	}
	spec := message.toDiscordMessageSpec()
	spec.Content = requesterMention(userID, "")
	spec.Ephemeral = false

	if channelID != f.channelID {
		t.Errorf("notice channel = %q, want %q", channelID, f.channelID)
	}
	f.calls = append(f.calls, "channel")
	f.notices = append(f.notices, spec)
	if f.channelSendErr != nil {
		return "", f.channelSendErr
	}
	return snowflakeID(panelNoticeTestCreatedAt), nil
}

func (r panelNoticeFixtureRuntime) ReadMarkedMusicNoticePage(context.Context, string, string, string, string) (string, string, error) {
	r.t.Error("panel send must not claim or recover intent inline")
	return "", "", nil
}

type panelNoticeFixtureStore struct {
	fixture *panelFailureNoticeFixture
	t       *testing.T
}

func (s panelNoticeFixtureStore) ArmMusicNoticeIntent(_ context.Context, guildID, channelID, botUserID, marker string, _ int64) (bool, error) {
	f := s.fixture
	f.calls = append(f.calls, "arm")
	if guildID != "guild-1" || channelID != f.channelID || botUserID != ownBotUserID || len(marker) != 32 || f.armedMarker != "" {
		s.t.Errorf("unexpected notice arm scope or repeated marker")
	}
	if f.armErr != nil {
		return false, f.armErr
	}
	f.armedMarker = marker
	if f.afterArm != nil {
		f.afterArm()
	}
	return true, nil
}

func (s panelNoticeFixtureStore) PromoteMusicNoticeIntent(_ context.Context, marker, leaseToken, id string, createdAt, expiresAt time.Time) (bool, error) {
	f := s.fixture
	f.calls = append(f.calls, "promote")
	if marker == "" || marker != f.armedMarker || leaseToken != "" {
		s.t.Errorf("promotion was not bound to the original send intent")
	}
	if f.promoteErr != nil {
		return false, f.promoteErr
	}
	f.expiries = append(f.expiries, models.MessageExpiry{GuildID: "guild-1", ChannelID: f.channelID, MessageID: id, Source: models.MessageExpirySourceMusicURLNotice, CreatedAt: createdAt, ExpiresAt: expiresAt, AvailableAt: expiresAt})
	f.armedMarker = ""
	return true, nil
}

func (s panelNoticeFixtureStore) AbandonMusicNoticeIntent(ctx context.Context, marker string) (bool, error) {
	f := s.fixture
	f.calls = append(f.calls, "abandon")
	if marker == "" || marker != f.armedMarker {
		s.t.Errorf("abandonment was not bound to the original send intent")
	}
	if f.abandon != nil {
		if err := f.abandon(ctx); err != nil {
			return false, err
		}
	}
	f.armedMarker = ""
	return true, nil
}

func (s panelNoticeFixtureStore) RetireClaimedMusicNoticeIntent(context.Context, string, string) (bool, error) {
	s.t.Fatal("panel send must not retire a recovery lease")
	return false, nil
}

func (s panelNoticeFixtureStore) ClaimDueMusicNoticeIntent(context.Context) (*models.MusicNoticeIntent, error) {
	s.t.Error("panel send must not claim intent inline")
	return nil, nil
}

func (s panelNoticeFixtureStore) RescheduleMusicNoticeIntent(context.Context, string, string, string, time.Duration) (bool, error) {
	s.t.Error("panel send must not reschedule intent inline")
	return false, nil
}

func (f *panelFailureNoticeFixture) submit(t *testing.T, confirm bool) {
	t.Helper()
	handle := f.interactionHandle()
	handle.inner.Token = panelNoticeTestToken
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		f.calls = append(f.calls, "ack")
		if confirm {
			if responseType != commandInteractionResponseUpdateMessage || len(spec.Embeds) != 1 || spec.Embeds[0].Title != "🎵 대기열 등록 중" {
				t.Errorf("confirm acknowledgement = %s %+v, want loading update", responseType, spec)
			}
		} else if responseType != commandInteractionResponseDeferredMessage || !spec.Ephemeral {
			t.Errorf("URL acknowledgement = %s %+v, want ephemeral defer", responseType, spec)
		}
		return nil
	}
	reply := func(spec discordMessageSpec) (*discordMessage, error) {
		f.calls = append(f.calls, "interaction")
		f.replies = append(f.replies, spec)
		if f.moveAfterResponse {
			f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
				newChannel := "different-music-channel"
				return &models.MusicChannel{GuildID: "guild-1", ChannelID: &newChannel, Enabled: true}, nil
			}
		}
		if f.responseErr != nil {
			return nil, f.responseErr
		}
		return &discordMessage{ID: "final-interaction-reply"}, nil
	}
	if confirm {
		handle.updateOriginalResponseFn = reply
		session := f.storeSearchSession()
		session.results[0] = music.Track{URL: panelNoticeTestURL, Title: panelNoticeTestTitle}
		f.bot.storeMusicPanelSearchSession(session)
		f.bot.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: session.messageID})
	} else {
		handle.followupSpecFn = func(spec commandMessageSpec) (*discordMessage, error) { return reply(spec.toDiscordMessageSpec()) }
		f.bot.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": panelNoticeTestURL}, MessageID: f.panelID})
	}
	synctest.Wait()
}

func (f *panelFailureNoticeFixture) requireNotice(t *testing.T, wantDescription string) {
	t.Helper()
	if len(f.notices) != 1 || len(f.expiries) != 1 {
		t.Fatalf("notices=%+v expiries=%+v, want one notice and one expiry", f.notices, f.expiries)
	}
	notice := f.notices[0]
	requireMusicErrorSpec(t, notice, wantDescription)
	if notice.Ephemeral || notice.Content != "<@user-1>" || len(notice.Components) != 0 || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("notice = %+v, want only the requester's mention and the public error embed", notice)
	}
	row := f.expiries[0]
	expires := panelNoticeTestCreatedAt.Add(time.Minute)
	if row.GuildID != "guild-1" || row.ChannelID != f.channelID || row.MessageID != snowflakeID(panelNoticeTestCreatedAt) || row.Source != models.MessageExpirySourceMusicURLNotice || row.ConfigGeneration != 0 || !row.CreatedAt.Equal(panelNoticeTestCreatedAt) || !row.ExpiresAt.Equal(expires) || !row.AvailableAt.Equal(expires) {
		t.Fatalf("expiry = %+v, want matching guild/channel/message with one-minute music notice TTL", row)
	}
}

func TestMusicPanelAddFailureNoticeDelivery(t *testing.T) {
	for _, flow := range []struct {
		name    string
		confirm bool
	}{{"URL modal", false}, {"search confirm", true}} {
		t.Run(flow.name, func(t *testing.T) {
			for _, test := range []struct {
				name              string
				responseErr       error
				added             bool
				moveAfterResponse bool
				wantNotice        bool
			}{
				{name: "unknown interaction", responseErr: panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownInteraction), wantNotice: true},
				{name: "unknown webhook", responseErr: panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownWebhook), wantNotice: true},
				{name: "expired webhook token", responseErr: panelNoticeTestRESTError(http.StatusUnauthorized, disgorest.JSONErrorCodeInvalidWebhookToken), wantNotice: true},
				{name: "delivered failure"},
				{name: "transport timeout", responseErr: fmt.Errorf("request deadline: %w", context.DeadlineExceeded)},
				{name: "untyped unknown interaction", responseErr: errors.New("404: 10062 Unknown Interaction")},
				{name: "bare 404", responseErr: panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeGeneral)},
				{name: "unknown message", responseErr: panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownMessage), wantNotice: flow.confirm},
				{name: "server error with webhook code", responseErr: panelNoticeTestRESTError(http.StatusBadGateway, disgorest.JSONErrorCodeUnknownWebhook)},
				{name: "successful add", added: true},
				{name: "undeliverable success is not a failure notice", added: true, responseErr: panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownWebhook)},
				{name: "music channel changed before fallback", responseErr: panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownWebhook), moveAfterResponse: true},
			} {
				t.Run(test.name, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := newPanelFailureNoticeFixture(t)
						f.responseErr = test.responseErr
						f.moveAfterResponse = test.moveAfterResponse
						wantPrivateDescription := musicPanelFullQueueMessage
						wantPublicDescription := "대기열이 가득 찼습니다."
						if !test.added {
							if flow.confirm {
								f.bot.enqueueMusicTrackFn = func(context.Context, string, music.Track) error { return music.ErrQueueFull }
							} else {
								wantPrivateDescription = musicCountryRestrictedMessage
								wantPublicDescription = musicCountryRestrictedMessage
								f.bot.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
									return music.Track{}, youtube.ErrCountryRestricted
								}
							}
						}
						f.submit(t, flow.confirm)
						wantCalls := []string{"ack", "interaction"}
						if test.wantNotice {
							wantCalls = append(wantCalls, "history", "arm", "channel", "promote")
						}
						if !slices.Equal(f.calls, wantCalls) || len(f.replies) != 1 || !f.replies[0].Ephemeral {
							t.Fatalf("delivery order=%v replies=%+v, want %v and one ephemeral reply", f.calls, f.replies, wantCalls)
						}
						if test.added {
							if len(f.replies[0].Embeds) != 1 || f.replies[0].Embeds[0].Title != "🎵 대기열 추가" {
								t.Fatalf("add success reply = %+v", f.replies[0])
							}
						} else {
							requireMusicErrorSpec(t, f.replies[0], wantPrivateDescription)
						}
						if test.wantNotice {
							f.requireNotice(t, wantPublicDescription)
						} else if len(f.notices) != 0 || len(f.expiries) != 0 {
							t.Fatalf("unexpected public notice or expiry: %+v %+v", f.notices, f.expiries)
						}
					})
				})
			}
		})
	}
}

func TestMusicPanelAddFailureNoticePlaybackCallbackIsConsumed(t *testing.T) {
	for _, flow := range []struct {
		name    string
		confirm bool
	}{{"URL modal", false}, {"search confirm", true}} {
		t.Run(flow.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newPanelFailureNoticeFixture(t)
				f.responseErr = panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownWebhook)
				f.bot.enqueueMusicTrackFn = func(_ context.Context, guildID string, track music.Track) error {
					event := music.SessionLogEvent{
						Event: "music_session", Action: "play_track", Outcome: "failure",
						GuildID: guildID, RequestedByID: track.RequestedByID, TrackURL: track.URL, TrackTitle: track.Title, QueueItemID: track.QueueItemID,
						Error: fmt.Errorf("codec unavailable: title=%s url=%s", track.Title, track.URL),
					}
					f.bot.handleMusicSessionLogEvent(event)
					f.bot.handleMusicSessionLogEvent(event)
					return nil
				}
				f.submit(t, flow.confirm)
				if !slices.Equal(f.calls, []string{"ack", "interaction", "history", "arm", "channel", "promote"}) || len(f.replies) != 1 || !f.replies[0].Ephemeral {
					t.Fatalf("delivery order=%v replies=%+v, want one playback error attempt, one notice and no success reply", f.calls, f.replies)
				}
				want := "재생 실패: 선택한 곡\n실패 이유: " + musicPlaybackFailureUnknownMessage
				requireMusicErrorSpec(t, f.replies[0], want)
				f.requireNotice(t, want)
			})
		})
	}
}

func TestMusicPanelAddFailureNoticeLateSearchPlaybackAfterOriginalExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newPanelFailureNoticeFixture(t)
		var track music.Track
		releasePlayback := make(chan struct{}, 1)
		defer close(releasePlayback)
		playbackErr := errors.New("codec unavailable")
		f.bot.enqueueMusicTrackFn = nil
		f.bot.playMusicTrackFn = func(ctx context.Context, playing music.Track) error {
			track = playing
			select {
			case <-releasePlayback:
				return playbackErr
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// Register the search message just as the initial search follow-up does.
		searchHandle := f.interactionHandle()
		deleted := 0
		searchHandle.deleteOriginalResponseFn = func() error {
			deleted++
			return nil
		}
		key, ok := newMusicPanelEphemeralKey(searchHandle.guildID, f.panelID, searchHandle.guildMemberUserID())
		if !ok {
			t.Fatal("missing ephemeral key for search result")
		}
		f.bot.registerMusicPanelUserEphemeral(key, searchHandle, &discordMessage{ID: "search-message-1", InteractionOriginal: true})

		f.submit(t, true)
		if !slices.Equal(f.calls, []string{"ack", "interaction"}) || len(f.replies) != 1 || len(f.replies[0].Embeds) != 1 || f.replies[0].Embeds[0].Title != "🎵 대기열 추가" || track.QueueItemID == "" {
			t.Fatalf("confirm did not finish queueing before playback: calls=%v replies=%+v queued=%s", f.calls, f.replies, track.QueueItemID)
		}
		time.Sleep(musicPanelEphemeralTTL)
		synctest.Wait()
		if deleted != 1 {
			t.Fatalf("deleted original search message %d times, want once before playback failure", deleted)
		}

		f.responseErr = panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownMessage)
		releasePlayback <- struct{}{}
		synctest.Wait()
		f.bot.handleMusicSessionLogEvent(music.SessionLogEvent{
			Event: "music_session", Action: "play_track", Outcome: "failure",
			GuildID: track.GuildID, RequestedByID: track.RequestedByID, TrackURL: track.URL, TrackTitle: track.Title, QueueItemID: track.QueueItemID,
			Error: playbackErr,
		})
		if !slices.Equal(f.calls, []string{"ack", "interaction", "interaction", "history", "arm", "channel", "promote"}) || len(f.replies) != 2 || !f.replies[1].Ephemeral {
			t.Fatalf("delivery order=%v replies=%+v, want queued reply, failed playback edit and one notice", f.calls, f.replies)
		}
		want := "재생 실패: 선택한 곡\n실패 이유: " + musicPlaybackFailureUnknownMessage
		requireMusicErrorSpec(t, f.replies[1], want)
		f.requireNotice(t, want)
	})
}

func TestMusicPanelFailureNoticeBoundsConfigRead(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%t", stop), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newPanelFailureNoticeFixture(t)
				observed := make(chan context.Context, 1)
				f.bot.getMusicPanelConfigContextFn = func(ctx context.Context, guildID string) (*models.MusicChannel, error) {
					if guildID != "guild-1" {
						t.Errorf("unexpected fallback guild %s", guildID)
					}
					observed <- ctx
					<-ctx.Done()
					return nil, ctx.Err()
				}
				handle := commandInteractionHandle{guildID: "guild-1", channelID: f.channelID, inner: &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}}}
				fallback := f.bot.newMusicPanelAddFailureFallback(handle, false)
				finished := make(chan error, 1)
				startedAt := time.Now()
				go func() {
					err := panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownInteraction)
					finished <- fallback(commandMessageSpec{}, music.ErrQueueFull, err)
				}()
				synctest.Wait()
				var ctx context.Context
				select {
				case ctx = <-observed:
				default:
					t.Fatal("fallback did not use the contextual config reader")
				}
				if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(startedAt.Add(musicPanelNoticeSendTimeout)) {
					t.Fatalf("fallback read deadline = %v, want %v", deadline, startedAt.Add(musicPanelNoticeSendTimeout))
				}
				want := context.DeadlineExceeded
				if stop {
					f.bot.lifecycleCancel()
					want = context.Canceled
				} else {
					time.Sleep(musicPanelNoticeSendTimeout)
				}
				synctest.Wait()
				select {
				case err := <-finished:
					if err == nil || !errors.Is(ctx.Err(), want) || len(f.calls) != 0 {
						t.Fatalf("fallback returned %v, read=%v, calls=%v", err, ctx.Err(), f.calls)
					}
				default:
					t.Fatal("fallback did not return after its config read was canceled")
				}
			})
		})
	}
}

func TestMusicPanelDurableNoticeAbandonsKnownUnsentIntent(t *testing.T) {
	for _, test := range []struct {
		name       string
		abandonErr error
	}{
		{name: "acknowledged cleanup"},
		{name: "unconfirmed cleanup", abandonErr: errors.New("storage unavailable")},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPanelFailureNoticeFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f.afterArm = cancel
			f.abandon = func(cleanup context.Context) error {
				deadline, ok := cleanup.Deadline()
				if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > musicPanelNoticeSendTimeout || cleanup.Err() != nil {
					t.Errorf("cleanup needs a live, short deadline: deadline=%v ok=%v err=%v", deadline, ok, cleanup.Err())
				}
				return test.abandonErr
			}
			err := f.bot.sendDurableMusicPanelFailureNotice(ctx, "guild-1", f.channelID, "user-1", 1, commandMessageSpec{})
			if !errors.Is(err, context.Canceled) || !slices.Equal(f.calls, []string{"history", "arm", "abandon"}) ||
				(f.armedMarker != "") != (test.abandonErr != nil) || len(f.notices) != 0 || len(f.expiries) != 0 {
				t.Fatalf("err=%v calls=%q armed=%v notices=%d expiries=%d", err, f.calls, f.armedMarker != "", len(f.notices), len(f.expiries))
			}
		})
	}
}

func TestMusicPanelDurableNoticeIntentFailureBoundaries(t *testing.T) {
	for _, test := range []struct {
		name       string
		historyErr error
		armErr     error
		createErr  error
		promoteErr error
		wantCalls  []string
		wantArmed  bool
	}{
		{name: "history not verified", historyErr: errors.New("history unavailable"), wantCalls: []string{"history"}},
		{name: "ambiguous arm commit", armErr: context.DeadlineExceeded, wantCalls: []string{"history", "arm"}},
		{name: "definitive create rejection", createErr: panelNoticeTestRESTError(http.StatusForbidden, disgorest.JSONErrorCodeGeneral), wantCalls: []string{"history", "arm", "channel", "abandon"}},
		{name: "Discord response lost", createErr: context.DeadlineExceeded, wantCalls: []string{"history", "arm", "channel"}, wantArmed: true},
		{name: "expiry write unavailable", promoteErr: errors.New("storage unavailable"), wantCalls: []string{"history", "arm", "channel", "promote"}, wantArmed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPanelFailureNoticeFixture(t)
			f.historyErr, f.armErr, f.channelSendErr, f.promoteErr = test.historyErr, test.armErr, test.createErr, test.promoteErr
			spec := newCommandEmbedMessageSpec("❌ 오류", "대기열이 가득 찼습니다.", musicCommandErrorColor, false)
			if err := f.bot.sendDurableMusicPanelFailureNotice(t.Context(), "guild-1", f.channelID, "user-1", 1, spec); err == nil {
				t.Fatal("expected the injected failure")
			}
			if !slices.Equal(f.calls, test.wantCalls) || (f.armedMarker != "") != test.wantArmed || len(f.expiries) != 0 {
				t.Fatalf("calls=%q armed=%v expiries=%d; want %q armed=%v no expiry", f.calls, f.armedMarker != "", len(f.expiries), test.wantCalls, test.wantArmed)
			}
		})
	}
}

func TestMusicPanelAddFailureNoticePreservesURLIngressRuntimeUnavailable(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	logs := captureBotLogs(t, func() {
		b.notifyMusicURLIngressFailure("guild-1", "music-text", "message-1", "user-1", music.ErrQueueFull)
	})
	want := `action="notify_failure" outcome="runtime_unavailable" guild_id="guild-1" channel_id="music-text" message_id="message-1" user_id="user-1"`
	if !strings.Contains(logs, want) || strings.Contains(logs, `outcome="send_failed"`) {
		t.Fatalf("URL ingress should distinguish an unattempted notice from a failed send: %s", logs)
	}
}

func TestMusicPanelAddFailureNoticeDeliveryLogsOmitRawDiscordData(t *testing.T) {
	logs := captureBotLogs(t, func() {
		// Start the rotator outside the bubble; its worker lives for the process lifetime.
		logger.Info("Starting panel notice log capture")
		synctest.Test(t, func(t *testing.T) {
			f := newPanelFailureNoticeFixture(t)
			f.responseErr = panelNoticeTestRESTError(http.StatusNotFound, disgorest.JSONErrorCodeUnknownWebhook)
			f.channelSendErr = panelNoticeTestRESTError(http.StatusBadGateway, disgorest.JSONErrorCodeGeneral)
			f.bot.enqueueMusicTrackFn = func(_ context.Context, guildID string, track music.Track) error {
				f.bot.handleMusicSessionLogEvent(music.SessionLogEvent{
					Event: "music_session", Action: "play_track", Outcome: "failure",
					GuildID: guildID, RequestedByID: track.RequestedByID, TrackURL: track.URL, TrackTitle: track.Title, QueueItemID: track.QueueItemID,
					Error: errors.New("codec unavailable"),
				})
				return music.ErrQueueFull
			}
			f.submit(t, false)
			if !slices.Equal(f.calls, []string{"ack", "interaction", "history", "arm", "channel", "interaction"}) || len(f.expiries) != 0 || f.armedMarker == "" {
				t.Fatalf("failed send should not be retried or scheduled for expiry: calls=%v expiries=%+v", f.calls, f.expiries)
			}
		})
	})
	if !strings.Contains(logs, "url_add_error_ephemeral") || !strings.Contains(logs, "HTTP status 502") {
		t.Fatalf("logs did not record the delivery failure with safe diagnostics: %s", logs)
	}
	for _, private := range []string{panelNoticeTestBody, panelNoticeTestToken, panelNoticeTestURL, panelNoticeTestTitle} {
		if strings.Contains(logs, private) {
			t.Errorf("logs contain private data %q", private)
		}
	}
}
