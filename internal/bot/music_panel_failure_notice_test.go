package bot

import (
	"context"
	"encoding/json"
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

	"poolbot/internal/database"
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
	guildID           string
	botUserID         string
	calls             []string
	replies           []discordMessageSpec
	notices           []discordMessageSpec
	expiries          []models.MessageExpiry
	responseErr       error
	channelSendErr    error
	createNotice      func(string, discordMessageSpec) (*discordMessage, error)
	historyErr        error
	topologyVersion   database.CleanupTopologyVersion
	topologyInactive  bool
	advanceTopology   bool
	armErr            error
	afterArm          func()
	abandon           func(context.Context) error
	promoteErr        error
	waitForPromotion  func()
	armedMarker       string
	armedGeneration   int64
	moveAfterResponse bool
}

func newPanelFailureNoticeFixture(t *testing.T) *panelFailureNoticeFixture {
	t.Helper()
	f := &panelFailureNoticeFixture{
		musicGuildOrderFixture: newMusicGuildOrderFixture(t),
		guildID:                "guild-1",
		botUserID:              ownBotUserID,
		topologyVersion:        database.CleanupTopologyVersion{Guild: 2},
	}
	f.bot.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: panelNoticeTestTitle}, nil
	}
	runtime := f.session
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

func (r panelNoticeFixtureRuntime) MusicNoticeBotUserID() string { return r.fixture.botUserID }

func (r panelNoticeFixtureRuntime) VerifyMusicNoticeHistory(_ context.Context, _ string, allowDispatch func() bool) error {
	if allowDispatch == nil || !allowDispatch() {
		return errMusicNoticeDiscordDispatchRefused
	}
	f := r.fixture
	f.calls = append(f.calls, "history")
	if f.advanceTopology {
		f.topologyVersion.Guild++
	}
	return f.historyErr
}

func (r panelNoticeFixtureRuntime) CreateMarkedMusicNotice(_ context.Context, channelID, userID string, message commandMessageSpec, marker string, allowDispatch func() bool) (string, error) {
	f, t := r.fixture, r.t
	if marker == "" || marker != f.armedMarker {
		t.Errorf("channel send did not use its durably armed marker")
	}
	if !allowDispatch() {
		return "", errMusicNoticeDiscordDispatchRefused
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
	if f.createNotice != nil {
		notice, err := f.createNotice(channelID, spec)
		if err != nil || notice == nil {
			return "", err
		}
		return notice.ID, nil
	}
	return snowflakeID(panelNoticeTestCreatedAt), nil
}

func (r panelNoticeFixtureRuntime) ReadMarkedMusicNoticePage(context.Context, string, string, string, string, func() bool) (string, string, error) {
	r.t.Error("panel send must not claim or recover intent inline")
	return "", "", nil
}

type panelNoticeFixtureStore struct {
	fixture *panelFailureNoticeFixture
	t       *testing.T
}

func (s panelNoticeFixtureStore) ReadCleanupTopology(_ context.Context, guildID, channelID string) (database.CleanupTopologyVersion, bool, error) {
	f := s.fixture
	f.calls = append(f.calls, "topology")
	if guildID != f.guildID || channelID != f.channelID {
		s.t.Errorf("unexpected topology scope %q/%q", guildID, channelID)
	}
	return f.topologyVersion, !f.topologyInactive, nil
}

func (s panelNoticeFixtureStore) ArmMusicNoticeIntent(_ context.Context, guildID, channelID, botUserID, marker string, generation int64, topologyVersion database.CleanupTopologyVersion) (bool, error) {
	f := s.fixture
	f.calls = append(f.calls, "arm")
	if guildID != f.guildID || channelID != f.channelID || botUserID != f.botUserID || len(marker) != 32 || f.armedMarker != "" || generation <= 0 {
		s.t.Errorf("unexpected notice arm scope or repeated marker")
	}
	if f.topologyInactive || topologyVersion != f.topologyVersion {
		return false, nil
	}
	if f.armErr != nil {
		return false, f.armErr
	}
	f.armedMarker = marker
	f.armedGeneration = generation
	if f.afterArm != nil {
		f.afterArm()
	}
	return true, nil
}

func (s panelNoticeFixtureStore) PromoteMusicNoticeIntent(_ context.Context, marker, leaseToken, id string, createdAt, expiresAt time.Time, topology database.CleanupTopologyVersion, stillCurrent func() bool) (bool, error) {
	f := s.fixture
	f.calls = append(f.calls, "promote")
	if marker == "" || marker != f.armedMarker || leaseToken != "" {
		s.t.Errorf("promotion was not bound to the original send intent")
	}
	if topology != f.topologyVersion || f.topologyInactive {
		return false, nil
	}
	if stillCurrent == nil || !stillCurrent() {
		s.t.Error("promotion did not enter the store with a current witness")
		return false, nil
	}
	if f.waitForPromotion != nil {
		f.waitForPromotion()
	}
	if !stillCurrent() {
		return false, nil
	}
	if f.promoteErr != nil {
		return false, f.promoteErr
	}
	f.expiries = append(f.expiries, models.MessageExpiry{GuildID: f.guildID, ChannelID: f.channelID, MessageID: id, Source: models.MessageExpirySourceMusicURLNotice, CreatedAt: createdAt, ExpiresAt: expiresAt, AvailableAt: expiresAt, ConfigGeneration: f.armedGeneration})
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

func (s panelNoticeFixtureStore) RetireClaimedMusicNoticeIntent(context.Context, string, string, func() bool) (bool, error) {
	s.t.Fatal("panel send must not retire a recovery lease")
	return false, nil
}

func (s panelNoticeFixtureStore) ClaimDueMusicNoticeIntent(context.Context, []string) (*models.MusicNoticeIntent, database.CleanupTopologyVersion, error) {
	s.t.Error("panel send must not claim intent inline")
	return nil, database.CleanupTopologyVersion{}, nil
}

func (s panelNoticeFixtureStore) RescheduleMusicNoticeIntent(context.Context, string, string, string, time.Duration, func() bool) (bool, error) {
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
	if row.GuildID != "guild-1" || row.ChannelID != f.channelID || row.MessageID != snowflakeID(panelNoticeTestCreatedAt) || row.Source != models.MessageExpirySourceMusicURLNotice || row.ConfigGeneration != 1 || !row.CreatedAt.Equal(panelNoticeTestCreatedAt) || !row.ExpiresAt.Equal(expires) || !row.AvailableAt.Equal(expires) {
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
							wantCalls = append(wantCalls, "topology", "history", "arm", "channel", "promote")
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
				if !slices.Equal(f.calls, []string{"ack", "interaction", "topology", "history", "arm", "channel", "promote"}) || len(f.replies) != 1 || !f.replies[0].Ephemeral {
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
		if !slices.Equal(f.calls, []string{"ack", "interaction", "interaction", "topology", "history", "arm", "channel", "promote"}) || len(f.replies) != 2 || !f.replies[1].Ephemeral {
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
				if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > musicPanelNoticeAbandonTimeout || cleanup.Err() != nil {
					t.Errorf("cleanup needs a live, short deadline: deadline=%v ok=%v err=%v", deadline, ok, cleanup.Err())
				}
				return test.abandonErr
			}
			err := f.bot.sendDurableMusicPanelFailureNotice(ctx, "guild-1", f.channelID, "user-1", 1, commandMessageSpec{})
			if !errors.Is(err, context.Canceled) || !slices.Equal(f.calls, []string{"topology", "history", "arm", "abandon"}) ||
				(f.armedMarker != "") != (test.abandonErr != nil) || len(f.notices) != 0 || len(f.expiries) != 0 {
				t.Fatalf("err=%v calls=%q armed=%v notices=%d expiries=%d", err, f.calls, f.armedMarker != "", len(f.notices), len(f.expiries))
			}
		})
	}
}

func TestMusicPanelDurableNoticeRefusesDispatchAfterAcknowledgedArm(t *testing.T) {
	const guild, channel, requester = "guild-1", "6001", "7002"
	for _, tc := range []struct {
		name    string
		rejoin  bool
		wantErr error
	}{
		{name: "guild rejoin", rejoin: true, wantErr: errMusicNoticeDiscordDispatchRefused},
		{name: "canceled during rate wait", wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPanelFailureNoticeFixture(t)
			f.channelID, f.botUserID = channel, "7001"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			key := guild + ":" + channel
			old := requireOpenCleanupTopology(t, f.bot, key)
			f.abandon = func(cleanup context.Context) error {
				deadline, ok := cleanup.Deadline()
				if !ok || time.Until(deadline) > musicPanelNoticeAbandonTimeout || cleanup.Err() != nil {
					t.Fatalf("abandonment did not get a live, bounded context: deadline=%v err=%v", deadline, cleanup.Err())
				}
				return nil
			}
			f.bot.runtime = musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
				if request.Method != http.MethodGet {
					t.Fatalf("refused notice reached transport: %s", request.Method)
				}
				f.calls = append(f.calls, "history")
				return musicNoticeTestResponse(http.StatusOK, `[ {"id":"105","channel_id":"6001"} ]`)
			}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{
				RateLimiter: disgorest.NewNoopRateLimiter(),
				wait: func(_ context.Context, endpoint *disgorest.CompiledEndpoint) error {
					if endpoint.Endpoint.Method != http.MethodPost {
						return nil
					}
					if f.armedMarker == "" {
						t.Fatal("POST started without an acknowledged arm")
					}
					f.calls = append(f.calls, "post wait")
					if !tc.rejoin {
						cancel()
						return nil
					}
					scope := cleanupTopologyScope{guildID: guild}
					inbox := &f.bot.cleanupTopology.inbox
					now := time.Now()
					if !f.bot.publishCleanupTopology(scope, true) {
						t.Fatal("guild removal not published")
					}
					f.bot.settleCleanupTopologyReceipt(requireCleanupTopologyHead(t, inbox, now, scope, true), time.Time{})
					if !f.bot.publishCleanupTopology(scope, false) {
						t.Fatal("guild rejoin not published")
					}
					f.bot.settleCleanupTopologyReceipt(requireCleanupTopologyHead(t, inbox, now, scope, false), time.Time{})
					if fresh := requireOpenCleanupTopology(t, f.bot, key); fresh == old {
						t.Fatal("rejoined guild did not open a successor topology")
					}
					return nil
				},
			}))
			spec := newCommandEmbedMessageSpec("error", "safe description", 1, false)
			err := f.bot.sendDurableMusicPanelFailureNotice(ctx, guild, channel, requester, 1, spec)
			if err != tc.wantErr || !slices.Equal(f.calls, []string{"topology", "history", "arm", "post wait", "abandon"}) || f.armedMarker != "" || len(f.expiries) != 0 {
				t.Fatalf("notice returned %v after %v, armed=%v expiries=%d", err, f.calls, f.armedMarker != "", len(f.expiries))
			}
		})
	}
}

func TestMusicPanelDurableNoticeKeepsAlreadyDispatchedEvidenceAcrossRejoin(t *testing.T) {
	const guild, channel, requester = "guild-1", "6001", "7002"
	for _, tc := range []struct {
		name    string
		lost    bool
		wantErr error
	}{
		{name: "late acknowledged create", wantErr: errMusicNoticeTopologyChanged},
		{name: "response lost after dispatch", lost: true, wantErr: errMusicNoticeDiscordRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPanelFailureNoticeFixture(t)
			f.channelID, f.botUserID = channel, "7001"
			old := requireOpenCleanupTopology(t, f.bot, guild+":"+channel)
			var dispatchedMarker string
			f.bot.runtime = musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
				switch request.Method {
				case http.MethodGet:
					f.calls = append(f.calls, "history")
					return musicNoticeTestResponse(http.StatusOK, `[{"id":"105","channel_id":"6001"}]`)
				case http.MethodPost:
					f.calls = append(f.calls, "post")
					if f.armedMarker == "" || dispatchedMarker != "" {
						t.Fatal("POST must reach the wire at most once with a committed marker")
					}
					dispatchedMarker = f.armedMarker
					var sent struct{ Content string }
					if err := json.NewDecoder(request.Body).Decode(&sent); err != nil || !strings.Contains(sent.Content, dispatchedMarker) {
						t.Fatalf("create did not carry its committed marker: %v", err)
					}
					scope := cleanupTopologyScope{guildID: guild}
					inbox := &f.bot.cleanupTopology.inbox
					for _, removed := range []bool{true, false} {
						if !f.bot.publishCleanupTopology(scope, removed) {
							t.Fatalf("failed to publish topology removed=%t", removed)
						}
						f.bot.settleCleanupTopologyReceipt(requireCleanupTopologyHead(t, inbox, time.Now(), scope, removed), time.Time{})
						f.topologyVersion.Guild++
					}
					if fresh := requireOpenCleanupTopology(t, f.bot, guild+":"+channel); fresh == old {
						t.Fatal("transport did not cross into a new guild lifetime")
					}
					if tc.lost {
						return nil, errors.New("response lost")
					}
					return musicNoticeTestResponse(http.StatusOK, fmt.Sprintf(`{"id":%q,"channel_id":"6001","type":0,"author":{"id":"7001","bot":true},"content":%q}`, snowflakeID(panelNoticeTestCreatedAt), sent.Content))
				default:
					t.Fatalf("unexpected notice request: %s", request.Method)
					return nil, nil
				}
			})
			spec := newCommandEmbedMessageSpec("error", "safe description", 1, false)
			err := f.bot.sendDurableMusicPanelFailureNotice(t.Context(), guild, channel, requester, 1, spec)
			if !errors.Is(err, tc.wantErr) ||
				!slices.Equal(f.calls, []string{"topology", "history", "arm", "post"}) || dispatchedMarker == "" || f.armedMarker != dispatchedMarker || len(f.expiries) != 0 {
				t.Fatalf("notice returned %v after %v, evidence retained=%t expiries=%d", err, f.calls, f.armedMarker == dispatchedMarker && dispatchedMarker != "", len(f.expiries))
			}
		})
	}
}

func TestMusicPanelDurableNoticePublicationVetoesPromotionDuringStoreWait(t *testing.T) {
	const guild = "guild-1"
	f := newPanelFailureNoticeFixture(t)
	var dispatchedMarker string
	f.waitForPromotion = func() {
		dispatchedMarker = f.armedMarker
		// Publication closes the local witness before durable topology changes.
		scope := cleanupTopologyScope{guildID: guild, channelID: f.channelID}
		if !f.bot.publishCleanupTopology(scope, true) {
			t.Fatal("channel removal was not published during promotion")
		}
	}
	err := f.bot.sendDurableMusicPanelFailureNotice(t.Context(), guild, f.channelID, "user-1", 1, commandMessageSpec{})
	if err == nil || !slices.Equal(f.calls, []string{"topology", "history", "arm", "channel", "promote"}) ||
		dispatchedMarker == "" || f.armedMarker != dispatchedMarker || len(f.notices) != 1 || len(f.expiries) != 0 {
		t.Fatalf("notice returned %v after %v, evidence retained=%t notices=%d expiries=%d", err, f.calls, f.armedMarker == dispatchedMarker && dispatchedMarker != "", len(f.notices), len(f.expiries))
	}
}

func TestMusicPanelDurableNoticeIntentFailureBoundaries(t *testing.T) {
	for _, test := range []struct {
		name       string
		inactive   bool
		advance    bool
		historyErr error
		armErr     error
		createErr  error
		promoteErr error
		wantCalls  []string
		wantArmed  bool
		wantErr    error
	}{
		{name: "topology already inactive", inactive: true, wantCalls: []string{"topology"}, wantErr: errMusicNoticeIntentNotArmed},
		{name: "topology advanced during history preflight", advance: true, wantCalls: []string{"topology", "history", "arm"}, wantErr: errMusicNoticeIntentNotArmed},
		{name: "history not verified", historyErr: errors.New("history unavailable"), wantCalls: []string{"topology", "history"}},
		{name: "ambiguous arm commit", armErr: context.DeadlineExceeded, wantCalls: []string{"topology", "history", "arm"}},
		{name: "definitive create rejection", createErr: panelNoticeTestRESTError(http.StatusForbidden, disgorest.JSONErrorCodeGeneral), wantCalls: []string{"topology", "history", "arm", "channel", "abandon"}},
		{name: "Discord response lost", createErr: context.DeadlineExceeded, wantCalls: []string{"topology", "history", "arm", "channel"}, wantArmed: true},
		{name: "expiry write unavailable", promoteErr: errors.New("storage unavailable"), wantCalls: []string{"topology", "history", "arm", "channel", "promote"}, wantArmed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPanelFailureNoticeFixture(t)
			f.topologyInactive, f.advanceTopology = test.inactive, test.advance
			f.historyErr, f.armErr, f.channelSendErr, f.promoteErr = test.historyErr, test.armErr, test.createErr, test.promoteErr
			spec := newCommandEmbedMessageSpec("❌ 오류", "대기열이 가득 찼습니다.", musicCommandErrorColor, false)
			err := f.bot.sendDurableMusicPanelFailureNotice(t.Context(), "guild-1", f.channelID, "user-1", 1, spec)
			if err == nil {
				t.Fatal("expected the injected failure")
			}
			if test.wantErr != nil && !errors.Is(err, test.wantErr) {
				t.Fatalf("notice error = %v, want %v", err, test.wantErr)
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
		topology, open := b.captureCleanupTopology("guild-1:music-text")
		send := b.newMusicURLFailureNoticeSender(topology, open, "user-1", 1)
		b.notifyMusicURLIngressFailure("guild-1", "music-text", "message-1", "user-1", music.ErrQueueFull, send)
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
			if !slices.Equal(f.calls, []string{"ack", "interaction", "topology", "history", "arm", "channel", "interaction"}) || len(f.expiries) != 0 || f.armedMarker == "" {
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
