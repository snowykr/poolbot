package bot

import (
	"context"
	"errors"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgogateway "github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"

	"poolbot/internal/disgovoice"
	"poolbot/internal/music"
)

func TestMusicBotKickedDuringFirstVoiceJoinStopsSession(t *testing.T) {
	tests := []struct {
		name            string
		ownVoiceChannel music.OwnVoiceChannelFunc
	}{
		{name: "without knowing where the bot is"},
		{name: "bot had already reached the channel", ownVoiceChannel: musicBotInVoiceChannel("voice-1")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newOwnLeaveMusicHarness(t, func(h *ownLeaveMusicHarness) {
				h.holdFirstJoin = make(chan struct{})
				h.failFirstJoin = true
				h.ownVoiceChannel = tt.ownVoiceChannel
			})
			harness.enqueue(t, "first", "second")
			select {
			case <-harness.firstJoinEntered:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for the first voice join to begin")
			}

			harness.deliverMusicBotVoiceState("voice-1", "")
			close(harness.holdFirstJoin)

			waitMusicSessionStopped(t, harness.manager, "guild-1", "kick during the first voice join")
			select {
			case track := <-harness.started:
				t.Fatalf("kick during the first voice join started queued track %q", track.Title)
			default:
			}
			if harness.manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1") {
				t.Fatal("session still expected a leave of its own after the kick ended the join")
			}
		})
	}
}

func TestMusicBotKickedAgainSoonAfterKickAndReAddStopsSession(t *testing.T) {
	harness := newOwnLeaveMusicHarness(t, func(*ownLeaveMusicHarness) {})
	harness.enqueue(t, "first")
	harness.mustStart(t, "first")
	harness.deliverMusicBotVoiceState("voice-1", "")
	waitMusicSessionStopped(t, harness.manager, "guild-1", "first kick")

	harness.enqueue(t, "re-added", "queued")
	harness.mustStart(t, "re-added")
	harness.deliverMusicBotVoiceState("voice-1", "")

	waitMusicSessionStopped(t, harness.manager, "guild-1", "second kick right after the first")
	select {
	case track := <-harness.started:
		t.Fatalf("second kick started queued track %q", track.Title)
	default:
	}
}

func TestMusicBotKickSeenAsVoiceGatewayCloseBeforeVoiceStateStopsSession(t *testing.T) {
	transportFailure := &music.RecoverableTransportPlaybackError{SentPackets: 12, ResumeMS: 240, Classification: "udp_write", Err: errors.New("udp write closed")}
	tests := []struct {
		name   string
		titles []string
	}{
		{name: "more tracks queued", titles: []string{"bad", "good-1", "good-2"}},
		{name: "only the failed track pending its retry", titles: []string{"bad"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			allowFailure := make(chan struct{})
			var harness *ownLeaveMusicHarness
			harness = newOwnLeaveMusicHarness(t, func(h *ownLeaveMusicHarness) {
				h.allowTrackFailure = allowFailure
				h.failTracksWith = []error{transportFailure}
				h.ownVoiceChannel = musicBotInVoiceChannel("voice-1")
				h.duringTeardown = func() {
					harness.bot.logMusicVoiceGatewayCloseDiagnostics("guild-1", "voice-1", false, errors.New("websocket: close 4014: Disconnected"))
				}
				h.leaveDuringTeardown = true
			})
			harness.enqueue(t, tt.titles...)
			harness.mustStart(t, "bad")
			snapshot := harness.manager.Snapshot("guild-1")
			if snapshot.Current == nil || snapshot.Current.Title != "bad" || len(snapshot.Queue) != len(tt.titles)-1 {
				t.Fatalf("before kick: snapshot = %+v, want %q active then queued", snapshot, tt.titles)
			}
			for i, track := range snapshot.Queue {
				if track.Title != tt.titles[i+1] {
					t.Fatalf("before kick: queued track %d = %q, want %q", i, track.Title, tt.titles[i+1])
				}
			}
			close(allowFailure)

			waitMusicSessionStopped(t, harness.manager, "guild-1", "kick reported by the voice gateway close")
			select {
			case track := <-harness.started:
				t.Fatalf("kick reported by the voice gateway close started track %q", track.Title)
			default:
			}
		})
	}
}

func TestMusicBotRemovedFromVoiceChannelDropsPendingFailureNoticeInsteadOfSendingIt(t *testing.T) {
	transportFailure := &music.RecoverableTransportPlaybackError{SentPackets: 12, ResumeMS: 240, Classification: "udp_write", Err: errors.New("udp write closed")}
	harness := newOwnLeaveMusicHarness(t, func(h *ownLeaveMusicHarness) {
		h.failTracksWith = []error{transportFailure}
		h.ownVoiceChannel = musicBotInVoiceChannel("")
	})
	track := music.Track{GuildID: "guild-1", RequestedByID: "user-1", URL: "https://example.test/kicked", Title: "kicked", VoiceChannelID: "voice-1", QueueItemID: "queue-1"}
	failureNotices := make(chan commandMessageSpec, 1)
	harness.bot.registerMusicPlaybackFailureNotifierWithFailureSender(track, commandInteractionHandle{guildID: "guild-1"}, "panel-1", nil, func(spec commandMessageSpec) error {
		failureNotices <- spec
		return nil
	})

	if err := harness.manager.Enqueue(context.Background(), "guild-1", track); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	harness.mustStart(t, "kicked")
	waitMusicSessionStopped(t, harness.manager, "guild-1", "removal from the voice channel")

	deadline := time.After(time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for pendingMusicPlaybackFailureNotifiers(harness.bot) > 0 {
		select {
		case <-failureNotices:
			t.Fatal("removal from the voice channel was reported to the requester as a playback failure")
		case <-deadline:
			t.Fatal("failure notice for the stopped session was left pending")
		case <-ticker.C:
		}
	}
	select {
	case <-failureNotices:
		t.Fatal("removal from the voice channel was reported to the requester as a playback failure")
	default:
	}
}

func pendingMusicPlaybackFailureNotifiers(b *Bot) int {
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	return len(b.musicPlaybackFailureNotifiers)
}

type failFirstJoinMusicVoiceAdapter struct {
	failed  bool
	failure error
}

func (a *failFirstJoinMusicVoiceAdapter) Join(context.Context, string, string, bool, bool) (voiceConnection, error) {
	if !a.failed {
		a.failed = true
		return nil, a.failure
	}
	return &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}, nil
}

func TestMusicSessionManagerAsksBotWhereMusicBotIs(t *testing.T) {
	b := newTestBot()
	adapter := &failFirstJoinMusicVoiceAdapter{failure: &disgovoice.JoinCleanupLeaveError{ChannelID: "voice-1", Err: errors.New("voice handshake timed out")}}
	b.newMusicVoiceAdapterFn = func() voiceAdapter { return adapter }
	b.musicBotVoiceChannelFn = func(guildID string) (string, bool) { return "voice-1", guildID == "guild-1" }
	manager := b.getMusicSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/first", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	waitMusicSessionStopped(t, manager, "guild-1", "failed voice join")

	if !manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1") {
		t.Fatal("leave of a failed join was not attributed to the session although the bot reported being in the channel")
	}
}

type statusOnlyDisgoGateway struct {
	disgogateway.Gateway
	status disgogateway.Status
}

func (g statusOnlyDisgoGateway) Status() disgogateway.Status { return g.status }

func TestDisgoOwnVoiceChannelLookupReportsCachedMusicBotVoiceState(t *testing.T) {
	const (
		guildID   = snowflake.ID(1001)
		channelID = snowflake.ID(2002)
		selfID    = snowflake.ID(3003)
	)
	voiceChannel := channelID
	tests := []struct {
		name          string
		status        disgogateway.Status
		selfKnown     bool
		guildCached   bool
		voiceState    *disgodiscord.VoiceState
		lookupGuildID string
		wantChannelID string
		wantKnown     bool
	}{
		{name: "in a voice channel", status: disgogateway.StatusReady, selfKnown: true, guildCached: true, voiceState: &disgodiscord.VoiceState{GuildID: guildID, UserID: selfID, ChannelID: &voiceChannel}, lookupGuildID: "1001", wantChannelID: "2002", wantKnown: true},
		{name: "not in voice", status: disgogateway.StatusReady, selfKnown: true, guildCached: true, lookupGuildID: "1001", wantKnown: true},
		{name: "gateway not ready", status: disgogateway.StatusResuming, selfKnown: true, guildCached: true, voiceState: &disgodiscord.VoiceState{GuildID: guildID, UserID: selfID, ChannelID: &voiceChannel}, lookupGuildID: "1001"},
		{name: "guild not cached", status: disgogateway.StatusReady, selfKnown: true, lookupGuildID: "1001"},
		{name: "self user not cached", status: disgogateway.StatusReady, guildCached: true, lookupGuildID: "1001"},
		{name: "invalid guild id", status: disgogateway.StatusReady, selfKnown: true, guildCached: true, lookupGuildID: "guild-1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			caches := disgocache.New(disgocache.WithCaches(disgocache.FlagGuilds, disgocache.FlagVoiceStates))
			if tt.selfKnown {
				caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: selfID, Bot: true}})
			}
			if tt.guildCached {
				caches.AddGuild(disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: guildID}})
			}
			if tt.voiceState != nil {
				caches.AddVoiceState(*tt.voiceState)
			}
			client := &disgobot.Client{Caches: caches, Gateway: statusOnlyDisgoGateway{status: tt.status}}

			gotChannelID, gotKnown := disgoOwnVoiceChannelLookup(client)(tt.lookupGuildID)

			if gotChannelID != tt.wantChannelID || gotKnown != tt.wantKnown {
				t.Fatalf("lookup = (%q, %t), want (%q, %t)", gotChannelID, gotKnown, tt.wantChannelID, tt.wantKnown)
			}
		})
	}

	t.Run("no music client", func(t *testing.T) {
		if channelID, known := disgoOwnVoiceChannelLookup(nil)("1001"); channelID != "" || known {
			t.Fatalf("lookup = (%q, %t), want unknown", channelID, known)
		}
	})
}
