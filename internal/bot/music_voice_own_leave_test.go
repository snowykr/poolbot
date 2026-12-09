package bot

import (
	"context"
	"errors"
	"sync"
	"testing"

	"poolbot/internal/music"
)

type ownLeaveMusicHarness struct {
	bot     *Bot
	manager *music.SessionManager
	started chan music.Track

	mu                  sync.Mutex
	release             map[string]chan struct{}
	leaveDuringTeardown bool
	duringTeardown      func()
	failFirstJoin       bool
	firstJoinFailure    error
	holdFirstJoin       chan struct{}
	firstJoinEntered    chan struct{}
	failTracksWith      []error
	allowTrackFailure   <-chan struct{}
	failedTracks        int
	ownVoiceChannel     music.OwnVoiceChannelFunc
	firstJoinOnce       sync.Once
}

func musicBotInVoiceChannel(channelID string) music.OwnVoiceChannelFunc {
	return func(string) (string, bool) { return channelID, true }
}

type ownLeaveMusicConn struct {
	harness *ownLeaveMusicHarness
}

func (c *ownLeaveMusicConn) GuildID() string   { return "guild-1" }
func (c *ownLeaveMusicConn) ChannelID() string { return "voice-1" }
func (c *ownLeaveMusicConn) Disconnect() error {
	if c.harness.duringTeardown != nil {
		c.harness.duringTeardown()
	}
	if c.harness.leaveDuringTeardown {
		c.harness.deliverMusicBotVoiceState("voice-1", "")
	}
	return nil
}

func newOwnLeaveMusicHarness(t *testing.T, configure func(*ownLeaveMusicHarness)) *ownLeaveMusicHarness {
	t.Helper()
	b := newTestBot()
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}, Roles: []string{"member-role"}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	harness := &ownLeaveMusicHarness{
		bot:              b,
		started:          make(chan music.Track, 8),
		release:          make(map[string]chan struct{}),
		firstJoinEntered: make(chan struct{}),
	}
	configure(harness)
	lifecycle := music.VoiceLifecycleFunc(func(context.Context, string, string) (music.VoiceConnection, error) {
		first := false
		harness.firstJoinOnce.Do(func() { first = true })
		if first {
			close(harness.firstJoinEntered)
			if harness.holdFirstJoin != nil {
				<-harness.holdFirstJoin
			}
			if harness.firstJoinFailure != nil {
				return nil, harness.firstJoinFailure
			}
			if harness.failFirstJoin {
				return nil, errors.New("voice join timed out")
			}
		}
		return &ownLeaveMusicConn{harness: harness}, nil
	})
	player := music.TrackPlayerFunc(func(ctx context.Context, _ music.VoiceConnection, track music.Track) error {
		harness.started <- track
		if failure := harness.nextTrackFailure(); failure != nil {
			if harness.allowTrackFailure != nil {
				select {
				case <-harness.allowTrackFailure:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return failure
		}
		select {
		case <-harness.releaseFor(track.Title):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	harness.manager = music.NewSessionManager(nil, music.WithVoiceLifecycle(lifecycle, player), music.WithLogCallback(b.handleMusicSessionLogEvent), music.WithOwnVoiceChannel(func(guildID string) (string, bool) {
		if harness.ownVoiceChannel == nil {
			return "", false
		}
		return harness.ownVoiceChannel(guildID)
	}))
	b.musicSessionManager = harness.manager
	t.Cleanup(harness.manager.Shutdown)
	return harness
}

func (h *ownLeaveMusicHarness) nextTrackFailure() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failedTracks >= len(h.failTracksWith) {
		return nil
	}
	failure := h.failTracksWith[h.failedTracks]
	h.failedTracks++
	return failure
}

func (h *ownLeaveMusicHarness) releaseFor(title string) chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.release[title] == nil {
		h.release[title] = make(chan struct{})
	}
	return h.release[title]
}

func (h *ownLeaveMusicHarness) deliverMusicBotVoiceState(previousChannelID, currentChannelID string) {
	h.bot.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "music-bot", ChannelID: currentChannelID},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "music-bot", ChannelID: previousChannelID, Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
	})
}

func (h *ownLeaveMusicHarness) enqueue(t *testing.T, titles ...string) {
	t.Helper()
	for _, title := range titles {
		if err := h.manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: "voice-1"}); err != nil {
			t.Fatalf("enqueue %s returned error: %v", title, err)
		}
	}
}

func (h *ownLeaveMusicHarness) mustStart(t *testing.T, title string) {
	t.Helper()
	if got := waitMusicVoiceEmptyTrackTitle(t, h.started); got != title {
		t.Fatalf("started track = %q, want %q", got, title)
	}
}

func TestMusicBotOwnLeaveAfterSelfDisconnectKeepsRemainingQueue(t *testing.T) {
	plainFailure := errors.New("yt-dlp stream failed")
	transportFailure := &music.RecoverableTransportPlaybackError{SentPackets: 12, ResumeMS: 240, Classification: "udp_write", Err: errors.New("udp write closed")}
	tests := []struct {
		name              string
		configure         func(*ownLeaveMusicHarness)
		startsBeforeLeave []string
		leaveAfterStarts  bool
		remainingStarts   []string
	}{
		{
			name: "leave arrives before rejoin after failed track",
			configure: func(h *ownLeaveMusicHarness) {
				h.failTracksWith = []error{plainFailure}
				h.leaveDuringTeardown = true
			},
			startsBeforeLeave: []string{"bad", "good-1"},
			remainingStarts:   []string{"good-2"},
		},
		{
			name:              "leave arrives after rejoin after failed track",
			configure:         func(h *ownLeaveMusicHarness) { h.failTracksWith = []error{plainFailure} },
			startsBeforeLeave: []string{"bad", "good-1"},
			leaveAfterStarts:  true,
			remainingStarts:   []string{"good-2"},
		},
		{
			name: "leave from a failed join after the bot reached the channel",
			configure: func(h *ownLeaveMusicHarness) {
				h.firstJoinFailure = &music.JoinCleanupLeaveError{ChannelID: "voice-1", Err: errors.New("voice join timed out")}
				h.ownVoiceChannel = musicBotInVoiceChannel("voice-1")
			},
			startsBeforeLeave: []string{"good-1"},
			leaveAfterStarts:  true,
			remainingStarts:   []string{"good-2"},
		},
		{
			name: "own leave while reconnecting after a voice transport failure",
			configure: func(h *ownLeaveMusicHarness) {
				h.failTracksWith = []error{transportFailure}
				h.leaveDuringTeardown = true
				h.ownVoiceChannel = musicBotInVoiceChannel("voice-1")
			},
			startsBeforeLeave: []string{"bad", "bad"},
			remainingStarts:   []string{"good-1", "good-2"},
		},
		{
			name: "own leaves after a second consecutive voice transport failure",
			configure: func(h *ownLeaveMusicHarness) {
				h.failTracksWith = []error{transportFailure, transportFailure}
				h.leaveDuringTeardown = true
				h.ownVoiceChannel = musicBotInVoiceChannel("voice-1")
			},
			startsBeforeLeave: []string{"bad", "bad", "good-1"},
			remainingStarts:   []string{"good-2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newOwnLeaveMusicHarness(t, tt.configure)
			harness.enqueue(t, "bad", "good-1", "good-2")
			for _, title := range tt.startsBeforeLeave {
				harness.mustStart(t, title)
			}
			if tt.leaveAfterStarts {
				harness.deliverMusicBotVoiceState("voice-1", "")
			}

			close(harness.releaseFor(tt.startsBeforeLeave[len(tt.startsBeforeLeave)-1]))
			for _, title := range tt.remainingStarts {
				harness.mustStart(t, title)
				close(harness.releaseFor(title))
			}
			waitMusicSessionStopped(t, harness.manager, "guild-1", "queue drained")
		})
	}
}

func TestMusicBotExternalLeaveStopsSessionOwnedVoiceConnection(t *testing.T) {
	transportFailure := &music.RecoverableTransportPlaybackError{SentPackets: 12, ResumeMS: 240, Classification: "udp_write", Err: errors.New("udp write closed")}
	tests := []struct {
		name         string
		configure    func(*ownLeaveMusicHarness)
		resumedTitle string
		deliver      func(*ownLeaveMusicHarness)
	}{
		{
			name:      "kicked during steady playback",
			configure: func(*ownLeaveMusicHarness) {},
			deliver:   func(h *ownLeaveMusicHarness) { h.deliverMusicBotVoiceState("voice-1", "") },
		},
		{
			name:         "moved while a self leave is still expected",
			configure:    func(h *ownLeaveMusicHarness) { h.failTracksWith = []error{errors.New("yt-dlp stream failed")} },
			resumedTitle: "good-1",
			deliver:      func(h *ownLeaveMusicHarness) { h.deliverMusicBotVoiceState("voice-1", "voice-2") },
		},
		{
			name: "kick first seen as a voice transport failure",
			configure: func(h *ownLeaveMusicHarness) {
				h.failTracksWith = []error{transportFailure}
				h.leaveDuringTeardown = true
				h.ownVoiceChannel = musicBotInVoiceChannel("")
			},
			deliver: func(*ownLeaveMusicHarness) {},
		},
		{
			name: "leave while reconnecting after a voice transport failure without knowing where the bot is",
			configure: func(h *ownLeaveMusicHarness) {
				h.failTracksWith = []error{transportFailure}
				h.leaveDuringTeardown = true
			},
			deliver: func(*ownLeaveMusicHarness) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			allowFailure := make(chan struct{})
			releaseFailure := sync.OnceFunc(func() { close(allowFailure) })
			defer releaseFailure()
			harness := newOwnLeaveMusicHarness(t, func(h *ownLeaveMusicHarness) {
				tt.configure(h)
				h.allowTrackFailure = allowFailure
			})
			harness.enqueue(t, "bad", "good-1", "good-2")
			harness.mustStart(t, "bad")
			snapshot := harness.manager.Snapshot("guild-1")
			if snapshot.Current == nil || snapshot.Current.Title != "bad" || len(snapshot.Queue) != 2 ||
				snapshot.Queue[0].Title != "good-1" || snapshot.Queue[1].Title != "good-2" {
				t.Fatalf("before voice leave: snapshot = %+v, want bad playing with both successors queued", snapshot)
			}
			releaseFailure()
			if tt.resumedTitle != "" {
				harness.mustStart(t, tt.resumedTitle)
			}

			tt.deliver(harness)

			waitMusicSessionStopped(t, harness.manager, "guild-1", "external music bot leave")
			select {
			case track := <-harness.started:
				t.Fatalf("external music bot leave started queued track %q", track.Title)
			default:
			}
		})
	}
}
