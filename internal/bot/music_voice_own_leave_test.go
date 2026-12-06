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

	mu                   sync.Mutex
	release              map[string]chan struct{}
	leaveDuringTeardown  bool
	failFirstJoin        bool
	failFirstTrackWith   error
	failedFirstJoinOnce  sync.Once
	failedFirstTrackOnce sync.Once
}

type ownLeaveMusicConn struct {
	harness *ownLeaveMusicHarness
}

func (c *ownLeaveMusicConn) GuildID() string   { return "guild-1" }
func (c *ownLeaveMusicConn) ChannelID() string { return "voice-1" }
func (c *ownLeaveMusicConn) Disconnect() error {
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
		bot:     b,
		started: make(chan music.Track, 8),
		release: make(map[string]chan struct{}),
	}
	configure(harness)
	lifecycle := music.VoiceLifecycleFunc(func(context.Context, string, string) (music.VoiceConnection, error) {
		failed := false
		if harness.failFirstJoin {
			harness.failedFirstJoinOnce.Do(func() { failed = true })
		}
		if failed {
			harness.deliverMusicBotVoiceState("voice-1", "")
			return nil, errors.New("voice join timed out")
		}
		return &ownLeaveMusicConn{harness: harness}, nil
	})
	player := music.TrackPlayerFunc(func(ctx context.Context, _ music.VoiceConnection, track music.Track) error {
		harness.started <- track
		failed := false
		if harness.failFirstTrackWith != nil {
			harness.failedFirstTrackOnce.Do(func() { failed = true })
		}
		if failed {
			return harness.failFirstTrackWith
		}
		select {
		case <-harness.releaseFor(track.Title):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	harness.manager = music.NewSessionManager(nil, music.WithVoiceLifecycle(lifecycle, player))
	b.musicSessionManager = harness.manager
	t.Cleanup(harness.manager.Shutdown)
	return harness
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
	tests := []struct {
		name              string
		configure         func(*ownLeaveMusicHarness)
		resumedTitle      string
		leaveAfterResumed bool
	}{
		{
			name: "leave arrives before rejoin after failed track",
			configure: func(h *ownLeaveMusicHarness) {
				h.failFirstTrackWith = plainFailure
				h.leaveDuringTeardown = true
			},
			resumedTitle: "good-1",
		},
		{
			name:              "leave arrives after rejoin after failed track",
			configure:         func(h *ownLeaveMusicHarness) { h.failFirstTrackWith = plainFailure },
			resumedTitle:      "good-1",
			leaveAfterResumed: true,
		},
		{
			name:         "leave from a failed join that closed its own connection",
			configure:    func(h *ownLeaveMusicHarness) { h.failFirstJoin = true },
			resumedTitle: "good-1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newOwnLeaveMusicHarness(t, tt.configure)
			harness.enqueue(t, "bad", "good-1", "good-2")
			if !harness.failFirstJoin {
				harness.mustStart(t, "bad")
			}
			harness.mustStart(t, tt.resumedTitle)
			if tt.leaveAfterResumed {
				harness.deliverMusicBotVoiceState("voice-1", "")
			}

			close(harness.releaseFor(tt.resumedTitle))
			harness.mustStart(t, "good-2")
			close(harness.releaseFor("good-2"))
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
			configure:    func(h *ownLeaveMusicHarness) { h.failFirstTrackWith = errors.New("yt-dlp stream failed") },
			resumedTitle: "good-1",
			deliver:      func(h *ownLeaveMusicHarness) { h.deliverMusicBotVoiceState("voice-1", "voice-2") },
		},
		{
			name: "leave observed while reconnecting after a voice transport failure",
			configure: func(h *ownLeaveMusicHarness) {
				h.failFirstTrackWith = transportFailure
				h.leaveDuringTeardown = true
			},
			deliver: func(*ownLeaveMusicHarness) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newOwnLeaveMusicHarness(t, tt.configure)
			harness.enqueue(t, "bad", "good-1", "good-2")
			harness.mustStart(t, "bad")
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
