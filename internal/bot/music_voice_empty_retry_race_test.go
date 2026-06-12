package bot

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestMusicVoiceEmptyStopRecordsStopIntentBeforeHiddenRetryRejoins(t *testing.T) {
	previousProcs := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(previousProcs) })

	b := newTestBot()
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	lifecycle := newIssue38HiddenRetryLifecycle()
	started := make(chan music.Track, 2)
	manager := music.NewSessionManager(nil, music.WithVoiceLifecycle(lifecycle, music.TrackPlayerFunc(func(ctx context.Context, _ music.VoiceConnection, track music.Track) error {
		started <- track
		attempt, ok := music.PlaybackAttemptFromContext(ctx)
		if !ok || attempt.ResumeAttempt == 0 {
			return &music.RecoverableTransportPlaybackError{SentPackets: 12, ResumeMS: 240, ResumeAttempt: 0, Classification: "udp_write", Err: errors.New("udp write closed")}
		}
		<-ctx.Done()
		return ctx.Err()
	})))
	b.musicSessionManager = manager
	t.Cleanup(func() {
		lifecycle.release()
		manager.Stop("guild-1")
	})

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	select {
	case <-lifecycle.disconnectStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first disconnect after hidden retry was installed")
	}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
		{GuildID: "guild-1", UserID: "helper-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "helper-bot", Bot: true}, Roles: []string{"bot-role"}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	returned := make(chan struct{})
	go func() {
		b.onVoiceStateUpdate(&discordVoiceStateUpdate{
			VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
			BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}, Roles: []string{"member-role"}}},
		})
		close(returned)
	}()

	select {
	case <-returned:
	case <-time.After(25 * time.Millisecond):
		t.Fatal("voice-state handler blocked while recording empty music stop intent")
	}
	select {
	case <-lifecycle.retryJoinStarted:
		t.Fatal("hidden retry rejoined before the blocked first disconnect was released")
	default:
	}

	lifecycle.release()
	select {
	case <-lifecycle.retryJoinStarted:
		t.Fatal("hidden retry rejoined after empty voice-state stop; stop intent was not recorded before retry resumed")
	case track := <-started:
		t.Fatalf("hidden retry playback started after empty voice-state stop: %q", track.Title)
	case <-time.After(25 * time.Millisecond):
	}
	waitMusicSessionStopped(t, manager, "guild-1", "empty stop hidden retry")
}

type issue38HiddenRetryLifecycle struct {
	disconnectStarted chan struct{}
	releaseDisconnect chan struct{}
	retryJoinStarted  chan struct{}
	disconnectOnce    sync.Once
	releaseOnce       sync.Once
	joins             atomic.Int32
}

func newIssue38HiddenRetryLifecycle() *issue38HiddenRetryLifecycle {
	return &issue38HiddenRetryLifecycle{
		disconnectStarted: make(chan struct{}),
		releaseDisconnect: make(chan struct{}),
		retryJoinStarted:  make(chan struct{}, 1),
	}
}

func (l *issue38HiddenRetryLifecycle) Join(context.Context, string, string) (music.VoiceConnection, error) {
	if l.joins.Add(1) == 2 {
		select {
		case l.retryJoinStarted <- struct{}{}:
		default:
		}
	}
	return &issue38HiddenRetryConn{lifecycle: l, guildID: "guild-1", channelID: "voice-1"}, nil
}

func (l *issue38HiddenRetryLifecycle) release() {
	l.releaseOnce.Do(func() { close(l.releaseDisconnect) })
}

type issue38HiddenRetryConn struct {
	lifecycle *issue38HiddenRetryLifecycle
	guildID   string
	channelID string
}

func (c *issue38HiddenRetryConn) GuildID() string   { return c.guildID }
func (c *issue38HiddenRetryConn) ChannelID() string { return c.channelID }
func (c *issue38HiddenRetryConn) Disconnect() error {
	c.lifecycle.disconnectOnce.Do(func() { close(c.lifecycle.disconnectStarted) })
	<-c.lifecycle.releaseDisconnect
	return nil
}
