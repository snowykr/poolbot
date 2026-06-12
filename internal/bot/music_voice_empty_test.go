package bot

import (
	"context"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestMusicVoiceEmptyStopClearsQueueAndPreventsRejoin(t *testing.T) {
	b := newTestBot()
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	started := make(chan music.Track, 2)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/next", Title: "next", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue next returned error: %v", err)
	}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
		{GuildID: "guild-1", UserID: "helper-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "helper-bot", Bot: true}, Roles: []string{"bot-role"}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}, Roles: []string{"member-role"}}},
	})

	waitMusicSessionStopped(t, manager, "guild-1", "empty stop")
	select {
	case track := <-started:
		t.Fatalf("empty stop started queued track %q", track.Title)
	default:
	}
}

func TestMusicVoiceEmptyStopClearsSessionWhenMusicBotLeavesTarget(t *testing.T) {
	b := newTestBot()
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	started := make(chan music.Track, 2)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	defer manager.Stop("guild-1")

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/next", Title: "next", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue next returned error: %v", err)
	}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "helper-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "helper-bot", Bot: true}, Roles: []string{"bot-role"}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "music-bot", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
	})

	waitMusicSessionStopped(t, manager, "guild-1", "music bot leave")
	select {
	case track := <-started:
		t.Fatalf("music bot leave started queued track %q", track.Title)
	default:
	}
}

func TestMusicVoiceEmptyStopKeepsSessionWhenHumanRemains(t *testing.T) {
	b := newTestBot()
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	started := make(chan music.Track, 1)
	release := make(chan struct{})
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	b.musicSessionManager = manager
	defer manager.Stop("guild-1")
	defer close(release)

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
		{GuildID: "guild-1", UserID: "user-2", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-2", Bot: false}, Roles: []string{"member-role"}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}, Roles: []string{"member-role"}}},
	})

	snapshot := manager.Snapshot("guild-1")
	if snapshot.Current == nil || !snapshot.Playing {
		t.Fatalf("expected music session to remain active while a human remains, got %+v", snapshot)
	}
}
func TestMusicVoiceEmptyStopTrustsKnownMusicBotVoiceStateWithoutMember(t *testing.T) {
	b := newTestBot()
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	started := make(chan music.Track, 2)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/next", Title: "next", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue next returned error: %v", err)
	}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1"},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}, Roles: []string{"member-role"}}},
	})

	waitMusicSessionStopped(t, manager, "guild-1", "sparse known music bot stop")
	select {
	case track := <-started:
		t.Fatalf("empty stop started queued track %q", track.Title)
	default:
	}
}
func TestMusicVoiceEmptyStopDoesNotBlockVoiceStateHandler(t *testing.T) {
	b := newTestBot()
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	started := make(chan music.Track, 1)
	cancelObserved := make(chan struct{})
	releasePlayback := make(chan struct{})
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		close(cancelObserved)
		<-releasePlayback
		return ctx.Err()
	})
	b.musicSessionManager = manager
	defer func() {
		close(releasePlayback)
		manager.Stop("guild-1")
	}()

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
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
	case <-cancelObserved:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music stop cancellation")
	}
	select {
	case <-returned:
	case <-time.After(25 * time.Millisecond):
		t.Fatal("voice-state handler blocked on music session stop")
	}
}

func waitMusicVoiceEmptyTrackTitle(t *testing.T, started <-chan music.Track) string {
	t.Helper()
	select {
	case track := <-started:
		return track.Title
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music track start")
		return ""
	}
}

func waitMusicSessionStopped(t *testing.T, manager *music.SessionManager, guildID, context string) {
	t.Helper()
	deadline := time.After(time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		snapshot := manager.Snapshot(guildID)
		if snapshot.Current == nil && len(snapshot.Queue) == 0 && !snapshot.Playing && manager.CurrentTargetVoiceChannelID(guildID) == "" {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for stopped music session after %s: snapshot=%+v target=%q", context, snapshot, manager.CurrentTargetVoiceChannelID(guildID))
		case <-ticker.C:
		}
	}
}
