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

	snapshot := manager.Snapshot("guild-1")
	if snapshot.Current != nil || len(snapshot.Queue) != 0 || snapshot.Playing {
		t.Fatalf("expected stopped empty music session, got %+v", snapshot)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("target voice channel after empty stop = %q, want empty", got)
	}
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

	snapshot := manager.Snapshot("guild-1")
	if snapshot.Current != nil || len(snapshot.Queue) != 0 || snapshot.Playing {
		t.Fatalf("expected stopped music session after music bot left, got %+v", snapshot)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("target voice channel after music bot leave = %q, want empty", got)
	}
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

	snapshot := manager.Snapshot("guild-1")
	if snapshot.Current != nil || len(snapshot.Queue) != 0 || snapshot.Playing {
		t.Fatalf("expected stopped empty music session with sparse known music bot, got %+v", snapshot)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("target voice channel after sparse known music bot stop = %q, want empty", got)
	}
	select {
	case track := <-started:
		t.Fatalf("empty stop started queued track %q", track.Title)
	default:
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
