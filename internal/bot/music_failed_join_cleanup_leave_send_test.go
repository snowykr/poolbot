package bot

import (
	"context"
	"errors"
	"sync"
	"testing"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgogateway "github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"

	"poolbot/internal/disgovoice"
	"poolbot/internal/music"
)

type enteredThenFailedJoinVoiceSession struct {
	manager      disgovoice.Manager
	leaveSendErr error
}

func (s *enteredThenFailedJoinVoiceSession) VoiceStateUpdate(_ context.Context, _ string, channelID string, _ bool, _ bool) error {
	if channelID == "" {
		return s.leaveSendErr
	}
	enteredChannelID := snowflake.ID(22)
	s.manager.HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate{VoiceState: disgodiscord.VoiceState{
		GuildID:   11,
		ChannelID: &enteredChannelID,
		UserID:    33,
		SessionID: "session-1",
	}})
	return errors.New("voice handshake failed")
}

func TestMusicSessionExpectsAFailedJoinLeaveOnlyWhenTheCleanupLeaveWasSent(t *testing.T) {
	tests := []struct {
		name         string
		leaveSendErr error
		wantConsumed bool
	}{
		{name: "cleanup leave sent", wantConsumed: true},
		{name: "cleanup leave send expired", leaveSendErr: context.DeadlineExceeded, wantConsumed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			session := &enteredThenFailedJoinVoiceSession{leaveSendErr: tt.leaveSendErr}
			voiceManager, err := disgovoice.NewManager(session, "33")
			if err != nil {
				t.Fatalf("NewManager returned error: %v", err)
			}
			session.manager = voiceManager
			b := newTestBot()
			b.newMusicVoiceAdapterFn = func() voiceAdapter { return newDisgoVoiceAdapter(voiceManager) }
			b.musicBotVoiceChannelFn = func(string) (string, bool) { return "22", true }
			manager := b.getMusicSessionManager()
			t.Cleanup(manager.Shutdown)

			if err := manager.Enqueue(context.Background(), "11", music.Track{URL: "https://example.test/first", Title: "first", VoiceChannelID: "22"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			waitMusicSessionStopped(t, manager, "11", "failed voice join")

			if got := manager.ConsumeSelfInitiatedVoiceLeave("11", "22"); got != tt.wantConsumed {
				t.Fatalf("music bot leaving the failed join's channel counted as its own leave = %t, want %t", got, tt.wantConsumed)
			}
		})
	}
}

func TestMusicBotExternalLeaveAfterAFailedJoinWhoseCleanupLeaveWasNotSentStopsSession(t *testing.T) {
	voiceSession := &enteredThenFailedJoinVoiceSession{leaveSendErr: context.DeadlineExceeded}
	voiceManager, err := disgovoice.NewManager(voiceSession, "33")
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}
	voiceSession.manager = voiceManager
	b := newTestBot()
	discordSession := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, discordSession)
	b.rememberReadyMusicBotUserID("music-bot")
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	if err := discordSession.State.GuildAdd(&discordGuild{ID: "11", VoiceStates: []*discordVoiceState{
		{GuildID: "11", UserID: "music-bot", ChannelID: "22", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
		{GuildID: "11", UserID: "user-1", ChannelID: "22", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}, Roles: []string{"member-role"}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}
	b.newMusicVoiceAdapterFn = func() voiceAdapter { return newDisgoVoiceAdapter(voiceManager) }
	disgoLifecycle := musicSessionVoiceLifecycle{bot: b}
	allQueued := make(chan struct{})
	var firstJoin sync.Once
	lifecycle := music.VoiceLifecycleFunc(func(ctx context.Context, guildID, channelID string) (music.VoiceConnection, error) {
		first := false
		firstJoin.Do(func() { first = true })
		if first {
			select {
			case <-allQueued:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return disgoLifecycle.Join(ctx, guildID, channelID)
		}
		return &recordingMusicVoiceConnection{guildID: guildID, channelID: channelID}, nil
	})
	started := make(chan music.Track, 4)
	player := music.TrackPlayerFunc(func(ctx context.Context, _ music.VoiceConnection, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	manager := music.NewSessionManager(nil, music.WithVoiceLifecycle(lifecycle, player), music.WithLogCallback(b.handleMusicSessionLogEvent), music.WithOwnVoiceChannel(func(string) (string, bool) { return "22", true }))
	b.musicSessionManager = manager
	t.Cleanup(manager.Shutdown)
	for _, title := range []string{"join-fails", "plays"} {
		if err := manager.Enqueue(context.Background(), "11", music.Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: "22"}); err != nil {
			t.Fatalf("enqueue %s returned error: %v", title, err)
		}
	}
	close(allQueued)
	if got := waitMusicVoiceEmptyTrackTitle(t, started); got != "plays" {
		t.Fatalf("started track = %q, want the track queued after the failed join", got)
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "11", UserID: "music-bot", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "11", UserID: "music-bot", ChannelID: "22", Member: &discordMember{User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"bot-role"}}},
	})

	waitMusicSessionStopped(t, manager, "11", "external leave after a failed join whose cleanup leave was not sent")
}
