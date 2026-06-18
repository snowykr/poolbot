package bot

import (
	"context"
	"testing"
	"time"

	"poolbot/internal/music"
)

func TestMusicPlaybackFailureNotifierCleanupOnBotAloneRequestStop(t *testing.T) {
	b := newTestBot()
	manager, track, cleanup := newActiveMusicSessionForNotifierCleanup(t)
	defer cleanup()
	b.musicSessionManager = manager
	b.setReadyMusicBotUserIDForTest("music-bot")
	b.registerMusicPlaybackFailureNotifier(track, commandInteractionHandle{}, "panel-1")

	b.stopMusicSessionIfVoiceChannelHasNoHumansHandle(liveVoiceStateHandle{
		guildID:           track.GuildID,
		userID:            "music-bot",
		previousChannelID: track.VoiceChannelID,
		currentChannelID:  "",
	})

	if got := b.musicPlaybackFailureNotifierCountForTest(); got != 0 {
		t.Fatalf("expected bot-alone request stop to clear playback failure notifiers, got %d", got)
	}
}

func TestMusicPlaybackFailureNotifierCleanupOnGatewayCloseRequestStop(t *testing.T) {
	b := newTestBot()
	manager, track, cleanup := newActiveMusicSessionForNotifierCleanup(t)
	defer cleanup()
	b.musicSessionManager = manager
	b.registerMusicPlaybackFailureNotifier(track, commandInteractionHandle{}, "panel-1")

	b.logVoiceGatewayCloseDiagnostics(track.GuildID, track.VoiceChannelID, false, context.Canceled)

	if got := b.musicPlaybackFailureNotifierCountForTest(); got != 0 {
		t.Fatalf("expected gateway-close request stop to clear playback failure notifiers, got %d", got)
	}
}

func TestMusicPlaybackFailureNotifierCleanupOnShutdown(t *testing.T) {
	b := newTestBot()
	manager, track, cleanup := newActiveMusicSessionForNotifierCleanup(t)
	defer cleanup()
	b.musicSessionManager = manager
	b.registerMusicPlaybackFailureNotifier(track, commandInteractionHandle{}, "panel-1")
	otherTrack := track
	otherTrack.GuildID = "guild-2"
	otherTrack.QueueItemID = "queue-2"
	b.registerMusicPlaybackFailureNotifier(otherTrack, commandInteractionHandle{}, "panel-2")

	b.shutdownMusicSessionManager()

	if got := b.musicPlaybackFailureNotifierCountForTest(); got != 0 {
		t.Fatalf("expected shutdown to clear all playback failure notifiers, got %d", got)
	}
}

func newActiveMusicSessionForNotifierCleanup(t *testing.T) (*music.SessionManager, music.Track, func()) {
	t.Helper()
	started := make(chan struct{})
	release := make(chan struct{})
	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		select {
		case <-started:
		default:
			close(started)
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	track := music.Track{
		GuildID:        "guild-1",
		URL:            "https://example.test/track",
		Title:          "track",
		RequestedByID:  "user-1",
		VoiceChannelID: "voice-1",
		QueueItemID:    "queue-1",
	}
	if err := manager.Enqueue(context.Background(), track.GuildID, track); err != nil {
		t.Fatalf("enqueue music track returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active music session fixture")
	}
	cleanup := func() {
		close(release)
		manager.Shutdown()
	}
	return manager, track, cleanup
}

func (b *Bot) setReadyMusicBotUserIDForTest(userID string) {
	b.readyMusicBotUserIDMux.Lock()
	b.readyMusicBotUserID = userID
	b.readyMusicBotUserIDMux.Unlock()
}

func (b *Bot) musicPlaybackFailureNotifierCountForTest() int {
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	count := 0
	for _, notifiers := range b.musicPlaybackFailureNotifiers {
		count += len(notifiers)
	}
	return count
}
