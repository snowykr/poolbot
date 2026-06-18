package bot

import (
	"context"
	"errors"
	"strings"
	"testing"

	"poolbot/internal/music"
)

func TestMusicPlaybackFailureNotifierDiscardLastPreservesOlderDuplicateTrack(t *testing.T) {
	b := newTestBot()
	firstTrack := music.Track{GuildID: "guild-1", RequestedByID: "user-1", URL: "https://example.test/duplicate", QueueItemID: "queue-1"}
	secondTrack := music.Track{GuildID: "guild-1", RequestedByID: "user-1", URL: "https://example.test/duplicate", QueueItemID: "queue-2"}
	firstHandle := commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	secondHandle := commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}

	b.registerMusicPlaybackFailureNotifier(firstTrack, firstHandle, "panel-first")
	b.registerMusicPlaybackFailureNotifier(secondTrack, secondHandle, "panel-second")
	b.discardLastMusicPlaybackFailureNotifierForTrack(secondTrack)

	notifier, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       firstTrack.GuildID,
		RequestedByID: firstTrack.RequestedByID,
		TrackURL:      firstTrack.URL,
		QueueItemID:   firstTrack.QueueItemID,
	})
	if !ok {
		t.Fatal("expected older duplicate notifier to remain after discarding the newest registration")
	}
	if notifier.panelMessageID != "panel-first" {
		t.Fatalf("remaining notifier panel = %q, want panel-first", notifier.panelMessageID)
	}
	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       secondTrack.GuildID,
		RequestedByID: secondTrack.RequestedByID,
		TrackURL:      secondTrack.URL,
		QueueItemID:   secondTrack.QueueItemID,
	}); ok {
		t.Fatal("expected discarded duplicate notifier to stay absent")
	}
}

func TestAddMusicTrackRollsBackPlaybackFailureNotifierOnEnqueueFailure(t *testing.T) {
	b := newTestBot()
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{URL: "https://example.test/song", Title: "song"}, nil
	}
	enqueueErr := errors.New("enqueue failed")
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return enqueueErr
	}
	var registeredTrack music.Track

	_, err := b.addMusicTrack(context.Background(), musicAddTrackRequest{
		GuildID:        "guild-1",
		UserID:         "user-1",
		VoiceChannelID: "voice-1",
		Query:          "https://example.test/song",
		Source:         "test",
		PlaybackFailureNotifier: func(track music.Track) {
			registeredTrack = track
			b.registerMusicPlaybackFailureNotifier(track, commandInteractionHandle{
				guildID: "guild-1",
				inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
			}, "panel-1")
		},
	})
	if !errors.Is(err, enqueueErr) {
		t.Fatalf("addMusicTrack error = %v, want enqueue error", err)
	}
	if strings.TrimSpace(registeredTrack.QueueItemID) == "" {
		t.Fatalf("registered track queue item id = %q, want generated id", registeredTrack.QueueItemID)
	}
	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       registeredTrack.GuildID,
		RequestedByID: registeredTrack.RequestedByID,
		TrackURL:      registeredTrack.URL,
		QueueItemID:   registeredTrack.QueueItemID,
	}); ok {
		t.Fatal("expected enqueue failure to roll back registered playback failure notifier")
	}
}

func TestMusicPlaybackFailureNotifierIgnoresDuplicateURLWithoutQueueItemMatch(t *testing.T) {
	b := newTestBot()
	panelTrack := music.Track{GuildID: "guild-1", RequestedByID: "user-1", URL: "https://example.test/duplicate", QueueItemID: "panel-queue-item"}
	handle := commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	b.registerMusicPlaybackFailureNotifier(panelTrack, handle, "panel-1")

	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       "guild-1",
		RequestedByID: "user-1",
		TrackURL:      panelTrack.URL,
		QueueItemID:   "other-queue-item",
	}); ok {
		t.Fatal("expected duplicate URL with different queue item id not to consume the panel notifier")
	}

	notifier, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       "guild-1",
		RequestedByID: "user-1",
		TrackURL:      panelTrack.URL,
		QueueItemID:   panelTrack.QueueItemID,
	})
	if !ok {
		t.Fatal("expected exact queue item failure to consume panel notifier")
	}
	if notifier.panelMessageID != "panel-1" {
		t.Fatalf("notifier panel = %q, want panel-1", notifier.panelMessageID)
	}
}

func TestMusicPlaybackFailureNotifierDiscardQueueItemLeavesOtherDuplicates(t *testing.T) {
	b := newTestBot()
	firstTrack := music.Track{GuildID: "guild-1", RequestedByID: "user-1", URL: "https://example.test/duplicate", QueueItemID: "queue-1"}
	secondTrack := music.Track{GuildID: "guild-1", RequestedByID: "user-1", URL: "https://example.test/duplicate", QueueItemID: "queue-2"}
	handle := commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	b.registerMusicPlaybackFailureNotifier(firstTrack, handle, "panel-first")
	b.registerMusicPlaybackFailureNotifier(secondTrack, handle, "panel-second")

	b.discardMusicPlaybackFailureNotifierForQueueItem("guild-1", firstTrack.QueueItemID)

	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       firstTrack.GuildID,
		RequestedByID: firstTrack.RequestedByID,
		TrackURL:      firstTrack.URL,
		QueueItemID:   firstTrack.QueueItemID,
	}); ok {
		t.Fatal("expected discarded queue item notifier to stay absent")
	}
	notifier, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       secondTrack.GuildID,
		RequestedByID: secondTrack.RequestedByID,
		TrackURL:      secondTrack.URL,
		QueueItemID:   secondTrack.QueueItemID,
	})
	if !ok || notifier.panelMessageID != "panel-second" {
		t.Fatalf("remaining notifier = %+v ok=%t, want panel-second", notifier, ok)
	}
}

func TestMusicPlaybackFailureNotifierDiscardGuildClearsOnlyTargetGuild(t *testing.T) {
	b := newTestBot()
	firstTrack := music.Track{GuildID: "guild-1", RequestedByID: "user-1", URL: "https://example.test/one", QueueItemID: "queue-1"}
	otherGuildTrack := music.Track{GuildID: "guild-2", RequestedByID: "user-1", URL: "https://example.test/two", QueueItemID: "queue-2"}
	handle := commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	b.registerMusicPlaybackFailureNotifier(firstTrack, handle, "panel-first")
	b.registerMusicPlaybackFailureNotifier(otherGuildTrack, handle, "panel-second")

	b.discardMusicPlaybackFailureNotifiersForGuild("guild-1")

	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       firstTrack.GuildID,
		RequestedByID: firstTrack.RequestedByID,
		TrackURL:      firstTrack.URL,
		QueueItemID:   firstTrack.QueueItemID,
	}); ok {
		t.Fatal("expected target guild notifier to be discarded")
	}
	notifier, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       otherGuildTrack.GuildID,
		RequestedByID: otherGuildTrack.RequestedByID,
		TrackURL:      otherGuildTrack.URL,
		QueueItemID:   otherGuildTrack.QueueItemID,
	})
	if !ok || notifier.panelMessageID != "panel-second" {
		t.Fatalf("other guild notifier = %+v ok=%t, want panel-second", notifier, ok)
	}
}
