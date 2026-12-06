package bot

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestHandleMusicPanelModalSubmitReportsPlaybackFailureEphemeral(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	trackURL := "https://stream.example.test/private-token"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: trackURL, Title: "blocked song " + req.Query}, nil
	}
	playStarted := make(chan struct{})
	releasePlayback := make(chan struct{})
	b.playMusicTrackFn = func(_ context.Context, _ music.Track) error {
		close(playStarted)
		<-releasePlayback
		return fmt.Errorf("stream open failed for %s: codec unavailable", trackURL)
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: panelID}, nil
	}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	b.runtime = newDiscordRuntime(session)

	followups := make(chan commandMessageSpec, 2)
	var followupID int
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		followupID++
		followups <- spec
		return &discordMessage{ID: fmt.Sprintf("followup-%d", followupID)}, nil
	}
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
			if responseType != commandInteractionResponseDeferredMessage {
				t.Fatalf("modal submit response type = %s, want deferred message", responseType)
			}
			return nil
		},
		deleteFollowupFn: func(string) error { return nil },
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=blocked"}, MessageID: panelID})
	select {
	case <-playStarted:
	case <-time.After(time.Second):
		t.Fatal("playback did not start")
	}
	successSpec := <-followups
	if successSpec.Embeds[0].Title != "🎵 대기열 추가" {
		t.Fatalf("first followup title = %q, want queue success", successSpec.Embeds[0].Title)
	}

	close(releasePlayback)
	select {
	case failureSpec := <-followups:
		if !failureSpec.Ephemeral || len(failureSpec.Embeds) != 1 {
			t.Fatalf("failure followup spec = %+v, want one ephemeral embed", failureSpec)
		}
		if failureSpec.Embeds[0].Title != "❌ 오류" {
			t.Fatalf("failure followup title = %q, want ❌ 오류", failureSpec.Embeds[0].Title)
		}
		if !strings.Contains(failureSpec.Embeds[0].Description, "재생 실패") {
			t.Fatalf("failure description = %q, want playback failure copy", failureSpec.Embeds[0].Description)
		}
		if !strings.Contains(failureSpec.Embeds[0].Description, musicPlaybackFailureUnknownMessage) {
			t.Fatalf("failure description = %q, want safe failure reason", failureSpec.Embeds[0].Description)
		}
		if strings.Contains(failureSpec.Embeds[0].Description, "codec unavailable") {
			t.Fatalf("failure description leaked internal error detail: %q", failureSpec.Embeds[0].Description)
		}
		if strings.Contains(failureSpec.Embeds[0].Description, trackURL) {
			t.Fatalf("failure description leaked raw track URL: %q", failureSpec.Embeds[0].Description)
		}
	case <-time.After(time.Second):
		t.Fatal("expected playback failure ephemeral followup")
	}
	key, ok := newMusicPanelEphemeralKey("guild-1", panelID, "user-1")
	if !ok {
		t.Fatal("expected valid music panel ephemeral key")
	}
	deadline := time.Now().Add(time.Second)
	for {
		record := b.currentMusicPanelUserEphemeral(key)
		if record != nil && record.messageID == "followup-2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected playback failure ephemeral record to be registered, got %+v", record)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestHandleMusicPanelModalSubmitKeepsImmediatePlaybackFailureEphemeral(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	trackURL := "https://stream.example.test/private-token"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{URL: trackURL, Title: "blocked song"}, nil
	}
	b.enqueueMusicTrackFn = func(_ context.Context, guildID string, track music.Track) error {
		b.handleMusicSessionLogEvent(music.SessionLogEvent{
			Event:         "music_session",
			Action:        "play_track",
			Outcome:       "failure",
			GuildID:       guildID,
			RequestedByID: track.RequestedByID,
			TrackURL:      track.URL,
			TrackTitle:    track.Title,
			QueueItemID:   track.QueueItemID,
			Error:         fmt.Errorf("stream open failed for %s: codec unavailable", trackURL),
		})
		return nil
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: panelID}, nil
	}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	b.runtime = newDiscordRuntime(session)

	var followups []commandMessageSpec
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		followups = append(followups, spec)
		return &discordMessage{ID: fmt.Sprintf("followup-%d", len(followups))}, nil
	}
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
			if responseType != commandInteractionResponseDeferredMessage {
				t.Fatalf("modal submit response type = %s, want deferred message", responseType)
			}
			return nil
		},
		deleteFollowupFn: func(string) error { return nil },
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=blocked"}, MessageID: panelID})
	waitForBackgroundWork(t, b)

	if len(followups) != 1 {
		t.Fatalf("followups = %d, want only immediate playback failure", len(followups))
	}
	failureSpec := followups[0]
	if failureSpec.Embeds[0].Title != "❌ 오류" || !strings.Contains(failureSpec.Embeds[0].Description, "재생 실패") {
		t.Fatalf("final visible followup = %+v, want playback failure", failureSpec)
	}
	key, ok := newMusicPanelEphemeralKey("guild-1", panelID, "user-1")
	if !ok {
		t.Fatal("expected valid music panel ephemeral key")
	}
	record := b.currentMusicPanelUserEphemeral(key)
	if record == nil || record.messageID != "followup-1" {
		t.Fatalf("current ephemeral = %+v, want failure followup retained", record)
	}
}

func TestHandleMusicPanelModalSubmitPlaybackFailureWinsWhenFailureArrivesDuringSuccessSend(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	trackURL := "https://stream.example.test/private-token"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{URL: trackURL, Title: "blocked song"}, nil
	}
	var enqueued music.Track
	b.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
		enqueued = track
		return nil
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: panelID}, nil
	}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	b.runtime = newDiscordRuntime(session)

	successStarted := make(chan struct{})
	releaseSuccess := make(chan struct{})
	failureSent := make(chan struct{})
	var successOnce sync.Once
	var failureOnce sync.Once
	var mu sync.Mutex
	nextID := 0
	titlesByID := map[string]string{}
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		title := spec.Embeds[0].Title
		if title == "🎵 대기열 추가" {
			successOnce.Do(func() { close(successStarted) })
			<-releaseSuccess
		}
		if title == "❌ 오류" {
			failureOnce.Do(func() { close(failureSent) })
		}
		mu.Lock()
		defer mu.Unlock()
		nextID++
		messageID := fmt.Sprintf("followup-%d", nextID)
		titlesByID[messageID] = title
		return &discordMessage{ID: messageID}, nil
	}
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
			if responseType != commandInteractionResponseDeferredMessage {
				t.Fatalf("modal submit response type = %s, want deferred message", responseType)
			}
			return nil
		},
		deleteFollowupFn: func(string) error { return nil },
	}

	done := make(chan struct{})
	go func() {
		b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=blocked"}, MessageID: panelID})
		close(done)
	}()
	select {
	case <-successStarted:
	case <-time.After(time.Second):
		t.Fatal("success followup send did not start")
	}
	failureDone := make(chan struct{})
	go func() {
		b.handleMusicSessionLogEvent(music.SessionLogEvent{
			Event:         "music_session",
			Action:        "play_track",
			Outcome:       "failure",
			GuildID:       "guild-1",
			RequestedByID: enqueued.RequestedByID,
			TrackURL:      enqueued.URL,
			TrackTitle:    enqueued.Title,
			QueueItemID:   enqueued.QueueItemID,
			Error:         fmt.Errorf("stream open failed for %s: codec unavailable", trackURL),
		})
		close(failureDone)
	}()
	close(releaseSuccess)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("modal submit did not finish")
	}
	waitForBackgroundWork(t, b)
	select {
	case <-failureSent:
	case <-time.After(time.Second):
		t.Fatal("playback failure followup was not sent")
	}
	select {
	case <-failureDone:
	case <-time.After(time.Second):
		t.Fatal("playback failure followup did not finish")
	}

	key, ok := newMusicPanelEphemeralKey("guild-1", panelID, "user-1")
	if !ok {
		t.Fatal("expected valid music panel ephemeral key")
	}
	record := b.currentMusicPanelUserEphemeral(key)
	if record == nil {
		t.Fatal("expected current ephemeral record")
	}
	mu.Lock()
	finalTitle := titlesByID[record.messageID]
	mu.Unlock()
	if finalTitle != "❌ 오류" {
		t.Fatalf("final ephemeral title = %q from record %+v, want playback failure", finalTitle, record)
	}
}

func TestHandleMusicPanelSearchConfirmPlaybackFailureWinsWhenFailureArrivesDuringSuccessUpdate(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	sessionID := "search-session-1"
	trackURL := "https://stream.example.test/private-token"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.storeMusicPanelSearchSession(&musicPanelSearchSession{
		id:             sessionID,
		guildID:        "guild-1",
		userID:         "user-1",
		panelMessageID: panelID,
		messageID:      "search-message-1",
		keyword:        "lofi",
		results:        []music.Track{{URL: trackURL, Title: "blocked song"}},
		selectedIndex:  0,
		expiresAt:      time.Now().Add(time.Minute),
	})
	var enqueued music.Track
	b.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
		enqueued = track
		return nil
	}

	successStarted := make(chan struct{})
	releaseSuccess := make(chan struct{})
	failureSent := make(chan struct{})
	var successOnce sync.Once
	var failureOnce sync.Once
	var mu sync.Mutex
	var finalOriginalSpec discordMessageSpec
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
			if responseType != commandInteractionResponseUpdateMessage {
				t.Fatalf("confirm response type = %s, want update", responseType)
			}
			if len(spec.Embeds) != 1 || spec.Embeds[0].Title != "🎵 대기열 등록 중" {
				t.Fatalf("loading spec = %+v, want queue registration message", spec)
			}
			return nil
		},
		updateOriginalResponseFn: func(spec discordMessageSpec) (*discordMessage, error) {
			if len(spec.Embeds) == 1 && spec.Embeds[0].Title == "🎵 대기열 추가" {
				successOnce.Do(func() { close(successStarted) })
				<-releaseSuccess
			}
			if len(spec.Embeds) == 1 && spec.Embeds[0].Title == "❌ 오류" {
				failureOnce.Do(func() { close(failureSent) })
			}
			mu.Lock()
			finalOriginalSpec = spec
			mu.Unlock()
			return &discordMessage{ID: "search-message-1", InteractionOriginal: true}, nil
		},
	}

	done := make(chan struct{})
	go func() {
		b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + sessionID, MessageID: "search-message-1"})
		close(done)
	}()
	select {
	case <-successStarted:
	case <-time.After(time.Second):
		t.Fatal("success original-response update did not start")
	}
	failureDone := make(chan struct{})
	go func() {
		b.handleMusicSessionLogEvent(music.SessionLogEvent{
			Event:         "music_session",
			Action:        "play_track",
			Outcome:       "failure",
			GuildID:       "guild-1",
			RequestedByID: enqueued.RequestedByID,
			TrackURL:      enqueued.URL,
			TrackTitle:    enqueued.Title,
			QueueItemID:   enqueued.QueueItemID,
			Error:         fmt.Errorf("stream open failed for %s: codec unavailable", trackURL),
		})
		close(failureDone)
	}()
	close(releaseSuccess)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("search confirm did not finish")
	}
	waitForBackgroundWork(t, b)
	select {
	case <-failureSent:
	case <-time.After(time.Second):
		t.Fatal("playback failure original-response update was not sent")
	}
	select {
	case <-failureDone:
	case <-time.After(time.Second):
		t.Fatal("playback failure original-response update did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(finalOriginalSpec.Embeds) != 1 || finalOriginalSpec.Embeds[0].Title != "❌ 오류" {
		t.Fatalf("final original response = %+v, want playback failure", finalOriginalSpec)
	}
}
