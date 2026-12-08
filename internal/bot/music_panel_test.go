package bot

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func newOrdinaryPanelGatewayDispatch(t *testing.T, b *Bot) func(snowflake.ID, snowflake.ID) <-chan struct{} {
	t.Helper()
	events := &stubDisgoEventManager{}
	bindDisgoBotHandlers(&disgobot.Client{EventManager: events}, b)
	if len(events.listeners) != 1 {
		t.Fatalf("listener registrations = %d, want 1", len(events.listeners))
	}
	listener, ok := events.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok || listener.OnGuildMessageCreate == nil {
		t.Fatalf("missing guild message create listener: %T", events.listeners[0])
	}
	return func(guildID, messageID snowflake.ID) <-chan struct{} {
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			listener.OnGuildMessageCreate(&disgoevents.GuildMessageCreate{GenericGuildMessage: &disgoevents.GenericGuildMessage{
				GuildID: guildID, ChannelID: 654, MessageID: messageID,
				Message: disgodiscord.Message{Content: "ordinary text", Type: disgodiscord.MessageTypeDefault, Author: disgodiscord.User{ID: 111}},
			}})
		}()
		return returned
	}
}

func requireOrdinaryPanelGatewayReturned(t *testing.T, returned <-chan struct{}) {
	t.Helper()
	select {
	case <-returned:
	default:
		t.Fatal("ordinary message gateway callback did not return during panel preflight")
	}
}

func TestOrdinaryPanelGatewayPreflightPreservesOrderAndOtherGuildProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		blocked, release := musicCapacityBarrier(t)
		defer release()
		var route []string
		var panelLookups int
		channelID, panelID := "654", "900"
		b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
		b.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
			route = append(route, "panel-"+guildID)
			if guildID != "321" {
				return nil, nil
			}
			panelLookups++
			if panelLookups == 1 {
				<-blocked
			}
			return &models.MusicChannel{GuildID: guildID, ChannelID: &channelID, PanelMessageID: &panelID, Enabled: true}, nil
		}
		b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
			route = append(route, "tts-"+guildID)
			if guildID == "321" {
				b.musicPanelRefreshesMux.Lock()
				refresh := b.musicPanelRefreshes[guildID]
				scheduled := refresh != nil && refresh.recreateToken == 1 && refresh.ordinaryToken == 0
				b.musicPanelRefreshesMux.Unlock()
				if !scheduled {
					t.Error("ordinary message did not schedule exactly one recreate before TTS evaluation")
				}
			}
			return nil, nil
		}
		dispatch := newOrdinaryPanelGatewayDispatch(t, b)
		first := dispatch(321, 987)
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		if !slices.Equal(route, []string{"panel-321"}) {
			t.Fatalf("route while the first preflight blocks = %v, want only the first panel lookup", route)
		}

		later := dispatch(321, 899) // This older snowflake must not schedule a second recreate.
		other := dispatch(322, 988)
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, later)
		requireOrdinaryPanelGatewayReturned(t, other)
		if want := []string{"panel-321", "panel-322", "tts-322"}; !slices.Equal(route, want) {
			t.Fatalf("route before release = %v, want %v", route, want)
		}
		requireRoutingCounts(t, b, 1, 2)

		release()
		synctest.Wait()
		if want := []string{"panel-321", "panel-322", "tts-322", "tts-321", "panel-321", "tts-321"}; !slices.Equal(route, want) {
			t.Fatalf("route after release = %v, want %v", route, want)
		}
		b.musicPanelRefreshesMux.Lock()
		refresh := b.musicPanelRefreshes["321"]
		scheduledOnce := refresh != nil && refresh.recreateToken == 1 && refresh.ordinaryToken == 0
		b.musicPanelRefreshesMux.Unlock()
		if !scheduledOnce {
			t.Fatal("settled ordinary routes must schedule exactly one recreate and no ordinary refresh")
		}
		requireRoutingCounts(t, b, 0, 0)
	})
}

func TestOrdinaryPanelGatewayPreflightShutdownCancelsLookupAndDropsQueuedRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		escape, release := musicCapacityBarrier(t)
		defer release()
		var lookups, ttsLookups int
		canceled := make(chan struct{})
		channelID, panelID := "654", "900"
		b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
		b.getMusicPanelConfigContextFn = func(ctx context.Context, guildID string) (*models.MusicChannel, error) {
			lookups++
			if lookups != 1 {
				return nil, nil
			}
			select {
			case <-ctx.Done():
				close(canceled)
			case <-escape:
			}
			// Simulate a successful query result racing with cancellation.
			return &models.MusicChannel{GuildID: guildID, ChannelID: &channelID, PanelMessageID: &panelID, Enabled: true}, nil
		}
		b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) { ttsLookups++; return nil, nil }
		dispatch := newOrdinaryPanelGatewayDispatch(t, b)
		first := dispatch(321, 987)
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		later := dispatch(321, 988)
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, later)
		requireRoutingCounts(t, b, 1, 2)
		if lookups != 1 {
			t.Fatalf("lookups before shutdown = %d, want one running lookup", lookups)
		}

		b.lifecycleCancel()
		synctest.Wait()
		select {
		case <-canceled:
		default:
			t.Fatal("ordinary panel lookup did not observe shutdown through its context")
		}
		requireRoutingCounts(t, b, 0, 0)
		if !b.backgroundWork.wait(0) {
			t.Fatal("shutdown retained the ordinary panel routing worker")
		}
		if lookups != 1 || ttsLookups != 0 || b.musicPanelRefreshes["321"] != nil {
			t.Fatalf("effects after shutdown: panel lookups=%d TTS lookups=%d refresh=%+v", lookups, ttsLookups, b.musicPanelRefreshes["321"])
		}
	})
}

func TestRenderMusicPanelMessagePlaying(t *testing.T) {
	snapshot := music.SessionSnapshot{
		Current:               &music.Track{Title: "Song", URL: "https://example.com/song?token=SECRET", Thumbnail: "https://example.com/thumb.jpg", Duration: "3:21", Uploader: "artist", RequestedByID: "user-1"},
		Queue:                 []music.Track{{Title: "Next song https://example.com/watch?v=SECRET", Duration: "4:00", Uploader: "artist 2", RequestedBy: "tester", QueueItemID: "q-2"}},
		QueueGeneration:       7,
		CurrentStartedAt:      time.Unix(1710000000, 0),
		CurrentEstimatedEndAt: time.Unix(1710000201, 0),
	}
	spec := renderMusicPanelMessage(snapshot)
	if len(spec.Embeds) != 1 || spec.Embeds[0].URL != "" || spec.Embeds[0].Thumbnail != "https://example.com/thumb.jpg" {
		t.Fatalf("unexpected panel embed: %+v", spec.Embeds)
	}
	if got := spec.Embeds[0].Title; got != "Song" {
		t.Fatalf("embed title = %q, want current track title", got)
	}
	if len(spec.Components) != 3 {
		t.Fatalf("component rows = %d, want 3", len(spec.Components))
	}
	if len(spec.Embeds[0].Fields) != 6 {
		t.Fatalf("embed fields = %d, want 6", len(spec.Embeds[0].Fields))
	}
	expectedFields := []struct {
		name  string
		value string
	}{
		{name: "길이", value: "3:21"},
		{name: "업로더", value: "artist"},
		{name: "신청자", value: "<@user-1>"},
		{name: "대기열", value: "1곡"},
		{name: "시작 시간", value: "<t:1710000000:t>"},
		{name: "예상 종료 시간", value: "<t:1710000201:t>"},
	}
	for i, expected := range expectedFields {
		if got := spec.Embeds[0].Fields[i].Name; got != expected.name {
			t.Fatalf("field[%d].Name = %q, want %q", i, got, expected.name)
		}
		if got := spec.Embeds[0].Fields[i].Value; got != expected.value {
			t.Fatalf("field[%d].Value = %q, want %q", i, got, expected.value)
		}
	}
	if len(spec.Components[0].Buttons) != 4 {
		t.Fatalf("control buttons = %d, want 4", len(spec.Components[0].Buttons))
	}
	if got := spec.Components[0].Buttons[0].Label; got != "이전 곡" {
		t.Fatalf("previous button label = %q, want text label", got)
	}
	if got := spec.Components[0].Buttons[1].Label; got != "일시정지" {
		t.Fatalf("toggle button label = %q, want pause label", got)
	}
	if len(spec.Components[2].Buttons) != 1 || spec.Components[2].Buttons[0].CustomID != musicPanelAddCustomID {
		t.Fatalf("add button row = %+v, want add button below queue dropdown", spec.Components[2].Buttons)
	}
	queueSelect := spec.Components[1].StringSelect
	if queueSelect == nil || queueSelect.Disabled || len(queueSelect.Options) != 1 {
		t.Fatalf("unexpected queue select: %+v", queueSelect)
	}
	if got := queueSelect.Options[0].Label; got != "1. Next song http://<redacted_url>" {
		t.Fatalf("queue option label = %q, want sanitized queue title", got)
	}
	if got := queueSelect.Options[0].Value; got != "7:q-2" {
		t.Fatalf("queue option value = %q, want generation + queue item id", got)
	}
	if got := queueSelect.Options[0].Description; got != "4:00 artist 2 tester" {
		t.Fatalf("queue option description = %q, want public queue metadata", got)
	}
}
func TestRenderMusicPanelMessagePlaybackTimeFallbacks(t *testing.T) {
	startedAt := time.Unix(1710000000, 0)
	endAt := time.Unix(1710000201, 0)
	tests := []struct {
		name          string
		snapshot      music.SessionSnapshot
		wantStarted   string
		wantEstimated string
	}{
		{
			name: "zero times",
			snapshot: music.SessionSnapshot{
				Current: &music.Track{Title: "Song", Duration: "3:21"},
			},
			wantStarted:   "--",
			wantEstimated: "--",
		},
		{
			name: "zero estimated end",
			snapshot: music.SessionSnapshot{
				Current:          &music.Track{Title: "Song", Duration: "unknown"},
				CurrentStartedAt: startedAt,
			},
			wantStarted:   "<t:1710000000:t>",
			wantEstimated: "--",
		},
		{
			name: "paused estimated end",
			snapshot: music.SessionSnapshot{
				Current:               &music.Track{Title: "Song", Duration: "3:21"},
				Paused:                true,
				CurrentStartedAt:      startedAt,
				CurrentEstimatedEndAt: endAt,
			},
			wantStarted:   "<t:1710000000:t>",
			wantEstimated: "--",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := renderMusicPanelMessage(tt.snapshot)
			fields := spec.Embeds[0].Fields
			if len(fields) != 6 {
				t.Fatalf("embed fields = %d, want 6", len(fields))
			}
			if got := fields[4].Name; got != "시작 시간" {
				t.Fatalf("start field name = %q, want 시작 시간", got)
			}
			if got := fields[4].Value; got != tt.wantStarted {
				t.Fatalf("start field value = %q, want %q", got, tt.wantStarted)
			}
			if got := fields[5].Name; got != "예상 종료 시간" {
				t.Fatalf("end field name = %q, want 예상 종료 시간", got)
			}
			if got := fields[5].Value; got != tt.wantEstimated {
				t.Fatalf("end field value = %q, want %q", got, tt.wantEstimated)
			}
		})
	}
}

func TestEnsureMusicPanelCreatesAndStoresMessageID(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	config := &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 3, Enabled: true}
	storedMessageID := ""
	b.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild: %s", guildID)
		}
		copy := *config
		return &copy, nil
	}
	b.storeMusicPanelMessageIDFn = func(_ *models.MusicChannel, messageID string, _ *time.Time) (bool, error) {
		storedMessageID = messageID
		config.PanelMessageID = &messageID
		return true, nil
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		if gotChannelID != channelID {
			t.Fatalf("unexpected create channel id: %s", gotChannelID)
		}
		if len(spec.Components) != 3 {
			t.Fatalf("unexpected panel spec: %+v", spec)
		}
		return &discordMessage{ID: "panel-1", ChannelID: gotChannelID}, nil
	}
	b.runtime = newDiscordRuntime(session)

	message, err := b.ensureMusicPanel("guild-1")
	if err != nil {
		t.Fatalf("ensureMusicPanel returned error: %v", err)
	}
	if message == nil || message.ID != "panel-1" {
		t.Fatalf("unexpected message: %+v", message)
	}
	if storedMessageID != "panel-1" {
		t.Fatalf("stored message id = %q, want panel-1", storedMessageID)
	}
}

func TestEnsureMusicPanelRecreatesUnknownMessage(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "stale-panel"
	config := &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 4, Enabled: true}
	storedMessageID := ""
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) { copy := *config; return &copy, nil }
	b.storeMusicPanelMessageIDFn = func(_ *models.MusicChannel, messageID string, _ *time.Time) (bool, error) {
		storedMessageID = messageID
		return true, nil
	}
	session := &discordSession{}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return nil, errors.New("unknown") }
	session.ClassifyMessageRESTErrorFn = func(err error) discordMessageRESTErrorKind { return discordMessageRESTErrorUnknownMessage }
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return &discordMessage{ID: "panel-2"}, nil }
	b.runtime = newDiscordRuntime(session)

	message, err := b.ensureMusicPanel("guild-1")
	if err != nil {
		t.Fatalf("ensureMusicPanel returned error: %v", err)
	}
	if message == nil || message.ID != "panel-2" {
		t.Fatalf("unexpected recreated message: %+v", message)
	}
	if storedMessageID != "panel-2" {
		t.Fatalf("stored message id = %q, want panel-2", storedMessageID)
	}
}

func TestEnsureMusicPanelRetainsStoredIDOnForbiddenFetch(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	cleared := false
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.clearMusicPanelMessageIDFn = func(*models.MusicChannel, *string) (bool, error) {
		cleared = true
		return true, nil
	}
	session := &discordSession{}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return nil, errors.New("forbidden") }
	session.ClassifyMessageRESTErrorFn = func(error) discordMessageRESTErrorKind { return discordMessageRESTErrorForbidden }
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
		t.Fatal("forbidden fetch should not create a replacement panel")
		return nil, nil
	}
	b.runtime = newDiscordRuntime(session)

	if _, err := b.ensureMusicPanel("guild-1"); err == nil {
		t.Fatal("expected ensureMusicPanel to surface forbidden fetch error")
	}
	if cleared {
		t.Fatal("forbidden fetch should retain stored panel identity")
	}
}

func TestEnsureMusicPanelFailsClosedDuringShutdown(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		b.markVoiceFeatureShutdownStarted()
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	if _, err := b.ensureMusicPanel("guild-1"); err == nil {
		t.Fatal("expected ensureMusicPanel to fail closed during shutdown")
	}
}

func TestEnsureMusicPanelWithExistingManagerFailsClosedDuringShutdown(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	manager := music.NewSessionManager(nil)
	b.musicSessionManager = manager
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		b.markVoiceFeatureShutdownStarted()
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
		t.Fatal("ensureMusicPanel should not create during shutdown")
		return nil, nil
	}
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		t.Fatal("ensureMusicPanel should not edit during shutdown")
		return nil, nil
	}
	b.runtime = newDiscordRuntime(session)
	if _, err := b.ensureMusicPanel("guild-1"); err == nil {
		t.Fatal("expected ensureMusicPanel to fail closed during shutdown with existing manager")
	}
}

func TestRecreateMusicPanelSkipsDeleteAndClearDuringShutdown(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	deletes := 0
	clears := 0
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		b.markVoiceFeatureShutdownStarted()
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.clearMusicPanelMessageIDFn = func(*models.MusicChannel, *string) (bool, error) {
		clears++
		return true, nil
	}
	session := &discordSession{}
	session.ChannelMessageDeleteFn = func(string, string) error {
		deletes++
		return nil
	}
	b.runtime = newDiscordRuntime(session)
	if err := b.recreateMusicPanel("guild-1"); err == nil {
		t.Fatal("expected recreateMusicPanel to fail closed during shutdown")
	}
	if deletes != 0 || clears != 0 {
		t.Fatalf("shutdown recreate should not delete or clear, got deletes=%d clears=%d", deletes, clears)
	}
}

func TestScheduleMusicPanelRefreshPreservesDelayedRecreateAcrossOrdinaryRefresh(t *testing.T) {
	b := newTestBot()
	t.Cleanup(func() {
		b.lifecycleCancel()
	})
	channelID := "channel-1"
	currentPanelID := "100"
	var panelMux sync.Mutex
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		panelMux.Lock()
		defer panelMux.Unlock()
		config := &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}
		if currentPanelID != "" {
			panelID := currentPanelID
			config.PanelMessageID = &panelID
		}
		return config, nil
	}
	b.clearMusicPanelMessageIDFn = func(_ *models.MusicChannel, _ *string) (bool, error) {
		panelMux.Lock()
		defer panelMux.Unlock()
		currentPanelID = ""
		return true, nil
	}
	b.storeMusicPanelMessageIDFn = func(_ *models.MusicChannel, messageID string, _ *time.Time) (bool, error) {
		panelMux.Lock()
		defer panelMux.Unlock()
		currentPanelID = messageID
		return true, nil
	}

	edited := make(chan struct{}, 1)
	deleted := make(chan struct{}, 1)
	created := make(chan struct{}, 1)
	signal := func(ch chan struct{}) {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	session := &discordSession{}
	session.ChannelMessageFn = func(_ string, messageID string) (*discordMessage, error) {
		panelMux.Lock()
		defer panelMux.Unlock()
		if currentPanelID == "" || messageID != currentPanelID {
			return nil, errors.New("unknown message")
		}
		return &discordMessage{ID: messageID, ChannelID: channelID}, nil
	}
	session.EditChannelMessageFn = func(_ string, messageID string, _ discordMessageSpec) (*discordMessage, error) {
		signal(edited)
		return &discordMessage{ID: messageID, ChannelID: channelID}, nil
	}
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		if messageID != "100" {
			t.Fatalf("deleted message id = %q, want original panel", messageID)
		}
		signal(deleted)
		return nil
	}
	session.CreateChannelMessageFn = func(_ string, _ discordMessageSpec) (*discordMessage, error) {
		signal(created)
		return &discordMessage{ID: "101", ChannelID: channelID}, nil
	}
	b.runtime = newDiscordRuntime(session)

	b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: "guild-1", recreate: true, delay: 20 * time.Millisecond})
	b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: "guild-1"})

	select {
	case <-edited:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ordinary panel edit")
	}
	select {
	case <-deleted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for delayed panel recreate delete")
	}
	select {
	case <-created:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for delayed panel recreate create")
	}
}

func TestScheduleMusicPanelRefreshCoalescesOrdinaryRefreshes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		channelID := "channel-1"
		panelID := "100"
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
		}
		session := &discordSession{}
		session.ChannelMessageFn = func(_ string, messageID string) (*discordMessage, error) {
			return &discordMessage{ID: messageID, ChannelID: channelID}, nil
		}
		var edits atomic.Int32
		session.EditChannelMessageFn = func(_ string, messageID string, _ discordMessageSpec) (*discordMessage, error) {
			edits.Add(1)
			return &discordMessage{ID: messageID, ChannelID: channelID}, nil
		}
		b.runtime = newDiscordRuntime(session)

		const delay = 20 * time.Millisecond
		req := musicPanelRefreshRequest{guildID: "guild-1", delay: delay}
		// Stagger admissions so both superseded deadlines pass before the latest one.
		b.scheduleMusicPanelRefresh(req)
		synctest.Wait()
		time.Sleep(5 * time.Millisecond)
		b.scheduleMusicPanelRefresh(req)
		synctest.Wait()
		time.Sleep(5 * time.Millisecond)
		b.scheduleMusicPanelRefresh(req)
		synctest.Wait()

		time.Sleep(delay - time.Nanosecond)
		synctest.Wait()
		if got := edits.Load(); got != 0 {
			t.Fatalf("ordinary refresh edits before latest deadline = %d, want 0", got)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if got := edits.Load(); got != 1 {
			t.Fatalf("ordinary refresh edits at latest deadline = %d, want 1", got)
		}

		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if got := edits.Load(); got != 1 {
			t.Fatalf("ordinary refresh edits after latest deadline = %d, want 1", got)
		}
	})
}

func TestScheduleMusicPanelRefreshDropsSupersededOrdinaryRefreshQueuedBehindEdit(t *testing.T) {
	b := newTestBot()
	t.Cleanup(func() {
		b.lifecycleCancel()
	})
	channelID := "channel-1"
	panelID := "100"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	session := &discordSession{}
	session.ChannelMessageFn = func(_ string, messageID string) (*discordMessage, error) {
		return &discordMessage{ID: messageID, ChannelID: channelID}, nil
	}
	var edits atomic.Int32
	edited := make(chan struct{}, 4)
	session.EditChannelMessageFn = func(_ string, messageID string, _ discordMessageSpec) (*discordMessage, error) {
		edits.Add(1)
		select {
		case edited <- struct{}{}:
		default:
		}
		return &discordMessage{ID: messageID, ChannelID: channelID}, nil
	}
	b.runtime = newDiscordRuntime(session)

	b.musicPanelEnsureMux.Lock()
	b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: "guild-1"})
	time.Sleep(20 * time.Millisecond)
	b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: "guild-1"})
	b.musicPanelEnsureMux.Unlock()

	select {
	case <-edited:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for panel edit")
	}
	<-time.After(50 * time.Millisecond)
	if got := edits.Load(); got != 1 {
		t.Fatalf("ordinary refresh edits after superseded wait = %d, want one latest edit", got)
	}
}

func TestHandleMusicPanelComponentRejectsBlankMessageID(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	handle := commandInteractionHandle{guildID: "guild-1", channelID: channelID, inner: &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}}}
	var description string
	handle.respondMessageSpecFn = func(spec discordMessageSpec, _ commandInteractionResponseType) error {
		description = spec.Embeds[0].Description
		return nil
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelAddCustomID})
	if description != musicPanelWrongChannelMessage {
		t.Fatalf("blank message id description = %q, want %q", description, musicPanelWrongChannelMessage)
	}
}

func TestHandleMusicPanelComponentAddOpensModal(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	handle := commandInteractionHandle{guildID: "guild-1", channelID: channelID}
	called := false
	handle.respondModalSpecFn = func(spec discordModalSpec) error {
		called = true
		if spec.CustomID != musicPanelModalCustomID || spec.Title != "음악 추가" {
			t.Fatalf("unexpected modal: %+v", spec)
		}
		return nil
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelAddCustomID, MessageID: panelID})
	if !called {
		t.Fatal("expected modal response")
	}
}

func TestHandleMusicPanelComponentRejectsUnauthorizedUser(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-2" }
	started := make(chan struct{}, 1)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	<-started
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var description string
	handle.respondMessageSpecFn = func(spec discordMessageSpec, _ commandInteractionResponseType) error {
		description = spec.Embeds[0].Description
		return nil
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: "music:ctrl:next", MessageID: panelID})
	if description != musicPanelUnauthorizedMessage {
		t.Fatalf("unauthorized description = %q, want %q", description, musicPanelUnauthorizedMessage)
	}
}

func TestHandleMusicPanelComponentNextStartsNextQueuedTrack(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	started := make(chan music.Track, 2)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", RequestedByID: "user-1", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicPanelTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	current := manager.Snapshot("guild-1").Current
	if current == nil {
		t.Fatal("expected current track")
	}
	b.registerMusicPlaybackFailureNotifier(*current, commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}, panelID)
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/next", Title: "next", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue next returned error: %v", err)
	}
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var responseType commandInteractionResponseType
	handle.respondMessageSpecFn = func(spec discordMessageSpec, gotType commandInteractionResponseType) error {
		responseType = gotType
		if gotType != commandInteractionResponseDeferredUpdateMessage && len(spec.Embeds) != 1 {
			t.Fatalf("unexpected update spec: %+v", spec)
		}
		return nil
	}

	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: "music:ctrl:next", MessageID: panelID})
	if got := waitMusicPanelTrackTitle(t, started); got != "next" {
		t.Fatalf("next started track = %q, want next", got)
	}
	if responseType != commandInteractionResponseDeferredUpdateMessage {
		t.Fatalf("response type = %q, want deferred update", responseType)
	}
	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       current.GuildID,
		RequestedByID: current.RequestedByID,
		TrackURL:      current.URL,
		QueueItemID:   current.QueueItemID,
	}); ok {
		t.Fatal("expected next control to discard interrupted current-track playback failure notifier")
	}
}

func TestHandleMusicPanelComponentToggleUsesInteractionUpdateWithoutRefreshEdit(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	started := make(chan struct{}, 1)
	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback start")
	}
	time.Sleep(20 * time.Millisecond)
	b.musicPanelRefreshesMux.Lock()
	b.musicPanelRefreshes = make(map[string]*musicPanelRefreshState)
	b.musicPanelRefreshesMux.Unlock()

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var responseType commandInteractionResponseType
	handle.respondMessageSpecFn = func(_ discordMessageSpec, gotType commandInteractionResponseType) error {
		responseType = gotType
		return nil
	}

	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: "music:ctrl:toggle", MessageID: panelID})
	if responseType != commandInteractionResponseUpdateMessage {
		t.Fatalf("response type = %q, want update message", responseType)
	}
	time.Sleep(20 * time.Millisecond)
	b.musicPanelRefreshesMux.Lock()
	refreshCount := len(b.musicPanelRefreshes)
	refreshes := b.musicPanelRefreshes
	b.musicPanelRefreshesMux.Unlock()
	if refreshCount != 0 {
		t.Fatalf("toggle scheduled redundant channel-message refresh: %+v", refreshes)
	}
}

func TestHandleMusicPanelComponentToggleSchedulesFallbackRefreshWhenInteractionUpdateFails(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	started := make(chan struct{}, 1)
	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback start")
	}
	time.Sleep(20 * time.Millisecond)
	b.musicPanelRefreshesMux.Lock()
	b.musicPanelRefreshes = make(map[string]*musicPanelRefreshState)
	b.musicPanelRefreshesMux.Unlock()

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(_ discordMessageSpec, gotType commandInteractionResponseType) error {
		if gotType == commandInteractionResponseUpdateMessage {
			return errors.New("discord update rejected")
		}
		return nil
	}

	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: "music:ctrl:toggle", MessageID: panelID})
	time.Sleep(20 * time.Millisecond)
	b.musicPanelRefreshesMux.Lock()
	refresh := b.musicPanelRefreshes["guild-1"]
	b.musicPanelRefreshesMux.Unlock()
	if refresh == nil || refresh.ordinaryToken == 0 {
		t.Fatalf("toggle update failure did not schedule fallback refresh: %+v", refresh)
	}
}

func TestHandleMusicPanelComponentStopSchedulesFallbackRefreshWhenInteractionUpdateFails(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	started := make(chan struct{}, 1)
	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", RequestedByID: "user-1", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback start")
	}
	time.Sleep(20 * time.Millisecond)
	b.musicPanelRefreshesMux.Lock()
	b.musicPanelRefreshes = make(map[string]*musicPanelRefreshState)
	b.musicPanelRefreshesMux.Unlock()
	current := manager.Snapshot("guild-1").Current
	if current == nil {
		t.Fatal("expected current track")
	}
	b.registerMusicPlaybackFailureNotifier(*current, commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}, panelID)

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(_ discordMessageSpec, gotType commandInteractionResponseType) error {
		if gotType == commandInteractionResponseUpdateMessage {
			return errors.New("discord update rejected")
		}
		return nil
	}

	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: "music:ctrl:stop", MessageID: panelID})
	time.Sleep(20 * time.Millisecond)
	b.musicPanelRefreshesMux.Lock()
	refresh := b.musicPanelRefreshes["guild-1"]
	b.musicPanelRefreshesMux.Unlock()
	if refresh == nil || refresh.ordinaryToken == 0 {
		t.Fatalf("stop update failure did not schedule fallback refresh: %+v", refresh)
	}
	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       current.GuildID,
		RequestedByID: current.RequestedByID,
		TrackURL:      current.URL,
		QueueItemID:   current.QueueItemID,
	}); ok {
		t.Fatal("expected stop control to discard guild playback failure notifiers")
	}
}

func TestHandleMusicPanelComponentPreviousRestartsCurrentTrack(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	started := make(chan music.Track, 2)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	if err := manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", RequestedByID: "user-1", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("enqueue current returned error: %v", err)
	}
	if got := waitMusicPanelTrackTitle(t, started); got != "current" {
		t.Fatalf("started track = %q, want current", got)
	}
	current := manager.Snapshot("guild-1").Current
	if current == nil {
		t.Fatal("expected current track")
	}
	b.registerMusicPlaybackFailureNotifier(*current, commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}, panelID)
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var responseType commandInteractionResponseType
	handle.respondMessageSpecFn = func(_ discordMessageSpec, gotType commandInteractionResponseType) error {
		responseType = gotType
		return nil
	}

	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: "music:ctrl:prev", MessageID: panelID})
	if got := waitMusicPanelTrackTitle(t, started); got != "current" {
		t.Fatalf("restarted track = %q, want current", got)
	}
	if responseType != commandInteractionResponseDeferredUpdateMessage {
		t.Fatalf("response type = %q, want deferred update", responseType)
	}
	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       current.GuildID,
		RequestedByID: current.RequestedByID,
		TrackURL:      current.URL,
		QueueItemID:   current.QueueItemID,
	}); ok {
		t.Fatal("expected previous control to discard interrupted current-track playback failure notifier")
	}
}

func waitMusicPanelTrackTitle(t *testing.T, tracks <-chan music.Track) string {
	t.Helper()
	select {
	case track := <-tracks:
		return track.Title
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for music panel track")
		return ""
	}
}
func TestHandleMusicPanelComponentQueueSelectShowsEphemeralTrackControls(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	started := make(chan music.Track, 1)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	_ = manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", VoiceChannelID: "voice-1"})
	_ = waitMusicPanelTrackTitle(t, started)
	_ = manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/queued", Title: "queued", VoiceChannelID: "voice-1", QueueItemID: "q-queued"})
	snapshot := manager.Snapshot("guild-1")
	handle := commandInteractionHandle{guildID: "guild-1", channelID: channelID}
	var responseType commandInteractionResponseType
	var spec discordMessageSpec
	handle.respondMessageSpecFn = func(gotSpec discordMessageSpec, gotType commandInteractionResponseType) error {
		responseType = gotType
		spec = gotSpec
		return nil
	}
	value := fmt.Sprintf("%d:q-queued", snapshot.QueueGeneration)
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: fmt.Sprintf("music:queue:%d", snapshot.QueueGeneration), Values: []string{value}, MessageID: panelID})
	if responseType != commandInteractionResponseCreateMessage {
		t.Fatalf("queue select response type = %s, want create message", responseType)
	}
	if !spec.Ephemeral || len(spec.Embeds) != 1 || spec.Embeds[0].Description != "queued" {
		t.Fatalf("queue select spec = %+v, want ephemeral selected track details", spec)
	}
	if len(spec.Components) != 1 || len(spec.Components[0].Buttons) != 3 {
		t.Fatalf("queue action components = %+v, want three buttons", spec.Components)
	}
	if got := spec.Components[0].Buttons[0].Label; got != "순서 올리기" {
		t.Fatalf("first action label = %q, want order-up", got)
	}
}

func TestHandleMusicPanelQueueActionMovesAndRemovesQueuedTrack(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	started := make(chan music.Track, 1)
	manager := music.NewSessionManager(func(ctx context.Context, track music.Track) error {
		started <- track
		<-ctx.Done()
		return ctx.Err()
	})
	b.musicSessionManager = manager
	_ = manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/current", Title: "current", VoiceChannelID: "voice-1"})
	_ = waitMusicPanelTrackTitle(t, started)
	_ = manager.Enqueue(b.musicCommandContext(), "guild-1", music.Track{URL: "https://example.com/first", Title: "first", RequestedByID: "user-1", VoiceChannelID: "voice-1", QueueItemID: "q-first"})
	secondTrack := music.Track{GuildID: "guild-1", URL: "https://example.com/second", Title: "second", RequestedByID: "user-1", VoiceChannelID: "voice-1", QueueItemID: "q-second"}
	_ = manager.Enqueue(b.musicCommandContext(), "guild-1", secondTrack)
	b.registerMusicPlaybackFailureNotifier(secondTrack, commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}, "panel-1")
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var responseType commandInteractionResponseType
	var spec discordMessageSpec
	handle.respondMessageSpecFn = func(gotSpec discordMessageSpec, gotType commandInteractionResponseType) error {
		responseType = gotType
		spec = gotSpec
		return nil
	}

	generation := manager.Snapshot("guild-1").QueueGeneration
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: fmt.Sprintf("%s%d:q-second:up", musicPanelQueueActionPrefix, generation)})
	snapshot := manager.Snapshot("guild-1")
	if responseType != commandInteractionResponseUpdateMessage || len(snapshot.Queue) != 2 || snapshot.Queue[0].QueueItemID != "q-second" || snapshot.Queue[1].QueueItemID != "q-first" {
		t.Fatalf("move response=%s spec=%+v queue=%+v, want q-second moved up", responseType, spec, snapshot.Queue)
	}
	if len(spec.Components) != 1 || spec.Components[0].Buttons[0].CustomID != fmt.Sprintf("%s%d:q-second:up", musicPanelQueueActionPrefix, snapshot.QueueGeneration) {
		t.Fatalf("updated selected controls = %+v, want refreshed generation", spec.Components)
	}

	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: fmt.Sprintf("%s%d:q-second:remove", musicPanelQueueActionPrefix, snapshot.QueueGeneration)})
	snapshot = manager.Snapshot("guild-1")
	if len(snapshot.Queue) != 1 || snapshot.Queue[0].QueueItemID != "q-first" || spec.Embeds[0].Description != "대기열에서 제거했습니다." {
		t.Fatalf("remove spec=%+v queue=%+v, want q-second removed", spec, snapshot.Queue)
	}
	if _, ok := b.consumeMusicPlaybackFailureNotifierForEvent(music.SessionLogEvent{
		GuildID:       secondTrack.GuildID,
		RequestedByID: secondTrack.RequestedByID,
		TrackURL:      secondTrack.URL,
		QueueItemID:   secondTrack.QueueItemID,
	}); ok {
		t.Fatal("expected queue remove action to discard removed-track playback failure notifier")
	}
}

func TestHandleMusicPanelModalSubmitAddsTrack(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: "https://example.com/song", Title: "resolved " + req.Query}, nil
	}
	manager := music.NewSessionManager(nil)
	b.musicSessionManager = manager
	b.enqueueMusicTrackFn = func(ctx context.Context, guildID string, track music.Track) error {
		return manager.Enqueue(ctx, guildID, track)
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: panelID}, nil
	}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	b.runtime = newDiscordRuntime(session)
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var description string
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		description = spec.Embeds[0].Description
		return &discordMessage{ID: "followup"}, nil
	}
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseDeferredMessage {
			t.Fatalf("modal submit response type = %s, want deferred message", responseType)
		}
		return nil
	}
	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=lofi"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	if description != "resolved http://<redacted_url>" {
		t.Fatalf("modal add description = %q, want redacted resolved URL title", description)
	}
}

func TestSanitizeMusicPanelDisplayTextRedactsPublicSensitiveFragments(t *testing.T) {
	value := "  title with https://example.com/watch?v=SECRET_ID token=SECRET /tmp/poolbot/private.sock\nsecond line  "

	got := sanitizeMusicPanelDisplayText(value)

	want := "title with http://<redacted_url> token=<redacted> <path> second line"
	if got != want {
		t.Fatalf("display text = %q, want %q", got, want)
	}
}

func TestHandleMusicPanelURLModalShowsCountryRestrictionError(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		return music.Track{}, fmt.Errorf("resolve metadata: %w", youtube.ErrCountryRestricted)
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("country-restricted URL modal should not enqueue a music track")
		return nil
	}

	var deferred bool
	var followupSpec commandMessageSpec
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		followupSpec = spec
		return &discordMessage{ID: "country-error-followup"}, nil
	}
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
			if responseType != commandInteractionResponseDeferredMessage {
				t.Fatalf("modal submit response type = %s, want deferred message", responseType)
			}
			deferred = true
			return nil
		},
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=country-blocked"}, MessageID: panelID})
	waitForBackgroundWork(t, b)

	if !deferred {
		t.Fatal("expected URL modal submit to defer before country-restriction followup")
	}
	if !followupSpec.Ephemeral || len(followupSpec.Embeds) != 1 {
		t.Fatalf("country-restriction followup spec = %+v, want one ephemeral error embed", followupSpec)
	}
	if followupSpec.Embeds[0].Title != "❌ 오류" {
		t.Fatalf("country-restriction followup title = %q, want ❌ 오류", followupSpec.Embeds[0].Title)
	}
	if followupSpec.Embeds[0].Description != testCountryRestrictionMusicErrorMessage {
		t.Fatalf("country-restriction followup description = %q, want %q", followupSpec.Embeds[0].Description, testCountryRestrictionMusicErrorMessage)
	}
}

func TestHandleMusicPanelModalSubmitReplacesPreviousPanelUserEphemeral(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: "https://example.com/song", Title: "resolved " + req.Query}, nil
	}
	manager := music.NewSessionManager(nil)
	b.musicSessionManager = manager
	b.enqueueMusicTrackFn = func(ctx context.Context, guildID string, track music.Track) error {
		return manager.Enqueue(ctx, guildID, track)
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: panelID}, nil
	}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	b.runtime = newDiscordRuntime(session)

	createCalls := 0
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		createCalls++
		wantDescription := "resolved http://<redacted_url>"
		if spec.Embeds[0].Description != wantDescription {
			t.Fatalf("created description = %q, want %q", spec.Embeds[0].Description, wantDescription)
		}
		return &discordMessage{ID: fmt.Sprintf("followup-%d", createCalls)}, nil
	}
	deleteCalls := 0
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
		deleteFollowupFn: func(messageID string) error {
			deleteCalls++
			if messageID != "followup-1" {
				t.Fatalf("deleted message id = %q, want followup-1", messageID)
			}
			return nil
		},
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=first"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=second"}, MessageID: panelID})
	waitForBackgroundWork(t, b)

	if createCalls != 2 {
		t.Fatalf("create calls = %d, want one create per modal submit", createCalls)
	}
	if deleteCalls != 1 {
		t.Fatalf("delete calls = %d, want previous ephemeral delete before replacement", deleteCalls)
	}
}

func TestHandleMusicPanelModalSubmitCreatesNewEphemeralWhenPreviousDeleteFails(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: "https://example.com/song", Title: "resolved " + req.Query}, nil
	}
	manager := music.NewSessionManager(nil)
	b.musicSessionManager = manager
	b.enqueueMusicTrackFn = func(ctx context.Context, guildID string, track music.Track) error {
		return manager.Enqueue(ctx, guildID, track)
	}
	session := &discordSession{}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	session.EditChannelMessageFn = func(string, string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: panelID}, nil
	}
	session.ChannelMessageFn = func(string, string) (*discordMessage, error) { return &discordMessage{ID: panelID}, nil }
	b.runtime = newDiscordRuntime(session)

	createCalls := 0
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, _ bool, spec commandMessageSpec) (*discordMessage, error) {
		createCalls++
		return &discordMessage{ID: fmt.Sprintf("followup-%d", createCalls)}, nil
	}
	deleteCalls := 0
	handle := commandInteractionHandle{
		guildID:              "guild-1",
		channelID:            channelID,
		inner:                &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(discordMessageSpec, commandInteractionResponseType) error { return nil },
		deleteFollowupFn: func(string) error {
			deleteCalls++
			return errors.New("delete failed")
		},
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=first"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "https://www.youtube.com/watch?v=second"}, MessageID: panelID})
	waitForBackgroundWork(t, b)

	if deleteCalls != 1 {
		t.Fatalf("delete calls = %d, want attempted previous delete", deleteCalls)
	}
	if createCalls != 2 {
		t.Fatalf("create calls = %d, want replacement create even when previous delete fails", createCalls)
	}
}

func TestHandleMusicPanelKeywordModalLogsDeferredResponseFailure(t *testing.T) {
	channelID := "channel-1"
	panelID := "panel-1"
	logs := captureBotLogsAtLevel(t, "info", func() {
		b := newTestBot()
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
		}
		b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
		b.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) {
			t.Fatal("search should not start after deferred response failure")
			return nil, nil
		}
		handle := commandInteractionHandle{
			guildID:   "guild-1",
			channelID: channelID,
			inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
			respondMessageSpecFn: func(discordMessageSpec, commandInteractionResponseType) error {
				return errors.New("defer failed")
			},
		}

		b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "lofi"}, MessageID: panelID})
	})

	for _, want := range []string{
		`event="music_panel"`,
		`action="initial_search_defer"`,
		`guild_id="guild-1"`,
		`user_id="user-1"`,
		`error_class="music_error"`,
		`error_source="discord_panel"`,
		`error_operation="initial_search_defer"`,
		`error_detail="defer failed"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
}

func TestHandleMusicPanelKeywordSearchConfirmReusesSelectedTrack(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.searchMusicTracksFn = func(_ context.Context, query string) ([]music.Track, error) {
		if query != "lofi" {
			t.Fatalf("search query = %q, want lofi", query)
		}
		return []music.Track{
			{URL: "https://www.youtube.com/watch?v=one", Title: "one", Duration: "3:00", Uploader: "uploader"},
			{URL: "https://www.youtube.com/watch?v=two", Title: "two", Duration: "4:00", Uploader: "uploader"},
		}, nil
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("confirm must reuse selected search result metadata without resolving again")
		return music.Track{}, nil
	}
	manager := music.NewSessionManager(nil)
	b.musicSessionManager = manager
	var events []string
	var enqueued music.Track
	b.enqueueMusicTrackFn = func(ctx context.Context, guildID string, track music.Track) error {
		events = append(events, "enqueue")
		if guildID != "guild-1" {
			t.Fatalf("enqueue guild = %q, want guild-1", guildID)
		}
		enqueued = track
		return manager.Enqueue(ctx, guildID, track)
	}

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var deferred bool
	handle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType == commandInteractionResponseDeferredMessage {
			deferred = true
			return nil
		}
		t.Fatalf("unexpected modal response type %s", responseType)
		return nil
	}
	var searchSpec discordMessageSpec
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		searchSpec = spec
		return &discordMessage{ID: "search-message-1"}, nil
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "lofi"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	if !deferred {
		t.Fatal("expected keyword modal submit to defer before search followup")
	}
	if len(manager.Snapshot("guild-1").Queue) != 0 {
		t.Fatal("keyword search must not enqueue before confirm")
	}
	if len(searchSpec.Components) != 2 || searchSpec.Components[0].StringSelect == nil || !searchSpec.Components[1].Buttons[0].Disabled {
		t.Fatalf("unexpected initial search spec: %+v", searchSpec.Components)
	}

	sessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)
	componentHandle := handle
	componentHandle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		switch responseType {
		case commandInteractionResponseUpdateMessage:
			searchSpec = spec
		default:
			t.Fatalf("component response type = %s", responseType)
		}
		return nil
	}
	b.handleMusicPanelComponent(componentHandle, musicPanelComponentData{CustomID: musicPanelSearchSelectPrefix + sessionID, Values: []string{"1"}, MessageID: "search-message-1"})
	if searchSpec.Components[1].Buttons[0].Disabled || !strings.Contains(searchSpec.Embeds[0].Description, "two") {
		t.Fatalf("selected search spec = %+v", searchSpec)
	}

	var finalSpec discordMessageSpec
	componentHandle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseUpdateMessage {
			t.Fatalf("confirm response type = %s, want update", responseType)
		}
		events = append(events, "loading_update")
		searchSpec = spec
		if len(spec.Embeds) != 1 || spec.Embeds[0].Title != "🎵 대기열 등록 중" || !strings.Contains(spec.Embeds[0].Description, "대기열에 등록 중입니다") {
			t.Fatalf("unexpected loading spec: %+v", spec)
		}
		if b.musicPanelSearchSession(sessionID) == nil {
			t.Fatal("session must remain until loading update succeeds")
		}
		return nil
	}
	componentHandle.updateOriginalResponseFn = func(spec discordMessageSpec) (*discordMessage, error) {
		events = append(events, "final_update")
		finalSpec = spec
		return &discordMessage{ID: "search-message-1"}, nil
	}

	b.handleMusicPanelComponent(componentHandle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + sessionID, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)
	if strings.Join(events, ",") != "loading_update,enqueue,final_update" {
		t.Fatalf("events = %v, want loading_update, enqueue, final_update", events)
	}
	if enqueued.URL != "https://www.youtube.com/watch?v=two" || enqueued.Title != "two" || enqueued.Duration != "4:00" || enqueued.Uploader != "uploader" {
		t.Fatalf("unexpected enqueued track: %+v", enqueued)
	}
	if enqueued.RequestedByID != "user-1" || enqueued.GuildID != "guild-1" || enqueued.VoiceChannelID != "voice-1" {
		t.Fatalf("selected track fields were not overwritten from confirm context: %+v", enqueued)
	}
	if len(finalSpec.Embeds) != 1 || finalSpec.Embeds[0].Title != "🎵 대기열 추가" || finalSpec.Embeds[0].Description != "two" {
		t.Fatalf("unexpected final spec: %+v", finalSpec)
	}
	if b.musicPanelSearchSession(sessionID) != nil {
		t.Fatal("confirm should discard search session after loading update succeeds")
	}

	componentHandle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseUpdateMessage || len(spec.Embeds) != 1 || spec.Embeds[0].Title != "❌ 오류" {
			t.Fatalf("duplicate confirm should return stale update, got type=%s spec=%+v", responseType, spec)
		}
		return nil
	}
	b.handleMusicPanelComponent(componentHandle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + sessionID, MessageID: "search-message-1"})
}

func TestHandleMusicPanelSearchConfirmRequiresOriginalResponseUpdate(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.musicSessionManager = music.NewSessionManager(nil)
	enqueueCalled := false
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		enqueueCalled = true
		return nil
	}
	session := &musicPanelSearchSession{
		id:             "session-1",
		guildID:        "guild-1",
		panelMessageID: panelID,
		userID:         "user-1",
		results:        []music.Track{{URL: "https://www.youtube.com/watch?v=one", Title: "one"}},
		selectedIndex:  0,
		messageID:      "search-message-1",
	}
	b.storeMusicPanelSearchSession(session)
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
			if responseType != commandInteractionResponseUpdateMessage || len(spec.Embeds) != 1 || spec.Embeds[0].Title != "🎵 대기열 등록 중" {
				t.Fatalf("expected loading update, got type=%s spec=%+v", responseType, spec)
			}
			return nil
		},
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)
	if enqueueCalled {
		t.Fatal("confirm must not enqueue when original response updater is unavailable after loading")
	}
	if b.musicPanelSearchSession(session.id) != nil {
		t.Fatal("loading success should discard session even when final updater is unavailable")
	}
}

func TestHandleMusicPanelSearchConfirmLoadingFailurePreservesSessionAndSkipsEnqueue(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.musicSessionManager = music.NewSessionManager(nil)
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Fatal("confirm must not enqueue when loading update fails")
		return nil
	}
	session := &musicPanelSearchSession{
		id:             "session-1",
		guildID:        "guild-1",
		panelMessageID: panelID,
		userID:         "user-1",
		results:        []music.Track{{URL: "https://www.youtube.com/watch?v=one", Title: "one"}},
		selectedIndex:  0,
		messageID:      "search-message-1",
	}
	b.storeMusicPanelSearchSession(session)
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(discordMessageSpec, commandInteractionResponseType) error {
			return errors.New("update failed")
		},
		updateOriginalResponseFn: func(discordMessageSpec) (*discordMessage, error) {
			t.Fatal("final update must not run when loading update fails")
			return nil, nil
		},
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: "search-message-1"})
	if b.musicPanelSearchSession(session.id) == nil {
		t.Fatal("loading failure should preserve session for retry")
	}
}

func TestHandleMusicPanelSearchConfirmFailureUpdatesOriginalResponse(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.musicSessionManager = music.NewSessionManager(nil)
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("confirm failure path must not resolve selected URL metadata")
		return music.Track{}, nil
	}
	session := &musicPanelSearchSession{
		id:             "session-1",
		guildID:        "guild-1",
		panelMessageID: panelID,
		userID:         "user-1",
		results:        []music.Track{{URL: "https://www.youtube.com/watch?v=one", Title: "one"}},
		selectedIndex:  0,
		messageID:      "search-message-1",
	}
	b.storeMusicPanelSearchSession(session)
	var events []string
	var finalSpec discordMessageSpec
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(discordMessageSpec, commandInteractionResponseType) error {
			events = append(events, "loading_update")
			return nil
		},
		updateOriginalResponseFn: func(spec discordMessageSpec) (*discordMessage, error) {
			events = append(events, "final_update")
			finalSpec = spec
			return &discordMessage{ID: "search-message-1"}, nil
		},
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchConfirmPrefix + session.id, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)
	if strings.Join(events, ",") != "loading_update,final_update" {
		t.Fatalf("events = %v, want loading_update, final_update", events)
	}
	if len(finalSpec.Embeds) != 1 || finalSpec.Embeds[0].Title != "❌ 오류" || finalSpec.Embeds[0].Description != musicPanelFullQueueMessage {
		t.Fatalf("unexpected failure final spec: %+v", finalSpec)
	}
}

func TestHandleMusicPanelSearchCancelDoesNotDoubleRespondWhenUpdateUnavailable(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	session := &musicPanelSearchSession{
		id:             "session-1",
		guildID:        "guild-1",
		panelMessageID: panelID,
		userID:         "user-1",
		results:        []music.Track{{URL: "https://www.youtube.com/watch?v=one", Title: "one"}},
		selectedIndex:  0,
		messageID:      "search-message-1",
	}
	b.storeMusicPanelSearchSession(session)
	var responseTypes []commandInteractionResponseType
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
			responseTypes = append(responseTypes, responseType)
			return nil
		},
		deleteOriginalResponseFn: func() error {
			return errors.New("delete denied")
		},
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchCancelPrefix + session.id, MessageID: "search-message-1"})
	if len(responseTypes) != 1 || responseTypes[0] != commandInteractionResponseDeferredUpdateMessage {
		t.Fatalf("cancel responses = %v, want only deferred update", responseTypes)
	}
}

func TestHandleMusicPanelKeywordSearchNoResultsAndCancel(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) { return nil, nil }

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var responseTypes []commandInteractionResponseType
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	var searchSpec discordMessageSpec
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		searchSpec = spec
		return &discordMessage{ID: "search-message-2"}, nil
	}
	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "missing"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	if len(searchSpec.Components) != 1 || len(searchSpec.Components[0].Buttons) != 2 || searchSpec.Components[0].Buttons[0].Label != "키워드 변경" {
		t.Fatalf("unexpected no-result spec: %+v", searchSpec)
	}
	sessionID := strings.TrimPrefix(searchSpec.Components[0].Buttons[1].CustomID, musicPanelSearchCancelPrefix)
	deleted := false
	componentHandle := handle
	componentHandle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		responseTypes = append(responseTypes, responseType)
		return nil
	}
	componentHandle.deleteOriginalResponseFn = func() error {
		if len(responseTypes) == 0 || responseTypes[len(responseTypes)-1] != commandInteractionResponseDeferredUpdateMessage {
			t.Fatal("cancel should defer the component update before deleting the original response")
		}
		deleted = true
		return nil
	}
	b.handleMusicPanelComponent(componentHandle, musicPanelComponentData{CustomID: musicPanelSearchCancelPrefix + sessionID, MessageID: "search-message-2"})
	if !deleted {
		t.Fatal("cancel should best-effort delete original response")
	}
	if b.musicPanelSearchSession(sessionID) != nil {
		t.Fatal("cancel should discard search session")
	}
}

func TestHandleMusicPanelKeywordSearchCancelDiscardsWhenDeferFails(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	session := &musicPanelSearchSession{
		id:             "search-cancel-fail",
		guildID:        "guild-1",
		panelMessageID: panelID,
		userID:         "user-1",
		keyword:        "missing",
		messageID:      "search-message-2",
		results:        []music.Track{{Title: "Song", URL: "https://www.youtube.com/watch?v=ok"}},
		selectedIndex:  0,
	}
	b.storeMusicPanelSearchSession(session)

	deleted := false
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		respondMessageSpecFn: func(discordMessageSpec, commandInteractionResponseType) error {
			return errors.New("defer failed")
		},
		deleteOriginalResponseFn: func() error {
			deleted = true
			return nil
		},
	}

	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchCancelPrefix + session.id, MessageID: session.messageID})
	if b.musicPanelSearchSession(session.id) != nil {
		t.Fatal("cancel should discard search session even when deferred acknowledgement fails")
	}
	if !deleted {
		t.Fatal("cancel should still attempt best-effort delete when deferred acknowledgement fails")
	}
}

func TestHandleMusicPanelKeywordSearchErrorShowsChangeAndCancelOnly(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.searchMusicTracksFn = func(context.Context, string) ([]music.Track, error) { return nil, errors.New("search failed") }

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	var searchSpec discordMessageSpec
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		searchSpec = spec
		return &discordMessage{ID: "search-message-error"}, nil
	}
	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "broken"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	if len(searchSpec.Components) != 1 || len(searchSpec.Components[0].Buttons) != 2 || strings.Contains(searchSpec.Embeds[0].Description, "search failed") {
		t.Fatalf("unexpected search-error spec: %+v", searchSpec)
	}
}

func TestRenderMusicPanelSearchMessageShowsCountryRestrictionError(t *testing.T) {
	session := musicPanelSearchSession{
		id:      "search-session-1",
		keyword: "country blocked",
	}

	spec := renderMusicPanelSearchMessage(session, fmt.Errorf("search metadata: %w", youtube.ErrCountryRestricted))

	if !spec.Ephemeral {
		t.Fatalf("country-restriction search spec = %+v, want ephemeral", spec)
	}
	if len(spec.Embeds) != 1 {
		t.Fatalf("country-restriction search embeds = %+v, want one error embed", spec.Embeds)
	}
	if spec.Embeds[0].Title != "❌ 오류" {
		t.Fatalf("country-restriction search title = %q, want ❌ 오류", spec.Embeds[0].Title)
	}
	if spec.Embeds[0].Description != testCountryRestrictionMusicErrorMessage {
		t.Fatalf("country-restriction search description = %q, want %q", spec.Embeds[0].Description, testCountryRestrictionMusicErrorMessage)
	}
	if len(spec.Components) != 1 || len(spec.Components[0].Buttons) != 2 {
		t.Fatalf("country-restriction search components = %+v, want change/cancel buttons only", spec.Components)
	}
}

func TestHandleMusicPanelKeywordChangeDeletesOldEphemeralBeforeSearchAndUsesFreshFollowup(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	searches := []string{}
	replacementDeferred := false
	originalDeleted := false
	loadingShown := false
	b.searchMusicTracksFn = func(_ context.Context, query string) ([]music.Track, error) {
		if query == "second" && (!replacementDeferred || !originalDeleted || !loadingShown) {
			t.Fatal("replacement search started before deferred update, original delete, and loading followup")
		}
		searches = append(searches, query)
		return []music.Track{{URL: "https://www.youtube.com/watch?v=" + query, Title: query}}, nil
	}
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	var searchSpec discordMessageSpec
	followups := 0
	finalSent := false
	loadingDeletedAfterFinal := false
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		followups++
		searchSpec = spec
		if len(spec.Embeds) == 1 && spec.Embeds[0].Title == "🔎 검색 중" {
			if len(spec.Components) != 0 {
				t.Fatalf("loading followup components = %+v, want no stale controls", spec.Components)
			}
			loadingShown = true
		} else if followups > 1 {
			if !loadingShown {
				t.Fatal("final followup sent before loading followup")
			}
			finalSent = true
		}
		return &discordMessage{ID: fmt.Sprintf("search-message-%d", followups)}, nil
	}
	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "first"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	firstSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)

	componentHandle := handle
	componentHandle.respondModalSpecFn = func(spec discordModalSpec) error {
		if spec.CustomID != musicPanelSearchModalPrefix+firstSessionID {
			t.Fatalf("change modal custom id = %q", spec.CustomID)
		}
		return nil
	}
	b.handleMusicPanelComponent(componentHandle, musicPanelComponentData{CustomID: musicPanelSearchChangePrefix + firstSessionID, MessageID: "search-message-1"})

	componentHandle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseDeferredUpdateMessage {
			t.Fatalf("replacement response type = %s", responseType)
		}
		replacementDeferred = true
		return nil
	}
	componentHandle.deleteOriginalResponseFn = func() error {
		originalDeleted = true
		return nil
	}
	componentHandle.updateOriginalResponseFn = func(discordMessageSpec) (*discordMessage, error) {
		t.Fatal("delete-success keyword replacement must complete through fresh followup, not original update")
		return nil, nil
	}
	componentHandle.deleteFollowupFn = func(messageID string) error {
		if messageID != "search-message-2" {
			t.Fatalf("deleted loading message id = %q, want search-message-2", messageID)
		}
		if !finalSent {
			t.Fatal("loading deleted before final followup was sent")
		}
		loadingDeletedAfterFinal = true
		return nil
	}
	b.handleMusicPanelModalSubmit(componentHandle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + firstSessionID, Values: map[string]string{"query": "second"}, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)
	secondSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)
	if firstSessionID == secondSessionID {
		t.Fatal("keyword replacement should issue fresh session custom IDs")
	}
	if b.musicPanelSearchSession(firstSessionID) != nil || b.musicPanelSearchSession(secondSessionID) == nil {
		t.Fatal("keyword replacement should discard old session and store replacement")
	}
	if strings.Join(searches, ",") != "first,second" {
		t.Fatalf("searches = %v", searches)
	}
	if followups != 3 {
		t.Fatalf("followups = %d, want initial, loading, and replacement followups", followups)
	}
	if !loadingDeletedAfterFinal {
		t.Fatal("expected loading followup to be deleted after final followup")
	}
}

func TestHandleMusicPanelKeywordChangeKeepsOldSessionWhenLoadingFollowupFails(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	searches := []string{}
	b.searchMusicTracksFn = func(_ context.Context, query string) ([]music.Track, error) {
		if query == "second" {
			t.Fatal("replacement search should not start when loading followup fails")
		}
		searches = append(searches, query)
		return []music.Track{{URL: "https://www.youtube.com/watch?v=" + query, Title: query}}, nil
	}

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	var searchSpec discordMessageSpec
	followups := 0
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		followups++
		if followups == 2 {
			if len(spec.Embeds) != 1 || spec.Embeds[0].Title != "🔎 검색 중" {
				t.Fatalf("second followup = %+v, want loading state", spec)
			}
			return nil, errors.New("loading followup failed")
		}
		searchSpec = spec
		return &discordMessage{ID: fmt.Sprintf("search-message-%d", followups)}, nil
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "first"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	firstSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)

	componentHandle := handle
	componentHandle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseDeferredUpdateMessage {
			t.Fatalf("replacement response type = %s", responseType)
		}
		return nil
	}
	componentHandle.deleteOriginalResponseFn = func() error { return nil }
	b.handleMusicPanelModalSubmit(componentHandle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + firstSessionID, Values: map[string]string{"query": "second"}, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)

	if strings.Join(searches, ",") != "first" {
		t.Fatalf("searches = %v, want only initial search", searches)
	}
	if b.musicPanelSearchSession(firstSessionID) == nil {
		t.Fatal("old session should remain when loading followup cannot be shown")
	}
	if followups != 2 {
		t.Fatalf("followups = %d, want initial plus failed loading", followups)
	}
}

func TestHandleMusicPanelKeywordChangeKeepsLoadingWhenFinalFollowupFails(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	loadingShown := false
	b.searchMusicTracksFn = func(_ context.Context, query string) ([]music.Track, error) {
		if query == "second" && !loadingShown {
			t.Fatal("replacement search started before loading followup")
		}
		return []music.Track{{URL: "https://www.youtube.com/watch?v=" + query, Title: query}}, nil
	}

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	var searchSpec discordMessageSpec
	followups := 0
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		followups++
		switch followups {
		case 2:
			if len(spec.Embeds) != 1 || spec.Embeds[0].Title != "🔎 검색 중" || len(spec.Components) != 0 {
				t.Fatalf("loading followup = %+v", spec)
			}
			loadingShown = true
			return &discordMessage{ID: "search-message-2"}, nil
		case 3:
			return nil, errors.New("final followup failed")
		default:
			searchSpec = spec
			return &discordMessage{ID: "search-message-1"}, nil
		}
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "first"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	firstSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)

	componentHandle := handle
	componentHandle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseDeferredUpdateMessage {
			t.Fatalf("replacement response type = %s", responseType)
		}
		return nil
	}
	componentHandle.deleteOriginalResponseFn = func() error { return nil }
	componentHandle.deleteFollowupFn = func(messageID string) error {
		t.Fatalf("loading message %q must not be deleted when final followup fails", messageID)
		return nil
	}
	b.handleMusicPanelModalSubmit(componentHandle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + firstSessionID, Values: map[string]string{"query": "second"}, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)

	if b.musicPanelSearchSession(firstSessionID) != nil {
		t.Fatal("old session should be discarded after loading succeeds and replacement search starts")
	}
	b.musicPanelSearchSessionsMux.Lock()
	sessionCount := len(b.musicPanelSearchSessions)
	b.musicPanelSearchSessionsMux.Unlock()
	if sessionCount != 0 {
		t.Fatalf("replacement session should not be stored when final followup fails, have %d sessions", sessionCount)
	}
	key, ok := newMusicPanelEphemeralKey("guild-1", panelID, "user-1")
	if !ok {
		t.Fatal("ephemeral key should be valid")
	}
	record := b.currentMusicPanelUserEphemeral(key)
	if record == nil || record.messageID != "search-message-2" {
		t.Fatalf("current ephemeral = %+v, want loading message retained", record)
	}
}

func TestHandleMusicPanelKeywordChangeKeepsFinalWhenLoadingDeleteFails(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.searchMusicTracksFn = func(_ context.Context, query string) ([]music.Track, error) {
		return []music.Track{{URL: "https://www.youtube.com/watch?v=" + query, Title: query}}, nil
	}

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	var searchSpec discordMessageSpec
	followups := 0
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		followups++
		searchSpec = spec
		return &discordMessage{ID: fmt.Sprintf("search-message-%d", followups)}, nil
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "first"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	firstSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)

	componentHandle := handle
	componentHandle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseDeferredUpdateMessage {
			t.Fatalf("replacement response type = %s", responseType)
		}
		return nil
	}
	componentHandle.deleteOriginalResponseFn = func() error { return nil }
	deleteAttempted := false
	componentHandle.deleteFollowupFn = func(messageID string) error {
		if messageID != "search-message-2" {
			t.Fatalf("deleted loading message id = %q, want search-message-2", messageID)
		}
		deleteAttempted = true
		return errors.New("loading delete failed")
	}
	b.handleMusicPanelModalSubmit(componentHandle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + firstSessionID, Values: map[string]string{"query": "second"}, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)

	if !deleteAttempted {
		t.Fatal("expected best-effort loading delete after final followup")
	}
	secondSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)
	if b.musicPanelSearchSession(firstSessionID) != nil || b.musicPanelSearchSession(secondSessionID) == nil {
		t.Fatal("final replacement session should be stored despite loading delete failure")
	}
	key, ok := newMusicPanelEphemeralKey("guild-1", panelID, "user-1")
	if !ok {
		t.Fatal("ephemeral key should be valid")
	}
	record := b.currentMusicPanelUserEphemeral(key)
	if record == nil || record.messageID != "search-message-3" {
		t.Fatalf("current ephemeral = %+v, want final message retained", record)
	}
}

func TestHandleMusicPanelKeywordChangeFallsBackToLoadingBeforeSearch(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	loadingShown := false
	b.searchMusicTracksFn = func(_ context.Context, query string) ([]music.Track, error) {
		if query == "second" && !loadingShown {
			t.Fatal("replacement search started before loading state updated")
		}
		return []music.Track{{URL: "https://www.youtube.com/watch?v=" + query, Title: query}}, nil
	}
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	handle.respondMessageSpecFn = func(discordMessageSpec, commandInteractionResponseType) error { return nil }
	var searchSpec discordMessageSpec
	handle.followupDiscordSpecFn = func(spec discordMessageSpec) (*discordMessage, error) {
		searchSpec = spec
		return &discordMessage{ID: "search-message-1"}, nil
	}

	b.handleMusicPanelModalSubmit(handle, musicPanelModalData{CustomID: musicPanelModalCustomID, Values: map[string]string{"query": "first"}, MessageID: panelID})
	waitForBackgroundWork(t, b)
	firstSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)

	componentHandle := handle
	componentHandle.respondMessageSpecFn = func(_ discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseDeferredUpdateMessage {
			t.Fatalf("replacement response type = %s", responseType)
		}
		return nil
	}
	componentHandle.deleteOriginalResponseFn = func() error { return errors.New("delete denied") }
	componentHandle.updateOriginalResponseFn = func(spec discordMessageSpec) (*discordMessage, error) {
		searchSpec = spec
		if len(spec.Embeds) == 1 && spec.Embeds[0].Title == "🔎 검색 중" {
			if len(spec.Components) != 0 {
				t.Fatalf("loading state components = %+v, want no stale controls", spec.Components)
			}
			loadingShown = true
			return &discordMessage{ID: "search-message-1", InteractionOriginal: true}, nil
		}
		if !loadingShown {
			t.Fatal("final result updated before loading state")
		}
		return &discordMessage{ID: "search-message-1", InteractionOriginal: true}, nil
	}

	b.handleMusicPanelModalSubmit(componentHandle, musicPanelModalData{CustomID: musicPanelSearchModalPrefix + firstSessionID, Values: map[string]string{"query": "second"}, MessageID: "search-message-1"})
	waitForBackgroundWork(t, b)
	if !loadingShown {
		t.Fatal("expected loading state before replacement search")
	}
	secondSessionID := strings.TrimPrefix(searchSpec.Components[0].StringSelect.CustomID, musicPanelSearchSelectPrefix)
	if firstSessionID == secondSessionID {
		t.Fatal("keyword replacement should issue fresh session custom IDs")
	}
	if b.musicPanelSearchSession(firstSessionID) != nil || b.musicPanelSearchSession(secondSessionID) == nil {
		t.Fatal("keyword replacement should discard old session and store replacement")
	}
}

func TestHandleMusicPanelKeywordSearchStaleDiscardsSession(t *testing.T) {
	b := newTestBot()
	channelID := "channel-1"
	panelID := "panel-1"
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	session := &musicPanelSearchSession{
		id:             "session-1",
		guildID:        "guild-1",
		panelMessageID: panelID,
		userID:         "user-1",
		results:        []music.Track{{URL: "https://www.youtube.com/watch?v=one", Title: "one"}},
		selectedIndex:  -1,
		messageID:      "search-message-good",
	}
	b.storeMusicPanelSearchSession(session)
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: channelID,
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	var description string
	handle.respondMessageSpecFn = func(spec discordMessageSpec, responseType commandInteractionResponseType) error {
		if responseType != commandInteractionResponseUpdateMessage {
			t.Fatalf("stale response type = %s", responseType)
		}
		description = spec.Embeds[0].Description
		return nil
	}
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: musicPanelSearchSelectPrefix + session.id, Values: []string{"0"}, MessageID: "wrong-message"})
	if b.musicPanelSearchSession(session.id) != nil {
		t.Fatal("stale interaction should discard session")
	}
	if !strings.Contains(description, "다시 시작") {
		t.Fatalf("stale description = %q", description)
	}
}
func TestMusicPanelSearchSessionExpires(t *testing.T) {
	b := newTestBot()
	session := &musicPanelSearchSession{
		id:        "expired-search",
		guildID:   "guild-1",
		userID:    "user-1",
		results:   []music.Track{{URL: "https://www.youtube.com/watch?v=one", Title: "one"}},
		expiresAt: time.Now().Add(-time.Second),
	}
	b.storeMusicPanelSearchSession(session)

	if got := b.musicPanelSearchSession(session.id); got != nil {
		t.Fatalf("expected expired search session to be pruned, got %+v", got)
	}
	if _, ok := b.musicPanelSearchSessions[session.id]; ok {
		t.Fatal("expired search session remained in the store")
	}
}

func TestMusicPanelEphemeralOriginalResponseDeletesOriginal(t *testing.T) {
	b := newTestBot()
	key, ok := newMusicPanelEphemeralKey("guild-1", "panel-1", "user-1")
	if !ok {
		t.Fatal("expected valid key")
	}

	var followupDeletes int
	var originalDeletes int
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		deleteFollowupFn: func(string) error {
			followupDeletes++
			return nil
		},
		deleteOriginalResponseFn: func() error {
			originalDeletes++
			return nil
		},
	}
	b.registerMusicPanelUserEphemeral(key, handle, &discordMessage{ID: "original-1", InteractionOriginal: true})

	if updated := b.tryUpdateMusicPanelUserEphemeral(handle, key, commandMessageSpec{}); updated {
		t.Fatal("expected stale original response path to force replacement create")
	}

	if got := b.currentMusicPanelUserEphemeral(key); got != nil {
		t.Fatalf("expected original record discarded after delete, got %+v", got)
	}
	if originalDeletes != 1 {
		t.Fatalf("original deletes = %d, want 1", originalDeletes)
	}
	if followupDeletes != 0 {
		t.Fatalf("followup deletes = %d, want 0", followupDeletes)
	}
}

func TestMusicPanelEphemeralExpiryDeletesAndDiscardsRecord(t *testing.T) {
	previousTTL := musicPanelEphemeralTTL
	musicPanelEphemeralTTL = 10 * time.Millisecond
	defer func() { musicPanelEphemeralTTL = previousTTL }()

	b := newTestBot()
	key, ok := newMusicPanelEphemeralKey("guild-1", "panel-1", "user-1")
	if !ok {
		t.Fatal("expected valid key")
	}
	var deleteCalls atomic.Int32
	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		deleteFollowupFn: func(string) error {
			deleteCalls.Add(1)
			return errors.New("delete failed")
		},
	}
	b.registerMusicPanelUserEphemeral(key, handle, &discordMessage{ID: "followup-1"})

	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if deleteCalls.Load() == 1 && b.currentMusicPanelUserEphemeral(key) == nil {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected expiry to call delete once and discard record, delete calls=%d record=%+v", deleteCalls.Load(), b.currentMusicPanelUserEphemeral(key))
}

func TestMusicPanelEphemeralStaleTimerDoesNotDiscardReplacement(t *testing.T) {
	b := newTestBot()
	key, ok := newMusicPanelEphemeralKey("guild-1", "panel-1", "user-1")
	if !ok {
		t.Fatal("expected valid key")
	}
	var oldDeleteCalls atomic.Int32
	oldHandle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		inner:     &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		deleteFollowupFn: func(string) error {
			oldDeleteCalls.Add(1)
			return nil
		},
	}
	b.registerMusicPanelUserEphemeral(key, oldHandle, &discordMessage{ID: "followup-1"})

	b.musicPanelEphemeralsMux.Lock()
	old := b.musicPanelEphemerals[key]
	old.deadline = time.Now().Add(-time.Second)
	oldGeneration := old.generation
	oldMessageID := old.messageID
	oldDeleteFn := old.deleteFn
	b.musicPanelEphemeralsMux.Unlock()

	if got := b.currentMusicPanelUserEphemeral(key); got != nil {
		t.Fatalf("expected expired record to be hidden, got %+v", got)
	}

	newHandle := oldHandle
	newHandle.deleteFollowupFn = func(string) error { return nil }
	b.registerMusicPanelUserEphemeral(key, newHandle, &discordMessage{ID: "followup-2"})
	b.expireMusicPanelUserEphemeral(key, oldGeneration, oldMessageID, oldDeleteFn)

	current := b.currentMusicPanelUserEphemeral(key)
	if current == nil || current.messageID != "followup-2" {
		t.Fatalf("stale timer discarded replacement record: %+v", current)
	}
	if oldDeleteCalls.Load() != 0 {
		t.Fatalf("stale timer delete calls = %d, want 0", oldDeleteCalls.Load())
	}
}

func TestHandleMusicPanelComponentQueueSelectUsesResponderCapableHandle(t *testing.T) {
	b := newTestBot()
	called := false
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: strPtr("channel-1"), ConfigGeneration: 1, Enabled: true}, nil
	}
	b.musicSessionManager = music.NewSessionManager(nil)
	i := &discordInteractionCreate{Interaction: &discordInteraction{Type: discordInteractionMessageComponent, GuildID: "guild-1", ChannelID: "channel-1", Member: &discordMember{User: &discordUser{ID: "user-1"}}}}
	i.Data = musicPanelComponentData{CustomID: "music:queue:1", Values: []string{"1:item"}}
	orig := b.handleMusicPanelComponent
	_ = orig
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	handle := newCommandInteractionHandleWithIdentity(i, "")
	handle.respondMessageSpecFn = func(spec discordMessageSpec, _ commandInteractionResponseType) error { called = true; return nil }
	b.handleMusicPanelComponent(handle, musicPanelComponentData{CustomID: "music:queue:1", Values: []string{"1:item"}})
	if !called {
		t.Fatal("expected queue select response")
	}
}

func strPtr(value string) *string { return &value }
