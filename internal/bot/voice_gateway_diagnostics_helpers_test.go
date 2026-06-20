package bot

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func newGatewayDiagnosticsTestBot(t *testing.T) (*Bot, func()) {
	t.Helper()

	b := newTestBot()
	b.listAllMusicChannelConfigsFn = func() ([]*models.MusicChannel, error) { return nil, nil }
	b.loadPersistentTTSAccessDataFn = func() error { return nil }

	b.ttsSessionManager = &ttsSessionManager{sessions: map[string]*guildTTSSession{
		"guild-1": {
			guildID:              "guild-1",
			queue:                []*ttsIngressJob{{GuildID: "guild-1", MessageID: "tts-queued", NormalizedText: "secret tts text", TargetVoiceChannelID: "tts-voice-1"}},
			currentJob:           &ttsIngressJob{GuildID: "guild-1", MessageID: "tts-current", NormalizedText: "secret current tts text", TargetVoiceChannelID: "tts-voice-1"},
			state:                ttsSessionStatePlaying,
			targetVoiceChannelID: "tts-voice-1",
			voiceConn:            &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "tts-voice-1"},
		},
	}}

	playStarted := make(chan struct{})
	releasePlayback := make(chan struct{})
	var startedOnce sync.Once
	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		startedOnce.Do(func() { close(playStarted) })
		select {
		case <-releasePlayback:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	b.musicSessionManager = manager

	firstTrack := music.Track{
		GuildID:        "guild-1",
		URL:            "https://media.example/secret-first",
		Title:          "secret music title",
		VoiceChannelID: "music-voice-1",
		RequestedByID:  "user-1",
	}
	if err := manager.Enqueue(context.Background(), "guild-1", firstTrack); err != nil {
		t.Fatalf("failed to seed active music track: %v", err)
	}
	select {
	case <-playStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active music playback fixture")
	}

	secondTrack := firstTrack
	secondTrack.URL = "https://media.example/secret-second"
	secondTrack.Title = "secret queued music title"
	if err := manager.Enqueue(context.Background(), "guild-1", secondTrack); err != nil {
		t.Fatalf("failed to seed queued music track: %v", err)
	}

	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			close(releasePlayback)
			manager.Shutdown()
			b.lifecycleCancel()
		})
	}
	return b, cleanup
}

func requireLogLineWithFragments(t *testing.T, logs string, fragments []string) {
	t.Helper()
	for _, line := range strings.Split(logs, "\n") {
		matches := true
		for _, fragment := range fragments {
			if !strings.Contains(line, fragment) {
				matches = false
				break
			}
		}
		if matches {
			return
		}
	}
	t.Errorf("expected one log line to contain fragments %v, got logs:\n%s", fragments, logs)
}

func requireGatewayDiagnosticsPrivacy(t *testing.T, logs string) {
	t.Helper()
	for _, forbidden := range []string{
		"secret tts text",
		"secret current tts text",
		"secret music title",
		"secret queued music title",
		"https://media.example/secret",
		"secret transport detail",
	} {
		if strings.Contains(logs, forbidden) {
			t.Errorf("gateway diagnostics log leaked private value %q in logs:\n%s", forbidden, logs)
		}
	}
}
