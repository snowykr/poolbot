package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestHandleResumedEventLogsActiveVoiceSessionSnapshots(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	resumeLogs := captureBotLogsAtLevel(t, "info", func() {
		b.handleResumedEvent(&discordResumed{Trace: []string{"gateway-trace"}})
		waitForBackgroundWork(t, b)
	})

	requireLogLineWithFragments(t, resumeLogs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="resume"`,
		`outcome="snapshot"`,
		`kind="tts"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="tts-voice-1"`,
		`state="playing"`,
		`queue_depth="1"`,
		`current_job_present="true"`,
		`voice_connection_attached="true"`,
	})
	requireLogLineWithFragments(t, resumeLogs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="resume"`,
		`outcome="snapshot"`,
		`kind="music"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="music-voice-1"`,
		`queue_depth="1"`,
		`current_track_present="true"`,
		`playing="true"`,
		`paused="false"`,
	})
	requireGatewayDiagnosticsPrivacy(t, resumeLogs)

	closeLogs := captureBotLogsAtLevel(t, "info", func() {
		b.logVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", false, stdErrors.New("voice gateway closed: secret transport detail"))
	})
	requireLogLineWithFragments(t, closeLogs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="tts"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="tts-voice-1"`,
		`state="playing"`,
		`queue_depth="1"`,
		`current_job_present="true"`,
		`voice_connection_attached="true"`,
	})
	requireLogLineWithFragments(t, closeLogs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="music"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="music-voice-1"`,
		`queue_depth="1"`,
		`current_track_present="true"`,
		`playing="true"`,
		`paused="false"`,
		`reconnect="false"`,
	})
	requireGatewayDiagnosticsPrivacy(t, closeLogs)
}

func TestHandleResumedEventLogsActiveMusicOnlySnapshotWhenConfigLookupFails(t *testing.T) {
	b := newTestBot()
	b.listAllMusicChannelConfigsFn = func() ([]*models.MusicChannel, error) {
		return nil, fmt.Errorf("music config lookup unavailable")
	}
	b.loadPersistentTTSAccessDataFn = func() error { return nil }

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
	defer func() {
		close(releasePlayback)
		manager.Shutdown()
		b.lifecycleCancel()
	}()

	track := music.Track{
		GuildID:        "music-only-guild",
		URL:            "https://media.example/secret-music-only",
		Title:          "secret music only title",
		VoiceChannelID: "music-only-voice",
		RequestedByID:  "user-1",
	}
	if err := manager.Enqueue(context.Background(), "music-only-guild", track); err != nil {
		t.Fatalf("failed to seed active music track: %v", err)
	}
	select {
	case <-playStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active music-only playback fixture")
	}

	resumeLogs := captureBotLogsAtLevel(t, "info", func() {
		b.handleResumedEvent(&discordResumed{Trace: []string{"gateway-trace"}})
		waitForBackgroundWork(t, b)
	})

	requireLogLineWithFragments(t, resumeLogs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="resume"`,
		`outcome="snapshot"`,
		`kind="music"`,
		`guild_id="music-only-guild"`,
		`target_voice_channel_id="music-only-voice"`,
		`current_track_present="true"`,
		`playing="true"`,
	})
	requireGatewayDiagnosticsPrivacy(t, resumeLogs)
}

func TestGatewayCloseDiagnosticsSkipsPersistedMusicConfigLookup(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	b.listAllMusicChannelConfigsFn = func() ([]*models.MusicChannel, error) {
		t.Fatal("close diagnostics must not list persisted music configs")
		return nil, nil
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		b.logVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", true, stdErrors.New("voice gateway closed: secret transport detail"))
	})

	requireLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`kind="music"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="music-voice-1"`,
		`reconnect="true"`,
	})
	requireGatewayDiagnosticsPrivacy(t, logs)
}

func TestVoiceGatewayCloseDiagnosticsRequestsMusicStopForNonReconnectableClose(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	b.logVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", false, stdErrors.New("voice gateway closed"))

	waitGatewayDiagnosticsMusicSessionStopped(t, b, "guild-1", "non-reconnectable gateway close")
}

func TestVoiceGatewayCloseDiagnosticsPreservesMusicSessionForDependencyLogOnlyNonReconnectableClose(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	b.logVoiceGatewayCloseDiagnosticsFromDependencyLog(false, stdErrors.New("voice gateway closed"))

	requireGatewayDiagnosticsMusicSessionPreserved(t, b, "dependency-log-only non-reconnectable gateway close")
}

func TestVoiceGatewayCloseDiagnosticsPreservesMusicSessionForNonReconnectableCloseDifferentVoiceChannel(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	b.logVoiceGatewayCloseDiagnostics("guild-1", "other-voice", false, stdErrors.New("voice gateway closed"))

	requireGatewayDiagnosticsMusicSessionPreserved(t, b, "different-channel non-reconnectable gateway close")
}

func TestVoiceGatewayCloseDiagnosticsPreservesMusicSessionForReconnectableClose(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	b.logVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", true, stdErrors.New("voice gateway closed"))

	requireGatewayDiagnosticsMusicSessionPreserved(t, b, "reconnectable gateway close")
}

func requireGatewayDiagnosticsMusicSessionPreserved(t *testing.T, b *Bot, context string) {
	t.Helper()

	manager := b.musicSessionManager
	snapshot := manager.Snapshot("guild-1")
	if snapshot.Current == nil || len(snapshot.Queue) != 1 || !snapshot.Playing {
		t.Fatalf("music session snapshot after %s = %+v, want current, one queued track, and playing", context, snapshot)
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "music-voice-1" {
		t.Fatalf("music target after %s = %q, want music-voice-1", context, got)
	}
}

func TestVoiceGatewayCloseDiagnosticsLogsActiveTTSSessionGatewayDisconnectReason(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	logs := captureBotLogsAtLevel(t, "info", func() {
		b.logVoiceGatewayCloseDiagnostics("guild-1", "tts-voice-1", true, stdErrors.New("voice gateway closed: secret transport detail"))
	})

	requireLogLineWithFragments(t, logs, []string{
		`event="tts_session"`,
		`outcome="success"`,
		`reason="gateway_disconnect"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="tts-voice-1"`,
		`state="playing"`,
		`queue_depth="1"`,
		`current_job_present="true"`,
		`voice_connection_attached="true"`,
	})
	requireGatewayDiagnosticsPrivacy(t, logs)
}

func TestVoiceGatewayCloseDiagnosticsClearsTTSSessionForNonReconnectableMatchingClose(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	manager := b.ttsSessionManager
	manager.mux.Lock()
	conn, _ := manager.sessions["guild-1"].voiceConn.(*fakeTTSVoiceConnection)
	manager.mux.Unlock()
	if conn == nil {
		t.Fatal("expected seeded gateway diagnostics TTS voice connection")
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		b.logVoiceGatewayCloseDiagnostics("guild-1", "tts-voice-1", false, stdErrors.New("voice gateway closed: secret transport detail"))
	})

	requireLogLineWithFragments(t, logs, []string{
		`event="tts_session"`,
		`outcome="success"`,
		`reason="gateway_disconnect"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="tts-voice-1"`,
		`state="playing"`,
	})
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); ok {
		t.Fatal("expected non-reconnectable matching gateway close to clear active TTS session")
	}
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one TTS voice disconnect after non-reconnectable gateway close, got %d", conn.disconnectCalls.Load())
	}
	requireGatewayDiagnosticsPrivacy(t, logs)
}

func TestTTSVoiceGatewayClosePreservesSameChannelMusicSession(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()
	alignGatewayDiagnosticsTTSTargetVoiceChannel(t, b, "music-voice-1")

	manager := b.ttsSessionManager
	manager.mux.Lock()
	conn, _ := manager.sessions["guild-1"].voiceConn.(*fakeTTSVoiceConnection)
	manager.mux.Unlock()
	if conn == nil {
		t.Fatal("expected seeded gateway diagnostics TTS voice connection")
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		b.logTTSVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", false, stdErrors.New("voice gateway closed: secret transport detail"))
	})

	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); ok {
		t.Fatal("expected TTS-owned gateway close to clear active TTS session")
	}
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one TTS voice disconnect after TTS-owned gateway close, got %d", conn.disconnectCalls.Load())
	}
	requireGatewayDiagnosticsMusicSessionPreserved(t, b, "TTS-owned same-channel gateway close")
	requireGatewayDiagnosticsPrivacy(t, logs)
}

func TestMusicVoiceGatewayClosePreservesSameChannelTTSSession(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()
	alignGatewayDiagnosticsTTSTargetVoiceChannel(t, b, "music-voice-1")

	manager := b.ttsSessionManager
	manager.mux.Lock()
	conn, _ := manager.sessions["guild-1"].voiceConn.(*fakeTTSVoiceConnection)
	manager.mux.Unlock()
	if conn == nil {
		t.Fatal("expected seeded gateway diagnostics TTS voice connection")
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		b.logMusicVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", false, stdErrors.New("voice gateway closed: secret transport detail"))
	})

	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected music-owned gateway close to preserve active TTS session")
	}
	if conn.disconnectCalls.Load() != 0 {
		t.Fatalf("expected music-owned gateway close not to disconnect TTS voice, got %d calls", conn.disconnectCalls.Load())
	}
	waitGatewayDiagnosticsMusicSessionStopped(t, b, "guild-1", "music-owned same-channel gateway close")
	requireGatewayDiagnosticsPrivacy(t, logs)
}

func alignGatewayDiagnosticsTTSTargetVoiceChannel(t *testing.T, b *Bot, voiceChannelID string) {
	t.Helper()

	manager := b.ttsSessionManager
	manager.mux.Lock()
	defer manager.mux.Unlock()

	session := manager.sessions["guild-1"]
	if session == nil {
		t.Fatal("expected seeded gateway diagnostics TTS session")
	}
	session.targetVoiceChannelID = voiceChannelID
	if session.currentJob != nil {
		session.currentJob.TargetVoiceChannelID = voiceChannelID
	}
	for _, job := range session.queue {
		job.TargetVoiceChannelID = voiceChannelID
	}
	if conn, ok := session.voiceConn.(*fakeTTSVoiceConnection); ok {
		conn.channelID = voiceChannelID
	}
}

func waitGatewayDiagnosticsMusicSessionStopped(t *testing.T, b *Bot, guildID, context string) {
	t.Helper()

	manager := b.musicSessionManager
	deadline := time.After(time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		snapshot := manager.Snapshot(guildID)
		targetVoiceChannelID := manager.CurrentTargetVoiceChannelID(guildID)
		if snapshot.Current == nil && len(snapshot.Queue) == 0 && !snapshot.Playing && targetVoiceChannelID == "" {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for stopped music session after %s: snapshot=%+v target=%q", context, snapshot, targetVoiceChannelID)
		case <-ticker.C:
		}
	}
}
