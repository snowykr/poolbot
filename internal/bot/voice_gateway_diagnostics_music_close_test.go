package bot

import (
	"errors"
	"strings"
	"testing"
)

func TestMusicVoiceGatewayCloseDoesNotLogTTSGatewayDisconnect(t *testing.T) {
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
		b.logMusicVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", false, errors.New("voice gateway closed: secret transport detail"))
	})

	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected music-owned gateway close to preserve active TTS session")
	}
	if conn.disconnectCalls.Load() != 0 {
		t.Fatalf("expected music-owned gateway close not to disconnect TTS voice, got %d calls", conn.disconnectCalls.Load())
	}
	waitGatewayDiagnosticsMusicSessionStopped(t, b, "guild-1", "music-owned gateway close")
	requireNoLogLineWithFragments(t, logs, []string{
		`event="tts_session"`,
		`reason="gateway_disconnect"`,
	})
	requireGatewayDiagnosticsPrivacy(t, logs)
}

func requireNoLogLineWithFragments(t *testing.T, logs string, fragments []string) {
	t.Helper()

	for _, line := range strings.Split(logs, "\n") {
		if line == "" {
			continue
		}
		matches := true
		for _, fragment := range fragments {
			if !strings.Contains(line, fragment) {
				matches = false
				break
			}
		}
		if matches {
			t.Fatalf("expected no log line to contain fragments %v, got matching line:\n%s\nall logs:\n%s", fragments, line, logs)
		}
	}
}
