package bot

import (
	stdErrors "errors"
	"testing"
)

func TestOwnedVoiceGatewayCloseEndsSessionOnlyWhenConnectionWasNotRecovered(t *testing.T) {
	closeErr := stdErrors.New("voice gateway closed")
	observeTTSClose := func(b *Bot, recovered bool) {
		b.logTTSVoiceGatewayCloseDiagnostics("guild-1", "tts-voice-1", recovered, closeErr)
	}
	observeMusicClose := func(b *Bot, recovered bool) {
		b.logMusicVoiceGatewayCloseDiagnostics("guild-1", "music-voice-1", recovered, closeErr)
	}

	tests := []struct {
		name             string
		observeClose     func(*Bot, bool)
		recovered        bool
		wantTTSSession   bool
		wantMusicSession bool
	}{
		{name: "recovered tts close keeps both sessions", observeClose: observeTTSClose, recovered: true, wantTTSSession: true, wantMusicSession: true},
		{name: "terminal tts close cancels the tts session", observeClose: observeTTSClose, recovered: false, wantTTSSession: false, wantMusicSession: true},
		{name: "recovered music close keeps both sessions", observeClose: observeMusicClose, recovered: true, wantTTSSession: true, wantMusicSession: true},
		{name: "terminal music close stops music", observeClose: observeMusicClose, recovered: false, wantTTSSession: true, wantMusicSession: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b, cleanup := newGatewayDiagnosticsTestBot(t)
			defer cleanup()

			ttsManager := b.ttsSessionManager
			ttsManager.mux.Lock()
			ttsConn, _ := ttsManager.sessions["guild-1"].voiceConn.(*fakeTTSVoiceConnection)
			ttsManager.mux.Unlock()
			if ttsConn == nil {
				t.Fatal("expected seeded TTS voice connection")
			}

			test.observeClose(b, test.recovered)

			if _, _, _, _, ok := ttsManager.sessionSnapshot("guild-1"); ok != test.wantTTSSession {
				t.Fatalf("TTS session present = %t, want %t", ok, test.wantTTSSession)
			}
			wantDisconnects := int32(1)
			if test.wantTTSSession {
				wantDisconnects = 0
			}
			if got := ttsConn.disconnectCalls.Load(); got != wantDisconnects {
				t.Fatalf("TTS voice disconnects = %d, want %d", got, wantDisconnects)
			}
			if test.wantMusicSession {
				requireGatewayDiagnosticsMusicSessionPreserved(t, b, test.name)
			} else {
				waitGatewayDiagnosticsMusicSessionStopped(t, b, "guild-1", test.name)
			}
		})
	}
}
