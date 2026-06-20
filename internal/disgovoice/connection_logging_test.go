package disgovoice

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestTransportConnectionSendOpusFrameLogsRedactedWriteError(t *testing.T) {
	conn := newTransportConnection(&stubDisgoConn{
		udp: &stubUDPConn{writeErr: errors.New("write failed https://stream.example/videoplayback?token=SECRET proxy=http://token@proxy.local:8080 path=/tmp/poolbot/SECRET.sock")},
	}, "guild-1", "voice-1")

	logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
		_ = conn.SendOpusFrame(context.Background(), []byte{0x11})
	})

	for _, leaked := range []string{"token=SECRET", "token@proxy.local", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected transport logs to avoid raw write error detail %q, got logs:\n%s", leaked, logs)
		}
	}
	if !strings.Contains(logs, `error_class="udp_write"`) {
		t.Fatalf("expected transport logs to include bounded error class, got logs:\n%s", logs)
	}
}

func TestTransportConnectionUDPWriteSafeDiagnostic(t *testing.T) {
	rawErr := errors.New("write failed https://stream.example/videoplayback?token=SECRET api-key=APIKEYSECRET authorization=AUTHSECRET cookie=COOKIESECRET proxy=PROXYSECRET path=/tmp/poolbot/SECRET.sock")
	conn := newTransportConnection(&stubDisgoConn{
		udp: &stubUDPConn{writeErr: rawErr},
	}, "guild-1", "voice-1")

	logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
		_ = conn.SendOpusFrame(context.Background(), []byte{0x11})
	})

	for _, leaked := range []string{"token=SECRET", "APIKEYSECRET", "AUTHSECRET", "COOKIESECRET", "PROXYSECRET", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected transport logs to avoid raw write error detail %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{`error_class="udp_write"`, `error_detail="write failed http://<redacted_url> api-key=<redacted> authorization=<redacted> cookie=<redacted> proxy=<redacted> path=<path>"`, `error_fingerprint="sha256:`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected transport logs to include %q, got logs:\n%s", want, logs)
		}
	}
}

func TestTransportConnectionSpeakingSafeDiagnostic(t *testing.T) {
	rawErr := errors.New("speaking failed https://voice.example/connect?token=SECRET path=/tmp/poolbot/voice.sock")
	conn := newTransportConnection(&stubDisgoConn{
		udp:            &stubUDPConn{},
		setSpeakingErr: rawErr,
	}, "guild-1", "voice-1")

	logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
		_ = conn.Speaking(true)
	})

	for _, leaked := range []string{"token=SECRET", "/tmp/poolbot/voice.sock", "voice.example/connect"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected speaking logs to avoid raw error detail %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{`action="set_speaking"`, `error_class="speaking"`, `error_detail="speaking failed http://<redacted_url> path=<path>"`, `error_fingerprint="sha256:`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected speaking logs to include %q, got logs:\n%s", want, logs)
		}
	}
}

func TestTransportConnectionEnsureSpeakingSafeDiagnostic(t *testing.T) {
	rawErr := errors.New("delayed speaking failed https://voice.example/connect?token=SECRET path=/tmp/poolbot/voice.sock")
	conn := newTransportConnection(&stubDisgoConn{
		udp:            &stubUDPConn{},
		setSpeakingErr: rawErr,
	}, "guild-1", "voice-1")

	logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
		_ = conn.SendOpusFrame(context.Background(), []byte{0x11})
	})

	for _, leaked := range []string{"token=SECRET", "/tmp/poolbot/voice.sock", "voice.example/connect"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected delayed speaking logs to avoid raw error detail %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{`action="ensure_speaking"`, `error_class="speaking"`, `error_detail="delayed speaking failed http://<redacted_url> path=<path>"`, `error_fingerprint="sha256:`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected delayed speaking logs to include %q, got logs:\n%s", want, logs)
		}
	}
}

func TestVoiceManagerPanicRecoveryLogOmitsPanicPayload(t *testing.T) {
	logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
		func() {
			defer recoverVoiceManagerPanic("join")
			panic("panic payload https://voice.example/connect?token=SECRET path=/tmp/poolbot/voice.sock")
		}()
	})

	for _, leaked := range []string{"token=SECRET", "voice.example/connect", "/tmp/poolbot/voice.sock", "panic payload"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected panic recovery log to omit raw panic payload %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{`event="music_voice_manager"`, `action="join"`, `outcome="panic_recovered"`, `panic_present="true"`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in panic recovery log, got logs:\n%s", want, logs)
		}
	}
}
