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

func TestVoiceTransportSafeErrorDetailRedactsCredentialForms(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		want   string
		leaked string
	}{
		{
			name:   "api key key-value",
			raw:    "dial failed api-key=APIKEYSECRET",
			want:   "dial failed api-key=<redacted>",
			leaked: "APIKEYSECRET",
		},
		{
			name:   "authorization key-value",
			raw:    "dial failed authorization=AUTHSECRET",
			want:   "dial failed authorization=<redacted>",
			leaked: "AUTHSECRET",
		},
		{
			name:   "authorization bearer key-value",
			raw:    "dial failed authorization=Bearer BEARERSECRET",
			want:   "dial failed authorization=<redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization bearer key-value with comma",
			raw:    "dial failed authorization=Bearer BEARERSECRET, retrying",
			want:   "dial failed authorization=<redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization bearer key-value with adjacent comma",
			raw:    "dial failed authorization=Bearer BEARERSECRET,retrying",
			want:   "dial failed authorization=<redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization basic key-value",
			raw:    "dial failed authorization=Basic BASICSECRET",
			want:   "dial failed authorization=<redacted>",
			leaked: "BASICSECRET",
		},
		{
			name:   "authorization basic key-value with comma",
			raw:    "dial failed authorization=Basic BASICSECRET, retrying",
			want:   "dial failed authorization=<redacted>",
			leaked: "BASICSECRET",
		},
		{
			name:   "authorization bearer header",
			raw:    "dial failed Authorization: Bearer BEARERSECRET",
			want:   "dial failed Authorization: <redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization quoted bearer header",
			raw:    `dial failed Authorization: Bearer "QUOTEDSECRET"`,
			want:   "dial failed Authorization: <redacted>",
			leaked: "QUOTEDSECRET",
		},
		{
			name:   "authorization bearer header with semicolon",
			raw:    "dial failed Authorization: Bearer BEARERSECRET; retrying",
			want:   "dial failed Authorization: <redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization bearer header with adjacent semicolon",
			raw:    "dial failed Authorization: Bearer BEARERSECRET;retrying",
			want:   "dial failed Authorization: <redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization basic header",
			raw:    "dial failed Authorization: Basic BASICSECRET",
			want:   "dial failed Authorization: <redacted>",
			leaked: "BASICSECRET",
		},
		{
			name:   "authorization basic header with semicolon",
			raw:    "dial failed Authorization: Basic BASICSECRET; retrying",
			want:   "dial failed Authorization: <redacted>",
			leaked: "BASICSECRET",
		},
		{
			name:   "authorization digest header",
			raw:    `dial failed Authorization: Digest username="poolbot", nonce="DIGESTSECRET", response="RESPONSESECRET"; retrying`,
			want:   "dial failed Authorization: <redacted>",
			leaked: "DIGESTSECRET",
		},
		{
			name:   "proxy authorization digest header",
			raw:    `dial failed Proxy-Authorization: Digest username="poolbot", nonce="PROXYDIGESTSECRET", response="PROXYRESPONSESECRET"; retrying`,
			want:   "dial failed Proxy-Authorization: <redacted>",
			leaked: "PROXYDIGESTSECRET",
		},
		{
			name:   "proxy authorization digest header with optional whitespace",
			raw:    `dial failed Proxy-Authorization: Digest username="poolbot", nonce = "PROXYDIGESTSECRET", response = "PROXYRESPONSESECRET"; retrying`,
			want:   "dial failed Proxy-Authorization: <redacted>",
			leaked: "PROXYDIGESTSECRET",
		},
		{
			name:   "cookie key-value",
			raw:    "dial failed cookie=COOKIESECRET",
			want:   "dial failed cookie=<redacted>",
			leaked: "COOKIESECRET",
		},
		{
			name:   "cookie header",
			raw:    "dial failed Cookie: SESSIONSECRET",
			want:   "dial failed Cookie: <redacted>",
			leaked: "SESSIONSECRET",
		},
		{
			name:   "multi cookie header",
			raw:    "dial failed Cookie: a=one; b=two; c=three; d=COOKIESECRET path=/tmp/poolbot/socket",
			want:   "dial failed Cookie: <redacted> path=<path>",
			leaked: "COOKIESECRET",
		},
		{
			name:   "opaque proxy key-value",
			raw:    "dial failed proxy=opaque",
			want:   "dial failed proxy=<redacted>",
			leaked: "opaque",
		},
		{
			name:   "credentialed socks proxy key-value",
			raw:    "dial failed proxy=socks5://user:pass@proxy.local:1080",
			want:   "dial failed proxy=<redacted>",
			leaked: "user:pass@proxy.local",
		},
		{
			name:   "bare credentialed socks proxy",
			raw:    "dial failed socks5://user:pass@proxy.local:1080",
			want:   "dial failed socks5://<redacted>@proxy.local:1080",
			leaked: "user:pass@proxy.local",
		},
		{
			name:   "bare credentialed socks proxy with non proxy host",
			raw:    "dial failed socks5://user:pass@corp-proxy.local:1080",
			want:   "dial failed socks5://<redacted>@corp-proxy.local:1080",
			leaked: "user:pass",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			detail := voiceTransportSafeErrorDetail(errors.New(tt.raw))
			if detail != tt.want {
				t.Fatalf("expected redacted detail %q, got %q", tt.want, detail)
			}
			if strings.Contains(detail, tt.leaked) {
				t.Fatalf("expected safe detail to avoid raw credential %q, got %q", tt.leaked, detail)
			}
		})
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
