package bot

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	disgorest "github.com/disgoorg/disgo/rest"
)

func TestDisgoLogErrAttrKeepsSanitizedInnermostCause(t *testing.T) {
	token := strings.Join([]string{"MTIzNDU2Nzg5MDEyMzQ1Njc4", "GabcdE", "abcdefghijklmnopqrstuvwxyz0123456789ab"}, ".")
	hostLookupFailure := &net.OpError{
		Op:  "dial",
		Net: "tcp",
		Err: &net.DNSError{Err: "no such host", Name: "gateway.discord.gg", IsNotFound: true},
	}
	connectionRefused := &net.OpError{
		Op:   "dial",
		Net:  "tcp",
		Addr: &net.TCPAddr{IP: net.ParseIP("162.159.130.234"), Port: 443},
		Err:  errors.New("connect: connection refused"),
	}

	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "network operation error",
			err:  hostLookupFailure,
			want: `err="dial tcp: lookup gateway.discord.gg: no such host"`,
		},
		{
			name: "wrapped network operation error keeps the operation and address",
			err:  fmt.Errorf("failed to open gateway connection: %w", connectionRefused),
			want: `err="dial tcp 162.159.130.234:443: connect: connection refused"`,
		},
		{
			name: "url error drops its token-bearing URL",
			err: &url.Error{
				Op:  "Post",
				URL: "https://discord.com/api/v10/webhooks/123/" + token + "?wait=true",
				Err: hostLookupFailure,
			},
			want: `err="dial tcp: lookup gateway.discord.gg: no such host"`,
		},
		{
			name: "url error with credentials and query string",
			err: &url.Error{
				Op:  "Get",
				URL: "wss://bot:" + token + "@gateway.discord.gg/?v=10&token=" + token,
				Err: io.ErrUnexpectedEOF,
			},
			want: `err="unexpected EOF"`,
		},
		{
			name: "websocket close error",
			err:  fmt.Errorf("failed to open gateway connection: %w", errors.New("websocket: close 4004: Authentication failed")),
			want: `err="websocket: close 4004: Authentication failed"`,
		},
		{
			name: "authorization header with bot token",
			err:  fmt.Errorf("identify failed: %w", errors.New("handshake rejected: Authorization: Bot "+token)),
			want: `err="handshake rejected: Authorization: <redacted> <redacted>"`,
		},
		{
			name: "bot token without a header label",
			err:  errors.New("session invalidated for Bot " + token),
			want: `err="session invalidated for Bot <redacted>"`,
		},
		{
			name: "bare token",
			err:  errors.New("identify payload rejected: " + token),
			want: `err="identify payload rejected: <redacted>"`,
		},
		{
			name: "websocket URL with query string",
			err:  errors.New("bad handshake dialing wss://gateway.discord.gg/?v=10&session=" + token),
			want: `err="bad handshake dialing wss://<redacted_url>"`,
		},
		{
			name: "http URL with query string",
			err:  errors.New("unexpected status 502 from https://discord.com/api/v10/gateway/bot?token=" + token),
			want: `err="unexpected status 502 from http://<redacted_url>"`,
		},
		{
			name: "REST error without a JSON error code drops the response body",
			err: fmt.Errorf("failed to chunk guild: %w", &disgorest.Error{
				Response: &http.Response{Status: "502 Bad Gateway"},
				RsBody:   []byte("<html>upstream said " + token + "</html>"),
			}),
			want: `err="Status: 502 Bad Gateway"`,
		},
		{
			name: "REST error with a JSON error code drops the validation details",
			err: &disgorest.Error{
				Code:    50035,
				Message: "Invalid Form Body",
				Errors:  []byte(`{"content":{"_errors":[{"code":"BASE_TYPE_MAX_LENGTH","message":"` + token + `"}]}}`),
			},
			want: `err="50035: Invalid Form Body"`,
		},
		{
			name: "overlong cause is truncated",
			err:  errors.New(strings.Repeat("x", 300)),
			want: `err="` + strings.Repeat("x", 200) + `..."`,
		},
	}

	handler := poolbotDisgoLogHandler{minLevel: slog.LevelDebug}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := slog.NewRecord(time.Time{}, slog.LevelError, "failed to reconnect gateway", 0)
			record.AddAttrs(slog.Any("err", tt.err), slog.Int("try", 3))

			got := handler.formatAttrs(record, record.Message)

			if want := tt.want + " try=3"; got != want {
				t.Fatalf("formatted attrs = %q, want %q", got, want)
			}
			if strings.Contains(got, token) {
				t.Fatalf("formatted attrs leak the token: %q", got)
			}
		})
	}
}

func TestDisgoLogNonErrorAttrsStayRedacted(t *testing.T) {
	record := slog.NewRecord(time.Time{}, slog.LevelError, "error connecting to the gateway", 0)
	record.AddAttrs(
		slog.Any("payload", errors.New("raw payload")),
		slog.String("err", "string detail"),
		slog.String("url", "wss://gateway.discord.gg/?v=10"),
	)

	got := poolbotDisgoLogHandler{minLevel: slog.LevelDebug}.formatAttrs(record, record.Message)

	if want := "payload=<redacted> err=<redacted> url=<redacted>"; got != want {
		t.Fatalf("formatted attrs = %q, want %q", got, want)
	}
}
