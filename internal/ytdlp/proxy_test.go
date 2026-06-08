package ytdlp

import (
	"errors"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestProxyURLFromEnv_returnsEmpty_whenUnsetOrWhitespace(t *testing.T) {
	tests := []struct {
		name  string
		value string
		set   bool
	}{
		{name: "unset"},
		{name: "empty", set: true},
		{name: "whitespace", value: " \t\n ", set: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.set {
				t.Setenv("YTDLP_PROXY", tt.value)
			} else {
				if err := os.Unsetenv("YTDLP_PROXY"); err != nil {
					t.Fatalf("failed to unset YTDLP_PROXY: %v", err)
				}
				t.Cleanup(func() {
					_ = os.Unsetenv("YTDLP_PROXY")
				})
			}

			proxy, err := ProxyURLFromEnv()
			if err != nil {
				t.Fatalf("ProxyURLFromEnv returned error: %v", err)
			}
			if proxy != "" {
				t.Fatalf("ProxyURLFromEnv = %q, want empty", proxy)
			}
		})
	}
}

func TestProxyURLFromEnv_acceptsYtDlpProxySchemes(t *testing.T) {
	tests := []string{
		"http://127.0.0.1:8080",
		"https://proxy.example:8443",
		"socks4://127.0.0.1:1080",
		"socks4a://127.0.0.1:1080",
		"socks5://127.0.0.1:1080",
		"socks5h://127.0.0.1:18081",
	}

	for _, value := range tests {
		t.Run(value, func(t *testing.T) {
			t.Setenv("YTDLP_PROXY", value)

			proxy, err := ProxyURLFromEnv()
			if err != nil {
				t.Fatalf("ProxyURLFromEnv returned error: %v", err)
			}
			if proxy != value {
				t.Fatalf("ProxyURLFromEnv = %q, want %q", proxy, value)
			}
		})
	}
}

func TestProxyURLFromEnv_rejectsMalformedOrUnsupportedProxy(t *testing.T) {
	tests := []string{
		"://missing-scheme",
		"ftp://127.0.0.1:21",
		"http://",
		"socks5h://",
		"socks5h://user:pass@127.0.0.1:18081",
	}

	for _, value := range tests {
		t.Run(value, func(t *testing.T) {
			t.Setenv("YTDLP_PROXY", value)

			_, err := ProxyURLFromEnv()
			if !errors.Is(err, ErrInvalidProxyURL) {
				t.Fatalf("ProxyURLFromEnv error = %v, want ErrInvalidProxyURL", err)
			}
		})
	}
}

func TestAppendProxyArgs_prependsProxyArgs_whenProxySet(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	args, err := AppendProxyArgs([]string{"--dump-json", "https://example.test/watch?v=1"})
	if err != nil {
		t.Fatalf("AppendProxyArgs returned error: %v", err)
	}

	want := []string{"--proxy", "socks5h://127.0.0.1:18081", "--dump-json", "https://example.test/watch?v=1"}
	if len(args) != len(want) {
		t.Fatalf("AppendProxyArgs len = %d, want %d (%v)", len(args), len(want), args)
	}
	for i := range want {
		if args[i] != want[i] {
			t.Fatalf("AppendProxyArgs[%d] = %q, want %q; all args=%v", i, args[i], want[i], args)
		}
	}
}

func TestHTTPClientFromEnv_configuresProxyTransport_whenProxySet(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	client, err := HTTPClientFromEnv(5 * time.Second)
	if err != nil {
		t.Fatalf("HTTPClientFromEnv returned error: %v", err)
	}

	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type = %T, want *http.Transport", client.Transport)
	}

	req, err := http.NewRequest(http.MethodGet, "https://www.youtube.com", nil)
	if err != nil {
		t.Fatalf("failed to build request: %v", err)
	}
	proxyURL, err := transport.Proxy(req)
	if err != nil {
		t.Fatalf("transport proxy returned error: %v", err)
	}
	if proxyURL.String() != "socks5h://127.0.0.1:18081" {
		t.Fatalf("proxy URL = %q, want socks5h://127.0.0.1:18081", proxyURL.String())
	}
}

func TestHTTPClientFromEnv_rejectsSOCKS4ForHTTPClients(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks4://127.0.0.1:18081")

	_, err := HTTPClientFromEnv(5 * time.Second)
	if !errors.Is(err, ErrInvalidProxyURL) {
		t.Fatalf("HTTPClientFromEnv error = %v, want ErrInvalidProxyURL", err)
	}
}
