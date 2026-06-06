package youtube

import (
	"net/http"
	"testing"
	"time"
)

func TestInitializeSearchUsesProxyHTTPClient(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	client, err := NewSearchClientFromEnv(30 * time.Second)
	if err != nil {
		t.Fatalf("NewSearchClientFromEnv returned error: %v", err)
	}

	assertClientProxy(t, client.HTTPClient(), "socks5h://127.0.0.1:18081")
}

func TestInnertubeUsesProxyHTTPClient(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	client, err := NewInnertubeClientFromEnv(5 * time.Second)
	if err != nil {
		t.Fatalf("NewInnertubeClientFromEnv returned error: %v", err)
	}

	assertClientProxy(t, client.HTTPClient(), "socks5h://127.0.0.1:18081")
}

func TestYtDlpFallbackAddsProxyArgs(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	args, err := BuildMetadataArgs("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
	if err != nil {
		t.Fatalf("BuildMetadataArgs returned error: %v", err)
	}

	wantPrefix := []string{"--proxy", "socks5h://127.0.0.1:18081"}
	if len(args) < len(wantPrefix) {
		t.Fatalf("args = %v, want proxy prefix", args)
	}
	for i, want := range wantPrefix {
		if args[i] != want {
			t.Fatalf("args[%d] = %q, want %q; all args=%v", i, args[i], want, args)
		}
	}
}

func assertClientProxy(t *testing.T, client *http.Client, want string) {
	t.Helper()
	if client == nil {
		t.Fatal("client is nil")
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
	if proxyURL.String() != want {
		t.Fatalf("proxy URL = %q, want %q", proxyURL.String(), want)
	}
}
