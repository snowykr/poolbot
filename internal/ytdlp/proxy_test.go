package ytdlp

import (
	"errors"
	"os"
	"slices"
	"testing"
)

func setProxyEnv(t *testing.T, value *string) {
	t.Helper()
	t.Setenv(proxyEnvKey, "")
	if value == nil {
		if err := os.Unsetenv(proxyEnvKey); err != nil {
			t.Fatalf("failed to unset %s: %v", proxyEnvKey, err)
		}
		return
	}
	t.Setenv(proxyEnvKey, *value)
}

func ptr(value string) *string { return &value }

func TestProxyURLFromEnv(t *testing.T) {
	tests := []struct {
		name    string
		value   *string
		want    string
		wantErr bool
	}{
		{name: "unset"},
		{name: "empty", value: ptr("")},
		{name: "whitespace", value: ptr(" \t\n ")},
		{name: "http", value: ptr("http://127.0.0.1:8080"), want: "http://127.0.0.1:8080"},
		{name: "https", value: ptr("https://proxy.example:8443"), want: "https://proxy.example:8443"},
		{name: "socks4", value: ptr("socks4://127.0.0.1:1080"), want: "socks4://127.0.0.1:1080"},
		{name: "socks4a", value: ptr("socks4a://127.0.0.1:1080"), want: "socks4a://127.0.0.1:1080"},
		{name: "socks5", value: ptr("socks5://127.0.0.1:1080"), want: "socks5://127.0.0.1:1080"},
		{name: "socks5h with surrounding whitespace", value: ptr(" socks5h://127.0.0.1:18081\n"), want: "socks5h://127.0.0.1:18081"},
		{name: "unparseable", value: ptr("://missing-scheme"), wantErr: true},
		{name: "unsupported scheme", value: ptr("ftp://127.0.0.1:21"), wantErr: true},
		{name: "missing host", value: ptr("http://"), wantErr: true},
		{name: "missing socks host", value: ptr("socks5h://"), wantErr: true},
		{name: "credentials", value: ptr("socks5h://user:pass@127.0.0.1:18081"), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setProxyEnv(t, tt.value)

			got, err := ProxyURLFromEnv()

			if tt.wantErr {
				if !errors.Is(err, ErrInvalidProxyURL) {
					t.Fatalf("ProxyURLFromEnv error = %v, want ErrInvalidProxyURL", err)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("ProxyURLFromEnv = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

func TestAppendProxyArgs(t *testing.T) {
	baseArgs := []string{"--dump-json", "https://example.test/watch?v=1"}
	tests := []struct {
		name    string
		value   *string
		want    []string
		wantErr bool
	}{
		{name: "unset keeps args", want: baseArgs},
		{name: "blank keeps args", value: ptr(" \t\n "), want: baseArgs},
		{
			name:  "proxy is trimmed and prepended",
			value: ptr(" socks5h://127.0.0.1:18081\n"),
			want:  []string{"--proxy", "socks5h://127.0.0.1:18081", "--dump-json", "https://example.test/watch?v=1"},
		},
		{
			name:  "socks4 is passed to yt-dlp",
			value: ptr("socks4://127.0.0.1:18081"),
			want:  []string{"--proxy", "socks4://127.0.0.1:18081", "--dump-json", "https://example.test/watch?v=1"},
		},
		{name: "invalid proxy fails", value: ptr("ftp://127.0.0.1:21"), wantErr: true},
		{name: "proxy credentials fail", value: ptr("socks5h://user:pass@127.0.0.1:18081"), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setProxyEnv(t, tt.value)

			got, err := AppendProxyArgs(slices.Clone(baseArgs))

			if tt.wantErr {
				if !errors.Is(err, ErrInvalidProxyURL) || got != nil {
					t.Fatalf("AppendProxyArgs = %q, %v; want nil args and ErrInvalidProxyURL", got, err)
				}
				return
			}
			if err != nil || !slices.Equal(got, tt.want) {
				t.Fatalf("AppendProxyArgs = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}
