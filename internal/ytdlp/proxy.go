package ytdlp

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
)

const proxyEnvKey = "YTDLP_PROXY"

// ErrInvalidProxyURL reports an invalid or unsupported yt-dlp proxy URL.
var ErrInvalidProxyURL = errors.New("invalid yt-dlp proxy URL")

// ProxyURLFromEnv reads and validates the YTDLP_PROXY environment variable.
func ProxyURLFromEnv() (string, error) {
	raw := strings.TrimSpace(os.Getenv(proxyEnvKey))
	if raw == "" {
		return "", nil
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidProxyURL, err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("%w: missing scheme or host", ErrInvalidProxyURL)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("%w: credentials are not allowed in proxy URL", ErrInvalidProxyURL)
	}
	if !isSupportedProxyScheme(parsed.Scheme) {
		return "", fmt.Errorf("%w: unsupported scheme %q", ErrInvalidProxyURL, parsed.Scheme)
	}

	return raw, nil
}

// AppendProxyArgs prepends yt-dlp proxy arguments when YTDLP_PROXY is set.
func AppendProxyArgs(args []string) ([]string, error) {
	proxy, err := ProxyURLFromEnv()
	if err != nil {
		return nil, err
	}
	if proxy == "" {
		return args, nil
	}

	proxyArgs := make([]string, 0, len(args)+2)
	proxyArgs = append(proxyArgs, "--proxy", proxy)
	proxyArgs = append(proxyArgs, args...)
	return proxyArgs, nil
}

func isSupportedProxyScheme(scheme string) bool {
	switch strings.ToLower(scheme) {
	case "http", "https", "socks4", "socks4a", "socks5", "socks5h":
		return true
	default:
		return false
	}
}
