package ytdlp

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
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

// HTTPClientFromEnv creates an HTTP client that follows the supported proxy setting.
func HTTPClientFromEnv(timeout time.Duration) (*http.Client, error) {
	proxy, err := ProxyURLFromEnv()
	if err != nil {
		return nil, err
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if proxy != "" {
		proxyURL, parseErr := url.Parse(proxy)
		if parseErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidProxyURL, parseErr)
		}
		if !isSupportedHTTPProxyScheme(proxyURL.Scheme) {
			return nil, fmt.Errorf("%w: unsupported HTTP proxy scheme %q", ErrInvalidProxyURL, proxyURL.Scheme)
		}
		transport.Proxy = http.ProxyURL(proxyURL)
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}, nil
}

func isSupportedHTTPProxyScheme(scheme string) bool {
	switch strings.ToLower(scheme) {
	case "http", "https", "socks5", "socks5h":
		return true
	default:
		return false
	}
}

func isSupportedProxyScheme(scheme string) bool {
	switch strings.ToLower(scheme) {
	case "http", "https", "socks4", "socks4a", "socks5", "socks5h":
		return true
	default:
		return false
	}
}
