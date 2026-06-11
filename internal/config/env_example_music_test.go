package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEnvExampleDocumentsYtDlpProxy(t *testing.T) {
	root := findRepoRoot(t)

	envBytes, err := os.ReadFile(filepath.Join(root, ".env.example"))
	if err != nil {
		t.Fatalf("failed to read .env.example: %v", err)
	}
	env := string(envBytes)
	if !strings.Contains(env, "MUSIC_DISCORD_TOKEN=") {
		t.Fatalf(".env.example does not include MUSIC_DISCORD_TOKEN")
	}
	if !strings.Contains(env, "YTDLP_PROXY=") {
		t.Fatalf(".env.example does not include YTDLP_PROXY")
	}
	if !strings.Contains(env, "MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD=3221225472") {
		t.Fatalf(".env.example does not include MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD default")
	}
	if !strings.Contains(env, "MUSIC_PLAYBACK_TIMEOUT_GRACE=10m") {
		t.Fatalf(".env.example does not include MUSIC_PLAYBACK_TIMEOUT_GRACE default")
	}
	if !strings.Contains(env, "# YTDLP_PROXY=socks5h://127.0.0.1:18081") {
		t.Fatalf(".env.example does not document the loopback SOCKS proxy example")
	}
	if !strings.Contains(env, "# YTDLP_PROXY=socks5h://host.docker.internal:18081") {
		t.Fatalf(".env.example does not document the Docker SOCKS proxy example")
	}

	docBytes, err := os.ReadFile(filepath.Join(root, "docs", "youtube-ip-bypass-setup.md"))
	if err != nil {
		t.Fatalf("failed to read docs/youtube-ip-bypass-setup.md: %v", err)
	}
	doc := string(docBytes)
	for _, want := range []string{
		"poolbot-ytdlp-proxy.service",
		"YTDLP_PROXY=socks5h://127.0.0.1:18081",
		"YTDLP_PROXY=socks5h://host.docker.internal:18081",
		"docker run --rm --network host",
		"--socks5-hostname 127.0.0.1:18081",
		"<tailscale-host>",
	} {
		if !strings.Contains(doc, want) {
			t.Fatalf("docs/youtube-ip-bypass-setup.md missing %q", want)
		}
	}
}

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("failed to find repository root")
		}
		dir = parent
	}
}
