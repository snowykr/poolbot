package youtube

import (
	"os"
	"strings"
	"testing"
)

func TestRuntimeImageInstallsYtDlp(t *testing.T) {
	data, err := os.ReadFile("../../Dockerfile")
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	parts := strings.SplitN(string(data), "FROM debian:trixie-slim", 2)
	if len(parts) != 2 {
		t.Fatal("Dockerfile does not contain the runtime stage")
	}
	runtimeStage := parts[1]
	for _, want := range []string{
		"ARG YTDLP_VERSION=2026.03.17",
		"ARG YTDLP_SHA256=3bda0968a01cde70d26720653003b28553c71be14dcb2e5f4c24e9921fdad745",
		"python3",
		"https://github.com/yt-dlp/yt-dlp/releases/download/${YTDLP_VERSION}/yt-dlp",
		"echo \"${YTDLP_SHA256}  /usr/local/bin/yt-dlp\" | sha256sum -c -",
		"chmod 0755 /usr/local/bin/yt-dlp",
		"yt-dlp --version",
	} {
		if !strings.Contains(runtimeStage, want) {
			t.Fatalf("runtime image missing %q", want)
		}
	}
}

func TestComposeConfiguresYtDlpRuntimeEnvironment(t *testing.T) {
	data, err := os.ReadFile("../../docker-compose.yml")
	if err != nil {
		t.Fatalf("read docker-compose.yml: %v", err)
	}
	compose := string(data)
	for _, want := range []string{
		"YTDLP_PROXY=${YTDLP_PROXY:-}",
		"XDG_CACHE_HOME=/tmp/.cache",
		"host.docker.internal:host-gateway",
	} {
		if !strings.Contains(compose, want) {
			t.Fatalf("docker-compose.yml missing %q", want)
		}
	}
}
