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
		"ARG YTDLP_PYPI_VERSION=2026.3.17",
		"ARG YTDLP_PYPI_SHA256=32992db94303a8a5d211a183f2174834fe7f8c29d83ed2e7a324eae97a8f26d8",
		"python3",
		"python3-pip",
		"yt-dlp==%s --hash=sha256:%s",
		"python3 -m pip install",
		"--require-hashes",
		"--retries 5",
		"--timeout 30",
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
