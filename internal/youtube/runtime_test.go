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
		"ARG YTDLP_PYPI_VERSION=2026.12.6",
		"ARG YTDLP_PYPI_SHA256=68889fa4cd4a5fc89487cd0c53bb7e33ec1ec8213df249604a6a6bb7adde1992",
		"ARG DENO_VERSION=2.9.8",
		"ARG DENO_LINUX_X64_SHA256=e890975bc2549807bbcc0b584ffafda72cc7c93349dd99c80483dd784f6c4609",
		"ARG DENO_LINUX_ARM64_SHA256=d49596c20b9788cf8f5d8ddf644103d4bde56ed239753f0bdb92ba9361d51905",
		"python3",
		"ghcr.io/astral-sh/uv:0.13.13",
		"deno-${DENO_TARGET}.zip",
		"sha256sum -c -",
		"deno --version",
		"yt-dlp==%s --hash=sha256:%s",
		"uv venv /opt/yt-dlp --python /usr/bin/python3",
		"uv pip install --python /opt/yt-dlp/bin/python --no-cache --no-deps --require-hashes",
		"yt-dlp --version",
	} {
		if !strings.Contains(runtimeStage, want) {
			t.Fatalf("runtime image missing %q", want)
		}
	}
}

func TestRuntimeImageInstallsDenoWithArchitecturePins(t *testing.T) {
	data, err := os.ReadFile("../../Dockerfile")
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	runtimeStage := strings.SplitN(string(data), "FROM debian:trixie-slim", 2)[1]
	for _, want := range []string{
		`amd64) DENO_TARGET="x86_64-unknown-linux-gnu"; DENO_SHA256="${DENO_LINUX_X64_SHA256}" ;;`,
		`arm64) DENO_TARGET="aarch64-unknown-linux-gnu"; DENO_SHA256="${DENO_LINUX_ARM64_SHA256}" ;;`,
		`*) echo "unsupported Deno architecture: $(dpkg --print-architecture)" >&2; exit 1 ;;`,
	} {
		if !strings.Contains(runtimeStage, want) {
			t.Fatalf("runtime image missing architecture branch %q", want)
		}
	}
	if strings.Contains(runtimeStage, "deno.land/install.sh") || strings.Contains(runtimeStage, "curl -fsSL https://deno.land") {
		t.Fatal("runtime image must not use a floating Deno install script")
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
