package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestDockerComposeForwardsPoolBotEnvironmentWithoutCartesiaSecret(t *testing.T) {
	_, sourcePath, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to locate config test source")
	}
	composePath := filepath.Join(filepath.Dir(sourcePath), "..", "..", "docker-compose.yml")
	compose, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("failed to read docker compose file: %v", err)
	}

	poolbotSection := strings.SplitN(string(compose), "  poolbot:\n", 2)
	if len(poolbotSection) != 2 {
		t.Fatal("docker compose file is missing the poolbot service")
	}
	poolbotSection = strings.SplitN(poolbotSection[1], "    extra_hosts:\n", 2)
	if strings.Contains(poolbotSection[0], "CARTESIA_API_KEY") {
		t.Fatal("poolbot service must not receive CARTESIA_API_KEY")
	}
	if strings.Contains(poolbotSection[0], "./.env:/app/.env:ro") {
		t.Fatal("poolbot service must not mount .env")
	}
	if !strings.Contains(poolbotSection[0], "env_file:\n      - .env") {
		t.Fatal("poolbot service must load bot tokens from .env via env_file")
	}
	for _, unwanted := range []string{
		"DISCORD_TOKEN=${DISCORD_TOKEN:-}",
		"MUSIC_DISCORD_TOKEN=${MUSIC_DISCORD_TOKEN:-}",
	} {
		if strings.Contains(poolbotSection[0], unwanted) {
			t.Errorf("poolbot service must not interpolate %q; tokens come from env_file", unwanted)
		}
	}

	for _, want := range []string{
		"TZ=${TZ:-Asia/Seoul}",
		"DATABASE_HOST=poolbot_postgresql",
		"DATABASE_PORT=${DATABASE_PORT:-5432}",
		"DATABASE_USER=${DATABASE_USER:-poolbot}",
		"DATABASE_PASSWORD=${DATABASE_PASSWORD:-poolbot_password}",
		"DATABASE_NAME=${DATABASE_NAME:-poolbot}",
		"DATABASE_SSLMODE=${DATABASE_SSLMODE:-disable}",
		"LOG_LEVEL=${LOG_LEVEL:-info}",
		"DISCORD_LOG_LEVEL=${DISCORD_LOG_LEVEL:-info}",
		"MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD=${MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD:-3221225472}",
		"MUSIC_PLAYBACK_TIMEOUT_GRACE=${MUSIC_PLAYBACK_TIMEOUT_GRACE:-10m}",
		"YTDLP_PROXY=${YTDLP_PROXY:-}",
		"TTS_SYNTH_BASE_URL=http://poolbot_tts:8080",
		"TTS_READY_TIMEOUT=${TTS_READY_TIMEOUT:-60s}",
		"TTS_SYNTH_TIMEOUT=${TTS_SYNTH_TIMEOUT:-30s}",
		"OPUS_ENCODER_TIMEOUT=${OPUS_ENCODER_TIMEOUT:-10s}",
		"TTS_PLAYBACK_IDLE_TIMEOUT=${TTS_PLAYBACK_IDLE_TIMEOUT:-1h}",
		"TTS_QUEUE_CAPACITY_PER_GUILD=${TTS_QUEUE_CAPACITY_PER_GUILD:-32}",
		"TTS_DEFAULT_VOICE_KEY=${TTS_DEFAULT_VOICE_KEY:-edge-female}",
		"TTS_FORCE_VOICE_RECONNECT=${TTS_FORCE_VOICE_RECONNECT:-false}",
		"TTS_E2E_ALLOWED_BOT_AUTHOR_ID=${TTS_E2E_ALLOWED_BOT_AUTHOR_ID:-}",
		"DISABLE_TTS_ACCESS_STARTUP_RECONCILE=${DISABLE_TTS_ACCESS_STARTUP_RECONCILE:-false}",
	} {
		if !strings.Contains(poolbotSection[0], want) {
			t.Errorf("poolbot service must forward %q", want)
		}
	}

	ttsSection := strings.SplitN(string(compose), "  poolbot_tts:\n", 2)
	if len(ttsSection) != 2 || !strings.Contains(ttsSection[1], "CARTESIA_API_KEY=${CARTESIA_API_KEY:-}") {
		t.Fatal("poolbot_tts service must receive CARTESIA_API_KEY")
	}
}
