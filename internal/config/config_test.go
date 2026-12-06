package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

func withWorkingDir(t *testing.T, dir string) {
	t.Helper()
	prev, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("failed to change working directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(prev); err != nil {
			t.Fatalf("failed to restore working directory: %v", err)
		}
	})
}

func unsetEnvForLoad(t *testing.T, key string) {
	t.Helper()
	prev, hadPrev := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("failed to unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		var err error
		if hadPrev {
			err = os.Setenv(key, prev)
		} else {
			err = os.Unsetenv(key)
		}
		if err != nil {
			t.Fatalf("failed to restore %s: %v", key, err)
		}
	})
}

func TestLoadRequiresDiscordToken(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "")
	t.Setenv("DATABASE_PASSWORD", "secret")

	_, err := Load()
	if err == nil {
		t.Fatal("expected missing DISCORD_TOKEN error")
	}
	if err.Error() != "DISCORD_TOKEN environment variable is required" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadAppliesDefaultsForOptionalValues(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("DATABASE_HOST", "")
	t.Setenv("DATABASE_PORT", "")
	t.Setenv("DATABASE_USER", "")
	t.Setenv("DATABASE_NAME", "")
	t.Setenv("DATABASE_SSLMODE", "")
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("TZ", "")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")
	t.Setenv("TTS_READY_TIMEOUT", "")
	t.Setenv("TTS_SYNTH_TIMEOUT", "")
	t.Setenv("OPUS_ENCODER_TIMEOUT", "")
	t.Setenv("TTS_PLAYBACK_IDLE_TIMEOUT", "")
	t.Setenv("TTS_QUEUE_CAPACITY_PER_GUILD", "")
	t.Setenv("TTS_DEFAULT_VOICE_KEY", "")
	t.Setenv("TTS_FORCE_VOICE_RECONNECT", "")
	t.Setenv("TTS_E2E_ALLOWED_BOT_AUTHOR_ID", "")
	t.Setenv("DISABLE_TTS_ACCESS_STARTUP_RECONCILE", "")
	t.Setenv("MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", "")
	t.Setenv("MUSIC_PLAYBACK_TIMEOUT_GRACE", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.DatabaseHost != "localhost" || cfg.DatabasePort != "5432" || cfg.DatabaseUser != "poolbot" {
		t.Fatalf("unexpected database defaults: %+v", cfg)
	}
	if cfg.DatabaseName != "poolbot" || cfg.DatabaseSSLMode != "disable" {
		t.Fatalf("unexpected database name/sslmode defaults: %+v", cfg)
	}
	if cfg.LogLevel != "info" || cfg.DiscordLogLevel != "info" || cfg.Timezone != "Asia/Seoul" {
		t.Fatalf("unexpected log/timezone defaults: %+v", cfg)
	}
	if cfg.TTSSynthBaseURL != "http://localhost:8080" {
		t.Fatalf("unexpected synth base URL value: %+v", cfg)
	}
	if cfg.TTSReadyTimeout != 60*time.Second || cfg.TTSSynthTimeout != 30*time.Second {
		t.Fatalf("unexpected synth timeout defaults: %+v", cfg)
	}
	if cfg.OpusEncoderTimeout != 10*time.Second || cfg.TTSPlaybackIdleTimeout != time.Hour {
		t.Fatalf("unexpected playback timeout defaults: %+v", cfg)
	}
	if cfg.TTSQueueCapacityPerGuild != 32 || cfg.TTSDefaultVoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("unexpected TTS playback defaults: %+v", cfg)
	}
	if cfg.TTSForceVoiceReconnect {
		t.Fatalf("expected diagnostic force reconnect to default off: %+v", cfg)
	}
	if cfg.MusicActiveSpoolMaxBytesPerGuild != int64(3221225472) {
		t.Fatalf("expected music active spool max bytes to default to 3221225472, got %d", cfg.MusicActiveSpoolMaxBytesPerGuild)
	}
	if cfg.MusicPlaybackTimeoutGrace != 10*time.Minute {
		t.Fatalf("expected music playback timeout grace to default to 10m, got %v", cfg.MusicPlaybackTimeoutGrace)
	}
	if cfg.DisableTTSAccessStartupReconcile {
		t.Fatalf("expected TTS access reconcile suppression to default off: %+v", cfg)
	}
	if got := cfg.DatabaseDSN(); got != "host=localhost port=5432 user=poolbot password=secret dbname=poolbot sslmode=disable" {
		t.Fatalf("unexpected DSN %q", got)
	}
}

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

func TestLoadIgnoresRetiredTTSSpeakingIdleGrace(t *testing.T) {
	// Given
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SPEAKING_IDLE_GRACE", "6s")

	// When
	_, err := Load()

	// Then
	if err != nil {
		t.Fatalf("Load rejected a retired TTS_SPEAKING_IDLE_GRACE value: %v", err)
	}
}

func TestLoadReadsDisableTTSAccessStartupReconcileEnv(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "empty defaults false", value: "", want: false},
		{name: "false stays false", value: "false", want: false},
		{name: "true enables suppression", value: "true", want: true},
		{name: "trimmed true enables suppression", value: " true\n", want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withWorkingDir(t, t.TempDir())
			t.Setenv("DISCORD_TOKEN", "token")
			t.Setenv("DATABASE_PASSWORD", "secret")
			t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")
			t.Setenv("DISABLE_TTS_ACCESS_STARTUP_RECONCILE", tt.value)

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load returned error: %v", err)
			}
			if cfg.DisableTTSAccessStartupReconcile != tt.want {
				t.Fatalf("expected DisableTTSAccessStartupReconcile=%t, got %+v", tt.want, cfg)
			}
		})
	}
}

func TestLoadReadsOptionalMusicDiscordToken(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("MUSIC_DISCORD_TOKEN", " music-token\n")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.MusicDiscordToken != "music-token" {
		t.Fatalf("expected trimmed music token, got %q", cfg.MusicDiscordToken)
	}
}

func TestLoadMapsLegacyVoiceAliasDefaultToEdgeFemale(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")
	t.Setenv("TTS_DEFAULT_VOICE_KEY", tts.LegacyVoiceKeyKRDefault)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.TTSDefaultVoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected legacy alias default %q to map to %q, got %q", tts.LegacyVoiceKeyKRDefault, tts.VoiceKeyEdgeFemale, cfg.TTSDefaultVoiceKey)
	}
}

func TestLoadFallsBackInvalidVoiceDefaultToEdgeFemale(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")
	t.Setenv("TTS_DEFAULT_VOICE_KEY", "kr-custom")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.TTSDefaultVoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected invalid voice default to fall back to %q, got %q", tts.VoiceKeyEdgeFemale, cfg.TTSDefaultVoiceKey)
	}
}

func TestLoadKeepsCanonicalVoiceDefault(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")
	t.Setenv("TTS_DEFAULT_VOICE_KEY", tts.VoiceKeyEdgeMale)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.TTSDefaultVoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected canonical voice default %q, got %q", tts.VoiceKeyEdgeMale, cfg.TTSDefaultVoiceKey)
	}
}

func TestLoadKeepsCanonicalGTTSVoiceDefault(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")
	t.Setenv("TTS_DEFAULT_VOICE_KEY", tts.VoiceKeyGTTSKo)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.TTSDefaultVoiceKey != tts.VoiceKeyGTTSKo {
		t.Fatalf("expected canonical voice default %q, got %q", tts.VoiceKeyGTTSKo, cfg.TTSDefaultVoiceKey)
	}
}

func TestLoadReadsEnvFileFromWorkingDirectory(t *testing.T) {
	dir := t.TempDir()
	withWorkingDir(t, dir)
	unsetEnvForLoad(t, "DISCORD_TOKEN")
	unsetEnvForLoad(t, "DATABASE_PASSWORD")
	unsetEnvForLoad(t, "LOG_LEVEL")
	unsetEnvForLoad(t, "DISCORD_LOG_LEVEL")
	unsetEnvForLoad(t, "TTS_SYNTH_BASE_URL")
	unsetEnvForLoad(t, "TTS_SYNTH_TIMEOUT")

	envPath := filepath.Join(dir, ".env")
	if err := os.WriteFile(envPath, []byte("DISCORD_TOKEN=from-env\nDATABASE_PASSWORD=from-file\nLOG_LEVEL=debug\nDISCORD_LOG_LEVEL=warning\nTTS_SYNTH_BASE_URL=http://localhost:8080\nTTS_SYNTH_TIMEOUT=45s\n"), 0644); err != nil {
		t.Fatalf("failed to write temp env file: %v", err)
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.DiscordToken != "from-env" || cfg.DatabasePassword != "from-file" || cfg.LogLevel != "debug" || cfg.DiscordLogLevel != "warning" {
		t.Fatalf("unexpected config loaded from env file: %+v", cfg)
	}
	if cfg.TTSSynthTimeout != 45*time.Second {
		t.Fatalf("unexpected synth timeout loaded from env file: %+v", cfg)
	}
}

func TestLoadRejectsInvalidDurationAndIntegerValues(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")

	t.Run("duration", func(t *testing.T) {
		t.Setenv("TTS_READY_TIMEOUT", "not-a-duration")

		_, err := Load()
		if err == nil {
			t.Fatal("expected invalid duration error")
		}
		if err.Error() != "TTS_READY_TIMEOUT environment variable must be a valid duration: time: invalid duration \"not-a-duration\"" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("integer", func(t *testing.T) {
		t.Setenv("TTS_READY_TIMEOUT", "")
		t.Setenv("TTS_QUEUE_CAPACITY_PER_GUILD", "not-an-int")

		_, err := Load()
		if err == nil {
			t.Fatal("expected invalid integer error")
		}
		if err.Error() != "TTS_QUEUE_CAPACITY_PER_GUILD environment variable must be a valid integer: strconv.Atoi: parsing \"not-an-int\": invalid syntax" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("boolean", func(t *testing.T) {
		t.Setenv("TTS_QUEUE_CAPACITY_PER_GUILD", "")
		t.Setenv("TTS_FORCE_VOICE_RECONNECT", "not-a-bool")

		_, err := Load()
		if err == nil {
			t.Fatal("expected invalid boolean error")
		}
		if err.Error() != "TTS_FORCE_VOICE_RECONNECT environment variable must be a valid boolean: strconv.ParseBool: parsing \"not-a-bool\": invalid syntax" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("TTS access reconcile disable boolean", func(t *testing.T) {
		t.Setenv("TTS_FORCE_VOICE_RECONNECT", "")
		t.Setenv("DISABLE_TTS_ACCESS_STARTUP_RECONCILE", "not-a-bool")

		_, err := Load()
		if err == nil {
			t.Fatal("expected invalid TTS access reconcile disable boolean error")
		}
		if err.Error() != "DISABLE_TTS_ACCESS_STARTUP_RECONCILE environment variable must be a valid boolean: strconv.ParseBool: parsing \"not-a-bool\": invalid syntax" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("music active spool max bytes integer", func(t *testing.T) {
		t.Setenv("DISABLE_TTS_ACCESS_STARTUP_RECONCILE", "")
		t.Setenv("MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", "not-an-int")
		t.Setenv("MUSIC_PLAYBACK_TIMEOUT_GRACE", "")

		_, err := Load()
		if err == nil {
			t.Fatal("expected invalid music active spool max bytes integer error")
		}
		if err.Error() != "MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD environment variable must be a valid integer: strconv.ParseInt: parsing \"not-an-int\": invalid syntax" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("music active spool max bytes negative", func(t *testing.T) {
		t.Setenv("MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", "-1")

		_, err := Load()
		if err == nil {
			t.Fatal("expected negative music active spool max bytes error")
		}
		if err.Error() != "MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD environment variable must be non-negative" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("music playback timeout grace invalid", func(t *testing.T) {
		t.Setenv("MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", "")
		t.Setenv("MUSIC_PLAYBACK_TIMEOUT_GRACE", "not-a-duration")

		_, err := Load()
		if err == nil {
			t.Fatal("expected invalid music playback timeout grace error")
		}
		if err.Error() != "MUSIC_PLAYBACK_TIMEOUT_GRACE environment variable must be a valid duration: time: invalid duration \"not-a-duration\"" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("music playback timeout grace negative", func(t *testing.T) {
		t.Setenv("MUSIC_PLAYBACK_TIMEOUT_GRACE", "-1s")

		_, err := Load()
		if err == nil {
			t.Fatal("expected negative music playback timeout grace error")
		}
		if err.Error() != "MUSIC_PLAYBACK_TIMEOUT_GRACE environment variable must be non-negative" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

}

func TestLoadTrimsWhitespaceAroundDurationAndIntegerValues(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://localhost:8080")
	t.Setenv("TTS_E2E_ALLOWED_BOT_AUTHOR_ID", " listener-bot ")
	t.Setenv("TTS_READY_TIMEOUT", " 75s ")
	t.Setenv("TTS_QUEUE_CAPACITY_PER_GUILD", " 64\n")
	t.Setenv("TTS_FORCE_VOICE_RECONNECT", " true\n")
	t.Setenv("DISABLE_TTS_ACCESS_STARTUP_RECONCILE", " true\n")
	t.Setenv("MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", " 4096\n")
	t.Setenv("MUSIC_PLAYBACK_TIMEOUT_GRACE", " 11m\n")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.TTSReadyTimeout != 75*time.Second {
		t.Fatalf("expected trimmed duration to parse as 75s, got %v", cfg.TTSReadyTimeout)
	}
	if cfg.TTSQueueCapacityPerGuild != 64 {
		t.Fatalf("expected trimmed integer to parse as 64, got %d", cfg.TTSQueueCapacityPerGuild)
	}
	if !cfg.TTSForceVoiceReconnect {
		t.Fatal("expected trimmed boolean to parse as true")
	}
	if !cfg.DisableTTSAccessStartupReconcile {
		t.Fatal("expected trimmed TTS access reconcile suppression boolean to parse as true")
	}
	if cfg.MusicActiveSpoolMaxBytesPerGuild != 4096 {
		t.Fatalf("expected trimmed music active spool max bytes to parse as 4096, got %d", cfg.MusicActiveSpoolMaxBytesPerGuild)
	}
	if cfg.MusicPlaybackTimeoutGrace != 11*time.Minute {
		t.Fatalf("expected trimmed music playback timeout grace to parse as 11m, got %v", cfg.MusicPlaybackTimeoutGrace)
	}
	if cfg.TTSE2EAllowedBotAuthorID != "listener-bot" {
		t.Fatalf("expected trimmed E2E allowed bot author ID, got %q", cfg.TTSE2EAllowedBotAuthorID)
	}
}
