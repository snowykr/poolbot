// Package config handles application configuration loading from environment variables.
package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"poolbot/internal/tts"
)

// Config holds all application configuration values loaded from environment variables.
type Config struct {
	DiscordToken                     string
	MusicDiscordToken                string
	DatabaseHost                     string
	DatabasePort                     string
	DatabaseUser                     string
	DatabasePassword                 string
	DatabaseName                     string
	DatabaseSSLMode                  string
	LogLevel                         string
	DiscordLogLevel                  string
	Timezone                         string
	LoadWarnings                     []string
	TTSSynthBaseURL                  string
	TTSReadyTimeout                  time.Duration
	TTSSynthTimeout                  time.Duration
	OpusEncoderTimeout               time.Duration
	TTSPlaybackIdleTimeout           time.Duration
	TTSQueueCapacityPerGuild         int
	TTSDefaultVoiceKey               string
	TTSForceVoiceReconnect           bool
	TTSE2EAllowedBotAuthorID         string
	MusicActiveSpoolMaxBytesPerGuild int64
	MusicPlaybackTimeoutGrace        time.Duration
	// DisableTTSAccessStartupReconcile disables all automatic TTS access reconciliation
	// entry points, despite the historical "Startup" name: initial startup loading,
	// Discord gateway resume reloads, live voice-state reconciles, guild-create
	// snapshot reconciles, and deferred startup-safe reconcile scheduling.
	DisableTTSAccessStartupReconcile bool
}

// DatabaseDSN returns the PostgreSQL connection string.
func (c *Config) DatabaseDSN() string {
	dsn := url.URL{Scheme: "postgres", Path: "/"}
	if c.DatabasePassword != "" {
		dsn.User = url.UserPassword(c.DatabaseUser, c.DatabasePassword)
	} else if c.DatabaseUser != "" {
		dsn.User = url.User(c.DatabaseUser)
	}

	params := url.Values{}
	for name, value := range map[string]string{
		"host":    c.DatabaseHost,
		"port":    c.DatabasePort,
		"dbname":  c.DatabaseName,
		"sslmode": c.DatabaseSSLMode,
	} {
		if value != "" {
			params.Set(name, value)
		}
	}
	dsn.RawQuery = strings.ReplaceAll(params.Encode(), "+", "%20")

	return dsn.String()
}

// Load reads configuration from .env files and environment variables.
// It searches for .env files in multiple locations (working directory, executable directory).
// Returns an error if required configuration (DISCORD_TOKEN) is missing.
func Load() (*Config, error) {
	envPaths := []string{}

	if wd, err := os.Getwd(); err == nil {
		envPaths = append(envPaths, filepath.Join(wd, ".env"))
	}

	envPaths = append(envPaths, ".env")

	if execPath, err := os.Executable(); err == nil {
		execDir := filepath.Dir(execPath)
		envPaths = append(envPaths, filepath.Join(execDir, ".env"))
	}

	loaded := false
	var lastErr error
	for _, envPath := range envPaths {
		if err := godotenv.Load(envPath); err == nil {
			fmt.Printf("Loaded .env from: %s\n", envPath)
			loaded = true
			break
		} else {
			lastErr = err
		}
	}

	if !loaded {
		fmt.Printf("Warning: .env file not found in any of the following paths: %v\n", envPaths)
		if lastErr != nil {
			fmt.Printf("Last error: %v\n", lastErr)
		}
	}

	token := os.Getenv("DISCORD_TOKEN")
	if token == "" {
		return nil, fmt.Errorf("DISCORD_TOKEN environment variable is required")
	}
	musicToken := strings.TrimSpace(os.Getenv("MUSIC_DISCORD_TOKEN"))

	dbHost := os.Getenv("DATABASE_HOST")
	if dbHost == "" {
		dbHost = "localhost"
	}

	dbPort := os.Getenv("DATABASE_PORT")
	if dbPort == "" {
		dbPort = "5432"
	}

	dbUser := os.Getenv("DATABASE_USER")
	if dbUser == "" {
		dbUser = "poolbot"
	}

	dbPassword := os.Getenv("DATABASE_PASSWORD")
	if dbPassword == "" {
		return nil, fmt.Errorf("DATABASE_PASSWORD environment variable is required")
	}

	dbName := os.Getenv("DATABASE_NAME")
	if dbName == "" {
		dbName = "poolbot"
	}

	dbSSLMode := os.Getenv("DATABASE_SSLMODE")
	if dbSSLMode == "" {
		dbSSLMode = "disable"
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = "info"
	}

	discordLogLevel := os.Getenv("DISCORD_LOG_LEVEL")
	if discordLogLevel == "" {
		discordLogLevel = logLevel
	}

	timezone := os.Getenv("TZ")
	if timezone == "" {
		timezone = "Asia/Seoul"
	}

	ttsSynthBaseURL := os.Getenv("TTS_SYNTH_BASE_URL")
	if ttsSynthBaseURL == "" {
		ttsSynthBaseURL = "http://localhost:8080"
	}

	var loadWarnings []string

	ttsReadyTimeout, err := loadPositiveDurationEnv("TTS_READY_TIMEOUT", 60*time.Second, &loadWarnings)
	if err != nil {
		return nil, err
	}

	ttsSynthTimeout, err := loadPositiveDurationEnv("TTS_SYNTH_TIMEOUT", 30*time.Second, &loadWarnings)
	if err != nil {
		return nil, err
	}

	opusEncoderTimeout, err := loadPositiveDurationEnv("OPUS_ENCODER_TIMEOUT", 10*time.Second, &loadWarnings)
	if err != nil {
		return nil, err
	}

	ttsPlaybackIdleTimeout, err := loadPositiveDurationEnv("TTS_PLAYBACK_IDLE_TIMEOUT", time.Hour, &loadWarnings)
	if err != nil {
		return nil, err
	}
	ttsQueueCapacityPerGuild, err := loadPositiveIntEnv("TTS_QUEUE_CAPACITY_PER_GUILD", 32, &loadWarnings)
	if err != nil {
		return nil, err
	}
	ttsForceVoiceReconnect, err := loadBoolEnv("TTS_FORCE_VOICE_RECONNECT", false)
	if err != nil {
		return nil, err
	}
	ttsE2EAllowedBotAuthorID := strings.TrimSpace(os.Getenv("TTS_E2E_ALLOWED_BOT_AUTHOR_ID"))
	disableTTSAccessStartupReconcile, err := loadBoolEnv("DISABLE_TTS_ACCESS_STARTUP_RECONCILE", false)
	if err != nil {
		return nil, err
	}
	musicActiveSpoolMaxBytesPerGuild, err := loadNonNegativeInt64Env("MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", 3221225472)
	if err != nil {
		return nil, err
	}
	musicPlaybackTimeoutGrace, err := loadNonNegativeDurationEnv("MUSIC_PLAYBACK_TIMEOUT_GRACE", 10*time.Minute)
	if err != nil {
		return nil, err
	}

	ttsDefaultVoiceKey := loadDefaultVoiceKeyEnv("TTS_DEFAULT_VOICE_KEY", &loadWarnings)

	return &Config{
		DiscordToken:                     token,
		MusicDiscordToken:                musicToken,
		DatabaseHost:                     dbHost,
		DatabasePort:                     dbPort,
		DatabaseUser:                     dbUser,
		DatabasePassword:                 dbPassword,
		DatabaseName:                     dbName,
		DatabaseSSLMode:                  dbSSLMode,
		LogLevel:                         logLevel,
		DiscordLogLevel:                  discordLogLevel,
		Timezone:                         timezone,
		LoadWarnings:                     loadWarnings,
		TTSSynthBaseURL:                  ttsSynthBaseURL,
		TTSReadyTimeout:                  ttsReadyTimeout,
		TTSSynthTimeout:                  ttsSynthTimeout,
		OpusEncoderTimeout:               opusEncoderTimeout,
		TTSPlaybackIdleTimeout:           ttsPlaybackIdleTimeout,
		TTSQueueCapacityPerGuild:         ttsQueueCapacityPerGuild,
		TTSDefaultVoiceKey:               ttsDefaultVoiceKey,
		TTSForceVoiceReconnect:           ttsForceVoiceReconnect,
		TTSE2EAllowedBotAuthorID:         ttsE2EAllowedBotAuthorID,
		MusicActiveSpoolMaxBytesPerGuild: musicActiveSpoolMaxBytesPerGuild,
		MusicPlaybackTimeoutGrace:        musicPlaybackTimeoutGrace,
		DisableTTSAccessStartupReconcile: disableTTSAccessStartupReconcile,
	}, nil
}

func loadDefaultVoiceKeyEnv(key string, warnings *[]string) string {
	trimmed := strings.TrimSpace(os.Getenv(key))
	if trimmed == "" {
		return tts.VoiceKeyEdgeFemale
	}
	if trimmed == tts.LegacyVoiceKeyKRDefault {
		return tts.VoiceKeyEdgeFemale
	}
	if tts.IsCanonicalVoiceKey(trimmed) {
		return trimmed
	}

	*warnings = append(*warnings, fmt.Sprintf("%s=%q is not a known voice key; using default %s", key, trimmed, tts.VoiceKeyEdgeFemale))
	return tts.VoiceKeyEdgeFemale
}

func loadPositiveDurationEnv(key string, defaultValue time.Duration, warnings *[]string) (time.Duration, error) {
	parsed, err := loadDurationEnv(key, defaultValue)
	if err != nil {
		return 0, err
	}
	if parsed <= 0 {
		*warnings = append(*warnings, fmt.Sprintf("%s=%s is not a positive duration; using default %s", key, parsed, defaultValue))
		return defaultValue, nil
	}
	return parsed, nil
}

func loadPositiveIntEnv(key string, defaultValue int, warnings *[]string) (int, error) {
	parsed, err := loadIntEnv(key, defaultValue)
	if err != nil {
		return 0, err
	}
	if parsed <= 0 {
		*warnings = append(*warnings, fmt.Sprintf("%s=%d is not a positive integer; using default %d", key, parsed, defaultValue))
		return defaultValue, nil
	}
	return parsed, nil
}

func loadDurationEnv(key string, defaultValue time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return defaultValue, nil
	}

	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s environment variable must be a valid duration: %w", key, err)
	}

	return parsed, nil
}

func loadIntEnv(key string, defaultValue int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return defaultValue, nil
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s environment variable must be a valid integer: %w", key, err)
	}

	return parsed, nil
}

func loadNonNegativeInt64Env(key string, defaultValue int64) (int64, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return defaultValue, nil
	}

	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s environment variable must be a valid integer: %w", key, err)
	}
	if parsed < 0 {
		return 0, fmt.Errorf("%s environment variable must be non-negative", key)
	}

	return parsed, nil
}

func loadNonNegativeDurationEnv(key string, defaultValue time.Duration) (time.Duration, error) {
	parsed, err := loadDurationEnv(key, defaultValue)
	if err != nil {
		return 0, err
	}
	if parsed < 0 {
		return 0, fmt.Errorf("%s environment variable must be non-negative", key)
	}
	return parsed, nil
}

func loadBoolEnv(key string, defaultValue bool) (bool, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return defaultValue, nil
	}

	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s environment variable must be a valid boolean: %w", key, err)
	}

	return parsed, nil
}
