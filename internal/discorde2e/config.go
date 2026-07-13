// Package discorde2e implements a live two-bot Discord voice probe.
package discorde2e

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"poolbot/internal/tts"
)

const (
	defaultProbeTimeout          = 45 * time.Second
	defaultJoinTimeout           = 15 * time.Second
	defaultIdleReceiveTimeout    = 750 * time.Millisecond
	defaultSpeakingLead          = 60 * time.Millisecond
	defaultMaxSpeakingToAudioGap = time.Second
	defaultProbeText             = "풀봇 디스코드 음성 종단간 테스트입니다."
	defaultProbeBurstCount       = 1
	defaultListenerTimeout       = 15 * time.Minute
)

// Config describes the live Discord E2E probe runtime configuration.
type Config struct {
	SenderToken                string
	ListenerToken              string
	ProbeBackend               string
	SynthBaseURL               string
	VoiceChannelID             string
	TextChannelID              string
	Text                       string
	VoiceKey                   string
	ReadyTimeout               time.Duration
	SynthTimeout               time.Duration
	ProbeTimeout               time.Duration
	JoinTimeout                time.Duration
	IdleReceiveTimeout         time.Duration
	MaxSpeakingToFirstAudioGap time.Duration
	BurstCount                 int
	BurstInterval              time.Duration
	ListenerOnly               bool
	ListenerTimeout            time.Duration
}

// LoadConfig loads the Discord E2E probe configuration from environment variables.
func LoadConfig() (*Config, error) {
	loadDotEnvFiles()

	listenerOnly, err := loadBoolEnv("TTS_E2E_LISTENER_ONLY", false)
	if err != nil {
		return nil, err
	}
	senderToken := strings.TrimSpace(os.Getenv("DISCORD_TOKEN"))
	if !listenerOnly && senderToken == "" {
		return nil, fmt.Errorf("DISCORD_TOKEN environment variable is required")
	}
	listenerToken := strings.TrimSpace(os.Getenv("TTS_TEST_BOT_TOKEN"))
	if listenerToken == "" {
		return nil, fmt.Errorf("TTS_TEST_BOT_TOKEN environment variable is required")
	}
	probeBackend, err := normalizeProbeBackend(os.Getenv("TTS_E2E_PROBE_BACKEND"))
	if err != nil {
		return nil, fmt.Errorf("TTS_E2E_PROBE_BACKEND environment variable is invalid: %w", err)
	}
	voiceChannelID := strings.TrimSpace(os.Getenv("TTS_E2E_VOICE_CHANNEL_ID"))
	if voiceChannelID == "" {
		return nil, fmt.Errorf("TTS_E2E_VOICE_CHANNEL_ID environment variable is required")
	}
	textChannelID := strings.TrimSpace(os.Getenv("TTS_E2E_TEXT_CHANNEL_ID"))
	if !listenerOnly && textChannelID == "" {
		return nil, fmt.Errorf("TTS_E2E_TEXT_CHANNEL_ID environment variable is required")
	}

	synthBaseURL := strings.TrimSpace(os.Getenv("TTS_SYNTH_BASE_URL"))
	if synthBaseURL == "" {
		synthBaseURL = "http://localhost:8080"
	}
	text := strings.TrimSpace(os.Getenv("TTS_E2E_TEXT"))
	if text == "" {
		text = defaultProbeText
	}
	voiceKey, err := loadVoiceKeyEnv("TTS_E2E_VOICE_KEY", tts.VoiceKeyGTTSKo)
	if err != nil {
		return nil, err
	}
	readyTimeout, err := loadDurationEnv("TTS_READY_TIMEOUT", 60*time.Second)
	if err != nil {
		return nil, err
	}
	synthTimeout, err := loadDurationEnv("TTS_SYNTH_TIMEOUT", 30*time.Second)
	if err != nil {
		return nil, err
	}
	probeTimeout, err := loadDurationEnv("TTS_E2E_TIMEOUT", defaultProbeTimeout)
	if err != nil {
		return nil, err
	}
	joinTimeout, err := loadDurationEnv("TTS_E2E_JOIN_TIMEOUT", defaultJoinTimeout)
	if err != nil {
		return nil, err
	}
	idleReceiveTimeout, err := loadDurationEnv("TTS_E2E_IDLE_RECEIVE_TIMEOUT", defaultIdleReceiveTimeout)
	if err != nil {
		return nil, err
	}
	maxGap, err := loadDurationEnv("TTS_E2E_MAX_SPEAKING_TO_FIRST_AUDIO_GAP", defaultMaxSpeakingToAudioGap)
	if err != nil {
		return nil, err
	}
	burstCount, err := loadPositiveIntEnv("TTS_E2E_BURST_COUNT", defaultProbeBurstCount)
	if err != nil {
		return nil, err
	}
	burstInterval, err := loadNonNegativeDurationEnv("TTS_E2E_BURST_INTERVAL", 0)
	if err != nil {
		return nil, err
	}
	listenerTimeout := time.Duration(0)
	if listenerOnly {
		listenerTimeout, err = loadDurationEnv("TTS_E2E_LISTENER_TIMEOUT", defaultListenerTimeout)
		if err != nil {
			return nil, err
		}
	}

	return &Config{
		SenderToken:                senderToken,
		ListenerToken:              listenerToken,
		ProbeBackend:               probeBackend,
		SynthBaseURL:               synthBaseURL,
		VoiceChannelID:             voiceChannelID,
		TextChannelID:              textChannelID,
		Text:                       text,
		VoiceKey:                   voiceKey,
		ReadyTimeout:               readyTimeout,
		SynthTimeout:               synthTimeout,
		ProbeTimeout:               probeTimeout,
		JoinTimeout:                joinTimeout,
		IdleReceiveTimeout:         idleReceiveTimeout,
		MaxSpeakingToFirstAudioGap: maxGap,
		BurstCount:                 burstCount,
		BurstInterval:              burstInterval,
		ListenerOnly:               listenerOnly,
		ListenerTimeout:            listenerTimeout,
	}, nil
}

func loadDotEnvFiles() {
	envPaths := []string{}
	if wd, err := os.Getwd(); err == nil {
		envPaths = append(envPaths, filepath.Join(wd, ".env"))
	}
	envPaths = append(envPaths, ".env")
	if execPath, err := os.Executable(); err == nil {
		execDir := filepath.Dir(execPath)
		envPaths = append(envPaths, filepath.Join(execDir, ".env"))
	}
	for _, envPath := range envPaths {
		if err := godotenv.Load(envPath); err == nil {
			return
		}
	}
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

func loadPositiveIntEnv(key string, defaultValue int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 1 {
		return 0, fmt.Errorf("%s environment variable must be a positive integer", key)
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
		return false, fmt.Errorf("%s environment variable must be a boolean: %w", key, err)
	}
	return parsed, nil
}

func loadVoiceKeyEnv(key, defaultValue string) (string, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return defaultValue, nil
	}
	if !tts.IsCanonicalVoiceKey(value) {
		return "", fmt.Errorf("%s environment variable must be one of the canonical voice keys", key)
	}
	return value, nil
}
