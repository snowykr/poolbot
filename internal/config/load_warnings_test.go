package config

import (
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

func setRequiredEnvForLoad(t *testing.T) {
	t.Helper()
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	for _, key := range []string{
		"TTS_READY_TIMEOUT",
		"TTS_SYNTH_TIMEOUT",
		"OPUS_ENCODER_TIMEOUT",
		"TTS_PLAYBACK_IDLE_TIMEOUT",
		"TTS_QUEUE_CAPACITY_PER_GUILD",
		"TTS_DEFAULT_VOICE_KEY",
	} {
		t.Setenv(key, "")
	}
}

func TestLoadWarnsOncePerRejectedValueAndUsesTheDefault(t *testing.T) {
	tests := []struct {
		name         string
		key          string
		value        string
		loaded       func(*Config) any
		wantLoaded   any
		wantFallback string
	}{
		{
			name:         "zero ready timeout",
			key:          "TTS_READY_TIMEOUT",
			value:        "0s",
			loaded:       func(cfg *Config) any { return cfg.TTSReadyTimeout },
			wantLoaded:   60 * time.Second,
			wantFallback: "1m0s",
		},
		{
			name:         "negative synth timeout",
			key:          "TTS_SYNTH_TIMEOUT",
			value:        "-5s",
			loaded:       func(cfg *Config) any { return cfg.TTSSynthTimeout },
			wantLoaded:   30 * time.Second,
			wantFallback: "30s",
		},
		{
			name:         "zero encoder timeout",
			key:          "OPUS_ENCODER_TIMEOUT",
			value:        "0",
			loaded:       func(cfg *Config) any { return cfg.OpusEncoderTimeout },
			wantLoaded:   10 * time.Second,
			wantFallback: "10s",
		},
		{
			name:         "negative playback idle timeout",
			key:          "TTS_PLAYBACK_IDLE_TIMEOUT",
			value:        "-1h",
			loaded:       func(cfg *Config) any { return cfg.TTSPlaybackIdleTimeout },
			wantLoaded:   time.Hour,
			wantFallback: "1h0m0s",
		},
		{
			name:         "zero queue capacity",
			key:          "TTS_QUEUE_CAPACITY_PER_GUILD",
			value:        "0",
			loaded:       func(cfg *Config) any { return cfg.TTSQueueCapacityPerGuild },
			wantLoaded:   32,
			wantFallback: "32",
		},
		{
			name:         "negative queue capacity",
			key:          "TTS_QUEUE_CAPACITY_PER_GUILD",
			value:        "-4",
			loaded:       func(cfg *Config) any { return cfg.TTSQueueCapacityPerGuild },
			wantLoaded:   32,
			wantFallback: "32",
		},
		{
			name:         "unknown default voice key",
			key:          "TTS_DEFAULT_VOICE_KEY",
			value:        "kr-custom",
			loaded:       func(cfg *Config) any { return cfg.TTSDefaultVoiceKey },
			wantLoaded:   tts.VoiceKeyEdgeFemale,
			wantFallback: tts.VoiceKeyEdgeFemale,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setRequiredEnvForLoad(t)
			t.Setenv(tt.key, tt.value)

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load returned error: %v", err)
			}

			if got := tt.loaded(cfg); got != tt.wantLoaded {
				t.Fatalf("%s loaded as %v, want default %v", tt.key, got, tt.wantLoaded)
			}
			if len(cfg.LoadWarnings) != 1 {
				t.Fatalf("LoadWarnings = %q, want exactly one warning", cfg.LoadWarnings)
			}
			warning := cfg.LoadWarnings[0]
			if !strings.HasPrefix(warning, tt.key+"=") || !strings.HasSuffix(warning, "using default "+tt.wantFallback) {
				t.Fatalf("warning %q must name %s and the fallback %s", warning, tt.key, tt.wantFallback)
			}
		})
	}
}

func TestLoadDoesNotWarnAboutAcceptedValues(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{name: "unset optional values"},
		{
			name: "explicit valid values",
			env: map[string]string{
				"TTS_READY_TIMEOUT":            "75s",
				"TTS_SYNTH_TIMEOUT":            "45s",
				"OPUS_ENCODER_TIMEOUT":         "5s",
				"TTS_PLAYBACK_IDLE_TIMEOUT":    "30m",
				"TTS_QUEUE_CAPACITY_PER_GUILD": "64",
				"TTS_DEFAULT_VOICE_KEY":        tts.VoiceKeyEdgeMale,
			},
		},
		{
			name: "legacy voice alias",
			env:  map[string]string{"TTS_DEFAULT_VOICE_KEY": tts.LegacyVoiceKeyKRDefault},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setRequiredEnvForLoad(t)
			for key, value := range tt.env {
				t.Setenv(key, value)
			}

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load returned error: %v", err)
			}
			if len(cfg.LoadWarnings) != 0 {
				t.Fatalf("LoadWarnings = %q, want none", cfg.LoadWarnings)
			}
		})
	}
}
