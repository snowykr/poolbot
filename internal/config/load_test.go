package config

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

var loadEnvKeys = []string{
	"DISCORD_TOKEN",
	"MUSIC_DISCORD_TOKEN",
	"DATABASE_HOST",
	"DATABASE_PORT",
	"DATABASE_USER",
	"DATABASE_PASSWORD",
	"DATABASE_NAME",
	"DATABASE_SSLMODE",
	"LOG_LEVEL",
	"DISCORD_LOG_LEVEL",
	"TZ",
	"TTS_SYNTH_BASE_URL",
	"TTS_READY_TIMEOUT",
	"TTS_SYNTH_TIMEOUT",
	"OPUS_ENCODER_TIMEOUT",
	"TTS_PLAYBACK_IDLE_TIMEOUT",
	"TTS_QUEUE_CAPACITY_PER_GUILD",
	"TTS_DEFAULT_VOICE_KEY",
	"TTS_FORCE_VOICE_RECONNECT",
	"TTS_E2E_ALLOWED_BOT_AUTHOR_ID",
	"DISABLE_TTS_ACCESS_STARTUP_RECONCILE",
	"MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD",
	"MUSIC_PLAYBACK_TIMEOUT_GRACE",
}

func setLoadEnv(t *testing.T, env map[string]string) {
	t.Helper()
	t.Chdir(t.TempDir())
	for _, key := range loadEnvKeys {
		t.Setenv(key, "")
	}
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	for key, value := range env {
		t.Setenv(key, value)
	}
}

func defaultLoadedConfig() Config {
	return Config{
		DiscordToken:                     "token",
		DatabaseHost:                     "localhost",
		DatabasePort:                     "5432",
		DatabaseUser:                     "poolbot",
		DatabasePassword:                 "secret",
		DatabaseName:                     "poolbot",
		DatabaseSSLMode:                  "disable",
		LogLevel:                         "info",
		DiscordLogLevel:                  "info",
		Timezone:                         "Asia/Seoul",
		TTSSynthBaseURL:                  "http://localhost:8080",
		TTSReadyTimeout:                  time.Minute,
		TTSSynthTimeout:                  30 * time.Second,
		OpusEncoderTimeout:               10 * time.Second,
		TTSPlaybackIdleTimeout:           time.Hour,
		TTSQueueCapacityPerGuild:         32,
		TTSDefaultVoiceKey:               tts.VoiceKeyEdgeFemale,
		MusicActiveSpoolMaxBytesPerGuild: 3221225472,
		MusicPlaybackTimeoutGrace:        10 * time.Minute,
	}
}

func TestLoadRequiresDiscordTokenAndDatabasePassword(t *testing.T) {
	for _, key := range []string{"DISCORD_TOKEN", "DATABASE_PASSWORD"} {
		t.Run(key, func(t *testing.T) {
			setLoadEnv(t, map[string]string{key: ""})

			_, err := Load()

			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("Load error = %v, want one naming %s", err, key)
			}
		})
	}
}

func TestLoadAppliesEnvironmentOverDefaults(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want func(*Config)
	}{
		{
			name: "unset optional values use defaults",
			want: func(*Config) {},
		},
		{
			name: "DISCORD_LOG_LEVEL follows LOG_LEVEL",
			env:  map[string]string{"LOG_LEVEL": "debug"},
			want: func(cfg *Config) {
				cfg.LogLevel = "debug"
				cfg.DiscordLogLevel = "debug"
			},
		},
		{
			name: "explicit values with parsed values trimmed",
			env: map[string]string{
				"MUSIC_DISCORD_TOKEN":                    " music-token\n",
				"DATABASE_HOST":                          "db.internal",
				"DATABASE_PORT":                          "6543",
				"DATABASE_USER":                          "pool",
				"DATABASE_NAME":                          "pooldb",
				"DATABASE_SSLMODE":                       "require",
				"LOG_LEVEL":                              "debug",
				"DISCORD_LOG_LEVEL":                      "warning",
				"TZ":                                     "UTC",
				"TTS_SYNTH_BASE_URL":                     "http://synth:8080",
				"TTS_READY_TIMEOUT":                      " 75s ",
				"TTS_SYNTH_TIMEOUT":                      " 45s ",
				"OPUS_ENCODER_TIMEOUT":                   " 5s ",
				"TTS_PLAYBACK_IDLE_TIMEOUT":              " 30m ",
				"TTS_QUEUE_CAPACITY_PER_GUILD":           " 64\n",
				"TTS_DEFAULT_VOICE_KEY":                  " " + tts.VoiceKeyGTTSKo + " ",
				"TTS_FORCE_VOICE_RECONNECT":              " true\n",
				"TTS_E2E_ALLOWED_BOT_AUTHOR_ID":          " listener-bot ",
				"DISABLE_TTS_ACCESS_STARTUP_RECONCILE":   " true\n",
				"MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD": " 4096\n",
				"MUSIC_PLAYBACK_TIMEOUT_GRACE":           " 11m\n",
			},
			want: func(cfg *Config) {
				cfg.MusicDiscordToken = "music-token"
				cfg.DatabaseHost = "db.internal"
				cfg.DatabasePort = "6543"
				cfg.DatabaseUser = "pool"
				cfg.DatabaseName = "pooldb"
				cfg.DatabaseSSLMode = "require"
				cfg.LogLevel = "debug"
				cfg.DiscordLogLevel = "warning"
				cfg.Timezone = "UTC"
				cfg.TTSSynthBaseURL = "http://synth:8080"
				cfg.TTSReadyTimeout = 75 * time.Second
				cfg.TTSSynthTimeout = 45 * time.Second
				cfg.OpusEncoderTimeout = 5 * time.Second
				cfg.TTSPlaybackIdleTimeout = 30 * time.Minute
				cfg.TTSQueueCapacityPerGuild = 64
				cfg.TTSDefaultVoiceKey = tts.VoiceKeyGTTSKo
				cfg.TTSForceVoiceReconnect = true
				cfg.TTSE2EAllowedBotAuthorID = "listener-bot"
				cfg.DisableTTSAccessStartupReconcile = true
				cfg.MusicActiveSpoolMaxBytesPerGuild = 4096
				cfg.MusicPlaybackTimeoutGrace = 11 * time.Minute
			},
		},
		{
			name: "legacy voice alias maps to edge-female",
			env:  map[string]string{"TTS_DEFAULT_VOICE_KEY": tts.LegacyVoiceKeyKRDefault},
			want: func(*Config) {},
		},
		{
			name: "canonical voice key is kept",
			env:  map[string]string{"TTS_DEFAULT_VOICE_KEY": tts.VoiceKeyEdgeMale},
			want: func(cfg *Config) { cfg.TTSDefaultVoiceKey = tts.VoiceKeyEdgeMale },
		},
		{
			name: "zero spool limit and grace are accepted",
			env:  map[string]string{"MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD": "0", "MUSIC_PLAYBACK_TIMEOUT_GRACE": "0s"},
			want: func(cfg *Config) {
				cfg.MusicActiveSpoolMaxBytesPerGuild = 0
				cfg.MusicPlaybackTimeoutGrace = 0
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setLoadEnv(t, tt.env)
			want := defaultLoadedConfig()
			tt.want(&want)

			cfg, err := Load()

			if err != nil {
				t.Fatalf("Load returned error: %v", err)
			}
			if !reflect.DeepEqual(*cfg, want) {
				t.Fatalf("Load = %+v\nwant   %+v", *cfg, want)
			}
		})
	}
}

func TestLoadFallsBackToTheDefaultWithOneWarningForRejectedValues(t *testing.T) {
	tests := []struct {
		key   string
		value string
	}{
		{key: "TTS_READY_TIMEOUT", value: "0s"},
		{key: "TTS_SYNTH_TIMEOUT", value: "-5s"},
		{key: "OPUS_ENCODER_TIMEOUT", value: "0"},
		{key: "TTS_PLAYBACK_IDLE_TIMEOUT", value: "-1h"},
		{key: "TTS_QUEUE_CAPACITY_PER_GUILD", value: "0"},
		{key: "TTS_QUEUE_CAPACITY_PER_GUILD", value: "-4"},
		{key: "TTS_DEFAULT_VOICE_KEY", value: "kr-custom"},
	}

	for _, tt := range tests {
		t.Run(tt.key+"="+tt.value, func(t *testing.T) {
			setLoadEnv(t, map[string]string{tt.key: tt.value})

			cfg, err := Load()

			if err != nil {
				t.Fatalf("Load returned error: %v", err)
			}
			if len(cfg.LoadWarnings) != 1 || !strings.Contains(cfg.LoadWarnings[0], tt.key) {
				t.Fatalf("LoadWarnings = %q, want exactly one naming %s", cfg.LoadWarnings, tt.key)
			}
			cfg.LoadWarnings = nil
			if want := defaultLoadedConfig(); !reflect.DeepEqual(*cfg, want) {
				t.Fatalf("Load = %+v\nwant defaults %+v", *cfg, want)
			}
		})
	}
}

func TestLoadRejectsMalformedValues(t *testing.T) {
	tests := []struct {
		key   string
		value string
	}{
		{key: "TTS_READY_TIMEOUT", value: "not-a-duration"},
		{key: "TTS_SYNTH_TIMEOUT", value: "30"},
		{key: "OPUS_ENCODER_TIMEOUT", value: "soon"},
		{key: "TTS_PLAYBACK_IDLE_TIMEOUT", value: "1 hour"},
		{key: "TTS_QUEUE_CAPACITY_PER_GUILD", value: "not-an-int"},
		{key: "TTS_FORCE_VOICE_RECONNECT", value: "not-a-bool"},
		{key: "DISABLE_TTS_ACCESS_STARTUP_RECONCILE", value: "not-a-bool"},
		{key: "MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", value: "not-an-int"},
		{key: "MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD", value: "-1"},
		{key: "MUSIC_PLAYBACK_TIMEOUT_GRACE", value: "not-a-duration"},
		{key: "MUSIC_PLAYBACK_TIMEOUT_GRACE", value: "-1s"},
	}

	for _, tt := range tests {
		t.Run(tt.key+"="+tt.value, func(t *testing.T) {
			setLoadEnv(t, map[string]string{tt.key: tt.value})

			_, err := Load()

			if err == nil || !strings.Contains(err.Error(), tt.key) {
				t.Fatalf("Load error = %v, want one naming %s", err, tt.key)
			}
		})
	}
}

func TestLoadReadsEnvFileFromWorkingDirectory(t *testing.T) {
	setLoadEnv(t, nil)
	for _, key := range []string{"DISCORD_TOKEN", "DATABASE_PASSWORD", "LOG_LEVEL", "TTS_SYNTH_TIMEOUT"} {
		unsetEnvForLoad(t, key)
	}
	if err := os.WriteFile(".env", []byte("DISCORD_TOKEN=from-file\nDATABASE_PASSWORD=file-secret\nLOG_LEVEL=debug\nTTS_SYNTH_TIMEOUT=45s\n"), 0o600); err != nil {
		t.Fatalf("failed to write env file: %v", err)
	}

	cfg, err := Load()

	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.DiscordToken != "from-file" || cfg.DatabasePassword != "file-secret" || cfg.LogLevel != "debug" || cfg.TTSSynthTimeout != 45*time.Second {
		t.Fatalf("config loaded from env file = %+v", cfg)
	}
}

func unsetEnvForLoad(t *testing.T, key string) {
	t.Helper()
	prev, hadPrev := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("failed to unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		if hadPrev {
			_ = os.Setenv(key, prev)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}
