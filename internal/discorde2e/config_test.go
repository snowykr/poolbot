package discorde2e

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

var probeEnvKeys = []string{
	"DISCORD_TOKEN",
	"TTS_TEST_BOT_TOKEN",
	"TTS_E2E_PROBE_BACKEND",
	"TTS_E2E_VOICE_CHANNEL_ID",
	"TTS_E2E_TEXT_CHANNEL_ID",
	"TTS_SYNTH_BASE_URL",
	"TTS_E2E_TEXT",
	"TTS_E2E_VOICE_KEY",
	"TTS_READY_TIMEOUT",
	"TTS_SYNTH_TIMEOUT",
	"TTS_E2E_TIMEOUT",
	"TTS_E2E_JOIN_TIMEOUT",
	"TTS_E2E_IDLE_RECEIVE_TIMEOUT",
	"TTS_E2E_MAX_SPEAKING_TO_FIRST_AUDIO_GAP",
	"TTS_E2E_BURST_COUNT",
	"TTS_E2E_BURST_INTERVAL",
	"TTS_E2E_LISTENER_ONLY",
	"TTS_E2E_LISTENER_TIMEOUT",
}

func setProbeEnv(t *testing.T, values map[string]string) {
	t.Helper()
	t.Chdir(t.TempDir())
	base := map[string]string{
		"DISCORD_TOKEN":            "sender",
		"TTS_TEST_BOT_TOKEN":       "listener",
		"TTS_E2E_VOICE_CHANNEL_ID": "voice-1",
		"TTS_E2E_TEXT_CHANNEL_ID":  "text-1",
	}
	for _, key := range probeEnvKeys {
		t.Setenv(key, base[key])
	}
	for key, value := range values {
		t.Setenv(key, value)
	}
}

func defaultProbeConfig() Config {
	return Config{
		SenderToken:                "sender",
		ListenerToken:              "listener",
		ProbeBackend:               probeBackendDisgo,
		SynthBaseURL:               "http://localhost:8080",
		VoiceChannelID:             "voice-1",
		TextChannelID:              "text-1",
		Text:                       defaultProbeText,
		VoiceKey:                   tts.VoiceKeyGTTSKo,
		ReadyTimeout:               time.Minute,
		SynthTimeout:               30 * time.Second,
		ProbeTimeout:               defaultProbeTimeout,
		JoinTimeout:                defaultJoinTimeout,
		IdleReceiveTimeout:         defaultIdleReceiveTimeout,
		MaxSpeakingToFirstAudioGap: time.Second,
		BurstCount:                 1,
	}
}

func TestLoadConfig(t *testing.T) {
	tests := []struct {
		name   string
		env    map[string]string
		modify func(*Config)
	}{
		{name: "defaults"},
		{name: "trims values", env: map[string]string{
			"DISCORD_TOKEN":            " sender ",
			"TTS_TEST_BOT_TOKEN":       " listener ",
			"TTS_E2E_VOICE_CHANNEL_ID": " voice-1 ",
			"TTS_E2E_TEXT_CHANNEL_ID":  " text-1 ",
			"TTS_E2E_PROBE_BACKEND":    " DISGO ",
		}},
		{name: "explicit values", env: map[string]string{
			"TTS_SYNTH_BASE_URL":                      "http://synth:8080",
			"TTS_E2E_TEXT":                            " hello ",
			"TTS_E2E_VOICE_KEY":                       tts.VoiceKeyCartesiaMinji,
			"TTS_READY_TIMEOUT":                       "5s",
			"TTS_SYNTH_TIMEOUT":                       "6s",
			"TTS_E2E_TIMEOUT":                         "7s",
			"TTS_E2E_JOIN_TIMEOUT":                    "8s",
			"TTS_E2E_IDLE_RECEIVE_TIMEOUT":            "9s",
			"TTS_E2E_MAX_SPEAKING_TO_FIRST_AUDIO_GAP": "250ms",
			"TTS_E2E_BURST_COUNT":                     "3",
			"TTS_E2E_BURST_INTERVAL":                  "2200ms",
		}, modify: func(c *Config) {
			c.SynthBaseURL = "http://synth:8080"
			c.Text = "hello"
			c.VoiceKey = tts.VoiceKeyCartesiaMinji
			c.ReadyTimeout = 5 * time.Second
			c.SynthTimeout = 6 * time.Second
			c.ProbeTimeout = 7 * time.Second
			c.JoinTimeout = 8 * time.Second
			c.IdleReceiveTimeout = 9 * time.Second
			c.MaxSpeakingToFirstAudioGap = 250 * time.Millisecond
			c.BurstCount = 3
			c.BurstInterval = 2200 * time.Millisecond
		}},
		{name: "listener timeout is ignored outside listener-only mode", env: map[string]string{"TTS_E2E_LISTENER_TIMEOUT": "7m"}},
		{name: "listener-only needs no sender token or text channel", env: map[string]string{
			"TTS_E2E_LISTENER_ONLY":   "true",
			"DISCORD_TOKEN":           "",
			"TTS_E2E_TEXT_CHANNEL_ID": "",
		}, modify: func(c *Config) {
			c.ListenerOnly = true
			c.SenderToken = ""
			c.TextChannelID = ""
			c.ListenerTimeout = defaultListenerTimeout
		}},
		{name: "listener-only timeout", env: map[string]string{"TTS_E2E_LISTENER_ONLY": "1", "TTS_E2E_LISTENER_TIMEOUT": "7m"}, modify: func(c *Config) {
			c.ListenerOnly = true
			c.ListenerTimeout = 7 * time.Minute
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setProbeEnv(t, tt.env)
			want := defaultProbeConfig()
			if tt.modify != nil {
				tt.modify(&want)
			}

			got, err := LoadConfig()

			if err != nil {
				t.Fatalf("LoadConfig returned error: %v", err)
			}
			if !reflect.DeepEqual(*got, want) {
				t.Fatalf("LoadConfig =\n%+v\nwant\n%+v", *got, want)
			}
		})
	}
}

func TestLoadConfigRejects(t *testing.T) {
	tests := []struct {
		key   string
		value string
	}{
		{key: "DISCORD_TOKEN", value: " "},
		{key: "TTS_TEST_BOT_TOKEN"},
		{key: "TTS_E2E_VOICE_CHANNEL_ID"},
		{key: "TTS_E2E_TEXT_CHANNEL_ID"},
		{key: "TTS_E2E_PROBE_BACKEND", value: "discordgo"},
		{key: "TTS_E2E_VOICE_KEY", value: "invalid-voice"},
		{key: "TTS_E2E_TIMEOUT", value: "soon"},
		{key: "TTS_E2E_BURST_COUNT", value: "0"},
		{key: "TTS_E2E_BURST_INTERVAL", value: "-1s"},
		{key: "TTS_E2E_LISTENER_ONLY", value: "maybe"},
	}

	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			setProbeEnv(t, map[string]string{tt.key: tt.value})

			cfg, err := LoadConfig()

			if err == nil || !strings.Contains(err.Error(), tt.key) {
				t.Fatalf("LoadConfig = %+v, %v; want an error naming %s", cfg, err, tt.key)
			}
		})
	}
}

func TestLoadConfigReadsEnvFileFromWorkingDirectory(t *testing.T) {
	setProbeEnv(t, nil)
	for _, key := range []string{"DISCORD_TOKEN", "TTS_TEST_BOT_TOKEN", "TTS_E2E_VOICE_CHANNEL_ID", "TTS_E2E_TEXT_CHANNEL_ID", "TTS_E2E_VOICE_KEY"} {
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("Unsetenv(%s): %v", key, err)
		}
	}
	env := "DISCORD_TOKEN=file-sender\nTTS_TEST_BOT_TOKEN=file-listener\nTTS_E2E_VOICE_CHANNEL_ID=file-voice\nTTS_E2E_TEXT_CHANNEL_ID=file-text\nTTS_E2E_VOICE_KEY=edge-female\n"
	if err := os.WriteFile(filepath.Join(".", ".env"), []byte(env), 0o600); err != nil {
		t.Fatalf("WriteFile(.env): %v", err)
	}

	cfg, err := LoadConfig()

	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.SenderToken != "file-sender" || cfg.ListenerToken != "file-listener" || cfg.VoiceChannelID != "file-voice" || cfg.TextChannelID != "file-text" || cfg.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("LoadConfig did not read the working directory .env: %+v", cfg)
	}
}

func TestNewProbeSessionForBackend(t *testing.T) {
	session, err := newProbeSessionForBackend(" Disgo ", "MTIz.x.y")
	if _, ok := session.(*disgoProbeSession); err != nil || !ok {
		t.Fatalf("newProbeSessionForBackend(disgo) = %T, %v; want a disgo session", session, err)
	}
	if session, err := newProbeSessionForBackend("discordgo", "MTIz.x.y"); err == nil {
		t.Fatalf("newProbeSessionForBackend(discordgo) = %T, want an error", session)
	}
}
