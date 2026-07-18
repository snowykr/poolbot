package discorde2e

import (
	"os"
	"path/filepath"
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

func TestLoadConfigRequiresTokensAndVoiceChannel(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "")
	t.Setenv("TTS_TEST_BOT_TOKEN", "")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "")

	_, err := LoadConfig()
	if err == nil || err.Error() != "DISCORD_TOKEN environment variable is required" {
		t.Fatalf("expected DISCORD_TOKEN error, got %v", err)
	}

	t.Setenv("DISCORD_TOKEN", "sender")
	_, err = LoadConfig()
	if err == nil || err.Error() != "TTS_TEST_BOT_TOKEN environment variable is required" {
		t.Fatalf("expected TTS_TEST_BOT_TOKEN error, got %v", err)
	}

	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	_, err = LoadConfig()
	if err == nil || err.Error() != "TTS_E2E_VOICE_CHANNEL_ID environment variable is required" {
		t.Fatalf("expected TTS_E2E_VOICE_CHANNEL_ID error, got %v", err)
	}

	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	_, err = LoadConfig()
	if err == nil || err.Error() != "TTS_E2E_TEXT_CHANNEL_ID environment variable is required" {
		t.Fatalf("expected TTS_E2E_TEXT_CHANNEL_ID error, got %v", err)
	}
}

func TestLoadConfigAppliesDefaultsAndTrimsValues(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", " sender ")
	t.Setenv("TTS_TEST_BOT_TOKEN", " listener ")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", " 12345 ")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", " 67890 ")
	for _, key := range []string{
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
	} {
		t.Setenv(key, "")
	}

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.SenderToken != "sender" || cfg.ListenerToken != "listener" || cfg.VoiceChannelID != "12345" || cfg.TextChannelID != "67890" {
		t.Fatalf("expected trimmed tokens/channel, got %+v", cfg)
	}
	if cfg.SynthBaseURL != "http://localhost:8080" {
		t.Fatalf("unexpected synth base URL: %q", cfg.SynthBaseURL)
	}
	if cfg.Text != defaultProbeText || cfg.VoiceKey != tts.VoiceKeyGTTSKo {
		t.Fatalf("unexpected default text/voice: %+v", cfg)
	}
	if cfg.ProbeTimeout != defaultProbeTimeout || cfg.JoinTimeout != defaultJoinTimeout || cfg.MaxSpeakingToFirstAudioGap != defaultMaxSpeakingToAudioGap {
		t.Fatalf("unexpected default durations: %+v", cfg)
	}
	if cfg.MaxSpeakingToFirstAudioGap != time.Second || cfg.BurstCount != 1 || cfg.BurstInterval != 0 {
		t.Fatalf("unexpected gap or burst defaults: %+v", cfg)
	}
}

func TestLoadConfigAppliesBurstInterval(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "sender")
	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "text-1")
	t.Setenv("TTS_E2E_BURST_INTERVAL", "2200ms")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.BurstInterval != 2200*time.Millisecond {
		t.Fatalf("expected burst interval 2200ms, got %s", cfg.BurstInterval)
	}
}

func TestLoadConfigRejectsNegativeBurstInterval(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "sender")
	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "text-1")
	t.Setenv("TTS_E2E_BURST_INTERVAL", "-1s")

	_, err := LoadConfig()
	if err == nil || err.Error() != "TTS_E2E_BURST_INTERVAL environment variable must be non-negative" {
		t.Fatalf("expected negative burst interval error, got %v", err)
	}
}

func TestLoadConfigAllowsListenerOnlyWithoutActiveProbeCredentials(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("TTS_E2E_LISTENER_ONLY", "true")
	t.Setenv("DISCORD_TOKEN", "")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "")
	t.Setenv("TTS_TEST_BOT_TOKEN", " listener ")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", " voice-1 ")
	t.Setenv("TTS_E2E_LISTENER_TIMEOUT", "7m")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if !cfg.ListenerOnly || cfg.ListenerToken != "listener" || cfg.VoiceChannelID != "voice-1" || cfg.SenderToken != "" || cfg.TextChannelID != "" || cfg.ListenerTimeout != 7*time.Minute {
		t.Fatalf("unexpected listener-only config: %+v", cfg)
	}
}

func TestLoadConfigReadsEnvFileFromWorkingDirectory(t *testing.T) {
	dir := t.TempDir()
	withWorkingDir(t, dir)
	unsetEnvForLoad(t, "DISCORD_TOKEN")
	unsetEnvForLoad(t, "TTS_TEST_BOT_TOKEN")
	unsetEnvForLoad(t, "TTS_E2E_VOICE_CHANNEL_ID")
	unsetEnvForLoad(t, "TTS_E2E_TEXT_CHANNEL_ID")
	unsetEnvForLoad(t, "TTS_E2E_VOICE_KEY")

	envPath := filepath.Join(dir, ".env")
	if err := os.WriteFile(envPath, []byte("DISCORD_TOKEN=sender\nTTS_TEST_BOT_TOKEN=listener\nTTS_E2E_VOICE_CHANNEL_ID=voice-1\nTTS_E2E_TEXT_CHANNEL_ID=text-1\nTTS_E2E_VOICE_KEY=edge-female\n"), 0644); err != nil {
		t.Fatalf("failed to write temp env file: %v", err)
	}

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.SenderToken != "sender" || cfg.ListenerToken != "listener" || cfg.VoiceChannelID != "voice-1" || cfg.TextChannelID != "text-1" || cfg.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("unexpected config loaded from env file: %+v", cfg)
	}
}

func TestLoadConfigAcceptsCartesiaPublicVoiceKeysWithoutCredentials(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	unsetEnvForLoad(t, "CARTESIA_API_KEY")
	t.Setenv("DISCORD_TOKEN", "sender")
	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "text-1")

	testCases := []struct {
		name     string
		voiceKey string
	}{
		{name: "haeun", voiceKey: tts.VoiceKeyCartesiaHaeun},
		{name: "minji", voiceKey: tts.VoiceKeyCartesiaMinji},
		{name: "taehyun", voiceKey: tts.VoiceKeyCartesiaTaehyun},
		{name: "jaewon", voiceKey: tts.VoiceKeyCartesiaJaewon},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Setenv("TTS_E2E_VOICE_KEY", testCase.voiceKey)

			cfg, err := LoadConfig()
			if err != nil {
				t.Fatalf("LoadConfig returned error: %v", err)
			}
			if cfg.VoiceKey != testCase.voiceKey {
				t.Fatalf("expected voice key %q, got %q", testCase.voiceKey, cfg.VoiceKey)
			}
		})
	}
}
func TestLoadConfigRejectsInvalidVoiceKeyAndSpeed(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "sender")
	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "text-1")

	t.Setenv("TTS_E2E_VOICE_KEY", "invalid-voice")
	_, err := LoadConfig()
	if err == nil || err.Error() != "TTS_E2E_VOICE_KEY environment variable must be one of the canonical voice keys" {
		t.Fatalf("unexpected invalid voice key error: %v", err)
	}
}
