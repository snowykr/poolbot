package discorde2e

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestRunLiveDiscordE2EProbe(t *testing.T) {
	if os.Getenv("TTS_E2E_RUN_LIVE_TEST") != "true" {
		t.Skip("set TTS_E2E_RUN_LIVE_TEST=true to run the live Discord E2E probe")
	}
	required := []string{
		"DISCORD_TOKEN",
		"TTS_TEST_BOT_TOKEN",
		"TTS_E2E_VOICE_CHANNEL_ID",
		"TTS_E2E_TEXT_CHANNEL_ID",
		"DATABASE_HOST",
		"DATABASE_PASSWORD",
		"TTS_SYNTH_BASE_URL",
	}
	for _, key := range required {
		if os.Getenv(key) == "" {
			t.Skipf("missing %s for live Discord E2E probe", key)
		}
	}
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	result, err := Run(ctx, cfg)
	if err != nil {
		t.Fatalf("Run returned error: %v\nresult=%+v", err, result)
	}
	if result == nil || result.TriggerMessageID == "" {
		t.Fatalf("expected live result with trigger message id, got %+v", result)
	}
	if result.ListenerSpeakingStartedAt.IsZero() || result.ListenerFirstNonDTXPacketAt.IsZero() {
		t.Fatalf("expected live speaking/audio observation, got %+v", result)
	}
	if result.PacketsReceived <= 0 {
		t.Fatalf("expected live result to include received packets, got %+v", result)
	}
	if result.SenderPacketsDropped != 0 {
		t.Fatalf("expected live result to report zero sender packet drops, got %+v", result)
	}
}
