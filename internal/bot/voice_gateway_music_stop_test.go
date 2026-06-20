package bot

import (
	"testing"

	"poolbot/internal/music"
)

func TestVoiceGatewayCloseDiagnosticsRequestsMusicStopWhenActiveSnapshotHasNoTarget(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	b.requestMusicStopForNonReconnectableGatewayClose("close", "guild-1", music.SessionSnapshot{
		Playing: true,
	}, voiceGatewayCloseDiagnostics{
		guildID:        "guild-1",
		voiceChannelID: "music-voice-1",
		reconnect:      false,
		present:        true,
	})

	waitGatewayDiagnosticsMusicSessionStopped(t, b, "guild-1", "non-reconnectable gateway close with targetless active snapshot")
}

func TestVoiceGatewayCloseDiagnosticsPreservesTargetlessSnapshotForDifferentManagerTarget(t *testing.T) {
	b, cleanup := newGatewayDiagnosticsTestBot(t)
	defer cleanup()

	b.requestMusicStopForNonReconnectableGatewayClose("close", "guild-1", music.SessionSnapshot{
		Playing: true,
	}, voiceGatewayCloseDiagnostics{
		guildID:        "guild-1",
		voiceChannelID: "other-voice",
		reconnect:      false,
		present:        true,
	})

	requireGatewayDiagnosticsMusicSessionPreserved(t, b, "targetless active snapshot with different manager target")
}
