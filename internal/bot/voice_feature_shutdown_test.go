package bot

import "testing"

func TestCancelSelfModeTTSIfDeselectedAfterShutdownWithoutManager(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	b.markVoiceFeatureShutdownStarted()

	b.cancelSelfModeTTSIfDeselected("guild-1", "poolbot", "external-bot", false)

	if b.ttsSessionManager != nil {
		t.Fatal("deselect cancellation created a TTS session manager after voice feature shutdown started")
	}
}
