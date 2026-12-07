package bot

import (
	"context"
	"errors"
	"testing"

	"poolbot/internal/disgovoice"
	"poolbot/internal/music"
)

func TestMusicBotExternalLeaveAfterFailedVoiceJoinStopsSession(t *testing.T) {
	harness := newOwnLeaveMusicHarness(t, func(h *ownLeaveMusicHarness) {
		h.failFirstJoin = true
		h.ownVoiceChannel = musicBotInVoiceChannel("voice-1")
	})
	harness.enqueue(t, "bad", "good-1", "good-2")
	harness.mustStart(t, "good-1")

	harness.deliverMusicBotVoiceState("voice-1", "")

	waitMusicSessionStopped(t, harness.manager, "guild-1", "external leave after a failed voice join")
	select {
	case track := <-harness.started:
		t.Fatalf("external leave after a failed voice join started queued track %q", track.Title)
	default:
	}
}

func TestMusicSessionAttributesFailedJoinLeaveOnlyToVoiceJoinCleanup(t *testing.T) {
	handshakeTimeout := errors.New("voice handshake timed out")
	tests := []struct {
		name            string
		joinFailure     error
		ownVoiceChannel string
		wantConsumed    bool
	}{
		{name: "join cleanup left the channel the attempt entered", joinFailure: &disgovoice.JoinCleanupLeaveError{ChannelID: "voice-1", Err: handshakeTimeout}, ownVoiceChannel: "voice-1", wantConsumed: true},
		{name: "join failed without entering the channel the gateway still shows", joinFailure: handshakeTimeout, ownVoiceChannel: "voice-1", wantConsumed: false},
		{name: "gateway already shows the bot elsewhere", joinFailure: &disgovoice.JoinCleanupLeaveError{ChannelID: "voice-1", Err: handshakeTimeout}, ownVoiceChannel: "voice-2", wantConsumed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			adapter := &failFirstJoinMusicVoiceAdapter{failure: tt.joinFailure}
			b.newMusicVoiceAdapterFn = func() voiceAdapter { return adapter }
			b.musicBotVoiceChannelFn = func(string) (string, bool) { return tt.ownVoiceChannel, true }
			manager := b.getMusicSessionManager()
			t.Cleanup(manager.Shutdown)

			if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.test/first", Title: "first", VoiceChannelID: "voice-1"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			waitMusicSessionStopped(t, manager, "guild-1", "failed voice join")

			if got := manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1"); got != tt.wantConsumed {
				t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
			}
		})
	}
}
