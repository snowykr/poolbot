package music

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type scriptedJoinLifecycle struct {
	recordingLifecycle
	scriptMu sync.Mutex
	failures []error
}

func (l *scriptedJoinLifecycle) Join(ctx context.Context, guildID, channelID string) (VoiceConnection, error) {
	l.scriptMu.Lock()
	var failure error
	if len(l.failures) > 0 {
		failure = l.failures[0]
		l.failures = l.failures[1:]
	}
	l.scriptMu.Unlock()
	if failure != nil {
		return nil, failure
	}
	return l.recordingLifecycle.Join(ctx, guildID, channelID)
}

func TestSessionFailedVoiceJoinExpectsLeaveSentByJoinCleanup(t *testing.T) {
	cleanupLeftChannel := &JoinCleanupLeaveError{ChannelID: "voice-1", Err: errors.New("voice handshake timed out")}
	tests := []struct {
		name         string
		presence     *ownVoiceChannelProbe
		wantConsumed bool
	}{
		{name: "gateway still shows the bot in the channel", presence: &ownVoiceChannelProbe{channelID: "voice-1", known: true}, wantConsumed: true},
		{name: "gateway already shows the bot outside the channel", presence: &ownVoiceChannelProbe{known: true}, wantConsumed: false},
		{name: "presence unknown", presence: &ownVoiceChannelProbe{}, wantConsumed: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			started := make(chan Track, 2)
			manager := NewSessionManager(nil,
				WithOwnVoiceChannel(tt.presence.lookup),
				WithVoiceLifecycle(&scriptedJoinLifecycle{failures: []error{cleanupLeftChannel}}, TrackPlayerFunc(func(playCtx context.Context, _ VoiceConnection, track Track) error {
					started <- track
					<-playCtx.Done()
					return playCtx.Err()
				})),
			)
			t.Cleanup(manager.Shutdown)

			for _, title := range []string{"first", "second"} {
				if err := manager.Enqueue(context.Background(), "guild-1", Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: "voice-1"}); err != nil {
					t.Fatalf("enqueue %s returned error: %v", title, err)
				}
			}
			mustStartTrack(ctx, t, started, "second")

			if got := manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1"); got != tt.wantConsumed {
				t.Fatalf("ConsumeSelfInitiatedVoiceLeave = %t, want %t", got, tt.wantConsumed)
			}
			if manager.ConsumeSelfInitiatedVoiceLeave("guild-1", "voice-1") {
				t.Fatal("leave sent by join cleanup was consumed twice")
			}
		})
	}
}
