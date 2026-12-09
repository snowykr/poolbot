package disgovoice

import (
	"context"
	"errors"
	"testing"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"
)

func TestManagerJoinFailureReportsCleanupLeaveOnlyForChannelTheAttemptEntered(t *testing.T) {
	const (
		guildID    = snowflake.ID(11)
		selfUserID = snowflake.ID(33)
	)
	targetChannelID := snowflake.ID(22)
	tests := []struct {
		name                  string
		voiceStatesDuringJoin []*snowflake.ID
		leaveSendErr          error
		wantLeftChannelID     string
	}{
		{name: "join never acknowledged"},
		{name: "join acknowledged before the handshake failed", voiceStatesDuringJoin: []*snowflake.ID{&targetChannelID}, wantLeftChannelID: "22"},
		{name: "join acknowledged but the cleanup leave send expired", voiceStatesDuringJoin: []*snowflake.ID{&targetChannelID}, leaveSendErr: context.DeadlineExceeded},
		{name: "bot removed from the channel before the handshake failed", voiceStatesDuringJoin: []*snowflake.ID{&targetChannelID, nil}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, abortHandshake := context.WithCancel(context.Background())
			defer abortHandshake()
			manager := &managerImpl{}
			leavesSent := 0
			manager.inner = disgovoice.NewManager(recordJoinCleanupLeaveSend(func(_ context.Context, _ snowflake.ID, channelID *snowflake.ID, _ bool, _ bool) error {
				if channelID == nil {
					leavesSent++
					return tt.leaveSendErr
				}
				for _, acknowledgedChannelID := range tt.voiceStatesDuringJoin {
					manager.HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate{VoiceState: disgodiscord.VoiceState{
						GuildID:   guildID,
						ChannelID: acknowledgedChannelID,
						UserID:    selfUserID,
						SessionID: "session-1",
					}})
				}
				abortHandshake()
				return nil
			}), selfUserID)

			_, err := manager.Join(ctx, "11", "22", JoinConfig{})

			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Join error = %v, want the handshake's context.Canceled", err)
			}
			leftChannelID := ""
			var cleanupLeave *JoinCleanupLeaveError
			if errors.As(err, &cleanupLeave) {
				leftChannelID = cleanupLeave.ChannelID
			}
			if leftChannelID != tt.wantLeftChannelID {
				t.Fatalf("channel left by join cleanup = %q, want %q", leftChannelID, tt.wantLeftChannelID)
			}
			if err.Error() != context.Canceled.Error() {
				t.Fatalf("Join error text = %q, want the handshake error text %q", err.Error(), context.Canceled.Error())
			}
			if leavesSent != 1 {
				t.Fatalf("join cleanup sent %d voice-state leaves, want 1", leavesSent)
			}
		})
	}
}
