package disgovoice

import (
	"context"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"
)

// JoinCleanupLeaveError reports a failed join whose cleanup disconnected the
// bot from a voice channel that the attempt had already entered.
type JoinCleanupLeaveError struct {
	ChannelID string
	Err       error
}

func (e *JoinCleanupLeaveError) Error() string {
	return e.Err.Error()
}

func (e *JoinCleanupLeaveError) Unwrap() error {
	return e.Err
}

type joinCleanupLeaveSendKey struct{}

type joinCleanupLeaveSend struct {
	delivered bool
}

func recordJoinCleanupLeaveSend(update disgovoice.StateUpdateFunc) disgovoice.StateUpdateFunc {
	return func(ctx context.Context, guildID snowflake.ID, channelID *snowflake.ID, selfMute bool, selfDeaf bool) error {
		err := update(ctx, guildID, channelID, selfMute, selfDeaf)
		if leave, ok := ctx.Value(joinCleanupLeaveSendKey{}).(*joinCleanupLeaveSend); ok && channelID == nil {
			leave.delivered = err == nil
		}
		return err
	}
}

func closeFailedJoin(ctx context.Context, conn disgovoice.Conn) (leaveDelivered bool) {
	leave := &joinCleanupLeaveSend{}
	conn.Close(context.WithValue(ctx, joinCleanupLeaveSendKey{}, leave))
	return leave.delivered
}
