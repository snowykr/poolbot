package disgovoice

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"
)

func TestJoinFailureTeardownStaysWithinTheJoinDeadline(t *testing.T) {
	const (
		guildID    = snowflake.ID(11)
		selfUserID = snowflake.ID(33)
	)
	errGatewayUnavailable := errors.New("gateway unavailable")
	tests := []struct {
		name                  string
		joinTimeout           time.Duration
		joinSendErr           error
		cancelDuringHandshake bool
		wantErr               error
	}{
		{name: "handshake and leave both stall until the join deadline", joinTimeout: 15 * time.Second, wantErr: context.DeadlineExceeded},
		{name: "join deadline shorter than the teardown reserve", joinTimeout: time.Second, wantErr: context.DeadlineExceeded},
		{name: "handshake rejected early keeps the full teardown budget", joinTimeout: 15 * time.Second, joinSendErr: errGatewayUnavailable, wantErr: errGatewayUnavailable},
		{name: "join canceled during the handshake keeps the full teardown budget", joinTimeout: 15 * time.Second, cancelDuringHandshake: true, wantErr: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				joinStartedAt := time.Now()
				joinDeadline := joinStartedAt.Add(tt.joinTimeout)
				joinCtx, cancelJoin := context.WithDeadline(context.Background(), joinDeadline)
				defer cancelJoin()
				var handshakeBudgets, leaveBudgets, wantLeaveBudgets []time.Duration
				var leaveContextErrs []error
				manager := &managerImpl{}
				manager.inner = disgovoice.NewManager(func(ctx context.Context, _ snowflake.ID, channelID *snowflake.ID, _ bool, _ bool) error {
					sendDeadline, _ := ctx.Deadline()
					if channelID != nil {
						handshakeBudgets = append(handshakeBudgets, time.Until(sendDeadline))
						if tt.joinSendErr != nil {
							return tt.joinSendErr
						}
						if tt.cancelDuringHandshake {
							cancelJoin()
						}
					} else {
						leaveContextErrs = append(leaveContextErrs, ctx.Err())
						leaveBudgets = append(leaveBudgets, time.Until(sendDeadline))
						wantLeaveBudgets = append(wantLeaveBudgets, min(defaultSpeakingTimeout, time.Until(joinDeadline)))
					}
					<-ctx.Done()
					return ctx.Err()
				}, selfUserID)

				_, err := manager.Join(joinCtx, "11", "22", JoinConfig{})

				if elapsed := time.Since(joinStartedAt); elapsed > tt.joinTimeout {
					t.Fatalf("Join returned after %s, want within its %s deadline", elapsed, tt.joinTimeout)
				}
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Join error = %v, want %v", err, tt.wantErr)
				}
				if len(handshakeBudgets) != 1 || handshakeBudgets[0] <= 0 {
					t.Fatalf("join voice-state budgets = %v, want one send with time left", handshakeBudgets)
				}
				if len(leaveBudgets) != 1 {
					t.Fatalf("join teardown sent %d voice-state leaves, want 1", len(leaveBudgets))
				}
				if leaveContextErrs[0] != nil {
					t.Fatalf("join teardown leave started with an ended context: %v", leaveContextErrs[0])
				}
				if leaveBudgets[0] != wantLeaveBudgets[0] || leaveBudgets[0] <= 0 {
					t.Fatalf("join teardown leave budget = %s, want %s: the full teardown timeout capped by the time left before the join deadline", leaveBudgets[0], wantLeaveBudgets[0])
				}
				if manager.inner.GetConn(guildID) != nil {
					t.Fatal("join teardown left the failed connection registered for the guild")
				}
			})
		})
	}
}
