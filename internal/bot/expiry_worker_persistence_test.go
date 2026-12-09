package bot

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestExpiryWorkerBacksOffOnDispositionWriteFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome messageDeleteOutcome
	}{
		{"release", messageDeleteOutcomeRetry},
		{"mark_failed", messageDeleteOutcomeFailed},
		{"finalize", messageDeleteOutcomeDeleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBot()
			wireNoopExpiryWorkerProcessingHooks(b)
			now := time.Date(2026, time.March, 28, 13, 0, 0, 0, time.UTC)
			b.cleanupNowFn = func() time.Time { return now }
			lease := "lease-a"
			first := &models.MessageExpiry{ID: 1, GuildID: "guild-1", ChannelID: "channel-1", MessageID: "101", ExpiresAt: now, LeaseToken: &lease}
			unprocessed := &models.MessageExpiry{ID: 2, GuildID: "guild-1", ChannelID: "channel-2", MessageID: "102", ExpiresAt: now, LeaseToken: &lease}
			independent := &models.MessageExpiry{ID: 3, GuildID: "guild-1", ChannelID: "channel-3", MessageID: "103", ExpiresAt: now, LeaseToken: &lease}
			var trace []string
			claims := 0
			b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) { return &now, nil }
			b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
				claims++
				switch claims {
				case 1:
					return []*models.MessageExpiry{first, unprocessed}, nil
				case 2:
					return []*models.MessageExpiry{independent}, nil
				default:
					t.Fatal("worker reclaimed after cancellation")
					return nil, nil
				}
			}
			b.deleteChannelMessagesDetailedFn = func(channel string, ids []string) []messageDeleteResult {
				trace = append(trace, channel)
				switch channel {
				case first.ChannelID:
					if !slices.Equal(ids, []string{first.MessageID}) {
						t.Fatalf("first dispatch IDs = %v", ids)
					}
					return []messageDeleteResult{{messageID: first.MessageID, outcome: tc.outcome, retryDelay: 2 * time.Second, errorReason: "discord failure"}}
				case independent.ChannelID:
					if !slices.Equal(ids, []string{independent.MessageID}) {
						t.Fatalf("independent dispatch IDs = %v", ids)
					}
					return []messageDeleteResult{{messageID: independent.MessageID, outcome: messageDeleteOutcomeDeleted}}
				default:
					t.Fatalf("unexpected dispatch to %s: %v", channel, ids)
					return nil
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			writeError := errors.New("disposition write failed")
			failWrite := func(op string, rows []*models.MessageExpiry) (int64, error) {
				if op != tc.name || !slices.Equal(rows, []*models.MessageExpiry{first}) {
					t.Fatalf("unexpected disposition %s for %v", op, rows)
				}
				trace = append(trace, op)
				return 0, writeError
			}
			b.releaseClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry, delay time.Duration, reason string) (int64, error) {
				if delay != 2*time.Second || reason != "discord failure" {
					t.Fatalf("release metadata = %v, %q", delay, reason)
				}
				return failWrite("release", rows)
			}
			b.markClaimedMessageExpiriesFailedFn = func(_ context.Context, rows []*models.MessageExpiry, reason string) (int64, error) {
				if reason != "discord failure" {
					t.Fatalf("permanent failure reason = %q", reason)
				}
				return failWrite("mark_failed", rows)
			}
			b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
				if slices.Equal(rows, []*models.MessageExpiry{independent}) {
					trace = append(trace, "finalize independent")
					cancel()
					return 1, nil
				}
				return failWrite("finalize", rows)
			}
			b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
				if delay != expiryWorkerMinPollDelay || claims != 1 {
					t.Fatalf("unexpected backoff %v after %d claims", delay, claims)
				}
				trace = append(trace, "backoff")
				return true
			}

			b.runExpiryWorker(ctx, "worker-a")
			want := []string{first.ChannelID, tc.name, "backoff", independent.ChannelID, "finalize independent"}
			if !slices.Equal(trace, want) {
				t.Fatalf("worker trace = %v, want %v", trace, want)
			}
		})
	}
}
