package bot

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/models"
)

func TestInactiveActivityRetirementDrainsPinnedLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		f := newInactiveActivityFence(1, 1)
		b.inactiveActivity = f
		f.register("g", "target")
		f.finishRegistration()
		_, pin := f.pin("target")
		defer f.unpin(pin)
		row := models.Channel{GuildID: "g", ChannelID: "target", PolicyRevision: 12}
		b.removeInactivePolicyIfCurrentFn = func(_ context.Context, got models.Channel) (bool, error) {
			if got.PolicyRevision != row.PolicyRevision {
				t.Errorf("retirement used revision %d", got.PolicyRevision)
			}
			return true, nil
		}
		b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return nil, nil }
		if ok, err := b.retireInactivePolicyWithLifetime(t.Context(), row); !ok || err != nil {
			t.Fatalf("retirement = %t, %v", ok, err)
		}
		synctest.Wait()
		if s := f.snapshot("target"); s.cell == nil || s.retired == nil || s.clean() || s.pending != 0 {
			t.Fatalf("confirmed retirement was lost or discarded a pin: %+v", s)
		}
		f.unpin(pin)
		time.Sleep(computeTimerRetryDelay(0))
		synctest.Wait()
		if s := f.snapshot("target"); s.cell != nil {
			t.Fatalf("the drained retired lifetime was not reclaimed: %+v", s)
		}
	})
}

func TestInactiveActivityRetirementSurvivesConcurrentUnchangedSetup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(1, 1)
		b.inactiveActivity = fence
		fence.register("g", "target")
		fence.finishRegistration()
		row := models.Channel{GuildID: "g", ChannelID: "target", PolicyRevision: 3}
		var intent *inactiveActivityPolicyIntent
		b.removeInactivePolicyIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
			intent = fence.beginInactivePolicyIntent("g", "target", 0)
			return true, nil
		}
		b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return nil, nil }
		if ok, err := b.retireInactivePolicyWithLifetime(t.Context(), row); !ok || err != nil || intent == nil {
			t.Fatalf("retirement = %t, %v; concurrent intent %p", ok, err, intent)
		}
		synctest.Wait()
		if s := fence.snapshot("target"); !s.policyTransition || s.retired == nil {
			t.Fatal("the active setup erased the confirmed retirement")
		}
		b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyUnchanged, true)
		synctest.Wait()
		if fence.snapshot("target").cell != nil {
			t.Fatal("an unchanged setup left the retired cell registered")
		}
	})
}

func TestInactiveActivityRetirementSurvivesSetupAcknowledgementOrdering(t *testing.T) {
	for _, mode := range []string{"setup-first", "delete-first", "lost-acknowledgement", "later-unknown-write"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				f := newInactiveActivityFence(1, 1)
				b.inactiveActivity = f
				if mode != "later-unknown-write" {
					f.finishRegistration()
				}
				row := models.Channel{GuildID: "g", ChannelID: "target", PolicyRevision: 12}
				intent := f.beginInactivePolicyIntent(row.GuildID, row.ChannelID, 0)
				if intent == nil {
					t.Fatal("setup intent was refused")
				}
				intent.commitRevision = row.PolicyRevision
				intentCell := intent.cell
				b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return nil, nil }
				b.removeInactivePolicyIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
					if mode == "setup-first" {
						b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyCommitted, true)
					}
					return true, nil
				}
				if ok, err := b.retireInactivePolicyWithLifetime(t.Context(), row); !ok || err != nil {
					t.Fatalf("exact delete = %t, %v", ok, err)
				}
				switch mode {
				case "delete-first":
					b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyCommitted, true)
				case "lost-acknowledgement", "later-unknown-write":
					b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyAmbiguous, false)
					if mode == "later-unknown-write" {
						// Stage both writes before recovery can retire the old cell.
						later := f.beginInactivePolicyIntent(row.GuildID, row.ChannelID, 0)
						if later == nil || later.cell != intentCell {
							t.Fatal("later setup did not reuse the cell with the retirement receipt")
						}
						b.finishCleanupPolicyIntent(later, inactiveActivityPolicyAmbiguous, false)
						f.finishRegistration()
						b.signalInactiveActivityRecovery()
					}
				}
				synctest.Wait()
				witness := f.snapshot(row.ChannelID)
				if mode == "later-unknown-write" {
					if witness.cell != intentCell || witness.retired == nil || !witness.retired.acknowledged || witness.retired.revision != row.PolicyRevision || !witness.policyTransition {
						t.Fatalf("the old receipt covered a later unproven write: %+v", witness)
					}
					f.mu.Lock()
					uncertainty, retryAt := intentCell.policyUncertain, intentCell.retryDirtyAt
					f.mu.Unlock()
					if uncertainty == nil || !uncertainty.matchesReceipt(row.PolicyRevision) || !uncertainty.afterReceipt.unconditional || retryAt.IsZero() {
						t.Fatalf("recovery must defer the later unproven write: uncertainty=%+v retry=%v", uncertainty, retryAt)
					}
				} else if witness.cell != nil {
					t.Fatalf("the exact delete did not settle its own policy: %+v", witness)
				}
			})
		})
	}
}

func TestInactiveActivityRetirementCannotUnlinkSuccessorOrUnconfirmedDelete(t *testing.T) {
	for _, mode := range []string{"successor", "miss", "indeterminate"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				f := newInactiveActivityFence(1, 1)
				b.inactiveActivity = f
				f.register("g", "target")
				f.finishRegistration()
				row := models.Channel{GuildID: "g", ChannelID: "target", PolicyRevision: 3}
				b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
					successor := row
					successor.PolicyRevision++
					return &successor, nil
				}
				var expectedError error
				if mode == "indeterminate" {
					expectedError = errors.New("delete acknowledgement lost")
				}
				b.removeInactivePolicyIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
					if mode == "successor" {
						intent := f.beginInactivePolicyIntent("g", "target", 0)
						if !f.finishInactivePolicyIntent(intent, inactiveActivityPolicyCommitted, true) {
							t.Fatal("successor setup did not settle")
						}
					}
					return mode == "successor", expectedError
				}
				if ok, err := b.retireInactivePolicyWithLifetime(t.Context(), row); ok != (mode == "successor") || !errors.Is(err, expectedError) {
					t.Fatalf("retirement = %t, %v", ok, err)
				}
				synctest.Wait()
				if s := f.snapshot("target"); !s.clean() || s.retired != nil {
					t.Fatalf("unconfirmed or superseded retirement affected registration: %+v", s)
				}
			})
		})
	}
}
