package bot

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"
)

func (b *Bot) publishCleanupTopology(scope cleanupTopologyScope, removed bool) bool {
	return b.publishCleanupTopologyReceipt(scope, removed, false, cleanupTopologyJournalEntry{}) != nil
}

func (q *cleanupTopologyInbox) publish(scope cleanupTopologyScope, removed bool) bool {
	return q.publishReceipt(scope, removed, false, cleanupTopologyJournalEntry{}) != nil
}

func requireOpenCleanupTopology(t *testing.T, b *Bot, key string) cleanupTopologyWitness {
	t.Helper()
	witness, open := b.captureCleanupTopology(key)
	if !open {
		t.Fatalf("cleanup topology is fenced for %s", key)
	}
	return witness
}

func requireCleanupTopologyHead(t *testing.T, inbox *cleanupTopologyInbox, now time.Time, scope cleanupTopologyScope, removed bool) *cleanupTopologyReceipt {
	t.Helper()
	receipt, _ := inbox.claim(now)
	if receipt == nil || receipt.scope != scope || receipt.removed != removed {
		t.Fatalf("expected topology head for %+v (removed=%t), got %+v", scope, removed, receipt)
	}
	return receipt
}

func TestCleanupTopologyRejectsOldTaskInstallAfterRejoin(t *testing.T) {
	b := newTestBot()
	defer b.Stop()
	const key = "321:400"
	scope := cleanupTopologyScope{guildID: "321"}
	witness := requireOpenCleanupTopology(t, b, key)
	sibling := requireOpenCleanupTopology(t, b, "3210:400")
	build := func(cancel context.CancelFunc) *CleanupTask {
		return &CleanupTask{ChannelID: "400", Mode: CleanupModeInactive, cancel: cancel}
	}
	if !b.publishCleanupTopology(scope, true) {
		t.Fatal("guild leave was not admitted")
	}
	if _, _, installed := b.installCleanupTaskConditionally(t.Context(), key, witness, cleanupTaskInstallIfEmpty, nil, build); installed {
		t.Fatal("old task installed while retirement pending")
	}
	if !b.cleanupTopologyMatches(sibling) {
		t.Fatal("guild fence invalidated a different guild sharing its prefix")
	}
	if !b.publishCleanupTopology(scope, false) {
		t.Fatal("guild rejoin was not admitted")
	}
	if _, open := b.captureCleanupTopology(key); open {
		t.Fatal("guild reopened before rejoin settled")
	}
	inbox := &b.cleanupTopology.inbox
	now := time.Now()
	inbox.settle(requireCleanupTopologyHead(t, inbox, now, scope, true), time.Time{})
	inbox.settle(requireCleanupTopologyHead(t, inbox, now, scope, false), time.Time{})
	if _, _, installed := b.installCleanupTaskConditionally(t.Context(), key, witness, cleanupTaskInstallIfEmpty, nil, build); installed {
		t.Fatal("old task installed after rejoin")
	}
	fresh := requireOpenCleanupTopology(t, b, key)
	if _, _, installed := b.installCleanupTaskConditionally(t.Context(), key, fresh, cleanupTaskInstallIfEmpty, nil, build); !installed {
		t.Fatal("current task did not install after rejoin")
	}
}

func TestCleanupTopologyRejectsRestoreValidatedBeforeRejoin(t *testing.T) {
	b := newTestBot()
	defer b.Stop()
	target := cleanupChannelTarget{GuildID: "321", ID: "400"}
	scope := cleanupTopologyScope{guildID: target.GuildID}
	at := time.Unix(700, 0).UTC()
	prior := models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive, Interval: 60, LastActivity: &at, ConfigGeneration: 1, PolicyRevision: 7}
	reading, release := make(chan struct{}), make(chan struct{})
	var firstRead sync.Once
	b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
		firstRead.Do(func() { close(reading) })
		select {
		case <-release:
			return &prior, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	finished := make(chan bool, 1)
	go func() {
		finished <- b.restoreInactiveCleanupRuntimeIfMissingForPolicy(t.Context(), target, prior.Interval, prior.LastActivity, prior.ConfigGeneration, prior.PolicyRevision)
	}()
	requireSignal(t, reading, "old policy validation to enter storage")
	if !b.publishCleanupTopology(scope, true) || !b.publishCleanupTopology(scope, false) {
		t.Fatal("leave or rejoin was not admitted")
	}
	inbox := &b.cleanupTopology.inbox
	now := time.Now()
	inbox.settle(requireCleanupTopologyHead(t, inbox, now, scope, true), time.Time{})
	inbox.settle(requireCleanupTopologyHead(t, inbox, now, scope, false), time.Time{})
	close(release)
	select {
	case installed := <-finished:
		if installed || b.currentCleanupTask(target.taskKey()) != nil {
			t.Fatal("restore installed a policy read from the previous topology")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stale restore did not settle")
	}
}

type cleanupTopologyHistoryRuntime struct {
	recordingDiscordRuntime
	discordGuardedCleanupMessageRuntime
	fetch func(context.Context) error
}

func (r *cleanupTopologyHistoryRuntime) channelMessagesWithDispatch(dispatch *cleanupMessageDispatch, _ string, _ int, _, _, _ string) ([]*discordMessage, error) {
	if err := dispatch.validate(); err != nil {
		return nil, err
	}
	return nil, r.fetch(dispatch.ctx)
}

func TestCleanupTopologyRetirementCancelsInstalledInactiveHistory(t *testing.T) {
	for _, phase := range []string{"validation", "history"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				target := cleanupChannelTarget{GuildID: "321", ID: "400"}
				arm := time.Now().UTC().Truncate(time.Microsecond)
				row := models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive, Interval: 60, LastActivity: &arm, ConfigGeneration: 1, PolicyRevision: 7}
				b.inactiveActivity = newInactiveActivityFence(2, 2)
				if !b.inactiveActivity.register(target.GuildID, target.ID) {
					t.Fatal("could not register inactive cleanup policy")
				}
				b.inactiveActivity.finishRegistration()
				validation := make(chan struct{})
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				var reads atomic.Int32
				b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
					if call := reads.Add(1); call == 2 && phase == "validation" {
						close(validation)
						<-release // The old DB result outlives its canceled task.
					}
					return &row, nil
				}
				history := make(chan struct{}, 1)
				historyCanceled := make(chan error, 1)
				b.fetchChannelMessagesPageFn = nil
				b.runtime = &cleanupTopologyHistoryRuntime{fetch: func(ctx context.Context) error {
					history <- struct{}{}
					<-ctx.Done()
					historyCanceled <- ctx.Err()
					return ctx.Err()
				}}
				if !b.restoreInactiveCleanupRuntimeIfMissingForPolicy(t.Context(), target, row.Interval, row.LastActivity, row.ConfigGeneration, row.PolicyRevision) {
					t.Fatal("could not install persisted-arm runtime")
				}
				synctest.Wait()
				if phase == "validation" {
					select {
					case <-validation:
					default:
						t.Fatal("runtime did not enter validation")
					}
				} else {
					select {
					case <-history:
					default:
						t.Fatal("runtime did not dispatch persisted history")
					}
				}
				if !b.publishCleanupTopology(cleanupTopologyScope{guildID: target.GuildID, channelID: target.ID}, true) {
					t.Fatal("channel delete was not published")
				}
				unblock()
				synctest.Wait()
				if b.currentCleanupTask(target.taskKey()) != nil || len(history) != 0 {
					t.Fatal("old inactive runtime survived or dispatched history after publication")
				}
				if phase == "history" {
					select {
					case err := <-historyCanceled:
						if !errors.Is(err, context.Canceled) {
							t.Fatalf("history returned %v, want cancellation", err)
						}
					default:
						t.Fatal("published deletion did not cancel in-flight history before persistence")
					}
				}
			})
		})
	}
}

func TestCleanupTopologyCancelsRegistryHistoryWithoutAcknowledgingEvidence(t *testing.T) {
	for _, phase := range []string{"policy read", "history", "timer history"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				target := cleanupChannelTarget{GuildID: "321", ID: "400"}
				b.inactiveActivity = newInactiveActivityFence(2, 2)
				if !b.inactiveActivity.register(target.GuildID, target.ID) {
					t.Fatal("could not register cleanup policy")
				}
				b.inactiveActivity.finishRegistration()
				snapshot := b.inactiveActivity.snapshot(target.ID)
				arm := time.Now().UTC().Truncate(time.Microsecond)
				snapshot.overflow.humanAt = arm
				row := models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive, Interval: 60, LastActivity: &arm, ConfigGeneration: 1, PolicyRevision: 7}
				if phase == "timer history" {
					row.Option = CleanupModeTimer
					row.Interval = 600
					snapshot.exact.repair = true
				}
				b.getScopedTimerChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return &row, nil }
				b.recordCleanupPermissionDenialFn = func(context.Context, string, string, int64, int, time.Time) (*models.Channel, error) {
					t.Error("late history denial reached the policy writer")
					return nil, nil
				}
				policyRead, history := make(chan context.Context, 1), make(chan context.Context, 1)
				b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
					if phase == "policy read" {
						policyRead <- ctx
						<-ctx.Done()
					}
					return &row, nil
				}
				b.fetchChannelMessagesPageFn = nil
				b.runtime = &cleanupTopologyHistoryRuntime{fetch: func(ctx context.Context) error {
					history <- ctx
					<-ctx.Done()
					return missingPermissionsError()
				}}
				finished := make(chan struct{})
				go func() {
					defer close(finished)
					exact, overflow, _, err := b.reconcileInactiveActivity(b.backgroundContext(), snapshot)
					if exact != 0 || overflow != 0 || !errors.Is(err, context.Canceled) {
						t.Errorf("old history settled evidence: exact=%v overflow=%v err=%v", exact, overflow, err)
					}
				}()
				sibling := b.beginCleanupTopologyRecovery(t.Context(), target.GuildID+":401")
				if sibling == nil {
					t.Fatal("unrelated channel was unexpectedly fenced")
				}
				defer b.endCleanupTopologyRecovery(sibling)
				synctest.Wait()
				started := history
				if phase == "policy read" {
					started = policyRead
				}
				var oldContext context.Context
				select {
				case oldContext = <-started:
				default:
					t.Fatalf("registry recovery did not enter %s", phase)
				}
				if !b.publishCleanupTopology(cleanupTopologyScope{guildID: target.GuildID, channelID: target.ID}, true) {
					t.Fatal("channel delete was not published")
				}
				synctest.Wait()
				if oldContext.Err() != context.Canceled || sibling.ctx.Err() != nil || len(history) != 0 {
					t.Fatal("publication failed to cancel the exact recovery scope")
				}
				select {
				case <-finished:
				default:
					t.Fatal("old registry recovery did not return before any database sweep")
				}
			})
		})
	}
}

func TestCleanupTopologyAcknowledgementRequiresExactPolicyRevision(t *testing.T) {
	for _, tc := range []struct {
		name           string
		mode           string
		revision       int64
		laterAmbiguous bool
		resolved       bool
	}{
		{name: "absence alone", mode: CleanupModeInactive},
		{name: "wrong revision", mode: CleanupModeInactive, revision: 6},
		{name: "exact inactive policy", mode: CleanupModeInactive, revision: 7, resolved: true},
		{name: "exact timer policy", mode: CleanupModeTimer, revision: 7, resolved: true},
		{name: "later unproven write", mode: CleanupModeTimer, revision: 7, laterAmbiguous: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fence := newInactiveActivityFence(2, 2)
			fence.startupInventorySeeded = true
			fence.finishRegistration()
			row := models.Channel{GuildID: "g", ChannelID: "c", Enabled: true, Option: tc.mode, Interval: 60, PolicyRevision: 7}
			b := &Bot{inactiveActivity: fence, getInactiveCleanupChannelConfigFn: func(context.Context, string, string) (*models.Channel, error) {
				return nil, nil
			}}
			b.inactiveActivityRecovery.once.Do(func() { b.inactiveActivityRecovery.wake = make(chan struct{}, 1) })
			intent := fence.beginInactivePolicyIntent(row.GuildID, row.ChannelID, 0)
			if !fence.finishInactivePolicyIntent(intent, cleanupPolicyWriteFailure(intent, &database.CleanupPolicyCommitError{PolicyRevision: row.PolicyRevision}, true), true) {
				t.Fatal("could not register ambiguous policy write")
			}
			if tc.laterAmbiguous {
				later := fence.beginInactivePolicyIntent(row.GuildID, row.ChannelID, 0)
				if !fence.finishInactivePolicyIntent(later, inactiveActivityPolicyAmbiguous, true) {
					t.Fatal("could not register later unproven write")
				}
			}
			if tc.revision != 0 {
				b.acknowledgeTopologyDeletedPolicies([]database.CleanupTopologyDeletedPolicy{{GuildID: row.GuildID, ChannelID: row.ChannelID, PolicyRevision: tc.revision}})
			}
			snapshot, credit, _ := fence.claimDirty(time.Unix(700, 0).UTC())
			if credit == nil {
				t.Fatal("missing retirement recovery credit")
			}
			if handled, retryAt, err := b.classifyInactiveActivityPolicyLifetime(t.Context(), snapshot); !handled || retryAt.IsZero() != tc.resolved || err != nil {
				t.Fatalf("handled=%t retry=%v err=%v; want resolved=%t", handled, retryAt, err, tc.resolved)
			}
			if !fence.settle(credit) {
				t.Fatal("could not settle retirement recovery credit")
			}
			if got := fence.snapshot(row.ChannelID).cell == nil; got != tc.resolved {
				t.Fatalf("cell pruned = %t; want %t", got, tc.resolved)
			}
		})
	}
}

func TestCleanupTopologyInboxKeepsUniqueDeletionAcrossRetry(t *testing.T) {
	var inbox cleanupTopologyInbox
	now := time.Unix(100, 0)
	leave := cleanupTopologyScope{guildID: "321"}
	channelDelete := cleanupTopologyScope{guildID: "654", channelID: "987"}
	inbox.publish(leave, true)
	first, _ := inbox.claim(now)
	if first == nil || first.scope != leave {
		t.Fatalf("first receipt = %v, want leave for %v", first, leave)
	}
	if inbox.publish(leave, true) {
		t.Fatal("duplicate leave replaced the in-flight receipt")
	}
	if !inbox.publish(leave, false) || inbox.publish(leave, false) || !inbox.current(first) {
		t.Fatal("consecutive activations did not coalesce behind the original leave")
	}
	inbox.publish(channelDelete, true)
	deadline := now.Add(time.Minute)
	inbox.settle(first, deadline)
	second, _ := inbox.claim(now)
	if second == nil || second.scope != channelDelete {
		t.Fatalf("second receipt = %v, want independent deletion for %v", second, channelDelete)
	}
	inbox.settle(second, time.Time{})
	if receipt, wake := inbox.claim(now); receipt != nil || !wake.Equal(deadline) {
		t.Fatalf("before retry deadline: receipt=%v wake=%v, want no receipt and wake at %v", receipt, wake, deadline)
	}
	if receipt, _ := inbox.claim(deadline); receipt != first {
		t.Fatalf("receipt at retry deadline = %v, want original leave %v", receipt, first)
	}
	inbox.settle(first, time.Time{})
	if _, open := inbox.witness(leave); open {
		t.Fatal("guild reopened before the queued activation settled")
	}
	inbox.settle(requireCleanupTopologyHead(t, &inbox, deadline, leave, false), time.Time{})
	if _, open := inbox.witness(leave); !open {
		t.Fatal("guild did not reopen after the retry and activation")
	}
}

func TestCleanupTopologyRejoinWaitsForAmbiguousRetirement(t *testing.T) {
	for _, commit := range []bool{false, true} {
		name := "rolled back"
		if commit {
			name = "committed without acknowledgement"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				const guild, other, key = "321", "654", "321:400"
				var attempts, activations atomic.Int32
				var sweeps int // Only the topology worker accesses the durable fixture.
				var otherRetired atomic.Bool
				b.cleanupTopology.storeOverride = cleanupTopologyTestStore{
					read: func(scope cleanupTopologyScope) (database.CleanupTopologyVersion, bool, error) {
						if scope.guildID == guild && sweeps != 0 {
							return database.CleanupTopologyVersion{Guild: 1}, false, nil
						}
						return database.CleanupTopologyVersion{}, true, nil
					},
					retire: func(_ context.Context, scope cleanupTopologyScope, current func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
						if !current() {
							t.Error("retirement is not the current scoped head")
							return false, nil, nil
						}
						if scope.guildID == other {
							otherRetired.Store(true)
							return true, nil, nil
						}
						if attempts.Add(1) == 1 {
							if commit {
								sweeps++
							}
							return false, nil, errors.New("retirement commit outcome unknown")
						}
						if sweeps != 0 {
							return false, nil, nil // Retry finds an existing durable tombstone.
						}
						sweeps++
						return true, nil, nil
					},
					activate: func(guildID string) {
						activations.Add(1)
						if guildID != guild || attempts.Load() != 2 || sweeps != 1 {
							t.Errorf("activation did not wait for verification: guild=%s attempts=%d sweeps=%d", guildID, attempts.Load(), sweeps)
						}
					},
				}
				b.observeCleanupTopology(guild, "", true)
				synctest.Wait()
				if count := attempts.Load(); count != 1 {
					t.Fatalf("retirement attempts before rejoin = %d, want 1", count)
				}
				b.observeCleanupTopology(guild, "", false)
				b.observeCleanupTopology(other, "", true)
				synctest.Wait()
				if _, open := b.captureCleanupTopology(key); open || activations.Load() != 0 || attempts.Load() != 1 || !otherRetired.Load() {
					t.Fatalf("while backing off: open=%t activations=%d attempts=%d independent retirement=%t", open, activations.Load(), attempts.Load(), otherRetired.Load())
				}
				time.Sleep(maxTimerRetryDelay)
				synctest.Wait()
				if _, open := b.captureCleanupTopology(key); !open || activations.Load() != 1 {
					t.Fatalf("after retirement retry: open=%t activations=%d", open, activations.Load())
				}
			})
		})
	}
}

func TestCleanupTopologyInboxDoesNotReopenWithLaterLeavePending(t *testing.T) {
	var inbox cleanupTopologyInbox
	scope := cleanupTopologyScope{guildID: "321"}
	child := cleanupTopologyScope{guildID: "321", channelID: "654"}
	deletedChild := cleanupTopologyScope{guildID: "321", channelID: "987"}
	now := time.Unix(100, 0)
	if !inbox.publish(scope, true) || !inbox.publish(scope, false) || !inbox.publish(scope, true) || inbox.publish(scope, true) {
		t.Fatal("inbox coalesced nonconsecutive leaves or queued a consecutive duplicate")
	}
	original := requireCleanupTopologyHead(t, &inbox, now, scope, true)
	inbox.settle(original, time.Time{})
	active := requireCleanupTopologyHead(t, &inbox, now, scope, false)
	if inbox.current(original) || !inbox.current(active) {
		t.Fatal("current predicate did not advance to the exact scoped head")
	}
	inbox.settle(original, now.Add(time.Minute)) // An old settlement cannot replace the new head.
	if inbox.settle(active, time.Time{}) {
		t.Fatal("activation signaled reopen with a later leave published")
	}
	if _, open := inbox.witness(child); open {
		t.Fatal("intermediate activation briefly reopened a guild channel")
	}
	latest := requireCleanupTopologyHead(t, &inbox, now, scope, true)
	if latest == original {
		t.Fatal("last leave did not get a distinct receipt")
	}
	inbox.settle(latest, time.Time{})
	if _, open := inbox.witness(child); open {
		t.Fatal("settling the last leave reopened a guild channel")
	}
	inbox.publish(deletedChild, true)
	inbox.settle(requireCleanupTopologyHead(t, &inbox, now, deletedChild, true), time.Time{})
	inbox.publish(scope, false)
	inbox.settle(requireCleanupTopologyHead(t, &inbox, now, scope, false), time.Time{})
	if _, open := inbox.witness(child); !open {
		t.Fatal("activation after the final leave did not reopen the guild")
	}
	if _, open := inbox.witness(deletedChild); open {
		t.Fatal("guild activation cleared a separate permanent channel deletion")
	}
	if receipt, wake := inbox.claim(now.Add(time.Minute)); receipt != nil || !wake.IsZero() {
		t.Fatalf("stale settlement requeued work: receipt=%+v wake=%v", receipt, wake)
	}
}
