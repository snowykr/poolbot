package bot

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/models"
)

func TestInactiveStartupRestoreCancelsSupersededPromotionRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		target := cleanupChannelTarget{GuildID: "g", ID: "target"}
		first := models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive,
			Interval: 60, ConfigGeneration: 1, PolicyRevision: 1}
		second, third := first, first
		second.Interval, second.ConfigGeneration, second.PolicyRevision = 120, 2, 2
		third.Interval, third.ConfigGeneration, third.PolicyRevision = 180, 3, 3
		entered := make(chan struct{})
		canceled := make(chan error, 1)
		var reads atomic.Int32
		b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
			if reads.Add(1) == 1 {
				close(entered)
				<-ctx.Done()
				canceled <- ctx.Err()
				return nil, ctx.Err()
			}
			return &third, nil
		}
		launched := make(chan int, 2)
		b.launchInactiveStartupRestoreFn = func(_, _ string, interval int, _ *time.Time) { launched <- interval }
		key := target.taskKey()
		attempt := b.tryBeginInactiveStartupRestore(key, newInactiveStartupRestoreSnapshot(&first))
		if attempt == nil || b.tryBeginInactiveStartupRestore(key, newInactiveStartupRestoreSnapshot(&second)) != nil {
			t.Fatal("failed to stage first and pending restore snapshots")
		}
		go b.completeInactiveStartupRestore(attempt)
		<-entered
		b.launchInactiveStartupRestoreSnapshot(target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&third))
		synctest.Wait()
		select {
		case err := <-canceled:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("promoted probe returned %v", err)
			}
		default:
			t.Fatal("newer snapshot did not cancel the promoted policy read")
		}
		if len(launched) != 1 || <-launched != third.Interval {
			t.Fatal("newest snapshot did not launch promptly and exclusively")
		}
	})
}

func TestInactiveStartupTopologyPublicationCancelsExactRestore(t *testing.T) {
	for _, queueNewer := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending snapshot=%t", queueNewer), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				target := cleanupChannelTarget{GuildID: "g", ID: "c"}
				key := target.taskKey()
				scope := cleanupTopologyScope{guildID: target.GuildID}
				arm := normalizeTimestamp(time.Now())
				row := models.Channel{
					GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive,
					Interval: 300, LastActivity: &arm, ConfigGeneration: 7, PolicyRevision: 11,
				}
				newer := row // A different policy with the same generation and arm.
				newer.PolicyRevision++
				var live atomic.Pointer[models.Channel]
				live.Store(&row)
				store := cleanupTopologyTestStore{
					retire: func(_ context.Context, _ cleanupTopologyScope, current func() bool) (bool, []database.CleanupTopologyDeletedPolicy, error) {
						if !current() {
							t.Fatal("retirement receipt is not the current scoped head")
						}
						live.Store(nil)
						return true, nil, nil
					},
					activate: func(string) {},
				}
				b.removeInactivePolicyIfCurrentFn = func(context.Context, models.Channel) (bool, error) {
					t.Error("startup lookup unexpectedly handed off terminal work")
					return false, nil
				}
				b.getCachedChannelFn = func(string) (*discordChannel, error) { return nil, nil }
				var installed atomic.Pointer[CleanupTask]
				b.afterConditionalCleanupTaskSetFn = func(_ string, task *CleanupTask) {
					if !installed.CompareAndSwap(nil, task) {
						t.Error("startup installed more than one runtime")
					}
				}
				runtimeCtx := make(chan context.Context, 1)
				var reads atomic.Int32
				b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
					reads.Add(1)
					if installed.Load() != nil {
						select {
						case runtimeCtx <- ctx:
						case <-ctx.Done():
						}
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return live.Load(), nil
				}
				lookups := make(chan context.Context, 2)
				canceled := make(chan error, 1)
				oldReturn, newReturn := make(chan struct{}), make(chan struct{})
				var calls atomic.Int32
				b.runtime = &inactiveBootstrapChannelRuntime{lookup: func(ctx context.Context, id string) (*discordChannel, error) {
					if id != target.ID {
						t.Errorf("unexpected channel lookup: %s", id)
					}
					lookups <- ctx
					switch calls.Add(1) {
					case 1:
						<-ctx.Done()
						canceled <- ctx.Err()
						select {
						case <-oldReturn:
						case <-b.backgroundContext().Done():
						}
					case 2:
						select {
						case <-newReturn:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					default:
						t.Error("unexpected extra startup channel lookup")
					}
					return target.discordChannel(), nil
				}}
				b.launchInactiveStartupRestoreSnapshot(target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&row))
				synctest.Wait()
				var oldCtx context.Context
				select {
				case oldCtx = <-lookups:
				default:
					t.Fatal("startup did not dispatch the contextual lookup")
				}
				if queueNewer {
					b.launchInactiveStartupRestoreSnapshot(target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&newer))
				}
				if !b.publishCleanupTopology(scope, true) {
					t.Fatal("removal was not published")
				}
				synctest.Wait()
				select {
				case err := <-canceled:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("old lookup returned %v, want cancellation", err)
					}
				default:
					t.Fatal("removal did not cancel the in-flight lookup while storage was unchanged")
				}
				b.launchInactiveStartupRestoreSnapshot(target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&row))
				synctest.Wait()
				if calls.Load() != 1 || installed.Load() != nil {
					t.Fatal("closed topology admitted a lookup or installed a runtime")
				}

				inbox := &b.cleanupTopology.inbox
				apply := func(receipt *cleanupTopologyReceipt) {
					if err := b.applyCleanupTopology(t.Context(), &b.cleanupTopology, store, receipt); err != nil {
						t.Fatal(err)
					}
				}
				leave := requireCleanupTopologyHead(t, inbox, time.Now(), scope, true)
				apply(leave)
				b.settleCleanupTopologyReceipt(leave, time.Time{})
				if !b.publishCleanupTopology(scope, false) {
					t.Fatal("rejoin was not published")
				}
				readsBeforeRejoin := reads.Load()
				rejoin := requireCleanupTopologyHead(t, inbox, time.Now(), scope, false)
				apply(rejoin)
				b.settleCleanupTopologyReceipt(rejoin, time.Time{})
				synctest.Wait()
				if calls.Load() != 1 || installed.Load() != nil || reads.Load() != readsBeforeRejoin {
					t.Fatal("rejoin replayed an old attempt or pending snapshot")
				}
				newer.PolicyRevision++ // The post-rejoin setup creates a new lifetime.
				live.Store(&newer)
				b.launchInactiveStartupRestoreSnapshot(target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&newer))
				synctest.Wait()
				var nextCtx context.Context
				select {
				case nextCtx = <-lookups:
					if nextCtx == oldCtx || nextCtx.Err() != nil {
						t.Fatal("rejoin reused the old attempt context")
					}
				default:
					t.Fatal("fresh post-rejoin snapshot did not start")
				}
				close(oldReturn)
				synctest.Wait()
				if nextCtx.Err() != nil || installed.Load() != nil {
					t.Fatal("late old completion retired the successor or installed an old runtime")
				}
				close(newReturn)
				synctest.Wait()
				select {
				case ctx := <-runtimeCtx:
					if nextCtx.Err() == nil || ctx.Err() != nil {
						t.Fatal("normal restore completion did not end validation independently of runtime")
					}
				default:
					t.Fatal("restored runtime did not start its own config lookup")
				}
				if task := b.currentCleanupTask(key); task == nil || task.policyRevision != live.Load().PolicyRevision {
					t.Fatalf("restored runtime does not own the current policy: %+v", task)
				}
			})
		})
	}
}

func TestInactiveStartupCancellationRejectsFinalInstall(t *testing.T) {
	for _, name := range []string{"missing owner", "stale owner"} {
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			defer b.Stop()
			target := cleanupChannelTarget{GuildID: "g", ID: "c"}
			key := target.taskKey()
			arm := normalizeTimestamp(time.Now())
			row := models.Channel{
				GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: CleanupModeInactive,
				Interval: 300, LastActivity: &arm, ConfigGeneration: 7, PolicyRevision: 11,
			}
			var original *CleanupTask
			var displaced atomic.Bool
			if name == "stale owner" {
				prior := row
				prior.ConfigGeneration--
				original = newInactiveCleanupTaskFromConfig(target.ID, &prior, func() { displaced.Store(true) })
				b.cleanupTasks[key] = original
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) { return target.discordChannel(), nil }
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return &row, nil }
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			attempted := false
			b.afterConditionalCleanupTaskSetFn = func(string, *CleanupTask) {
				attempted = true
				cancel()
			}
			b.runInactiveStartupRestoreSnapshot(ctx, target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&row))
			if !attempted || displaced.Load() || b.currentCleanupTask(key) != original {
				t.Fatal("cancellation during the final install left the wrong runtime owner")
			}
		})
	}
}

func TestInactiveStartupTerminalRetirementKeepsAuthorizedSnapshot(t *testing.T) {
	for _, source := range []struct {
		name  string
		armed bool
		fence bool
	}{
		{name: "armed lookup", armed: true, fence: true},
		{name: "suspended history", fence: true},
		{name: "armed lookup without fence", armed: true},
	} {
		for _, scenario := range []string{"exact row", "same-shaped replacement", "superseded restore", "SQL error", "missing access", "untyped failure"} {
			t.Run(source.name+"/"+scenario, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := newTestBot()
					defer b.Stop()
					b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
					if source.fence {
						b.inactiveActivity = newInactiveActivityFence(2, 1)
					}
					fence := b.inactiveActivity

					arm := time.Now().UTC().Add(-time.Minute)
					row := models.Channel{
						ID:               101,
						GuildID:          "guild-1",
						ChannelID:        "inactive-1",
						Option:           CleanupModeInactive,
						Enabled:          true,
						Interval:         300,
						ConfigGeneration: 7,
						PolicyRevision:   11,
						DeniedAttempts:   1,
					}
					if source.armed {
						row.LastActivity = &arm
					} else {
						row.DeniedRetryAt = &arm
					}
					held := row
					held.ChannelID = "held"
					held.PermissionSuspendedAt = &arm
					replacement := row
					replacement.PolicyRevision++
					live := copyInactiveRetirementPolicy(row)
					var current atomic.Pointer[models.Channel]
					current.Store(&live)
					b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
						return []*models.Channel{&row, &held}, nil
					}
					b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guildID, channelID string) (*models.Channel, error) {
						if guildID != row.GuildID || channelID != row.ChannelID {
							t.Errorf("unexpected config read for %s:%s", guildID, channelID)
						}
						return current.Load(), nil
					}
					b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
						t.Error("startup used revisionless retirement")
						return false, nil
					}
					b.removeChannelConfigFn = func(string, string) error {
						t.Error("startup used key-only retirement")
						return nil
					}

					target := cleanupChannelTarget{GuildID: row.GuildID, ID: row.ChannelID}
					releaseRequest := make(chan struct{})
					var requests atomic.Int32
					request := func(channelID string) error {
						n := requests.Add(1)
						if channelID != row.ChannelID || n != 1 {
							t.Errorf("unexpected Discord request %d for %q", n, channelID)
						}
						if fence != nil {
							if s := fence.snapshot(held.ChannelID); !s.ready || !s.registered {
								t.Error("startup dispatched a request before registering all valid policies")
							}
						}
						select {
						case <-releaseRequest:
						case <-b.backgroundContext().Done():
							return b.backgroundContext().Err()
						}
						switch scenario {
						case "missing access":
							return disgoRESTError(http.StatusNotFound, discordErrCodeMissingAccess, "Missing Access")
						case "untyped failure":
							return errors.New("unknown channel")
						case "same-shaped replacement", "superseded restore":
							current.Store(&replacement)
							if scenario == "superseded restore" {
								b.endInactiveStartupRestoreIfConfigMovedOn(target.taskKey(), row.GuildID, row.ChannelID)
							}
						}
						return disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")
					}
					b.getCachedChannelFn = func(string) (*discordChannel, error) { return nil, nil }
					b.getChannelFn = func(channelID string) (*discordChannel, error) {
						if !source.armed {
							t.Error("suspended restore looked up the channel instead of reading history")
						}
						return nil, request(channelID)
					}
					b.fetchChannelMessagesPageFn = func(channelID, _ string) ([]*discordMessage, error) {
						if source.armed {
							t.Error("armed restore fetched history after a terminal lookup")
						}
						return nil, request(channelID)
					}

					var writes, denials, waits atomic.Int32
					b.removeInactivePolicyIfCurrentFn = func(ctx context.Context, expected models.Channel) (bool, error) {
						n := writes.Add(1)
						if ctx.Err() != nil || !reflect.DeepEqual(expected, row) {
							t.Errorf("retirement write %d used a canceled context or a different row: %+v", n, expected)
						}
						if scenario == "SQL error" && n == 1 {
							return false, errors.New("retirement acknowledgement lost")
						}
						if live := current.Load(); live != nil && reflect.DeepEqual(*live, expected) && current.CompareAndSwap(live, nil) {
							return true, nil
						}
						return false, nil
					}
					b.recordCleanupPermissionDenialFn = func(_ context.Context, _, _ string, revision int64, attempts int, _ time.Time) (*models.Channel, error) {
						denials.Add(1)
						if revision != row.PolicyRevision || attempts != row.DeniedAttempts {
							t.Errorf("permission failure was not recorded against the observed policy: revision=%d attempts=%d", revision, attempts)
						}
						return &held, nil
					}
					b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
						waits.Add(1)
						if scenario == "SQL error" && fence == nil {
							time.Sleep(delay)
							return ctx.Err() == nil
						}
						return false
					}

					for range 2 {
						loaded := make(chan error, 1)
						go func() { loaded <- b.loadPersistentData() }()
						synctest.Wait()
						select {
						case err := <-loaded:
							if err != nil {
								t.Fatal(err)
							}
						default:
							t.Fatal("startup waited for an outstanding Discord request")
						}
						if requests.Load() != 1 {
							t.Fatalf("expected one tracked restore while loading, got %d requests", requests.Load())
						}
					}
					close(releaseRequest)
					synctest.Wait()

					var wantWrites, wantDenials, wantWaits int32 = 1, 0, 0
					var wantCurrent *models.Channel
					switch scenario {
					case "SQL error":
						if writes.Load() != 1 || current.Load() == nil || fence != nil && fence.snapshot(row.ChannelID).recoveryBlock == nil {
							t.Fatal("ambiguous retirement was not retained for retry")
						}
						if fence == nil {
							wantWaits = 1
						}
						// A newly admitted restore must not replay the terminal
						// request while its exact SQL outcome is being retried.
						b.launchInactiveStartupRestoreSnapshot(row.GuildID, row.ChannelID, newInactiveStartupRestoreSnapshot(&row))
						synctest.Wait()
						if requests.Load() != 1 || writes.Load() != 1 {
							t.Fatalf("duplicate restore repeated terminal work: requests=%d writes=%d", requests.Load(), writes.Load())
						}
						time.Sleep(computeTimerRetryDelay(0))
						synctest.Wait()
						wantWrites = 2
					case "same-shaped replacement":
						wantCurrent = &replacement
					case "superseded restore":
						wantCurrent, wantWrites = &replacement, 0
					case "missing access":
						wantCurrent, wantWrites, wantDenials = &row, 0, 1
					case "untyped failure":
						wantCurrent, wantWrites, wantWaits = &row, 0, 1
					}
					if requests.Load() != 1 || writes.Load() != wantWrites || denials.Load() != wantDenials || waits.Load() != wantWaits || !reflect.DeepEqual(current.Load(), wantCurrent) {
						t.Fatalf("requests=%d writes=%d denials=%d waits=%d live=%+v, want 1/%d/%d/%d/%+v", requests.Load(), writes.Load(), denials.Load(), waits.Load(), current.Load(), wantWrites, wantDenials, wantWaits, wantCurrent)
					}
					if b.currentCleanupTask(target.taskKey()) != nil {
						t.Fatal("failed startup request installed a cleanup runtime")
					}
				})
			})
		}
	}
}
