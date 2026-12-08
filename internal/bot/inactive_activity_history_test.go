package bot

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/models"
)

func TestInactiveHistoryProducersRefuseStaleScopeUnderGatewaySaturation(t *testing.T) {
	for _, producer := range []string{"armed runtime", "disarmed startup"} {
		for _, change := range []struct {
			name   string
			mutate func(*models.Channel)
		}{
			{name: "revision", mutate: func(row *models.Channel) { row.PolicyRevision++ }},
			{name: "generation", mutate: func(row *models.Channel) { row.ConfigGeneration++ }},
			{name: "interval", mutate: func(row *models.Channel) { row.Interval++ }},
		} {
			t.Run(producer+"/"+change.name, func(t *testing.T) {
				target, observed := inactiveActivityPersistenceFixture()
				at := observed.LastActivity.Add(time.Minute)
				observed.ConfigGeneration = 3
				if producer == "disarmed startup" {
					observed.LastActivity = nil
				}
				live := observed
				lifecycle := t.Context()
				ctx, cancel := context.WithCancel(lifecycle)
				defer cancel()
				fence := newInactiveActivityFence(1, 1)
				fence.register(target.GuildID, target.ID)
				fence.finishRegistration()
				before := fence.snapshot(target.ID)
				other := fence.admit(target.GuildID, "another-channel", at, true)
				if other == nil {
					t.Fatal("failed to occupy the gateway budget")
				}
				defer fence.settle(other)
				b := &Bot{inactiveActivity: fence, lifecycleCtx: lifecycle}
				b.inactiveActivityRecovery.once.Do(func() { b.inactiveActivityRecovery.wake = make(chan struct{}, 1) })
				b.cleanupWaitFn = func(context.Context, time.Duration) bool {
					t.Fatal("obsolete history retried or attempted an advance against the replacement")
					return false
				}
				b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
					t.Fatal("fenced history reached the legacy refresh")
					return nil
				}
				fetches, classifications := 0, 0
				b.getInactiveCleanupChannelConfigFn = func(readCtx context.Context, guildID, channelID string) (*models.Channel, error) {
					if guildID != target.GuildID || channelID != target.ID {
						t.Fatalf("policy read escaped exact target: %s/%s", guildID, channelID)
					}
					if fetches == 0 {
						if readCtx != ctx {
							t.Fatal("history was not authorized with the producer context")
						}
					} else {
						classifications++
						after := fence.snapshot(target.ID)
						if readCtx != lifecycle || after.clean() || after.pending != 1 || fence.recheck(before) {
							t.Fatalf("evidence was not published before lifecycle policy read: %+v", after)
						}
						if fence.beginFinalization(before, observed) != nil {
							t.Fatal("a destructive authorization survived the history publication")
						}
					}
					return &live, nil
				}
				b.fetchChannelMessagesPageTargetFn = func(got cleanupChannelTarget, beforeID string) ([]*discordMessage, error) {
					fetches++
					if got.GuildID != target.GuildID || got.ID != target.ID || beforeID != "" || !fence.recheck(before) || !fence.snapshot(target.ID).clean() {
						t.Fatal("history REST was self-fenced or queried a different scope")
					}
					change.mutate(&live)
					cancel() // The observed evidence still has to be classified.
					return []*discordMessage{{ID: snowflakeID(at), Author: &discordUser{ID: "human"}}}, nil
				}

				if producer == "armed runtime" {
					task := newInactiveCleanupTaskFromConfig(target.ID, &observed, nil)
					b.cleanupTasks = map[string]*CleanupTask{target.taskKey(): task}
					run := inactiveCleanupRun{channel: target, taskKey: target.taskKey(), task: task, policyRevision: observed.PolicyRevision}
					failures := 0
					if b.persistedActivityIsStillNewest(ctx, run, &failures) != nil {
						t.Fatal("old runtime proceeded to arm a purge")
					}
				} else {
					b.armSuspendedInactiveCleanupFromMissedActivitySnapshot(ctx, target.GuildID, target.ID, newInactiveStartupRestoreSnapshot(&observed))
					if b.currentCleanupTask(target.taskKey()) != nil {
						t.Fatal("disarmed startup installed a runtime for replacement policy")
					}
				}
				if fetches != 1 || classifications != 1 || !fence.snapshot(target.ID).clean() {
					t.Fatalf("obsolete history did not settle: fetches=%d classifications=%d witness=%+v", fetches, classifications, fence.snapshot(target.ID))
				}
				if !fence.unregister(target.GuildID, target.ID) {
					t.Fatal("settled history retained its slot or pin")
				}
			})
		}
	}
}

func TestInactiveHistoryRetainsCompletedClearForItsExactArm(t *testing.T) {
	for _, tc := range []struct {
		name            string
		clearBeforeScan bool
		replace         bool
	}{
		{name: "clear reserved after GET authorization"},
		{name: "clear already reserved at scan start", clearBeforeScan: true},
		{name: "replacement clearing when positive result arrives", replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			target, observed := inactiveActivityPersistenceFixture()
			observed.ConfigGeneration = 3
			at := observed.LastActivity.Truncate(time.Millisecond).Add(time.Second)
			fence := newInactiveActivityFence(1, 1)
			fence.register(target.GuildID, target.ID)
			fence.finishRegistration()
			before := fence.snapshot(target.ID)
			var token *inactiveActivityFinalization
			if tc.clearBeforeScan {
				token = fence.beginFinalization(before, observed)
				if token == nil {
					t.Fatal("failed to reserve clear before scan")
				}
			}
			history := fence.beginInactiveActivityHistory(target, observed)
			if history == nil {
				t.Fatal("failed to start history scan")
			}
			defer fence.finishInactiveActivityHistory(history)

			fetching, respond := make(chan struct{}), make(chan struct{})
			b := &Bot{fetchChannelMessagesPageTargetFn: func(got cleanupChannelTarget, beforeID string) ([]*discordMessage, error) {
				if got != target || beforeID != "" {
					return nil, errors.New("history queried a different scope")
				}
				close(fetching)
				select {
				case <-respond:
					return []*discordMessage{{ID: snowflakeID(at), Author: &discordUser{ID: "human"}}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}}
			type scanResult struct {
				at  *time.Time
				err error
			}
			result := make(chan scanResult, 1)
			go func() {
				dispatch := &cleanupMessageDispatch{ctx: ctx, checkPolicy: func() (bool, error) { return true, nil }}
				missed, err := b.newestHumanActivityInChannel(ctx, target, observed.LastActivity, dispatch, nil)
				result <- scanResult{missed, err}
			}()
			select {
			case <-fetching:
			case got := <-result:
				t.Fatalf("scan returned before the paused GET: %+v", got)
			}
			if !tc.clearBeforeScan {
				token = fence.beginFinalization(before, observed)
				if token == nil {
					t.Fatal("unpublished scan blocked clear authorization")
				}
			}

			live := observed
			live.LastActivity = nil
			if !fence.completeFinalization(token, true, nil) {
				t.Fatal("failed to confirm clear completion before responding to GET")
			}
			if tc.replace {
				live.PolicyRevision++
				live.LastActivity = observed.LastActivity
				successor := fence.beginFinalization(fence.snapshot(target.ID), live)
				if successor == nil {
					t.Fatal("failed to reserve the successor's clear")
				}
				defer fence.completeFinalization(successor, false, nil)
			}
			close(respond)
			got := <-result
			if got.err != nil || got.at == nil || !got.at.Equal(at) {
				t.Fatalf("expected positive history after clear, got %+v", got)
			}
			crossed := fence.publishInactiveActivityHistory(history)
			if crossed != token {
				t.Fatal("positive history lost its completed token or used the successor's token")
			}

			writes := 0
			disposition, updated, err := persistInactiveActivity(ctx, target, *got.at, crossed, &observed,
				func(context.Context, string, string) (*models.Channel, error) { return &live, nil },
				func(_ context.Context, expected models.Channel, receipt time.Time, protect bool) (*models.Channel, error) {
					writes++
					if tc.replace || !sameInactiveActivityArm(expected, live) || expected.LastActivity != nil || !receipt.Equal(at) || protect {
						t.Fatalf("unexpected rearm: expected=%+v receipt=%v protect=%t", expected, receipt, protect)
					}
					expected.ConfigGeneration++
					expected.LastActivity = &receipt
					return &expected, nil
				},
			)
			if tc.replace {
				if err != nil || disposition != inactiveActivityPersistenceIneligible || updated != nil || writes != 0 {
					t.Fatalf("old history reached replacement: disposition=%v row=%+v err=%v writes=%d", disposition, updated, err, writes)
				}
			} else if err != nil || disposition != inactiveActivityPersistenceAdvanced || updated == nil ||
				updated.ConfigGeneration != observed.ConfigGeneration+1 || updated.PolicyRevision != observed.PolicyRevision ||
				!timestampsEqual(updated.LastActivity, &at) || writes != 1 {
				t.Fatalf("old history did not rearm its cleared policy: disposition=%v row=%+v err=%v writes=%d", disposition, updated, err, writes)
			}
		})
	}
}

func TestInactiveHistoryWaitsForFinalizationAndRetainsUnclassifiedEvidence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target, observed := inactiveActivityPersistenceFixture()
		observed.ConfigGeneration = 3
		live := observed
		at := observed.LastActivity.Add(time.Second)
		fence := newInactiveActivityFence(1, 1)
		fence.register(target.GuildID, target.ID)
		fence.finishRegistration()
		token := fence.beginFinalization(fence.snapshot(target.ID), observed)
		if token == nil {
			t.Fatal("failed to acquire the clear token")
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		b := &Bot{inactiveActivity: fence, lifecycleCtx: ctx}
		b.inactiveActivityRecovery.once.Do(func() { b.inactiveActivityRecovery.wake = make(chan struct{}, 1) })
		retry := make(chan struct{})
		fetches, classifications := 0, 0
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			fetches++
			return []*discordMessage{{ID: snowflakeID(at), Author: &discordUser{ID: "human"}}}, nil
		}
		b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
			classifications++
			if classifications == 1 {
				return nil, errors.New("temporarily unavailable policy read after clear")
			}
			return &live, nil
		}
		b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
			select {
			case <-retry:
				return true
			case <-ctx.Done():
				return false
			}
		}
		finished := make(chan error, 1)
		go func() {
			verified, err := b.verifyInactiveActivityHistory(ctx, target, observed, func(*models.Channel) (bool, error) { return true, nil })
			if verified {
				t.Error("positive result allowed the old purge to proceed")
			}
			finished <- err
		}()
		synctest.Wait()
		if fetches != 1 || classifications != 0 || fence.snapshot(target.ID).pending != 1 {
			t.Fatal("positive history was not fenced while waiting for the active clear")
		}
		if !fence.completeFinalization(token, false, errors.New("clear outcome unknown")) {
			t.Fatal("could not complete clear while history was waiting")
		}
		synctest.Wait()
		if classifications != 1 || fence.snapshot(target.ID).pending != 1 || fence.beginInactiveActivityHistory(target, observed) != nil {
			t.Fatal("unclassified evidence did not retain its witness and producer slot")
		}
		live.PolicyRevision++
		retry <- struct{}{}
		if err := <-finished; err != nil || fetches != 1 || classifications != 2 || !fence.snapshot(target.ID).clean() {
			t.Fatalf("reclassification did not retire obsolete history: fetches=%d classifications=%d err=%v", fetches, classifications, err)
		}
	})
}
