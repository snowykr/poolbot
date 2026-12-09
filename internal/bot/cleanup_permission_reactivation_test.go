package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"

	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"
)

func suspendedCleanupCommandConfig(mode string) *models.Channel {
	heldAt := time.Date(2026, time.November, 25, 10, 30, 0, 0, time.UTC)
	return &models.Channel{
		GuildID: targetChannelTestGuildID, ChannelID: targetChannelTestTargetChannelID,
		Enabled: true, Option: mode, Interval: 300, PolicyRevision: 19, ConfigGeneration: 7,
		LastActivity: &heldAt, PermissionSuspendedAt: &heldAt, DeniedAttempts: 3,
	}
}

func resumedCleanupCommandConfig(held *models.Channel, activity time.Time) *models.Channel {
	committed := *held
	committed.PolicyRevision++
	committed.ConfigGeneration++
	committed.LastActivity = &activity
	committed.PermissionSuspendedAt = nil
	committed.DeniedAttempts = 0
	return &committed
}

func newCleanupReactivationCommandHarness(t *testing.T, initial *models.Channel) (*Bot, *atomic.Pointer[models.Channel]) {
	t.Helper()
	b := newTestBot()
	t.Cleanup(b.Stop)
	var live atomic.Pointer[models.Channel]
	live.Store(initial)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != targetChannelTestGuildID || channelID != targetChannelTestTargetChannelID {
			t.Errorf("loaded policy for %s/%s, want selected channel", guildID, channelID)
		}
		return live.Load(), nil
	}
	b.stateCache = cleanupSetupPermissionTestCache{lookup: func(_, _ string) (int64, error) {
		t.Error("resume attempted cache-backed bot authorization")
		return 0, errors.New("unexpected cache lookup")
	}}
	b.getRoleFn = func(_, roleID string) (*discordRole, error) {
		t.Error("resume attempted cache-backed caller authorization")
		return &discordRole{ID: roleID, Name: "풀봇"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Error("resume looked up the selected channel through the ordinary command path")
		return nil, errTargetChannelTestLookupStops
	}
	unexpectedWrite := func(*models.ChannelConfig) error {
		t.Error("resume attempted an ordinary cleanup policy write")
		return errors.New("unexpected policy write")
	}
	b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error { return unexpectedWrite(config) }
	b.replaceTimerConfigAndRequeueMessageExpiriesFn = unexpectedWrite
	b.requeueMessageExpiriesForChannelFn = func(string, string, time.Duration, int64) (int64, error) {
		t.Error("resume attempted to requeue expiry rows a second time")
		return 0, errors.New("unexpected expiry requeue")
	}
	b.launchTimerStartupRestoreFn = func(string, string, time.Duration) {
		t.Error("a command without a committed current timer policy launched the scanner")
	}
	return b, &live
}

func TestCleanupPermissionReactivationDefersBeforeFreshProofAndInstallsCommittedGeneration(t *testing.T) {
	for _, tt := range []struct {
		name        string
		appMask     disgodiscord.Permissions
		namedCaller bool
	}{
		{name: "zero interaction app permissions"},
		{name: "nonzero interaction mask and named role", appMask: targetChannelTestViewOnly, namedCaller: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			held := suspendedCleanupCommandConfig("periodic")
			b, live := newCleanupReactivationCommandHarness(t, held)
			now := held.PermissionSuspendedAt.Add(time.Hour)
			committed := resumedCleanupCommandConfig(held, now.Add(time.Second))
			b.cleanupNowFn = func() time.Time { return now }
			fixture := cleanupSetupPermissionFixture(discordDeleteOptionPeriodic)
			fixture.deleteTime = "300초"
			fixture.resolved.appPermissions = tt.appMask
			if tt.namedCaller {
				fixture.resolved.memberPermissions = targetChannelTestViewOnly
				fixture.memberRoleName = "역할"
			}
			proofStarted := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			var outcome targetChannelCommandOutcome
			b.freshCleanupReactivationPermissionsFn = func(ctx context.Context, guildID, channelID, memberID string, roleIDs []string) (int64, bool, error) {
				if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
					t.Error("fresh proof did not receive a live bounded context")
				}
				if guildID != held.GuildID || channelID != held.ChannelID {
					t.Errorf("proof target = %s/%s, want selected channel", guildID, channelID)
				}
				if tt.namedCaller {
					if memberID != "300" || !slices.Equal(roleIDs, []string{targetChannelTestMemberRoleID}) {
						t.Errorf("fresh caller proof did not receive interaction member/roles: %s %v", memberID, roleIDs)
					}
				} else if memberID != "" || roleIDs != nil {
					t.Errorf("target-channel Manage Messages did not bypass named-role lookup: %s %v", memberID, roleIDs)
				}
				if len(outcome.responseTypes) != 1 || outcome.responseTypes[0] != disgodiscord.InteractionResponseTypeDeferredCreateMessage || !outcome.ephemeral {
					t.Error("proof started before the single ephemeral ACK")
				}
				close(proofStarted)
				<-release
				return int64(targetChannelTestCleanupCapable), tt.namedCaller, nil
			}
			var casCalls atomic.Int32
			b.reactivateCleanupPermissionSuspensionFn = func(ctx context.Context, guildID, channelID string, revision int64, gotNow time.Time) (*models.Channel, error) {
				casCalls.Add(1)
				if ctx.Err() != nil || guildID != held.GuildID || channelID != held.ChannelID || revision != held.PolicyRevision || !gotNow.Equal(now) {
					t.Errorf("unexpected CAS input: %s/%s revision=%d time=%s error=%v", guildID, channelID, revision, gotNow, ctx.Err())
				}
				live.Store(committed)
				return committed, nil
			}
			followedUp := make(chan struct{})
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				outcome.title, outcome.description = title, description
				close(followedUp)
			}
			handle := fixture.captureHandle(t, &outcome)
			requireReturnsWhileWorkIsBlocked(t, "cleanup resume callback", func() { b.handleApplicationCommandInteractionHandle(handle) })
			requireSignal(t, proofStarted, "fresh permission proof to start")
			if casCalls.Load() != 0 {
				t.Fatal("CAS started before proof returned")
			}
			unblock()
			requireSignal(t, followedUp, "reactivation follow-up")
			if casCalls.Load() != 1 || outcome.title != "✅ 자동 삭제 재개" {
				t.Fatalf("expected one successful resume: CAS calls=%d follow-up=%+v", casCalls.Load(), outcome)
			}
			task := b.currentCleanupTask(held.GuildID + ":" + held.ChannelID)
			if !matchesInactiveCleanupTask(task, committed.Interval, committed.LastActivity, committed.ConfigGeneration) {
				t.Fatalf("inactive task did not use committed scheduling fields: %+v", task)
			}
		})
	}
}

func TestCleanupPermissionReactivationRejectsUnprovedOrChangedSetup(t *testing.T) {
	const allowed = int64(targetChannelTestCleanupCapable)
	for _, tt := range []struct {
		name, option, time string
		proofBits          int64
		proofErr           error
		namedCaller        bool
		proofRoleAllowed   bool
		mutate             func(*targetChannelCommandFixture, *models.Channel)
		wantProof          bool
		wantImmediateTitle string
		wantCopy           string
	}{
		{name: "bot cannot view", proofBits: allowed &^ discordPermissionViewChannel, wantProof: true, wantCopy: "채널 보기"},
		{name: "bot lacks history", proofBits: allowed &^ discordPermissionReadMessageHistory, wantProof: true, wantCopy: "메시지 기록 보기"},
		{name: "bot cannot manage messages", proofBits: allowed &^ discordPermissionManageMessages, wantProof: true, wantCopy: "메시지 관리"},
		{name: "authoritative zero", wantProof: true, wantCopy: "채널 보기, 메시지 기록 보기, 메시지 관리"},
		{name: "unknown proof", proofBits: allowed, proofErr: errors.New("REST unavailable"), wantProof: true, wantCopy: commandTargetChannelUnverifiedMessage},
		{name: "timeout proof", proofBits: allowed, proofErr: context.DeadlineExceeded, wantProof: true, wantCopy: commandTargetChannelUnverifiedMessage},
		{name: "malformed proof", proofBits: -1, wantProof: true, wantCopy: commandTargetChannelUnverifiedMessage},
		{name: "unrelated named role with matching settings", proofBits: allowed, namedCaller: true, wantProof: true, wantCopy: deleteCommandDeniedMessage},
		{name: "unrelated named role with different mode", option: "비활성시 삭제", proofBits: allowed, namedCaller: true, wantProof: true, wantCopy: deleteCommandDeniedMessage},
		{name: "unrelated named role with different duration", time: "4분", proofBits: allowed, namedCaller: true, wantProof: true, wantCopy: deleteCommandDeniedMessage},
		{name: "unknown named role with matching settings", proofErr: errors.New("REST unavailable"), namedCaller: true, wantProof: true, wantCopy: deleteCommandDeniedMessage},
		{name: "unknown named role with different settings", time: "4분", proofErr: errors.New("REST unavailable"), namedCaller: true, wantProof: true, wantCopy: deleteCommandDeniedMessage},
		{name: "authorized named role with different settings", time: "4분", proofBits: allowed, namedCaller: true, proofRoleAllowed: true, wantProof: true, wantCopy: cleanupResumeExistingMessage},
		{name: "different mode", option: "비활성시 삭제", wantCopy: cleanupResumeExistingMessage},
		{name: "different duration", time: "4분", wantCopy: cleanupResumeExistingMessage},
		{name: "invalid input", time: "not a time", wantCopy: autoCleanupInvalidTimeMessage},
		{name: "only invoking channel authority", mutate: func(f *targetChannelCommandFixture, _ *models.Channel) {
			f.invokingPermissions = targetChannelTestManageMessages
			f.resolved.memberPermissions = targetChannelTestViewOnly
		}, wantImmediateTitle: "❌ 권한 없음", wantCopy: deleteCommandDeniedMessage},
		{name: "wrong selected guild", mutate: func(f *targetChannelCommandFixture, _ *models.Channel) {
			f.resolved.guildID = "101"
		}, wantImmediateTitle: "❌ 오류", wantCopy: commandTargetChannelNotFoundMessage},
		{name: "wrong selected type", mutate: func(f *targetChannelCommandFixture, _ *models.Channel) {
			f.resolved.channelType = disgodiscord.ChannelTypeGuildVoice
		}, wantImmediateTitle: "❌ 오류", wantCopy: commandTargetChannelNotFoundMessage},
		{name: "wrong persisted scope", mutate: func(_ *targetChannelCommandFixture, row *models.Channel) {
			row.ChannelID = targetChannelTestInvokingChannelID
		}, wantCopy: autoCleanupInvalidConfigStatus},
	} {
		t.Run(tt.name, func(t *testing.T) {
			option := tt.option
			if option == "" {
				option = "타이머 삭제"
			}
			fixture := cleanupSetupPermissionFixture(option)
			fixture.deleteTime = tt.time
			fixture.resolved.appPermissions = targetChannelTestCleanupCapable
			if tt.namedCaller {
				fixture.memberRoleName = "풀봇"
				fixture.resolved.memberPermissions = targetChannelTestViewOnly
			}
			held := suspendedCleanupCommandConfig(CleanupModeTimer)
			if tt.mutate != nil {
				tt.mutate(&fixture, held)
			}
			b, _ := newCleanupReactivationCommandHarness(t, held)
			proofCalls := 0
			b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
				proofCalls++
				return tt.proofBits, tt.proofRoleAllowed, tt.proofErr
			}
			b.reactivateCleanupPermissionSuspensionFn = func(context.Context, string, string, int64, time.Time) (*models.Channel, error) {
				t.Error("rejected reactivation reached CAS")
				return nil, nil
			}
			var outcome targetChannelCommandOutcome
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				outcome.title, outcome.description = title, description
			}
			b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &outcome))
			waitForBackgroundWork(t, b)
			if (proofCalls == 1) != tt.wantProof || proofCalls > 1 || !strings.Contains(outcome.description, tt.wantCopy) {
				t.Fatalf("expected rejected resume with proof=%t, copy=%q; proof calls=%d, outcome=%+v", tt.wantProof, tt.wantCopy, proofCalls, outcome)
			}
			if tt.wantCopy == deleteCommandDeniedMessage && (outcome.title != "❌ 권한 없음" || outcome.description != deleteCommandDeniedMessage) {
				t.Fatalf("unauthorized caller received more than generic denial: %+v", outcome)
			}
			if tt.wantImmediateTitle != "" {
				outcome.requireRejected(t, tt.wantImmediateTitle, tt.wantCopy)
			} else {
				outcome.requireDeferred(t)
			}
		})
	}
}

func TestCleanupPermissionReactivationRejectsFailedAck(t *testing.T) {
	for _, appMask := range []disgodiscord.Permissions{0, targetChannelTestCleanupCapable} {
		b, _ := newCleanupReactivationCommandHarness(t, suspendedCleanupCommandConfig(CleanupModeTimer))
		b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
			t.Error("an unacknowledged command loaded policy")
			return nil, nil
		}
		b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
			t.Error("an unacknowledged command started proof")
			return 0, false, nil
		}
		b.reactivateCleanupPermissionSuspensionFn = func(context.Context, string, string, int64, time.Time) (*models.Channel, error) {
			t.Error("an unacknowledged command attempted CAS")
			return nil, nil
		}
		b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) {
			t.Errorf("unexpected follow-up for an unacknowledged command: %q", description)
		}
		fixture := cleanupSetupPermissionFixture("타이머 삭제")
		fixture.resolved.appPermissions = appMask
		var outcome targetChannelCommandOutcome
		handle := fixture.captureHandle(t, &outcome)
		respond := handle.respondSpecFn
		handle.respondSpecFn = func(spec commandMessageSpec, responseType commandInteractionResponseType) error {
			_ = respond(spec, responseType)
			return errors.New("interaction already acknowledged")
		}
		b.handleApplicationCommandInteractionHandle(handle)
		waitForBackgroundWork(t, b)
		outcome.requireDeferred(t)
	}
}

func TestCleanupPermissionReactivationDistinguishesLostCASFromPostCommitFailure(t *testing.T) {
	for _, tt := range []struct {
		name, wantCopy string
		commits        bool
	}{
		{name: "stale CAS", wantCopy: cleanupResumePolicyChanged},
		{name: "post-commit verification unavailable", commits: true, wantCopy: cleanupResumeInstallFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			held := suspendedCleanupCommandConfig(CleanupModeTimer)
			b, _ := newCleanupReactivationCommandHarness(t, held)
			casCalls := 0
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				if casCalls != 0 {
					if !tt.commits {
						t.Error("CAS miss entered runtime publication")
					}
					return nil, errors.New("database unavailable after CAS")
				}
				return held, nil
			}
			b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
				return int64(targetChannelTestCleanupCapable), false, nil
			}
			b.reactivateCleanupPermissionSuspensionFn = func(context.Context, string, string, int64, time.Time) (*models.Channel, error) {
				casCalls++
				if tt.commits {
					return resumedCleanupCommandConfig(held, *held.LastActivity), nil
				}
				return nil, nil
			}
			var outcome targetChannelCommandOutcome
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				outcome.title, outcome.description = title, description
			}
			b.handleApplicationCommandInteractionHandle(cleanupSetupPermissionFixture("타이머 삭제").captureHandle(t, &outcome))
			waitForBackgroundWork(t, b)
			if casCalls != 1 || outcome.description != tt.wantCopy {
				t.Fatalf("expected one CAS and %q; CAS calls=%d outcome=%+v", tt.wantCopy, casCalls, outcome)
			}
		})
	}
}

func TestCleanupPermissionReactivationReplayInstallsOnlyCASWinner(t *testing.T) {
	held := suspendedCleanupCommandConfig(CleanupModeTimer)
	b, live := newCleanupReactivationCommandHarness(t, held)
	committed := resumedCleanupCommandConfig(held, *held.LastActivity)
	taskKey := held.GuildID + ":" + held.ChannelID
	var canceledOldOwner atomic.Int32
	b.cleanupTasks[taskKey] = newInactiveCleanupTask(held.ChannelID, held.Interval, held.LastActivity, held.ConfigGeneration-1, func() {
		canceledOldOwner.Add(1)
	})
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
		entered <- struct{}{}
		<-release
		return int64(disgodiscord.PermissionAdministrator), false, nil
	}
	var casCalls atomic.Int32
	b.reactivateCleanupPermissionSuspensionFn = func(_ context.Context, _, _ string, revision int64, _ time.Time) (*models.Channel, error) {
		casCalls.Add(1)
		if revision != held.PolicyRevision {
			t.Errorf("CAS used policy revision %d rather than the proved revision %d", revision, held.PolicyRevision)
		}
		if !live.CompareAndSwap(held, committed) {
			return nil, nil
		}
		return committed, nil
	}
	var scans atomic.Int32
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
		if guildID != committed.GuildID || channelID != committed.ChannelID || live.Load() != committed {
			t.Errorf("timer scanner was not started for the committed scope: %s/%s", guildID, channelID)
		}
		scans.Add(1)
	}
	followups := make(chan string, 2)
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) { followups <- description }
	fixture := cleanupSetupPermissionFixture("타이머 삭제")
	for range 2 {
		var outcome targetChannelCommandOutcome
		b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &outcome))
		outcome.requireDeferred(t)
		requireSignal(t, entered, "contender to reach fresh proof")
	}
	unblock()
	waitForBackgroundWork(t, b)
	got := []string{requireReceive(t, followups, "first resume followup"), requireReceive(t, followups, "second resume followup")}
	if casCalls.Load() != 2 || scans.Load() != 1 || canceledOldOwner.Load() != 1 || !slices.Contains(got, cleanupResumePolicyChanged) || b.currentCleanupTask(taskKey) != nil {
		t.Fatalf("expected one commit, one old owner cancellation, no timer task, and one stale result: CAS calls=%d scans=%d cancels=%d followups=%v", casCalls.Load(), scans.Load(), canceledOldOwner.Load(), got)
	}
}

func TestCleanupPermissionReactivationDoesNotDisplaceNewerRuntime(t *testing.T) {
	held := suspendedCleanupCommandConfig(CleanupModeTimer)
	b, live := newCleanupReactivationCommandHarness(t, held)
	committed := resumedCleanupCommandConfig(held, *held.LastActivity)
	newer := resumedCleanupCommandConfig(committed, *committed.LastActivity)
	newer.Option = CleanupModeInactive
	taskKey := held.GuildID + ":" + held.ChannelID
	oldTask := newInactiveCleanupTask(held.ChannelID, held.Interval, held.LastActivity, held.ConfigGeneration-1, func() {})
	newerTask := newInactiveCleanupTask(held.ChannelID, newer.Interval, newer.LastActivity, newer.ConfigGeneration, func() {})
	b.cleanupTasks[taskKey] = oldTask
	b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
		return int64(targetChannelTestCleanupCapable), false, nil
	}
	b.reactivateCleanupPermissionSuspensionFn = func(context.Context, string, string, int64, time.Time) (*models.Channel, error) {
		live.Store(newer)
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = newerTask
		b.cleanupTasksMux.Unlock()
		return committed, nil
	}
	var outcome targetChannelCommandOutcome
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		outcome.title, outcome.description = title, description
	}
	b.handleApplicationCommandInteractionHandle(cleanupSetupPermissionFixture("타이머 삭제").captureHandle(t, &outcome))
	waitForBackgroundWork(t, b)
	if b.currentCleanupTask(taskKey) != newerTask || outcome.description != cleanupResumePolicyChanged {
		t.Fatalf("superseded resume touched newer runtime or reported success: %+v", outcome)
	}
}

func TestCleanupPermissionReactivationRejectsReplacementDuringOldOwnerCancellation(t *testing.T) {
	t.Run("timer policy", func(t *testing.T) {
		testCleanupPermissionReactivationReplacementDuringCancellation(t, CleanupModeTimer, "타이머 삭제", true)
	})
	t.Run("timer owner", func(t *testing.T) {
		testCleanupPermissionReactivationReplacementDuringCancellation(t, CleanupModeTimer, "타이머 삭제", false)
	})
	t.Run("inactive policy", func(t *testing.T) {
		testCleanupPermissionReactivationReplacementDuringCancellation(t, CleanupModeInactive, "비활성시 삭제", true)
	})
}

func testCleanupPermissionReactivationReplacementDuringCancellation(t *testing.T, mode, option string, replacePolicy bool) {
	t.Helper()
	held := suspendedCleanupCommandConfig(mode)
	b, live := newCleanupReactivationCommandHarness(t, held)
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Error("superseded resume asked Discord for message history")
		return nil, nil
	}
	committed := resumedCleanupCommandConfig(held, *held.LastActivity)
	replacement := resumedCleanupCommandConfig(committed, *committed.LastActivity)
	target := cleanupChannelTarget{GuildID: held.GuildID, ID: held.ChannelID}
	canceling := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	b.cleanupTasks[target.taskKey()] = newInactiveCleanupTask(held.ChannelID, held.Interval, held.LastActivity, held.ConfigGeneration-1, func() {
		close(canceling)
		<-release
	})
	b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
		return int64(targetChannelTestCleanupCapable), false, nil
	}
	b.reactivateCleanupPermissionSuspensionFn = func(context.Context, string, string, int64, time.Time) (*models.Channel, error) {
		live.Store(committed)
		return committed, nil
	}
	var outcome targetChannelCommandOutcome
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		outcome.title, outcome.description = title, description
	}
	b.handleApplicationCommandInteractionHandle(cleanupSetupPermissionFixture(option).captureHandle(t, &outcome))
	outcome.requireDeferred(t)
	requireSignal(t, canceling, "resume to start canceling the old owner")
	var replacementOwner *CleanupTask
	if replacePolicy {
		live.Store(replacement)
	} else {
		replacementOwner = newInactiveCleanupTask(held.ChannelID, held.Interval, held.LastActivity, committed.ConfigGeneration, func() {})
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[target.taskKey()] = replacementOwner
		b.cleanupTasksMux.Unlock()
	}
	unblock()
	waitForBackgroundWork(t, b)
	if outcome.description != cleanupResumePolicyChanged || (mode == CleanupModeTimer && b.currentCleanupTask(target.taskKey()) != replacementOwner) {
		t.Fatalf("superseded resume did not report or preserve the replacement: %+v", outcome)
	}
}

func TestCleanupPermissionReactivationQueuedTimerRecoveryKeepsCommittedScope(t *testing.T) {
	for _, tt := range []struct {
		name        string
		revision    bool
		generation  bool
		independent bool
	}{
		{name: "different revision", revision: true},
		{name: "different generation", generation: true},
		{name: "independent pending recovery", revision: true, generation: true, independent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				held := suspendedCleanupCommandConfig(CleanupModeTimer)
				committed := resumedCleanupCommandConfig(held, *held.LastActivity)
				b, live := newCleanupReactivationCommandHarness(t, committed)
				defer b.Stop()
				b.launchTimerStartupRestoreFn = nil
				target := cleanupChannelTarget{GuildID: held.GuildID, ID: held.ChannelID}
				started := make(chan struct{})
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				var scans atomic.Int32
				b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
					if scans.Add(1) == 1 {
						close(started)
						<-release
					}
					return nil, nil
				}
				b.launchTimerStartupRestore(target.GuildID, target.ID, 0)
				requireSignal(t, started, "independent scan to hold the lane")
				if tt.independent {
					b.launchTimerStartupRestore(target.GuildID, target.ID, 0)
				}
				if current, err := b.installReactivatedCleanupRuntimeTarget(t.Context(), target, CleanupModeTimer, committed, nil); err != nil || !current {
					t.Fatalf("current scoped request was not admitted: current=%t err=%v", current, err)
				}
				replacement := *committed
				if tt.revision {
					replacement.PolicyRevision++
				}
				if tt.generation {
					replacement.ConfigGeneration++
				}
				live.Store(&replacement)
				unblock()
				synctest.Wait()
				want := int32(1)
				if tt.independent {
					want++
				}
				if got := scans.Load(); got != want {
					t.Fatalf("Discord scans = %d, want %d from independent recovery only", got, want)
				}
				b.timerQueueRecoveriesMux.Lock()
				state := b.timerQueueRecoveries[target.taskKey()]
				b.timerQueueRecoveriesMux.Unlock()
				if state != nil {
					t.Fatal("the recovery lane did not settle")
				}
			})
		})
	}
}

func TestCleanupPermissionReactivationRetriedTimerRecoveryKeepsCommittedScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := suspendedCleanupCommandConfig(CleanupModeTimer)
		committed := resumedCleanupCommandConfig(held, *held.LastActivity)
		b, live := newCleanupReactivationCommandHarness(t, committed)
		defer b.Stop()
		b.launchTimerStartupRestoreFn = nil
		target := cleanupChannelTarget{GuildID: held.GuildID, ID: held.ChannelID}
		backoffs := newHeldBackoffs()
		b.cleanupWaitFn = backoffs.wait
		var scans atomic.Int32
		b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
			if scans.Add(1) == 1 {
				return nil, errors.New("transient Discord failure")
			}
			return nil, nil
		}
		if current, err := b.installReactivatedCleanupRuntimeTarget(t.Context(), target, CleanupModeTimer, committed, nil); err != nil || !current {
			t.Fatalf("current scoped request was not admitted: current=%t err=%v", current, err)
		}
		backoffs.awaitStart(t)
		live.Store(resumedCleanupCommandConfig(committed, *committed.LastActivity))
		b.restartTimerQueueRecoveryBackoff(target.taskKey())
		backoffs.awaitRelease(t)
		synctest.Wait()
		if got := scans.Load(); got != 1 {
			t.Fatalf("Discord scans = %d, want only the scoped scan before replacement", got)
		}
		b.timerQueueRecoveriesMux.Lock()
		state := b.timerQueueRecoveries[target.taskKey()]
		b.timerQueueRecoveriesMux.Unlock()
		if state != nil {
			t.Fatal("the recovery lane did not settle after waking the retry")
		}
	})
}

func TestCleanupPermissionReactivationGuardsScopedTimerRESTDispatch(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	firstID := snowflakeID(now.Add(-10 * time.Minute))
	secondID := snowflakeID(now.Add(-11 * time.Minute))
	const historyPath = "/channels/" + targetChannelTestTargetChannelID + "/messages"
	const history = "GET " + historyPath
	const bulk = "POST " + historyPath + "/bulk-delete"
	firstSingle := "DELETE " + historyPath + "/" + firstID
	secondSingle := "DELETE " + historyPath + "/" + secondID
	for _, tt := range []struct {
		name              string
		replaceBeforeBulk bool
		replaceAfterBulk  bool
		cancelAt          string
		bulkStatus        int
		bulkBody          string
		wantDenials       int
		wantRequests      []string
	}{
		{name: "current policy deletes the fetched batch", wantRequests: []string{history, bulk}},
		{name: "replacement while preparing bulk stops dispatch", replaceBeforeBulk: true, wantRequests: []string{history}},
		{name: "current policy can retry a rate-limited bulk", bulkStatus: http.StatusTooManyRequests, wantRequests: []string{history, bulk, bulk}},
		{name: "replacement stops a disgo rate-limit retry", replaceAfterBulk: true, bulkStatus: http.StatusTooManyRequests, wantRequests: []string{history, bulk}},
		{name: "bare forbidden falls back to singles", bulkStatus: http.StatusForbidden, wantRequests: []string{history, bulk, firstSingle, secondSingle}},
		{name: "replacement stops fallback singles", replaceAfterBulk: true, bulkStatus: http.StatusForbidden, wantRequests: []string{history, bulk}},
		{name: "typed missing access does not fall back", bulkStatus: http.StatusForbidden, bulkBody: `{"code":50001,"message":"Missing Access"}`, wantDenials: 1, wantRequests: []string{history, bulk}},
		{name: "cancellation reaches history", cancelAt: history, wantRequests: []string{history}},
		{name: "cancellation reaches bulk", cancelAt: bulk, wantRequests: []string{history, bulk}},
		{name: "cancellation reaches fallback single", cancelAt: firstSingle, bulkStatus: http.StatusForbidden, wantRequests: []string{history, bulk, firstSingle}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			held := suspendedCleanupCommandConfig(CleanupModeTimer)
			committed := resumedCleanupCommandConfig(held, now)
			b, live := newCleanupReactivationCommandHarness(t, committed)
			b.fetchChannelMessagesPageFn = nil // Exercise the real disgo request path.
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			deadline, _ := ctx.Deadline()
			replacement := *committed
			replacement.PolicyRevision++ // Keep interval and generation identical.
			var requests []string
			var pageClockReads, bulkAttempts, denials int
			b.cleanupNowFn = func() time.Time {
				if tt.replaceBeforeBulk && len(requests) == 1 {
					pageClockReads++
					// The first read sets the timer cutoff; the second partitions the
					// fetched IDs by bulk age, after the page and pre-delete checks.
					if pageClockReads == 2 {
						live.Store(&replacement)
					}
				}
				return now
			}
			b.recordCleanupPermissionDenialFn = func(_ context.Context, _, _ string, revision int64, _ int, _ time.Time) (*models.Channel, error) {
				denials++
				if revision != committed.PolicyRevision {
					t.Errorf("recorded denial for policy revision %d, want %d", revision, committed.PolicyRevision)
				}
				return held, nil
			}
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				request := req.Method + " " + req.URL.Path
				requests = append(requests, request)
				if got, ok := req.Context().Deadline(); !ok || !got.Equal(deadline) {
					t.Errorf("%s lost the recovery worker deadline: %v, %t", request, got, ok)
				}
				if request == tt.cancelAt {
					cancel()
					if !errors.Is(req.Context().Err(), context.Canceled) {
						t.Errorf("%s did not receive recovery worker cancellation", request)
					}
					return nil, context.Canceled
				}
				status, body := http.StatusNoContent, ""
				switch request {
				case history:
					status, body = http.StatusOK, fmt.Sprintf(`[{"id":%q},{"id":%q}]`, firstID, secondID)
				case bulk:
					bulkAttempts++
					if tt.replaceAfterBulk {
						live.Store(&replacement)
					}
					if tt.bulkStatus != 0 && (tt.bulkStatus != http.StatusTooManyRequests || bulkAttempts == 1) {
						status, body = tt.bulkStatus, tt.bulkBody
					}
				case firstSingle, secondSingle:
				default:
					return nil, fmt.Errorf("unexpected scoped cleanup REST request: %s", request)
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{
				Rest: disgorest.New(disgorest.NewClient("test-token", disgorest.WithURL("https://cleanup-restore.invalid"),
					disgorest.WithHTTPClient(&http.Client{Transport: transport}))),
			})
			request := timerQueueRecoveryLaunchRequest{
				guildID: committed.GuildID, channelID: committed.ChannelID,
				scope: timerQueueRecoveryScope{policyRevision: committed.PolicyRevision, configGeneration: committed.ConfigGeneration},
			}
			if outcome := b.runTimerQueueRecoveryRequest(ctx, request); outcome != timerQueueRecoverySettled {
				t.Errorf("scoped recovery outcome = %v, want settled", outcome)
			}
			if !slices.Equal(requests, tt.wantRequests) || denials != tt.wantDenials {
				t.Fatalf("REST requests = %v, want %v; denials = %d, want %d", requests, tt.wantRequests, denials, tt.wantDenials)
			}
		})
	}
}

func TestOrdinaryTimerRecoveryRechecksPolicyAfterDiscordRateLimitWait(t *testing.T) {
	now := time.Date(2026, time.November, 25, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name         string
		bulk         bool
		blockOnWait  int
		replace      bool
		wantRequests int
		wantOutcome  timerQueueRecoveryOutcome
	}{
		{name: "bulk current", bulk: true, wantRequests: 1, wantOutcome: timerQueueRecoverySettled},
		{name: "bulk suspension after wait", bulk: true, blockOnWait: 1, wantOutcome: timerQueueRecoveryRecheck},
		{name: "bulk suspension on retry", bulk: true, blockOnWait: 2, wantRequests: 1, wantOutcome: timerQueueRecoveryRecheck},
		{name: "single suspension after wait", blockOnWait: 1, wantOutcome: timerQueueRecoveryRecheck},
		{name: "single replacement on retry", blockOnWait: 2, replace: true, wantRequests: 1, wantOutcome: timerQueueRecoverySettled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			initial := resumedCleanupCommandConfig(suspendedCleanupCommandConfig(CleanupModeTimer), now)
			b, live := newCleanupReactivationCommandHarness(t, initial)
			b.cleanupNowFn = func() time.Time { return now }
			messages := []*discordMessage{{ID: snowflakeID(now.Add(-10 * time.Minute))}}
			if tt.bulk {
				messages = append(messages, &discordMessage{ID: snowflakeID(now.Add(-11 * time.Minute))})
			}
			b.fetchChannelMessagesPageFn = func(_ string, before string) ([]*discordMessage, error) {
				if before != "" {
					return nil, nil
				}
				return messages, nil
			}
			var waits, requests int
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter(), afterWait: func() {
				waits++
				if waits == tt.blockOnWait {
					changed := *initial
					if tt.replace {
						changed.PolicyRevision++ // Same generation and interval.
					} else {
						changed.PermissionSuspendedAt = &now
					}
					live.Store(&changed)
				}
			}}
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				requests++
				wantMethod := http.MethodDelete
				if tt.bulk {
					wantMethod = http.MethodPost
				}
				if req.Method != wantMethod {
					t.Errorf("REST request method = %s, want %s", req.Method, wantMethod)
				}
				status, body := http.StatusNoContent, ""
				if tt.blockOnWait == 2 && requests == 1 {
					status, body = http.StatusTooManyRequests, `{}`
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithURL("https://cleanup-restore.invalid"), disgorest.WithRateLimiter(limiter),
				disgorest.WithHTTPClient(&http.Client{Transport: transport})))})
			request := timerQueueRecoveryLaunchRequest{guildID: initial.GuildID, channelID: initial.ChannelID}
			outcome := b.runTimerQueueRecoveryRequest(t.Context(), request)
			if outcome != tt.wantOutcome || requests != tt.wantRequests || limiter.locked {
				t.Fatalf("recovery = %v, sent %d REST requests, locked=%t; want %v, %d requests, unlocked",
					outcome, requests, limiter.locked, tt.wantOutcome, tt.wantRequests)
			}
		})
	}
}

type cleanupPolicyReadRateLimiter struct {
	disgorest.RateLimiter
	locked    bool
	afterWait func()
}

func (l *cleanupPolicyReadRateLimiter) Wait(ctx context.Context, endpoint *disgorest.CompiledEndpoint) error {
	err := l.RateLimiter.Wait(ctx, endpoint)
	l.locked = err == nil
	if l.locked && l.afterWait != nil {
		l.afterWait()
	}
	return err
}

func (l *cleanupPolicyReadRateLimiter) Unlock(endpoint *disgorest.CompiledEndpoint, response *http.Response) error {
	err := l.RateLimiter.Unlock(endpoint, response)
	l.locked = false
	return err
}

func TestCleanupPermissionReactivationCancelsScopedTimerPolicyReads(t *testing.T) {
	for _, tt := range []struct {
		name         string
		blockRead    int
		firstStatus  int
		wantRequests int
		wantBucket   bool
	}{
		{name: "initial policy lookup", blockRead: 1},
		{name: "guarded history lookup", blockRead: 2, wantBucket: true},
		{name: "guarded disgo rate-limit retry", blockRead: 3, firstStatus: http.StatusTooManyRequests, wantRequests: 1, wantBucket: true},
		{name: "post-error policy lookup", blockRead: 3, firstStatus: http.StatusServiceUnavailable, wantRequests: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			held := suspendedCleanupCommandConfig(CleanupModeTimer)
			committed := resumedCleanupCommandConfig(held, *held.LastActivity)
			b, _ := newCleanupReactivationCommandHarness(t, committed)
			b.fetchChannelMessagesPageFn = nil // Exercise disgo's WithCheck and RoundTripper.

			ctx, cancel := context.WithCancel(t.Context())
			lookupStarted, releaseLookup, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			limiter := &cleanupPolicyReadRateLimiter{RateLimiter: disgorest.NewRateLimiter()}
			var reads, requests, requestsAtLookup int
			var bucketAtLookup bool
			var lookupErr error
			b.getScopedTimerChannelConfigFn = func(readCtx context.Context, guildID, channelID string) (*models.Channel, error) {
				reads++
				if reads != tt.blockRead {
					return b.getChannelConfigFn(guildID, channelID)
				}
				requestsAtLookup, bucketAtLookup = requests, limiter.locked
				close(lookupStarted)
				select {
				case <-readCtx.Done():
					lookupErr = readCtx.Err()
				case <-releaseLookup:
					// Let failure cleanup join the worker even if the read lost its context.
					lookupErr = errors.New("test released blocked policy lookup")
				}
				return nil, lookupErr
			}
			transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
				requests++
				if req.Method != http.MethodGet || req.URL.Path != "/channels/"+committed.ChannelID+"/messages" {
					t.Errorf("unexpected scoped cleanup request: %s %s", req.Method, req.URL.Path)
				}
				status, body := http.StatusOK, `[]`
				if requests == 1 && tt.firstStatus != 0 {
					status, body = tt.firstStatus, `{}`
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			b.runtime = newDisgoRuntime(&disgobot.Client{
				Rest: disgorest.New(disgorest.NewClient("test-token", disgorest.WithURL("https://cleanup-restore.invalid"),
					disgorest.WithRateLimiter(limiter), disgorest.WithHTTPClient(&http.Client{Transport: transport}))),
			})
			request := timerQueueRecoveryLaunchRequest{
				guildID: committed.GuildID, channelID: committed.ChannelID,
				scope: timerQueueRecoveryScope{policyRevision: committed.PolicyRevision, configGeneration: committed.ConfigGeneration},
			}
			var outcome timerQueueRecoveryOutcome
			go func() {
				defer close(finished)
				outcome = b.runTimerQueueRecoveryRequest(ctx, request)
			}()
			defer func() {
				cancel()
				close(releaseLookup)
				<-finished
			}()

			select {
			case <-lookupStarted:
			case <-finished:
				t.Fatalf("recovery returned %v before policy read %d started", outcome, tt.blockRead)
			case <-time.After(5 * time.Second):
				t.Fatalf("policy read %d did not start", tt.blockRead)
			}
			if requestsAtLookup != tt.wantRequests || bucketAtLookup != tt.wantBucket {
				t.Fatalf("policy read %d started after %d HTTP requests with bucket locked=%t; want %d requests, locked=%t",
					tt.blockRead, requestsAtLookup, bucketAtLookup, tt.wantRequests, tt.wantBucket)
			}
			cancel()
			select {
			case <-finished:
			case <-time.After(5 * time.Second):
				t.Fatal("cancelling the worker did not release its policy lookup")
			}
			if !errors.Is(lookupErr, context.Canceled) || outcome != timerQueueRecoverySettled || requests != tt.wantRequests || limiter.locked {
				t.Fatalf("after cancellation: lookup error = %v, outcome = %v, HTTP requests = %d, bucket locked=%t; want canceled, settled, %d requests, unlocked",
					lookupErr, outcome, requests, limiter.locked, tt.wantRequests)
			}
		})
	}
}

func TestCleanupSetupDoesNotDisclosePermissionHoldCommittedDuringOrdinaryWrite(t *testing.T) {
	for _, option := range []string{"타이머 삭제", "비활성시 삭제"} {
		t.Run(option, func(t *testing.T) {
			prior := suspendedCleanupCommandConfig(CleanupModeTimer)
			prior.PermissionSuspendedAt = nil
			b, _ := newCleanupReactivationCommandHarness(t, prior)
			b.getChannelFn = func(channelID string) (*discordChannel, error) {
				return &discordChannel{GuildID: prior.GuildID, ID: channelID, Type: discordChannelTypeGuildText}, nil
			}
			b.freshCleanupReactivationPermissionsFn = func(context.Context, string, string, string, []string) (int64, bool, error) {
				t.Error("ordinary writer conflict unexpectedly fell through to permission proof")
				return 0, false, nil
			}
			writes := 0
			reject := func(config *models.ChannelConfig) error {
				writes++
				if config.Option != persistentCleanupSetupMode(option) {
					t.Errorf("unexpected write mode: %+v", config)
				}
				return database.ErrCleanupPermissionSuspended
			}
			if option == "타이머 삭제" {
				b.replaceTimerConfigAndRequeueMessageExpiriesFn = reject
			} else {
				b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error { return reject(config) }
			}
			var outcome targetChannelCommandOutcome
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				outcome.title, outcome.description = title, description
			}
			fixture := cleanupSetupPermissionFixture(option)
			fixture.resolved.appPermissions = targetChannelTestCleanupCapable
			fixture.resolved.memberPermissions = targetChannelTestViewOnly
			fixture.memberRoleName = "풀봇"
			b.getRoleFn = func(_, id string) (*discordRole, error) { return &discordRole{ID: id, Name: "풀봇"}, nil }
			b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &outcome))
			waitForBackgroundWork(t, b)
			outcome.requireDeferred(t)
			if writes != 1 || outcome.description != "삭제 설정이 변경되었습니다. /풀봇 삭제 상태를 확인해 주세요." {
				t.Fatalf("expected a single rejected write and a generic conflict, got %d attempts and %+v", writes, outcome)
			}
		})
	}
}

func TestCleanupStatusShowsPermissionHoldWithoutAnActiveCountdown(t *testing.T) {
	for _, mode := range []string{CleanupModeInactive, CleanupModeTimer} {
		t.Run(mode, func(t *testing.T) {
			row := suspendedCleanupCommandConfig(mode)
			row.Interval = 301
			got := buildCleanupStatusDescription(row, time.UTC, *row.LastActivity)
			if !strings.Contains(got, "일시 중지") || !strings.Contains(got, "`301초`") || !strings.Contains(got, "/풀봇 삭제 설정") || strings.Contains(got, "다음 청소") {
				t.Fatalf("expected a suspended state with the exact resumable time and no countdown: %q", got)
			}
		})
	}
}
