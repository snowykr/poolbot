package bot

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"

	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestInactiveGatewayActivitySettlesRoutingBeforeRetryingReceipt(t *testing.T) {
	const firstID, secondID snowflake.ID = 1359539814493429760, 1359539814493429761
	const ordinary, firstURL = "ordinary text", "https://youtu.be/first"
	for _, tc := range []struct {
		name, firstContent string
		failureRead        int32 // 1 is preflight, 2 is the inactive persistence read, 0 is timer ensure.
		overflow           bool
	}{
		{"ordinary-preflight", ordinary, 1, false},
		{"url-preflight", firstURL, 1, false},
		{"ordinary-inactive-persistence", ordinary, 2, false},
		{"url-inactive-persistence", firstURL, 2, false},
		{"url-inactive-persistence-overflow", firstURL, 2, true},
		{"ordinary-timer-ensure", ordinary, 0, false},
		{"url-timer-ensure", firstURL, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				guildLimit := 4
				if tc.overflow {
					guildLimit = 1
				}
				fence := newInactiveActivityFence(4, guildLimit)
				b.inactiveActivity = fence
				fence.register("321", "654")
				if tc.overflow {
					fence.register("321", "655")
					fence.register("321", "657")
				}
				fence.finishRegistration()
				post := inactiveGatewayTestDispatch(t, b)
				blocked, release := musicCapacityBarrier(t)
				defer release()
				retry, releaseRetry := musicCapacityBarrier(t)
				defer releaseRetry()
				timer := &models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeTimer,
					Interval: 60, PolicyRevision: 7, ConfigGeneration: 3}
				var firstReads atomic.Int32
				readsBeforeRetry := max(int32(1), tc.failureRead)
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, _, channel string) (*models.Channel, error) {
					if channel == "654" {
						attempt := firstReads.Add(1)
						if attempt == tc.failureRead {
							<-blocked
							return nil, errors.New("temporary policy read failure")
						}
						if tc.failureRead == 2 && attempt == 1 {
							inactive := *timer
							inactive.Option = CleanupModeInactive
							return &inactive, nil
						}
						if attempt > readsBeforeRetry {
							<-retry
						}
						return timer, nil
					}
					return nil, nil
				}
				exactIDs := make(chan string, 4)
				b.ensureTimerRecoveryExpiryFn = func(_ context.Context, expiry *models.MessageExpiry, _ int, _ timerQueueRecoveryScope) (bool, error) {
					exactIDs <- expiry.MessageID
					if tc.failureRead == 0 && firstReads.Load() == 1 {
						<-blocked
						return false, errors.New("temporary timer ensure failure")
					}
					return true, nil
				}
				urlFirst := tc.firstContent == firstURL
				ttsChannel := "654"
				if urlFirst {
					ttsChannel = "655" // The later URL falls back to TTS outside the music channel.
				}
				routed := recordInactiveGatewayForwardedMessages(t, b, ttsChannel)

				first := post(321, 654, firstID, 111, false, tc.firstContent)
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, first)
				before := fence.snapshot("654")
				if firstReads.Load() != readsBeforeRetry || before.pending != 1 {
					t.Fatal("the first gateway receipt did not remain pending at the failing operation")
				}
				if urlFirst {
					requireMusicCapacity(t, b, 1, 0, 1)
				}
				second := post(321, 655, secondID, 111, false, "https://youtu.be/second")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, second)
				if tc.overflow {
					s := fence.snapshot("655")
					if s.pending != 0 || s.exact.humanAt.IsZero() || !s.exact.repair {
						t.Fatalf("later URL did not overflow cleanup while reserving a route: %+v", s)
					}
				}
				if urlFirst {
					requireInactiveGatewayRoutes(t, routed, nil)
				} else {
					// Ordinary A has no music lane slot, but still blocks B's TTS.
					requireInactiveGatewayRoutes(t, routed, []string{"url:321"})
				}
				followup := post(321, 657, 989, 111, false, "after URL")
				other := post(322, 656, 990, 111, false, "other guild")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, followup)
				requireOrdinaryPanelGatewayReturned(t, other)
				requireInactiveGatewayRoutes(t, routed, []string{"panel:322", "tts:322"})

				release()
				synctest.Wait()
				if pending := fence.snapshot("654"); firstReads.Load() != readsBeforeRetry || pending.cell != before.cell || pending.epoch != before.epoch || pending.pending != 1 {
					t.Fatal("the failure did not keep the original cleanup receipt parked before retry")
				}
				var want []string
				if tc.failureRead != 1 {
					if urlFirst {
						want = append(want, "url:321", "track:"+firstURL, "consumed:"+firstID.String())
					} else {
						want = append(want, "panel:321", "tts:321", "job:"+firstID.String())
					}
				}
				if urlFirst {
					want = append(want, "url:321", "tts:321", "job:"+secondID.String())
				} else {
					want = append(want, "tts:321") // The later URL was already classified.
				}
				want = append(want, "panel:321", "tts:321")
				requireInactiveGatewayRoutes(t, routed, want)
				requireMusicCapacity(t, b, 0, 0, 0)

				time.Sleep(computeTimerRetryDelay(0))
				synctest.Wait()
				if pending := fence.snapshot("654"); firstReads.Load() != readsBeforeRetry+1 || pending.cell != before.cell || pending.epoch != before.epoch || pending.pending != 1 {
					t.Fatal("the original receipt did not remain actionable after settling routing")
				}
				requireInactiveGatewayRoutes(t, routed, nil)
				releaseRetry()
				synctest.Wait()
				requireInactiveGatewayRoutes(t, routed, nil)
				wantAttempts := 1
				if tc.failureRead == 0 {
					wantAttempts++
				}
				if len(exactIDs) != wantAttempts || firstReads.Load() != readsBeforeRetry+2 || !fence.snapshot("654").clean() {
					t.Fatal("the retry did not settle the original receipt")
				}
				for range wantAttempts {
					if id := <-exactIDs; id != firstID.String() {
						t.Fatalf("timer ensure used message %s, want original %s", id, firstID)
					}
				}
				requireInactiveGatewayQueueIdle(t, b)
				requireMusicCapacity(t, b, 0, 0, 0)
			})
		})
	}
}

func TestInactiveGatewayActivityConvergesThenSettlesDistinctTimerReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		b.readyBotUserID = "111"
		fence := newInactiveActivityFence(4, 4)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		routed := recordInactiveGatewayRouting(b)
		blocked, release := musicCapacityBarrier(t)
		defer release()

		at := normalizeTimestamp(time.Now())
		b.cleanupNowFn = func() time.Time { return at }
		inactive := models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeInactive,
			Interval: 60, LastActivity: &at, PolicyRevision: 7, ConfigGeneration: 3}
		timer := models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeTimer,
			Interval: 120, PolicyRevision: 8, ConfigGeneration: 4}
		replacement := timer
		replacement.PolicyRevision = 9
		var current atomic.Pointer[models.Channel]
		current.Store(&inactive)
		var reads atomic.Int32
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, _, channel string) (*models.Channel, error) {
			if channel != "654" {
				return nil, nil
			}
			if reads.Add(1) == 3 { // The inactive activity is already covered; only runtime is unresolved.
				<-blocked
				return nil, errors.New("runtime policy read failed")
			}
			return current.Load(), nil
		}
		repairs := make(chan string, 4)
		b.launchTimerStartupRestoreFn = func(guild, channel string, _ time.Duration) {
			repairs <- guild + ":" + channel
		}
		type timerAttempt struct {
			expiry   models.MessageExpiry
			interval int
			scope    timerQueueRecoveryScope
		}
		observedAttempts := make(chan timerAttempt, 8)
		var attempts []timerAttempt
		collectAttempts := func() {
			for len(observedAttempts) != 0 {
				attempts = append(attempts, <-observedAttempts)
			}
		}
		var attemptNumber int
		b.ensureTimerRecoveryExpiryFn = func(ctx context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
			if ctx != b.backgroundContext() || ctx.Err() != nil {
				t.Errorf("timer ensure did not use the live lifecycle context: %v", ctx.Err())
			}
			observedAttempts <- timerAttempt{*expiry, interval, scope}
			attemptNumber++
			switch attemptNumber {
			case 1:
				current.Store(&replacement) // Change scope between ensure and revalidation.
				return true, nil
			case 2:
				return false, errors.New("timer ensure acknowledgement lost")
			default:
				return false, nil // Already-current expiry still requires revalidation.
			}
		}
		wantAttempt := func(id snowflake.ID, policy models.Channel) timerAttempt {
			createdAt := normalizeTimestamp(id.Time())
			expiresAt := createdAt.Add(time.Duration(policy.Interval) * time.Second)
			return timerAttempt{models.MessageExpiry{
				GuildID: "321", ChannelID: "654", MessageID: id.String(), Source: models.MessageExpirySourceUserMessage,
				CreatedAt: createdAt, ExpiresAt: expiresAt, AvailableAt: expiresAt, ConfigGeneration: policy.ConfigGeneration,
			}, policy.Interval, timerQueueRecoveryScope{policyRevision: policy.PolicyRevision, configGeneration: policy.ConfigGeneration}}
		}

		const firstID, botID, selfID snowflake.ID = 1359539814493429760, 1359539814493429761, 1359539814493429762
		first := post(321, 654, firstID, 112, false, "https://youtu.be/first")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		if reads.Load() != 3 || fence.snapshot("654").pending != 1 {
			t.Fatal("the first receipt did not enter runtime convergence")
		}
		requireInactiveGatewayRoutes(t, routed, []string{"url:321", "tts:321"})
		second := post(321, 655, 988, 112, false, "https://youtu.be/independent")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, second)
		requireInactiveGatewayRoutes(t, routed, []string{"url:321", "tts:321"})
		requireMusicCapacity(t, b, 0, 0, 0)

		thirdParty := post(321, 654, botID, 113, true, "other bot")
		self := post(321, 654, selfID, 111, true, "own bot")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, thirdParty)
		requireOrdinaryPanelGatewayReturned(t, self)
		if fence.snapshot("654").pending != 2 || len(observedAttempts) != 0 {
			t.Fatal("only the third-party bot should queue behind the live human receipt")
		}
		current.Store(&timer)
		release()
		synctest.Wait()
		time.Sleep(computeTimerRetryDelay(0))
		synctest.Wait()
		oldAttempt := wantAttempt(firstID, timer)
		newAttempt := wantAttempt(firstID, replacement)
		collectAttempts()
		requireInactiveGatewayRoutes(t, repairs, []string{"321:654"})
		if !slices.Equal(attempts, []timerAttempt{oldAttempt}) || fence.snapshot("654").pending != 2 {
			t.Fatalf("scope change lost the pending exact timer receipt: attempts=%+v", attempts)
		}

		time.Sleep(computeTimerRetryDelay(0))
		synctest.Wait()
		collectAttempts()
		if !slices.Equal(attempts, []timerAttempt{oldAttempt, newAttempt}) || fence.snapshot("654").pending != 2 {
			t.Fatalf("ensure failure did not retain the original timer ID: attempts=%+v", attempts)
		}
		time.Sleep(computeTimerRetryDelay(1))
		synctest.Wait()
		collectAttempts()
		want := []timerAttempt{oldAttempt, newAttempt, newAttempt, wantAttempt(botID, replacement)}
		if !slices.Equal(attempts, want) || !fence.snapshot("654").clean() {
			t.Fatalf("timer settlement attempts = %+v, want %+v and no pending receipt", attempts, want)
		}
		requireInactiveGatewayRoutes(t, routed, nil)
		requireInactiveGatewayQueueIdle(t, b)
	})
}

func TestInactiveGatewayActivityDownstreamReadCrossesTimerCommit(t *testing.T) {
	for _, tc := range []struct {
		name        string
		initialMode string
		staleRead   int
	}{
		{name: "inactive convergence", initialMode: CleanupModeInactive, staleRead: 3},
		{name: "timer ensure revalidation", initialMode: CleanupModeTimer, staleRead: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(1, 1)
				b.inactiveActivity = fence
				// Keep background repair behind READY so only the original
				// live credit can put the exact expiry in the committed scope.
				target := cleanupChannelTarget{GuildID: "321", ID: "654"}
				fence.register(target.GuildID, target.ID)
				post := inactiveGatewayTestDispatch(t, b)
				routed := recordInactiveGatewayRouting(b)
				blocked, release := musicCapacityBarrier(t)
				defer release()
				retryBlocked, releaseRetry := musicCapacityBarrier(t)
				defer releaseRetry()

				const messageID snowflake.ID = 1359539814493429760
				at := normalizeTimestamp(time.Now())
				b.cleanupNowFn = func() time.Time { return at }
				initial := models.Channel{GuildID: target.GuildID, ChannelID: target.ID, Enabled: true,
					Option: tc.initialMode, Interval: 60, PolicyRevision: 7, ConfigGeneration: 3}
				if tc.initialMode == CleanupModeInactive {
					initial.LastActivity = &at // The human receipt's persistence is covered.
				}
				inactive := initial
				inactive.Option, inactive.LastActivity = CleanupModeInactive, &at
				inactive.PolicyRevision, inactive.ConfigGeneration = 8, 4
				committed := initial
				committed.Option, committed.LastActivity = CleanupModeTimer, nil
				committed.Interval, committed.PolicyRevision, committed.ConfigGeneration = 600, 9, 5
				current := &initial
				var reads atomic.Int32
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
					if guild != target.GuildID || channel != target.ID {
						t.Errorf("unexpected policy read: %s:%s", guild, channel)
					}
					captured := current
					switch reads.Add(1) {
					case int32(tc.staleRead):
						<-blocked // Return the captured row successfully after commit.
					case int32(tc.staleRead + 1):
						<-retryBlocked // Keep the next attempt from writing during stale-result assertions.
					}
					return captured, nil
				}
				installs := 0
				b.afterConditionalCleanupTaskSetFn = func(string, *CleanupTask) { installs++ }
				b.launchTimerStartupRestoreFn = func(string, string, time.Duration) {
					t.Error("stale downstream read launched timer repair")
				}
				var scopes []timerQueueRecoveryScope
				var stored *models.MessageExpiry
				b.ensureTimerRecoveryExpiryFn = func(_ context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
					scopes = append(scopes, scope)
					if current.Option != CleanupModeTimer || !scope.matches(current) || interval != current.Interval {
						t.Errorf("stale timer ensure: interval=%d scope=%+v policy=%+v", interval, scope, current)
						return false, nil
					}
					stored = expiry
					return true, nil
				}
				commit := func(row *models.Channel) {
					t.Helper()
					intent, err := b.beginCleanupPolicyIntent(b.backgroundContext(), target, 0)
					if err != nil || intent == nil {
						t.Fatalf("could not begin policy replacement: %v", err)
					}
					current = row
					if row.Option == CleanupModeInactive {
						stored = nil // Timer-to-inactive invalidates the prior user's expiry.
					}
					b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyCommitted, true)
				}

				returned := post(321, 654, messageID, 111, false, "ordinary text")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				original := fence.snapshot(target.ID)
				if reads := int(reads.Load()); reads != tc.staleRead || original.pending != 1 || installs != 0 {
					t.Fatalf("receipt did not reach its downstream barrier: reads=%d installs=%d snapshot=%+v", reads, installs, original)
				}
				var wantScopes []timerQueueRecoveryScope
				if tc.initialMode == CleanupModeInactive {
					requireInactiveGatewayRoutes(t, routed, []string{"panel:321", "tts:321"})
				} else {
					requireInactiveGatewayRoutes(t, routed, nil)
					wantScopes = append(wantScopes, timerQueueRecoveryScope{policyRevision: initial.PolicyRevision, configGeneration: initial.ConfigGeneration})
					if stored == nil || stored.MessageID != messageID.String() {
						t.Fatalf("expected a durable timer A expiry before invalidation, got %+v", stored)
					}
					commit(&inactive)
				}
				commit(&committed)
				release()
				time.Sleep(computeTimerRetryDelay(0))
				synctest.Wait()
				if s := fence.snapshot(target.ID); s.cell != original.cell || s.pending != 1 || s.policyTransition ||
					installs != 0 || stored != nil || !slices.Equal(scopes, wantScopes) {
					t.Fatalf("stale downstream read installed a runtime, wrote, or resolved the receipt: installs=%d stored=%+v scopes=%+v snapshot=%+v", installs, stored, scopes, s)
				}
				if tc.initialMode == CleanupModeTimer {
					requireInactiveGatewayRoutes(t, routed, []string{"panel:321", "tts:321"})
				}

				releaseRetry()
				synctest.Wait()
				wantScopes = append(wantScopes, timerQueueRecoveryScope{policyRevision: committed.PolicyRevision, configGeneration: committed.ConfigGeneration})
				createdAt := normalizeTimestamp(messageID.Time())
				expiresAt := createdAt.Add(time.Duration(committed.Interval) * time.Second)
				wantExpiry := models.MessageExpiry{GuildID: target.GuildID, ChannelID: target.ID, MessageID: messageID.String(),
					Source: models.MessageExpirySourceUserMessage, CreatedAt: createdAt, ExpiresAt: expiresAt, AvailableAt: expiresAt,
					ConfigGeneration: committed.ConfigGeneration}
				if s := fence.snapshot(target.ID); s.cell != original.cell || s.pending != 0 || installs != 0 ||
					stored == nil || *stored != wantExpiry || !slices.Equal(scopes, wantScopes) {
					t.Fatalf("live receipt did not write its exact expiry in the committed timer scope: installs=%d stored=%+v want=%+v scopes=%+v snapshot=%+v", installs, stored, wantExpiry, scopes, s)
				}
				requireInactiveGatewayRoutes(t, routed, nil)
				requireInactiveGatewayQueueIdle(t, b)
			})
		})
	}
}

func TestInactiveGatewayActivityStopCancelsReadAndAbandonsQueuedRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(2, 2)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		blocked, release := musicCapacityBarrier(t)
		defer release()
		var reads int
		var canceled bool
		b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, _, _ string) (*models.Channel, error) {
			reads++
			<-ctx.Done()
			canceled = true
			<-blocked
			return nil, ctx.Err()
		}
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			t.Error("abandoned message reached the music panel")
			return nil, nil
		}
		b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
			t.Error("abandoned message reached TTS")
			return nil, nil
		}
		first := post(321, 654, 987, 111, false, "active")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		queued := post(321, 654, 988, 111, false, "https://youtu.be/queued")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, queued)
		if reads != 1 || fence.snapshot("654").pending != 2 {
			t.Fatal("both receipts should be pending behind the first policy read")
		}
		requireMusicCapacity(t, b, 1, 0, 1)

		stopped := make(chan struct{})
		go func() {
			b.Stop()
			close(stopped)
		}()
		synctest.Wait()
		if !canceled || fence.snapshot("654").pending != 2 {
			t.Fatal("Stop did not cancel the active read or settled work before the read returned")
		}
		release()
		<-stopped
		synctest.Wait()
		snapshot := fence.snapshot("654")
		if reads != 1 || snapshot.pending != 0 || len(b.messageRouting.owners) != 0 {
			t.Fatal("Stop ran queued cleanup or failed to release credits and routing")
		}
		if snapshot.exact.humanAt.IsZero() || !snapshot.exact.repair {
			t.Fatal("abandonment erased unresolved receipt evidence")
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireInactiveActivityQueueTestIdle(t, b, &b.inactiveActivityQueue)
	})
}

func TestInactiveGatewayActivityPanicRetainsEvidenceAndReleasesRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(2, 2)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, _, channel string) (*models.Channel, error) {
			if channel == "654" {
				panic("policy read panic")
			}
			return nil, nil
		}
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			t.Error("abandoned URL reached music classification")
			return nil, nil
		}
		b.getMusicPanelConfigContextFn = func(context.Context, string) (*models.MusicChannel, error) { return nil, nil }
		routed := make(chan string, 2)
		b.getTTSChannelConfigFn = func(guild string) (*models.TTSChannel, error) {
			routed <- guild
			return nil, nil
		}

		first := post(321, 654, 987, 111, false, "https://youtu.be/first")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		routedAfter := post(321, 655, 988, 111, false, "after panic")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, routedAfter)
		requireInactiveGatewayRoutes(t, routed, []string{"321"})
		snapshot := fence.snapshot("654")
		if snapshot.pending != 0 || snapshot.exact.humanAt.IsZero() || !snapshot.exact.repair {
			t.Fatalf("panic did not retain dirty receipt evidence: %+v", snapshot)
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireInactiveGatewayQueueIdle(t, b)
	})
}

func TestInactiveGatewayActivityKeepsScopedOverflowWhileRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		b.readyBotUserID = "111"
		b.config = &config.Config{TTSE2EAllowedBotAuthorID: "114"}
		fence := newInactiveActivityFence(1, 1)
		b.inactiveActivity = fence
		fence.register("321", "654")
		fence.register("321", "655")
		fence.register("322", "656")
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		blocked, release := musicCapacityBarrier(t)
		defer release()
		b.getChannelFn = func(string) (*discordChannel, error) {
			t.Error("guild-less gateway receipt used Discord I/O")
			return nil, nil
		}
		routed := make(chan string, 8)
		b.getTTSChannelConfigFn = func(guild string) (*models.TTSChannel, error) {
			routed <- guild
			return nil, nil
		}
		var reads []string
		b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
			reads = append(reads, guild+":"+channel)
			<-blocked
			return nil, nil
		}

		self := post(321, 654, 987, 111, true, "own bot")
		missingMessage := post(321, 654, 0, 112, false, "https://youtu.be/malformed")
		missingChannel := post(321, 0, 987, 112, false, "malformed message")
		synctest.Wait()
		for _, returned := range []<-chan struct{}{self, missingMessage, missingChannel} {
			requireOrdinaryPanelGatewayReturned(t, returned)
		}
		if len(reads) != 0 || !fence.snapshot("654").clean() {
			t.Fatal("the bot's own message or malformed messages acquired cleanup work")
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		guildless := post(0, 654, 988, 112, false, "registered channel")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, guildless)
		if !slices.Equal(reads, []string{"321:654"}) || fence.snapshot("654").pending != 1 {
			t.Fatalf("guild-less exact policy reads = %v", reads)
		}
		botMsg := post(321, 654, 989, 113, true, "other bot")
		allowedBot := post(321, 654, 992, 114, true, "https://youtu.be/listener-trigger")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, botMsg)
		requireOrdinaryPanelGatewayReturned(t, allowedBot)
		requireInactiveGatewayRoutes(t, routed, []string{"321"})
		requireMusicCapacity(t, b, 0, 0, 0)
		exact := post(321, 655, 990, 112, false, "exact overflow")
		overflow := post(321, 657, 991, 112, false, "guild overflow")
		synctest.Wait()
		for _, returned := range []<-chan struct{}{exact, overflow} {
			requireOrdinaryPanelGatewayReturned(t, returned)
		}
		requireInactiveGatewayRoutes(t, routed, []string{"321", "321"})
		a, sibling, unrelated := fence.snapshot("654"), fence.snapshot("655"), fence.snapshot("656")
		if len(reads) != 1 || a.pending != 1 || !a.exact.repair || !a.exact.humanAt.IsZero() ||
			sibling.exact.humanAt.IsZero() || !sibling.exact.repair || sibling.overflow.humanAt.IsZero() || !sibling.overflow.repair || !unrelated.clean() {
			t.Fatalf("incorrect pending overflow: reads=%v first=%+v sibling=%+v other=%+v", reads, a, sibling, unrelated)
		}
		release()
		synctest.Wait()
		if len(reads) != 3 || !slices.Contains(reads[1:], "321:654") || !slices.Contains(reads[1:], "321:655") ||
			!fence.snapshot("654").clean() || !fence.snapshot("655").clean() || !fence.snapshot("656").clean() {
			t.Fatalf("irrelevant overflow did not reconcile only the affected guild after capacity return: reads=%v", reads)
		}
	})
}

func TestInactiveGatewayActivitySeededPolicyControlsCleanupNotRouting(t *testing.T) {
	for _, tc := range []struct {
		name, mode     string
		managed, setup bool
	}{
		{name: "unmanaged inactive", mode: CleanupModeInactive},
		{name: "unmanaged timer", mode: CleanupModeTimer},
		{name: "managed timer", mode: CleanupModeTimer, managed: true},
		{name: "first timer setup", mode: CleanupModeTimer, setup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(2, 2)
				b.inactiveActivity = fence
				b.sessionOpenFn = func(context.Context) error { return nil }
				at := normalizeTimestamp(time.Now())
				b.cleanupNowFn = func() time.Time { return at }
				row := &models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: tc.mode,
					Interval: 600, LastActivity: &at, PolicyRevision: 7, ConfigGeneration: 3}
				b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
					if tc.managed {
						return []*models.Channel{row}, nil
					}
					return nil, nil
				}
				if err := b.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				var intent *inactiveActivityPolicyIntent
				if tc.setup {
					var err error
					intent, err = b.beginCleanupPolicyIntent(b.backgroundContext(), cleanupChannelTarget{GuildID: row.GuildID, ID: row.ChannelID}, 0)
					if err != nil || intent == nil {
						t.Fatalf("could not start the first policy intent: %v", err)
					}
				}
				const messageID snowflake.ID = 1359539814493429760
				var reads, writes atomic.Int32
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
					reads.Add(1)
					if guild != row.GuildID || channel != row.ChannelID {
						t.Errorf("unexpected policy read: %s:%s", guild, channel)
					}
					return row, nil
				}
				b.ensureTimerRecoveryExpiryFn = func(_ context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
					writes.Add(1)
					if expiry.MessageID != messageID.String() || expiry.GuildID != row.GuildID || expiry.ChannelID != row.ChannelID ||
						interval != row.Interval || !scope.matches(row) {
						t.Errorf("unexpected timer expiry for the admitted receipt: expiry=%+v interval=%d scope=%+v", expiry, interval, scope)
					}
					return true, nil
				}
				routed := recordInactiveGatewayRouting(b)
				post := inactiveGatewayTestDispatch(t, b)
				returned := post(321, 654, messageID, 111, false, "ordinary text")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				requireInactiveGatewayRoutes(t, routed, []string{"panel:321", "tts:321"})
				wantReads := int32(2)
				if tc.setup {
					s := fence.snapshot(row.ChannelID)
					if reads.Load() != 1 || writes.Load() != 0 || !s.policyTransition || s.pending != 1 {
						t.Fatalf("provisional setup did not hold the receipt without expiry writes: reads=%d writes=%d snapshot=%+v", reads.Load(), writes.Load(), s)
					}
					b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyCommitted, true)
					time.Sleep(computeTimerRetryDelay(0))
					synctest.Wait()
					requireInactiveGatewayRoutes(t, routed, nil)
					wantReads++
				}
				requireInactiveGatewayQueueIdle(t, b)
				s := fence.snapshot(row.ChannelID)
				if tc.managed || tc.setup {
					if reads.Load() != wantReads || writes.Load() != 1 || !s.registered || s.ready || s.pending != 0 {
						t.Fatalf("seeded timer receipt did not settle exactly before READY: reads=%d writes=%d snapshot=%+v", reads.Load(), writes.Load(), s)
					}
				} else if reads.Load() != 1 || writes.Load() != 0 || s.cell != nil || b.currentCleanupTask("321:654") != nil {
					t.Fatalf("unmanaged gateway receipt became cleanup work: reads=%d writes=%d snapshot=%+v", reads.Load(), writes.Load(), s)
				}
			})
		})
	}
}

func TestInactiveGatewayActivityGuildlessLookupCrossesFirstTimerSetup(t *testing.T) {
	for _, tc := range []struct {
		name         string
		finishInRead bool
		uncertain    bool
	}{
		{name: "active setup retains receipt"},
		{name: "commit during read requires fresh policy", finishInRead: true},
		{name: "unacknowledged setup releases receipt to recovery", finishInRead: true, uncertain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(1, 1)
				b.inactiveActivity = fence
				b.sessionOpenFn = func(context.Context) error { return nil }
				b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) { return nil, nil }
				if err := b.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				forbidInactiveGatewayRouting(t, b)
				lookup, releaseLookup := musicCapacityBarrier(t)
				defer releaseLookup()
				read, releaseRead := musicCapacityBarrier(t)
				defer releaseRead()
				var requests, reads, writes atomic.Int32
				useInactiveGatewayChannelTransport(b, func(req *http.Request) (*http.Response, error) {
					if req.Method != http.MethodGet || req.URL.Path != "/channels/654" {
						t.Errorf("unexpected guild resolution request: %s %s", req.Method, req.URL.Path)
					}
					requests.Add(1)
					<-lookup
					return inactiveGatewayChannelResponse(http.StatusOK, `{"id":"654","guild_id":"321","type":0}`), nil
				})
				baseline := models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeTimer,
					Interval: 60, PolicyRevision: 7, ConfigGeneration: 3}
				committed := baseline
				committed.Interval, committed.PolicyRevision, committed.ConfigGeneration = 600, 8, 4
				policy := &baseline
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
					if guild != committed.GuildID || channel != committed.ChannelID {
						t.Errorf("unexpected policy read: %s:%s", guild, channel)
					}
					observed := policy
					if reads.Add(1) == 1 && tc.finishInRead {
						<-read
						if tc.uncertain {
							return nil, errors.New("policy read unavailable during setup recovery")
						}
					}
					return observed, nil
				}
				const messageID snowflake.ID = 1359539814493429760
				b.ensureTimerRecoveryExpiryFn = func(_ context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
					writes.Add(1)
					if expiry.MessageID != messageID.String() || expiry.GuildID != committed.GuildID || expiry.ChannelID != committed.ChannelID ||
						interval != committed.Interval || !scope.matches(&committed) {
						t.Errorf("timer expiry did not use the original receipt and committed policy: expiry=%+v interval=%d scope=%+v", expiry, interval, scope)
					}
					return true, nil
				}

				post := inactiveGatewayTestDispatch(t, b)
				returned := post(0, 654, messageID, 111, false, "https://youtu.be/cleanup-only")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				original := fence.snapshot(committed.ChannelID)
				if requests.Load() != 1 || reads.Load() != 0 || original.registered || original.pending != 1 {
					t.Fatalf("expected one guildless receipt in REST: requests=%d reads=%d snapshot=%+v", requests.Load(), reads.Load(), original)
				}
				intent, err := b.beginCleanupPolicyIntent(b.backgroundContext(), cleanupChannelTarget{GuildID: committed.GuildID, ID: committed.ChannelID}, 0)
				if err != nil || intent == nil {
					t.Fatalf("could not start exact policy setup: %v", err)
				}
				releaseLookup()
				synctest.Wait()
				s := fence.snapshot(committed.ChannelID)
				if reads.Load() != 1 || writes.Load() != 0 || s.cell != original.cell || s.pending != 1 || !s.policyTransition {
					t.Fatalf("setup did not preserve the original receipt: reads=%d writes=%d snapshot=%+v", reads.Load(), writes.Load(), s)
				}
				fence.mu.Lock()
				used, known := fence.used, fence.guilds[committed.GuildID].used
				unknown := 0
				if bucket := fence.guilds[""]; bucket != nil {
					unknown = bucket.used
				}
				fence.mu.Unlock()
				if used != 1 || unknown != 1 || known != 0 {
					t.Fatalf("setup changed the receipt's admission debit: total=%d guildless=%d known=%d", used, unknown, known)
				}
				if tc.uncertain {
					b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyAmbiguous, false)
					releaseRead()
					synctest.Wait()
					s = fence.snapshot(committed.ChannelID)
					if reads.Load() != 1 || writes.Load() != 0 || s.pending != 0 || !s.policyTransition || !s.exact.repair {
						t.Fatalf("recovery did not immediately receive the retained witness: reads=%d writes=%d snapshot=%+v", reads.Load(), writes.Load(), s)
					}
				} else {
					policy = &committed
					b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyCommitted, true)
					releaseRead()
					synctest.Wait()
					if s = fence.snapshot(committed.ChannelID); writes.Load() != 0 || s.pending != 1 {
						t.Fatalf("gateway used the pre-commit classification: writes=%d snapshot=%+v", writes.Load(), s)
					}
					time.Sleep(computeTimerRetryDelay(0))
					synctest.Wait()
					s = fence.snapshot(committed.ChannelID)
					if requests.Load() != 1 || reads.Load() != 3 || writes.Load() != 1 || s.cell != original.cell || s.pending != 0 || s.policyTransition {
						t.Fatalf("original timer receipt did not settle exactly once: requests=%d reads=%d writes=%d snapshot=%+v", requests.Load(), reads.Load(), writes.Load(), s)
					}
				}
				requireMusicCapacity(t, b, 0, 0, 0)
				requireInactiveGatewayQueueIdle(t, b)
			})
		})
	}
}

func TestInactiveGatewayActivityCellReadCrossesFirstTimerCommit(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		guildless, failedLookup, readError bool
	}{
		{name: "known guild with absent policy"},
		{name: "known guild with read error", readError: true},
		{name: "guildless from cell at admission", guildless: true},
		{name: "guildless from cell after failed REST", guildless: true, failedLookup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(1, 1)
				b.inactiveActivity = fence
				b.sessionOpenFn = func(context.Context) error { return nil }
				b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) { return nil, nil }
				if err := b.Start(t.Context()); err != nil {
					t.Fatal(err)
				}

				const messageID snowflake.ID = 1359539814493429760
				const content = "https://youtu.be/original"
				guild := snowflake.ID(321)
				var routed <-chan string
				var requests, reads, writes atomic.Int32
				if tc.guildless {
					guild = 0
					forbidInactiveGatewayRouting(t, b)
					useInactiveGatewayChannelTransport(b, func(req *http.Request) (*http.Response, error) {
						requests.Add(1)
						if req.Method != http.MethodGet || req.URL.Path != "/channels/654" {
							t.Errorf("unexpected guild resolution: %s %s", req.Method, req.URL.Path)
						}
						return inactiveGatewayChannelResponse(http.StatusNotFound, `{}`), nil
					})
				} else {
					routed = recordInactiveGatewayForwardedMessages(t, b, "654")
				}

				committed := models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeTimer,
					Interval: 600, PolicyRevision: 8, ConfigGeneration: 4}
				target := cleanupChannelTarget{GuildID: committed.GuildID, ID: committed.ChannelID}
				var policy *models.Channel
				if tc.guildless {
					disabled := committed
					disabled.Enabled, disabled.PolicyRevision = false, 7
					policy = &disabled
				}
				blocked, release := musicCapacityBarrier(t)
				defer release()
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
					if guild != target.GuildID || channel != target.ID {
						t.Errorf("unexpected policy read: %s:%s", guild, channel)
					}
					observed := policy
					if reads.Add(1) == 1 {
						<-blocked
						if tc.readError {
							return nil, errors.New("initial policy read failed")
						}
					}
					return observed, nil
				}
				b.ensureTimerRecoveryExpiryFn = func(_ context.Context, expiry *models.MessageExpiry, interval int, scope timerQueueRecoveryScope) (bool, error) {
					writes.Add(1)
					if expiry.MessageID != messageID.String() || expiry.GuildID != target.GuildID || expiry.ChannelID != target.ID ||
						interval != committed.Interval || !scope.matches(&committed) {
						t.Errorf("timer write did not use the original ID and committed policy: expiry=%+v interval=%d scope=%+v", expiry, interval, scope)
					}
					return true, nil
				}

				var intent *inactiveActivityPolicyIntent
				beginSetup := func() {
					t.Helper()
					var err error
					intent, err = b.beginCleanupPolicyIntent(b.backgroundContext(), target, 0)
					if err != nil || intent == nil {
						t.Fatalf("could not start first setup: %v", err)
					}
				}
				if tc.guildless && !tc.failedLookup {
					beginSetup()
				}
				post := inactiveGatewayTestDispatch(t, b)
				returned := post(guild, 654, messageID, 111, false, content)
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				original := fence.snapshot(target.ID)
				var wantRequests int32
				bucket := target.GuildID
				if tc.failedLookup {
					wantRequests, bucket = 1, ""
					if requests.Load() != wantRequests || reads.Load() != 0 || original.registered || original.pending != 1 {
						t.Fatalf("expected one guildless receipt in REST backoff: requests=%d reads=%d snapshot=%+v", requests.Load(), reads.Load(), original)
					}
					beginSetup()
					time.Sleep(computeTimerRetryDelay(0))
					synctest.Wait()
				} else if !tc.guildless {
					requireMusicCapacity(t, b, 1, 0, 1)
					beginSetup()
				}
				if s := fence.snapshot(target.ID); s.cell != original.cell || s.pending != 1 || !s.policyTransition || reads.Load() != 1 || writes.Load() != 0 {
					t.Fatalf("first read did not park the original receipt through setup: reads=%d writes=%d snapshot=%+v", reads.Load(), writes.Load(), s)
				}
				requireInactiveGatewayRoutes(t, routed, nil)

				policy = &committed
				b.finishCleanupPolicyIntent(intent, inactiveActivityPolicyCommitted, true)
				release()
				synctest.Wait()
				if s := fence.snapshot(target.ID); s.cell != original.cell || s.pending != 1 || s.policyTransition || reads.Load() != 1 || writes.Load() != 0 {
					t.Fatalf("stale first read settled or wrote the original receipt: reads=%d writes=%d snapshot=%+v", reads.Load(), writes.Load(), s)
				}
				fence.mu.Lock()
				used, bucketUsed := fence.used, 0
				if admitted := fence.guilds[bucket]; admitted != nil {
					bucketUsed = admitted.used
				}
				fence.mu.Unlock()
				if used != 1 || bucketUsed != 1 {
					t.Fatalf("setup changed the original receipt debit for %q: total=%d bucket=%d", bucket, used, bucketUsed)
				}
				var wantRoutes []string
				if !tc.guildless && !tc.readError {
					wantRoutes = []string{"url:321", "track:" + content, "consumed:" + messageID.String()}
				}
				requireInactiveGatewayRoutes(t, routed, wantRoutes)
				requireMusicCapacity(t, b, 0, 0, 0)

				time.Sleep(computeTimerRetryDelay(0))
				synctest.Wait()
				requireInactiveGatewayQueueIdle(t, b)
				time.Sleep(maxTimerRetryDelay)
				synctest.Wait()
				if s := fence.snapshot(target.ID); s.cell != original.cell || s.pending != 0 || !s.registered || s.policyTransition ||
					requests.Load() != wantRequests || reads.Load() != 3 || writes.Load() != 1 {
					t.Fatalf("original timer receipt did not settle exactly once: requests=%d reads=%d writes=%d snapshot=%+v", requests.Load(), reads.Load(), writes.Load(), s)
				}
				requireInactiveGatewayRoutes(t, routed, nil)
				requireMusicCapacity(t, b, 0, 0, 0)
			})
		})
	}
}

func TestInactiveGatewayActivityResolvesGuildlessChannelForCleanupOnly(t *testing.T) {
	for _, configured := range []bool{false, true} {
		name := "no policy"
		if configured {
			name = "durable inactive policy"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(2, 2)
				b.inactiveActivity = fence
				fence.finishRegistration()
				post := inactiveGatewayTestDispatch(t, b)
				b.getChannelFn = func(string) (*discordChannel, error) {
					t.Error("guild-less cleanup used the legacy channel lookup")
					return nil, nil
				}
				forbidInactiveGatewayRouting(t, b)
				var requests atomic.Int32
				useInactiveGatewayChannelTransport(b, func(req *http.Request) (*http.Response, error) {
					if req.Method != http.MethodGet || req.URL.Path != "/channels/654" {
						t.Errorf("unexpected guild resolution request: %s %s", req.Method, req.URL.Path)
					}
					if requests.Add(1) == 1 {
						// An untyped 404 is not an exact Discord deletion witness.
						return inactiveGatewayChannelResponse(http.StatusNotFound, `{}`), nil
					}
					return inactiveGatewayChannelResponse(http.StatusOK, `{"id":"654","guild_id":"321","type":0}`), nil
				})
				blocked, release := musicCapacityBarrier(t)
				defer release()
				at := normalizeTimestamp(time.Now())
				b.cleanupNowFn = func() time.Time { return at }
				var policy *models.Channel
				if configured {
					policy = &models.Channel{GuildID: "321", ChannelID: "654", Enabled: true, Option: CleanupModeInactive,
						Interval: 60, LastActivity: &at, PermissionSuspendedAt: &at, PolicyRevision: 7, ConfigGeneration: 3}
				}
				reads := make(chan string, 4)
				b.getInactiveCleanupChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
					reads <- guild + ":" + channel
					<-blocked
					return policy, nil
				}

				returned := post(0, 654, 987, 111, false, "https://youtu.be/cleanup-only")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				before := fence.snapshot("654")
				if requests.Load() != 1 || len(reads) != 0 || before.registered || before.pending != 1 {
					t.Fatalf("transient lookup lost its receipt: requests=%d reads=%d snapshot=%+v", requests.Load(), len(reads), before)
				}
				time.Sleep(computeTimerRetryDelay(0))
				synctest.Wait()
				bound := fence.snapshot("654")
				if requests.Load() != 2 || bound.cell != before.cell ||
					bound.guildID != "321" || bound.registered || bound.pending != 1 {
					t.Fatalf("resolution did not bind only the admitted cell: requests=%d reads=%d snapshot=%+v", requests.Load(), len(reads), bound)
				}
				requireInactiveGatewayRoutes(t, reads, []string{"321:654"})
				release()
				synctest.Wait()
				settled := fence.snapshot("654")
				if configured {
					// Classification, covered-receipt persistence, and held-runtime convergence.
					requireInactiveGatewayRoutes(t, reads, []string{"321:654", "321:654"})
					if !settled.clean() || settled.cell != before.cell {
						t.Fatalf("configured receipt did not settle against the adopted policy: reads=%v snapshot=%+v", reads, settled)
					}
				} else if len(reads) != 0 || settled.cell != nil {
					t.Fatalf("absence of a policy retained a provisional cell: reads=%v snapshot=%+v", reads, settled)
				}
				requireMusicCapacity(t, b, 0, 0, 0)
				requireInactiveGatewayQueueIdle(t, b)
			})
		})
	}
}

func TestInactiveGatewayActivitySettlesExactlyIrrelevantGuildlessChannels(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{name: "unknown channel", status: http.StatusNotFound, body: `{"code":10003,"message":"Unknown Channel"}`},
		{name: "direct message", status: http.StatusOK, body: `{"id":"654","type":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.Stop()
				fence := newInactiveActivityFence(1, 1)
				b.inactiveActivity = fence
				fence.finishRegistration()
				post := inactiveGatewayTestDispatch(t, b)
				forbidInactiveGatewayRouting(t, b)
				b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
					t.Error("an irrelevant channel reached policy classification")
					return nil, nil
				}
				var requests atomic.Int32
				useInactiveGatewayChannelTransport(b, func(*http.Request) (*http.Response, error) {
					requests.Add(1)
					return inactiveGatewayChannelResponse(tc.status, tc.body), nil
				})
				returned := post(0, 654, 987, 111, false, "ordinary text")
				synctest.Wait()
				requireOrdinaryPanelGatewayReturned(t, returned)
				if requests.Load() != 1 || fence.snapshot("654").cell != nil {
					t.Fatal("exactly irrelevant receipt failed to settle without registration")
				}
				requireInactiveGatewayQueueIdle(t, b)
			})
		})
	}
}

func TestInactiveGatewayActivityStopCancelsGuildlessChannelREST(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.Stop()
		fence := newInactiveActivityFence(2, 2)
		b.inactiveActivity = fence
		fence.finishRegistration()
		post := inactiveGatewayTestDispatch(t, b)
		blocked, release := musicCapacityBarrier(t)
		defer release()
		forbidInactiveGatewayRouting(t, b)
		b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
			t.Error("a cancelled lookup reached cleanup policy classification")
			return nil, nil
		}
		var requests atomic.Int32
		canceled := make(chan error, 1)
		useInactiveGatewayChannelTransport(b, func(req *http.Request) (*http.Response, error) {
			requests.Add(1)
			if req.Method != http.MethodGet || req.URL.Path != "/channels/654" {
				t.Errorf("unexpected guild resolution request: %s %s", req.Method, req.URL.Path)
			}
			select {
			case <-req.Context().Done():
				err := req.Context().Err()
				canceled <- err
				<-blocked // Stop must still track the worker until transport unwinds.
				return nil, err
			case <-blocked:
				return nil, errors.New("test released an uncancelled channel request")
			}
		})

		first := post(0, 654, 987, 111, false, "https://youtu.be/cancelled")
		queued := post(0, 654, 988, 111, false, "queued")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, first)
		requireOrdinaryPanelGatewayReturned(t, queued)
		if requests.Load() != 1 || fence.snapshot("654").pending != 2 {
			t.Fatal("the pending channel request did not hold both receipts")
		}
		stopped := make(chan struct{})
		go func() {
			b.Stop()
			close(stopped)
		}()
		synctest.Wait()
		select {
		case err := <-canceled:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("channel request cancellation = %v", err)
			}
		default:
			t.Fatal("Stop did not cancel the channel request")
		}
		if fence.snapshot("654").pending != 2 {
			t.Fatal("Stop lost transport cancellation or settled work before transport returned")
		}
		select {
		case <-stopped:
			t.Fatal("Stop returned while the transport still held the gateway worker")
		default:
		}
		release()
		<-stopped
		synctest.Wait()
		if requests.Load() != 1 || fence.snapshot("654").cell != nil || len(b.messageRouting.owners) != 0 {
			t.Fatal("shutdown ran queued work or leaked a provisional cell or routing owner")
		}
		requireMusicCapacity(t, b, 0, 0, 0)
		requireInactiveActivityQueueTestIdle(t, b, &b.inactiveActivityQueue)
	})
}

func useInactiveGatewayChannelTransport(b *Bot, transport cleanupProofTransport) {
	b.runtime = newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(disgorest.NewClient("test-token",
		disgorest.WithURL("https://inactive-gateway.invalid"), disgorest.WithRateLimiter(inactiveGatewayTestLimiter{}),
		disgorest.WithHTTPClient(&http.Client{Transport: transport})))})
}

// The Disgo default limiter starts a perpetual cleanup ticker. These fixtures
// test context propagation through REST, not rate-limit scheduling.
type inactiveGatewayTestLimiter struct{}

func (inactiveGatewayTestLimiter) MaxRetries() int       { return 0 }
func (inactiveGatewayTestLimiter) Close(context.Context) {}
func (inactiveGatewayTestLimiter) Reset()                {}
func (inactiveGatewayTestLimiter) Wait(ctx context.Context, _ *disgorest.CompiledEndpoint) error {
	return ctx.Err()
}
func (inactiveGatewayTestLimiter) Unlock(*disgorest.CompiledEndpoint, *http.Response) error {
	return nil
}

func inactiveGatewayChannelResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Status: http.StatusText(status), Body: io.NopCloser(strings.NewReader(body))}
}

func forbidInactiveGatewayRouting(t *testing.T, b *Bot) {
	t.Helper()
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		t.Error("guild-less cleanup reached music URL routing")
		return nil, nil
	}
	b.getMusicPanelConfigContextFn = func(context.Context, string) (*models.MusicChannel, error) {
		t.Error("guild-less cleanup reached music panel routing")
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Error("guild-less cleanup reached TTS routing")
		return nil, nil
	}
}

func requireInactiveGatewayQueueIdle(t *testing.T, b *Bot) {
	t.Helper()
	b.inactiveActivityQueue.mu.Lock()
	defer b.inactiveActivityQueue.mu.Unlock()
	if owners := len(b.inactiveActivityQueue.channels); owners != 0 {
		t.Fatalf("gateway queue did not retire: %d channel owners", owners)
	}
}

func TestInactiveGatewayActivityProductionConstructorBindsFencedListener(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := &stubDisgoEventManager{}
		original := newDisgoClientFn
		defer func() { newDisgoClientFn = original }()
		newDisgoClientFn = func(string, string, voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
			return &disgobot.Client{EventManager: events, Rest: disgorest.New(disgorest.NewClient("test-token",
				disgorest.WithRateLimiter(inactiveGatewayTestLimiter{})))}, nil
		}
		b, err := New(&config.Config{DiscordToken: "test-token", Timezone: "UTC"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Stop()
		if b.inactiveActivity == nil {
			t.Fatal("the production constructor left the fence disabled")
		}
		entered := make(chan struct{})
		b.getInactiveCleanupChannelConfigFn = func(ctx context.Context, guildID, channelID string) (*models.Channel, error) {
			if guildID != "321" || channelID != "654" {
				t.Errorf("unexpected policy read %s:%s", guildID, channelID)
			}
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		post := inactiveGatewayListenerDispatch(t, events)
		returned := post(321, 654, 987, 112, false, "early message")
		synctest.Wait()
		requireOrdinaryPanelGatewayReturned(t, returned)
		select {
		case <-entered:
		default:
			t.Fatal("the bound constructor listener did not start the cleanup worker")
		}
		if pending := b.inactiveActivity.snapshot("654").pending; pending != 1 {
			t.Fatalf("early message held %d credits, want one", pending)
		}
		b.Stop()
		if b.inactiveActivity.snapshot("654").cell != nil {
			t.Fatal("shutdown did not settle the canceled early receipt")
		}
	})
}

func inactiveGatewayTestDispatch(t *testing.T, b *Bot) func(guild, channel, message, author snowflake.ID, bot bool, content string) <-chan struct{} {
	t.Helper()
	events := &stubDisgoEventManager{}
	bindDisgoBotHandlers(&disgobot.Client{EventManager: events}, b)
	return inactiveGatewayListenerDispatch(t, events)
}

func inactiveGatewayListenerDispatch(t *testing.T, events *stubDisgoEventManager) func(guild, channel, message, author snowflake.ID, bot bool, content string) <-chan struct{} {
	t.Helper()
	if len(events.listeners) != 1 {
		t.Fatalf("listener registrations = %d, want 1", len(events.listeners))
	}
	listener, ok := events.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok || listener.OnGuildMessageCreate == nil {
		t.Fatalf("missing guild message create listener: %T", events.listeners[0])
	}
	return func(guild, channel, message, author snowflake.ID, bot bool, content string) <-chan struct{} {
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			listener.OnGuildMessageCreate(&disgoevents.GuildMessageCreate{GenericGuildMessage: &disgoevents.GenericGuildMessage{
				GuildID: guild, ChannelID: channel, MessageID: message,
				Message: disgodiscord.Message{Content: content, Type: disgodiscord.MessageTypeDefault, Author: disgodiscord.User{ID: author, Bot: bot}},
			}})
		}()
		return returned
	}
}

func recordInactiveGatewayForwardedMessages(t *testing.T, b *Bot, ttsChannel string) <-chan string {
	t.Helper()
	routed := make(chan string, 32)
	musicChannel, voiceChannel, botUserID := "654", "777", "112"
	session := newTTSReconcileSession(t, "321", nil, []*discordVoiceState{{GuildID: "321", UserID: "111", ChannelID: voiceChannel}})
	session.State.User = &discordUser{ID: botUserID, Bot: true}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) { return nil, nil }
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		routed <- "consumed:" + messageID
		return nil
	}
	bindTestDiscordSession(b, session)
	b.getMusicPanelConfigFn = func(guild string) (*models.MusicChannel, error) {
		routed <- "url:" + guild
		return &models.MusicChannel{GuildID: guild, ChannelID: &musicChannel, Enabled: true}, nil
	}
	b.getMusicPanelConfigContextFn = func(_ context.Context, guild string) (*models.MusicChannel, error) {
		routed <- "panel:" + guild
		return nil, nil
	}
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		routed <- "track:" + req.Query
		return music.Track{}, errors.New("test stops after music URL authorization")
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		t.Error("music metadata failure must not enqueue a track")
		return nil
	}
	b.getTTSChannelConfigFn = func(guild string) (*models.TTSChannel, error) {
		routed <- "tts:" + guild
		if guild != "321" {
			return nil, nil
		}
		return &models.TTSChannel{GuildID: guild, ChannelID: &ttsChannel, ExternalBotUserID: &botUserID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(id string) (*discordChannel, error) {
		kind := discordChannelTypeGuildText
		if id == voiceChannel {
			kind = discordChannelTypeGuildVoice
		}
		return &discordChannel{ID: id, GuildID: "321", Type: kind}, nil
	}
	b.getTTSUserVoiceFn = func(string, string) (*models.TTSUserVoice, error) { return nil, nil }
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		routed <- "job:" + job.MessageID
		return nil
	}
	return routed
}

func recordInactiveGatewayRouting(b *Bot) <-chan string {
	routed := make(chan string, 16)
	b.getMusicPanelConfigFn = func(guild string) (*models.MusicChannel, error) {
		routed <- "url:" + guild
		return nil, nil
	}
	b.getMusicPanelConfigContextFn = func(_ context.Context, guild string) (*models.MusicChannel, error) {
		routed <- "panel:" + guild
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guild string) (*models.TTSChannel, error) {
		routed <- "tts:" + guild
		return nil, nil
	}
	return routed
}

func requireInactiveGatewayRoutes(t *testing.T, routed <-chan string, want []string) {
	t.Helper()
	var got []string
	for len(routed) > 0 {
		got = append(got, <-routed)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("routing effects = %v, want %v", got, want)
	}
}
