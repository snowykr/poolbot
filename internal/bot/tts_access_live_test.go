package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestLiveTTSAccessRefreshSupersededByManualRoleDoesNotClaimOwnership(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{
			{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}},
			{GuildID: guildID, User: &discordUser{ID: userID}},
		},
		[]*discordVoiceState{
			{GuildID: guildID, UserID: botID, ChannelID: "voice-1"},
			{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
		}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	var adds atomic.Int32
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		adds.Add(1)
		return nil
	}
	started := make(chan struct{})
	release := make(chan struct{})
	rolePresentBeforeSecondLookup := make(chan bool, 1)
	var lookups atomic.Int32
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if lookups.Add(1) == 1 {
			close(started)
			<-release
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
		}
		cached, err := state.session.State.Member(guildID, userID)
		rolePresentBeforeSecondLookup <- err == nil && memberHasRole(cached, roleID)
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
		BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID},
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("expected first REST refresh to start")
	}
	if err := state.session.State.MemberAdd(&discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}); err != nil {
		close(release)
		t.Fatalf("failed to cache newer member state: %v", err)
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-2"},
		BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
	})
	close(release)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, active := b.guildTTSAccessReconciles[guildID]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !active {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := lookups.Load(); got != 2 {
		t.Fatalf("expected both requests hydrated before reconcile, got %d", got)
	}
	select {
	case present := <-rolePresentBeforeSecondLookup:
		if !present {
			t.Fatal("superseded REST response overwrote the newer cached manual role")
		}
	default:
		t.Fatal("replacement refresh did not inspect the member cache")
	}
	if got := adds.Load(); got != 0 {
		t.Fatalf("manual role must not be claimed via an add, got %d", got)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID, userID)
}

func TestLiveTTSAccessMemberUpdateDuringRefreshKeepsManualRole(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var lookups atomic.Int32
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if lookups.Add(1) == 1 {
			close(started)
			<-release
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
	}
	var adds atomic.Int32
	b.addMemberRoleFn = func(string, string, string) error { adds.Add(1); return nil }
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool { return true }
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID}})
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("fresh lookup did not start")
	}
	if err := state.session.State.MemberAdd(&discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}); err != nil {
		close(release)
		t.Fatalf("cache manual role: %v", err)
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, active := b.guildTTSAccessReconciles[guildID]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !active {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := lookups.Load(); got != 2 {
		t.Fatalf("expected second fresh lookup after member update, got %d", got)
	}
	if got := adds.Load(); got != 0 {
		t.Fatalf("manual role must not be claimed by the bot, got %d adds", got)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID, userID)
}

func TestLiveTTSAccessUnknownMemberDoesNotTrustStaleRoleBit(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}, Roles: []string{roleID}}}}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
	}
	adds := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error { adds++; return nil }
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool { return false }
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err == nil {
		t.Fatal("unresolved member should request another reconcile")
	}
	if adds != 1 {
		t.Fatalf("stale cached role must not suppress unresolved fail-open role attempt, got %d", adds)
	}
	if grant := state.trackedGrants[userID]; grant == nil || grant.State == models.TTSRoleGrantStateTracked {
		t.Fatalf("unknown-member role attempt must not claim ownership, got %+v", grant)
	}
}

func TestLiveTTSAccessReconcileUsesFreshMemberOverVoiceStateRoles(t *testing.T) {
	for _, tc := range []struct {
		name       string
		voiceRoles []string
		freshRoles []string
		wantAdd    bool
	}{
		{name: "stale voice state omits manual role", freshRoles: []string{"role-chat"}},
		{name: "stale voice state retains removed role", voiceRoles: []string{"role-chat"}, wantAdd: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBot()
			guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
			channelID := "tts-channel"
			state := newLiveTTSAccessState(t, guildID, botID, roleID,
				[]*discordMember{
					{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}},
					{GuildID: guildID, User: &discordUser{ID: userID}, Roles: tc.voiceRoles},
				},
				[]*discordVoiceState{
					{GuildID: guildID, UserID: botID, ChannelID: "voice-1"},
					{GuildID: guildID, UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}, Roles: tc.voiceRoles}},
				}, nil)
			bindTestDiscordSession(b, state.session)
			state.bind(t, b)
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
			}
			b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
				return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: tc.freshRoles}, nil
			}
			adds := 0
			b.addMemberRoleFn = func(guildID, userID, roleID string) error {
				adds++
				return setSessionMemberRole(state.session, guildID, userID, roleID, true)
			}
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
			if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
				t.Fatalf("live access reconcile failed: %v", err)
			}
			if tc.wantAdd && adds != 1 || !tc.wantAdd && adds != 0 {
				t.Fatalf("expected add=%t, got %d calls", tc.wantAdd, adds)
			}
			if tc.wantAdd {
				state.assertTrackedUsers(t, userID)
			} else {
				state.assertTrackedUsers(t)
			}
		})
	}
}

func TestLiveTTSAccessReconcileDrainsRefreshQueuedAfterInitialDrain(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	configCalls := 0
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		configCalls++
		if configCalls == 1 {
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	lookups := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		lookups++
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
	}
	adds := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error { adds++; return nil }
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("reconcile after queued refresh failed: %v", err)
	}
	if configCalls < 2 || lookups == 0 || adds != 0 {
		t.Fatalf("expected restart and fresh manual role before mutation, config=%d lookups=%d adds=%d", configCalls, lookups, adds)
	}
	state.assertTrackedUsers(t)
}

func TestLiveTTSAccessPreflightFailureKeepsRefreshUntilConfigConfirmed(t *testing.T) {
	for _, active := range []bool{true, false} {
		name := "inactive config"
		if active {
			name = "active config"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
			channelID := "tts-channel"
			state := newLiveTTSAccessState(t, guildID, botID, roleID,
				[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
				[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}, Roles: []string{roleID}}}}, nil)
			bindTestDiscordSession(b, state.session)
			state.bind(t, b)
			lookups := 0
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				lookups++
				if lookups == 1 {
					return nil, fmt.Errorf("transient config lookup failure")
				}
				if !active {
					return nil, nil
				}
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
			}
			refreshes := 0
			b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
				refreshes++
				return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
			}
			adds := 0
			b.addMemberRoleFn = func(guildID, userID, roleID string) error {
				adds++
				return setSessionMemberRole(state.session, guildID, userID, roleID, true)
			}
			b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
				if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
					t.Fatalf("reconcile after failed preflight: %v", err)
				}
			}
			b.onVoiceStateUpdate(&discordVoiceStateUpdate{
				VoiceState:   &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
				BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID},
			})
			if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
				t.Fatal("expected confirmed config to drain the pending refresh")
			}
			if active {
				if refreshes != 1 || adds != 1 {
					t.Fatalf("expected fresh role lookup and grant, refreshes=%d adds=%d", refreshes, adds)
				}
				state.assertTrackedUsers(t, userID)
			} else if refreshes != 0 || adds != 0 {
				t.Fatalf("inactive config must not fetch member or grant role, refreshes=%d adds=%d", refreshes, adds)
			}
		})
	}
}

func TestLiveTTSAccessConfigConfirmationExhaustionSchedulesDeferredRefresh(t *testing.T) {
	for _, allowCleanup := range []bool{true, false} {
		name := "startup-safe"
		if allowCleanup {
			name = "live cleanup"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			defer b.lifecycleCancel()
			const guildID = "guild-1"
			var lookups atomic.Int32
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				lookups.Add(1)
				return nil, fmt.Errorf("config temporarily unavailable")
			}
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "listener", currentChannelID: "voice-1"})
			var waits atomic.Int32
			delayed := make(chan time.Duration, 1)
			release := make(chan struct{})
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				if waits.Add(1) <= int32(maxLiveTTSAccessConfigLookupRetries) {
					return true
				}
				delayed <- delay
				select {
				case <-release:
					return true
				case <-ctx.Done():
					return false
				}
			}
			scheduled := make(chan string, 1)
			b.scheduleGuildTTSAccessReconcileFn = func(guildID string) { scheduled <- "live" }
			b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) { scheduled <- "startup-safe" }
			if err := b.runGuildTTSAccessReconcile(b.backgroundContext(), guildID, allowCleanup); err != nil {
				t.Fatalf("expected exhausted config confirmation to schedule deferred retry, got %v", err)
			}
			if got := lookups.Load(); got != int32(maxLiveTTSAccessConfigLookupRetries+1) {
				t.Fatalf("expected bounded config confirmation attempts, got %d", got)
			}
			if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 1 {
				t.Fatal("pending member refresh must survive exhausted config confirmation")
			}
			select {
			case delay := <-delayed:
				if delay != computeTimerRetryDelay(maxLiveTTSAccessConfigLookupRetries) {
					t.Fatalf("unexpected deferred retry delay %v", delay)
				}
			case <-time.After(time.Second):
				t.Fatal("expected delayed reconcile to be scheduled")
			}
			close(release)
			want := "startup-safe"
			if allowCleanup {
				want = "live"
			}
			select {
			case mode := <-scheduled:
				if mode != want {
					t.Fatalf("expected %s deferred reconcile, got %s", want, mode)
				}
			case <-time.After(time.Second):
				t.Fatal("expected deferred reconcile dispatch")
			}
		})
	}
}

func TestLiveTTSAccessLeaveConfigFailureSchedulesDeferredCleanup(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return nil, fmt.Errorf("config lookup unavailable")
	}
	var waits atomic.Int32
	delayed := make(chan struct{}, 1)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if waits.Add(1) > int32(maxLiveTTSAccessConfigLookupRetries) {
			delayed <- struct{}{}
			return false
		}
		return true
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
	})
	select {
	case <-delayed:
	case <-time.After(time.Second):
		t.Fatal("expected deferred tracked-grant cleanup after exhausted config lookups")
	}
}

func TestLiveTTSAccessRefreshDoesNotBlockCleanupAfterConfigDeactivation(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}},
		[]*models.TTSRoleGrant{{GuildID: guildID, UserID: userID, RoleID: roleID, State: models.TTSRoleGrantStateTracked}})
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	lookups := 0
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		lookups++
		if lookups == 1 {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
		}
		return nil, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	b.getGuildMemberFn = func(string, string) (*discordMember, error) {
		t.Fatal("inactive config must not fetch the formerly eligible member")
		return nil, nil
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID}})
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("inactive cleanup blocked by pending refresh: %v", err)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID)
	if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
		t.Fatal("inactive config must discard pending refresh")
	}
}

func TestLiveTTSAccessLeaveCancelsPendingJoinRefresh(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}},
		[]*models.TTSRoleGrant{{GuildID: guildID, UserID: userID, RoleID: roleID, State: models.TTSRoleGrantStateTracked}})
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	b.getGuildMemberFn = func(string, string) (*discordMember, error) {
		t.Fatal("departed member must not be refreshed")
		return nil, nil
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID}})
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}})
	state.setVoiceStates(t, &discordVoiceState{GuildID: guildID, UserID: botID, ChannelID: "voice-1"})
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("leave cleanup blocked by pending join: %v", err)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID)
	if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
		t.Fatal("departed user refresh must be discarded")
	}
}

func TestLiveTTSAccessDepartedMemberIsNotRequeuedAfterCacheChange(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}},
		[]*models.TTSRoleGrant{{GuildID: guildID, UserID: userID, RoleID: roleID, State: models.TTSRoleGrantStateTracked}})
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	lookups := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		lookups++
		if lookups > 1 {
			return nil, fmt.Errorf("departed member must not be refreshed")
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
	}
	freshMembers := make(map[string]liveTTSAccessFreshMember)
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
	if err := b.refreshPendingLiveTTSAccessMembers(guildID, freshMembers); err != nil {
		t.Fatalf("initial refresh: %v", err)
	}
	state.setVoiceStates(t, &discordVoiceState{GuildID: guildID, UserID: botID, ChannelID: "voice-1"})
	if err := state.session.State.MemberAdd(&discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}); err != nil {
		t.Fatalf("update departed member cache: %v", err)
	}
	ctx := context.WithValue(context.Background(), liveTTSAccessFreshMembersContextKey{}, freshMembers)
	if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
		t.Fatalf("departed member must not queue another refresh: %v", err)
	}
	if len(freshMembers) != 0 || len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
		t.Fatal("departed member snapshot and request must be discarded")
	}
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("tracked grant cleanup after departure: %v", err)
	}
	if lookups != 1 {
		t.Fatalf("expected no REST refresh after departure, got %d", lookups)
	}
	state.assertTrackedUsers(t)
}

func TestRunGuildTTSAccessReconcileIsolatesPersistentMemberRefreshFailure(t *testing.T) {
	for _, tracked := range []bool{false, true} {
		name := "failed member awaiting grant"
		if tracked {
			name = "failed member protected from cleanup"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			defer b.lifecycleCancel()
			guildID, botID, roleID := "guild-1", "bot-holder", "role-chat"
			channelID := "tts-channel"
			failedRoles := []string{"role-member"}
			failedChannel := "voice-1"
			grants := []*models.TTSRoleGrant{{GuildID: guildID, UserID: "departed", RoleID: roleID, State: models.TTSRoleGrantStateTracked}}
			if tracked {
				failedRoles = append(failedRoles, roleID)
				failedChannel = "voice-2"
				grants = append(grants, &models.TTSRoleGrant{GuildID: guildID, UserID: "failed", RoleID: roleID, State: models.TTSRoleGrantStateTracked})
			}
			state := newLiveTTSAccessState(t, guildID, botID, roleID,
				[]*discordMember{
					{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}},
					{GuildID: guildID, User: &discordUser{ID: "failed"}, Roles: failedRoles},
					{GuildID: guildID, User: &discordUser{ID: "healthy"}, Roles: []string{"role-member"}},
					{GuildID: guildID, User: &discordUser{ID: "departed"}, Roles: []string{roleID}},
				},
				[]*discordVoiceState{
					{GuildID: guildID, UserID: botID, ChannelID: "voice-1"},
					{GuildID: guildID, UserID: "failed", ChannelID: failedChannel},
					{GuildID: guildID, UserID: "healthy", ChannelID: "voice-1"},
				}, grants)
			bindTestDiscordSession(b, state.session)
			state.bind(t, b)
			b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
			}
			failedLookups, healthyLookups := 0, 0
			b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
				if userID == "failed" {
					failedLookups++
					return nil, fmt.Errorf("persistent member REST failure")
				}
				if userID != "healthy" {
					t.Fatalf("unexpected hydration for %s", userID)
				}
				healthyLookups++
				return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{"role-member"}}, nil
			}
			addRole := b.addMemberRoleFn
			b.addMemberRoleFn = func(guildID, userID, roleID string) error {
				if userID != "healthy" {
					t.Fatalf("failed refresh must not permit a role add for %s", userID)
				}
				return addRole(guildID, userID, roleID)
			}
			removeRole := b.removeMemberRoleFn
			b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
				if userID != "departed" {
					t.Fatalf("failed refresh must protect tracked role for %s", userID)
				}
				return removeRole(guildID, userID, roleID)
			}
			waits := 0
			deferred := make(chan time.Duration, 1)
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				waits++
				if waits > maxLiveTTSAccessConfigLookupRetries {
					deferred <- delay
					return false
				}
				// Unrelated grants and removals must finish before the first retry.
				if tracked {
					state.assertTrackedUsers(t, "failed", "healthy")
					state.assertUsersWithChatRole(t, roleID, "failed", "healthy")
				} else {
					state.assertTrackedUsers(t, "healthy")
					state.assertUsersWithChatRole(t, roleID, "healthy")
				}
				return true
			}
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "failed", currentChannelID: failedChannel})
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "healthy", currentChannelID: "voice-1"})
			logs := captureBotLogsAtLevel(t, "info", func() {
				if err := b.runGuildTTSAccessReconcile(b.backgroundContext(), guildID, true); err != nil {
					t.Fatalf("expected isolated failure and deferred recovery, got %v", err)
				}
			})
			for _, reason := range []string{ttsLogReasonCandidateSnapshot, ttsLogReasonRoleAddAttempt, ttsLogReasonRoleAddSuccess} {
				if !strings.Contains(logs, `reason="`+reason+`"`) {
					t.Fatalf("expected actual reconcile diagnostic %s in %s", reason, logs)
				}
			}
			if strings.Contains(logs, "desired_user_ids") {
				t.Fatal("reconciliation logs must not expose the eligible-member roster")
			}
			if failedLookups != maxLiveTTSAccessConfigLookupRetries+1 || healthyLookups != 1 {
				t.Fatalf("unexpected refresh attempts: failed=%d healthy=%d", failedLookups, healthyLookups)
			}
			pending := b.pendingLiveTTSAccessMemberRefreshes(guildID)
			if len(pending) != 1 || pending[0].userID != "failed" {
				t.Fatalf("only failed member should remain pending, got %+v", pending)
			}
			select {
			case delay := <-deferred:
				if delay != computeTimerRetryDelay(maxLiveTTSAccessConfigLookupRetries) {
					t.Fatalf("unexpected deferred delay: %v", delay)
				}
			case <-time.After(time.Second):
				t.Fatal("failed member must retain deferred recovery")
			}
		})
	}
}

func TestRunGuildTTSAccessReconcilePreservesRefreshRecoveryAfterRepositoryFailure(t *testing.T) {
	for _, allowCleanup := range []bool{false, true} {
		for _, mode := range []string{"persistent", "transient", "interrupted"} {
			t.Run(fmt.Sprintf("cleanup=%t/%s", allowCleanup, mode), func(t *testing.T) {
				b := newTestBot()
				defer b.lifecycleCancel()
				guildID, channelID, botID, roleID := "guild-1", "tts-channel", "bot-holder", "role-chat"
				bindTestDiscordSession(b, newTTSReconcileSession(t, guildID,
					[]*discordMember{{GuildID: guildID, User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}}},
					[]*discordVoiceState{{GuildID: guildID, UserID: "listener", ChannelID: "voice-1"}}))
				b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
					return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
				}
				refreshFailure := stdErrors.New("member REST failure during repository outage")
				repositoryFailure := stdErrors.New("tracked grant repository unavailable")
				hydrations, listings := 0, 0
				b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
					hydrations++
					if mode != "transient" || hydrations == 1 {
						return nil, refreshFailure
					}
					return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
				}
				b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
					listings++
					if mode != "transient" || listings == 1 {
						return nil, repositoryFailure
					}
					return nil, nil
				}
				var waits atomic.Int32
				deferred := make(chan time.Duration, 1)
				dispatched := make(chan bool, 1)
				b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
					if mode == "interrupted" {
						return false
					}
					if waits.Add(1) > int32(maxLiveTTSAccessConfigLookupRetries) {
						deferred <- delay
					}
					return true
				}
				b.scheduleGuildTTSAccessReconcileFn = func(string) { dispatched <- true }
				b.scheduleGuildTTSAccessStartupReconcileFn = func(string) { dispatched <- false }
				b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "listener", currentChannelID: "voice-1"})
				var runErr error
				logs := captureBotLogsAtLevel(t, "info", func() {
					runErr = b.runGuildTTSAccessReconcile(b.backgroundContext(), guildID, allowCleanup)
				})
				for _, failure := range []error{refreshFailure, repositoryFailure} {
					if !strings.Contains(logs, failure.Error()) {
						t.Fatalf("retry diagnostics lost %v: %s", failure, logs)
					}
				}
				if mode == "interrupted" {
					if !stdErrors.Is(runErr, refreshFailure) || !stdErrors.Is(runErr, repositoryFailure) {
						t.Fatalf("both failures must remain inspectable, got %v", runErr)
					}
					return
				}
				if runErr != nil {
					t.Fatalf("expected retry/deferred recovery, got %v", runErr)
				}
				if mode == "transient" {
					if hydrations != 2 || listings != 2 || waits.Load() != 1 || len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
						t.Fatalf("transient failures did not recover: hydrations=%d listings=%d waits=%d", hydrations, listings, waits.Load())
					}
					return
				}
				if hydrations != maxLiveTTSAccessConfigLookupRetries+1 || listings != hydrations || len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 1 {
					t.Fatalf("expected bounded attempts and retained refresh: hydrations=%d listings=%d", hydrations, listings)
				}
				select {
				case delay := <-deferred:
					if delay != computeTimerRetryDelay(maxLiveTTSAccessConfigLookupRetries) {
						t.Fatalf("unexpected deferred delay %v", delay)
					}
				case <-time.After(time.Second):
					t.Fatal("combined failures must schedule deferred recovery")
				}
				select {
				case cleanup := <-dispatched:
					if cleanup != allowCleanup {
						t.Fatalf("deferred retry changed cleanup mode: %t", cleanup)
					}
				case <-time.After(time.Second):
					t.Fatal("deferred recovery was not dispatched")
				}
			})
		}
	}
}

func TestRunGuildTTSAccessReconcileRetriesFailedMemberRefreshBeforeGrant(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	channelID, botID, roleID := "tts-channel", "bot-holder", "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if hydrationCalls == 1 {
			return nil, fmt.Errorf("transient member lookup failure")
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		return true
	}
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "listener", currentChannelID: "voice-1"})
	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", true); err != nil {
		t.Fatalf("expected transient refresh to recover, got %v", err)
	}
	if hydrationCalls != 2 || waitCalls != 1 || len(b.pendingLiveTTSAccessMemberRefreshes("guild-1")) != 0 {
		t.Fatalf("expected one retry and drained refresh queue, hydration=%d waits=%d pending=%d", hydrationCalls, waitCalls, len(b.pendingLiveTTSAccessMemberRefreshes("guild-1")))
	}
	if len(b.pendingLiveTTSAccessMemberRefreshes("guild-1")) != 0 {
		t.Fatal("expected worker to consume fresh member after retry")
	}
}

func TestQueuedLiveTTSAccessMemberRefreshCoalescesRepeatedVoiceEvents(t *testing.T) {
	b := newTestBot()
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "listener", currentChannelID: "voice-1"})
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "listener", previousChannelID: "voice-1", currentChannelID: "voice-2"})
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "other-listener", currentChannelID: "voice-1"})

	requests := b.pendingLiveTTSAccessMemberRefreshes("guild-1")
	if len(requests) != 2 {
		t.Fatalf("expected one queued refresh per user, got %d requests", len(requests))
	}
	for _, request := range requests {
		if request.userID == "listener" && request.currentChannelID != "voice-2" {
			t.Fatalf("expected latest listener event to replace queued refresh, got %+v", request)
		}
	}
}
