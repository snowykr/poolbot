package bot

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgorest "github.com/disgoorg/disgo/rest"
)

const (
	targetChannelTestGuildID           = "100"
	targetChannelTestInvokingChannelID = "200"
	targetChannelTestTargetChannelID   = "201"
	targetChannelTestMemberRoleID      = "400"

	targetChannelTestViewOnly        = disgodiscord.PermissionViewChannel
	targetChannelTestManageMessages  = disgodiscord.PermissionViewChannel | disgodiscord.PermissionManageMessages
	targetChannelTestCleanupCapable  = disgodiscord.PermissionViewChannel | disgodiscord.PermissionReadMessageHistory | disgodiscord.PermissionManageMessages
	targetChannelTestDeleteDenied    = "이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할"
	targetChannelTestUnverified      = "대상 채널의 권한을 확인할 수 없어 이 명령어를 실행할 수 없습니다."
	targetChannelTestChannelNotFound = "채널을 찾을 수 없습니다."
)

type targetChannelResolvedFixture struct {
	guildID           string
	channelType       disgodiscord.ChannelType
	memberPermissions disgodiscord.Permissions
	appPermissions    disgodiscord.Permissions
}

type targetChannelCommandFixture struct {
	group               string
	leaf                string
	channelOption       string
	deleteOption        string
	deleteTime          string
	invokingPermissions disgodiscord.Permissions
	memberRoleName      string
	resolved            *targetChannelResolvedFixture
}

type targetChannelCommandOutcome struct {
	responseTypes      []disgodiscord.InteractionResponseType
	title              string
	description        string
	ephemeral          bool
	lookedUpChannelIDs []string
	purgedChannelIDs   []string
	permissionLookups  int
}

func (f targetChannelCommandFixture) event(t *testing.T) *disgoevents.ApplicationCommandInteractionCreate {
	t.Helper()

	leafOptions := []map[string]any{}
	if f.channelOption != "" {
		leafOptions = append(leafOptions, map[string]any{"name": "채널", "type": 7, "value": f.channelOption})
	}
	if f.deleteOption != "" {
		deleteTime := f.deleteTime
		if deleteTime == "" {
			deleteTime = "5분"
		}
		leafOptions = append(leafOptions,
			map[string]any{"name": "옵션", "type": 3, "value": f.deleteOption},
			map[string]any{"name": "시간", "type": 3, "value": deleteTime},
		)
	}
	data := map[string]any{
		"id":   "902",
		"name": "풀봇",
		"type": 1,
		"options": []map[string]any{{
			"name": f.group,
			"type": 2,
			"options": []map[string]any{{
				"name":    f.leaf,
				"type":    1,
				"options": leafOptions,
			}},
		}},
	}
	if f.resolved != nil {
		data["resolved"] = map[string]any{"channels": map[string]any{
			f.channelOption: map[string]any{
				"id":              f.channelOption,
				"name":            "target",
				"type":            f.resolved.channelType,
				"guild_id":        f.resolved.guildID,
				"permissions":     strconv.FormatInt(int64(f.resolved.memberPermissions), 10),
				"app_permissions": strconv.FormatInt(int64(f.resolved.appPermissions), 10),
			},
		}}
	}
	memberRoles := []string{}
	if f.memberRoleName != "" {
		memberRoles = append(memberRoles, targetChannelTestMemberRoleID)
	}
	payload, err := json.Marshal(map[string]any{
		"id":             "900",
		"application_id": "901",
		"type":           2,
		"token":          "interaction-token",
		"version":        1,
		"guild_id":       targetChannelTestGuildID,
		"channel_id":     targetChannelTestInvokingChannelID,
		"channel": map[string]any{
			"id":       targetChannelTestInvokingChannelID,
			"type":     0,
			"guild_id": targetChannelTestGuildID,
			"name":     "invoking",
		},
		"member": map[string]any{
			"user":        map[string]any{"id": "300", "username": "requester"},
			"roles":       memberRoles,
			"permissions": strconv.FormatInt(int64(f.invokingPermissions), 10),
		},
		"data": data,
	})
	if err != nil {
		t.Fatalf("marshal interaction payload: %v", err)
	}

	var interaction disgodiscord.ApplicationCommandInteraction
	if err := json.Unmarshal(payload, &interaction); err != nil {
		t.Fatalf("unmarshal interaction payload: %v", err)
	}
	return &disgoevents.ApplicationCommandInteractionCreate{ApplicationCommandInteraction: interaction}
}

func (f targetChannelCommandFixture) run(t *testing.T) targetChannelCommandOutcome {
	t.Helper()

	outcome := targetChannelCommandOutcome{}
	b := newTestBot()
	b.stateCache = cleanupSetupPermissionTestCache{lookup: func(_, _ string) (int64, error) {
		outcome.permissionLookups++
		return 0, errors.New("unknown permissions")
	}}
	b.getRoleFn = func(_, roleID string) (*discordRole, error) {
		return &discordRole{ID: roleID, Name: f.memberRoleName}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		outcome.lookedUpChannelIDs = append(outcome.lookedUpChannelIDs, channelID)
		return nil, errTargetChannelTestLookupStops
	}
	b.executeImmediateCleanupFn = func(_ context.Context, channel *discordChannel, _ *time.Duration) (int, error) {
		outcome.purgedChannelIDs = append(outcome.purgedChannelIDs, channel.ID)
		return 0, nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		outcome.title = title
		outcome.description = description
	}

	b.handleApplicationCommandInteractionHandle(f.captureHandle(t, &outcome))
	waitForBackgroundWork(t, b)
	return outcome
}

func (f targetChannelCommandFixture) captureHandle(t *testing.T, outcome *targetChannelCommandOutcome) commandInteractionHandle {
	t.Helper()
	event := f.event(t)
	event.Respond = func(responseType disgodiscord.InteractionResponseType, data disgodiscord.InteractionResponseData, _ ...disgorest.RequestOpt) error {
		outcome.responseTypes = append(outcome.responseTypes, responseType)
		message, ok := data.(disgodiscord.MessageCreate)
		if !ok {
			t.Errorf("unexpected interaction response data %T", data)
			return errors.New("unexpected interaction response data")
		}
		outcome.ephemeral = message.Flags.Has(disgodiscord.MessageFlagEphemeral)
		if len(message.Embeds) > 0 {
			outcome.title = message.Embeds[0].Title
			outcome.description = message.Embeds[0].Description
		}
		return nil
	}

	return newDisgoCommandInteractionHandle(event)
}

var errTargetChannelTestLookupStops = errors.New("target channel lookup stops the handler")

func (o targetChannelCommandOutcome) requireRejected(t *testing.T, title, description string) {
	t.Helper()

	if len(o.responseTypes) != 1 || o.responseTypes[0] != disgodiscord.InteractionResponseTypeCreateMessage {
		t.Fatalf("expected a single immediate rejection response, got %v", o.responseTypes)
	}
	if !o.ephemeral {
		t.Fatal("expected rejection to be ephemeral")
	}
	if o.title != title {
		t.Fatalf("rejection title = %q, want %q", o.title, title)
	}
	if o.description != description {
		t.Fatalf("rejection description = %q, want %q", o.description, description)
	}
	if len(o.lookedUpChannelIDs) != 0 {
		t.Fatalf("rejected command must not look up a channel, got %v", o.lookedUpChannelIDs)
	}
	if len(o.purgedChannelIDs) != 0 {
		t.Fatalf("rejected command must not purge, got %v", o.purgedChannelIDs)
	}
}

func (o *targetChannelCommandOutcome) requireDeferred(t *testing.T) {
	t.Helper()
	if len(o.responseTypes) != 1 || o.responseTypes[0] != disgodiscord.InteractionResponseTypeDeferredCreateMessage || !o.ephemeral {
		t.Fatalf("expected a single ephemeral deferral, got %v (ephemeral=%t)", o.responseTypes, o.ephemeral)
	}
}

func (o targetChannelCommandOutcome) requireAcceptedFor(t *testing.T, channelID string) {
	t.Helper()
	o.requireDeferred(t)
	if len(o.lookedUpChannelIDs) != 1 || o.lookedUpChannelIDs[0] != channelID {
		t.Fatalf("expected the handler to act on channel %s, got %v", channelID, o.lookedUpChannelIDs)
	}
}

func TestDeleteCommandsEvaluatePermissionOnTargetChannel(t *testing.T) {
	sameGuildTarget := func(memberPermissions, appPermissions disgodiscord.Permissions) *targetChannelResolvedFixture {
		return &targetChannelResolvedFixture{
			guildID:           targetChannelTestGuildID,
			channelType:       disgodiscord.ChannelTypeGuildText,
			memberPermissions: memberPermissions,
			appPermissions:    appPermissions,
		}
	}

	tests := []struct {
		name            string
		fixture         targetChannelCommandFixture
		acceptedFor     string
		deferredReject  bool
		wantAppLookups  int
		wantTitle       string
		wantDescription string
	}{
		{
			name: "immediate purge with manage messages only in invoking channel is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(targetChannelTestViewOnly, 0),
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: targetChannelTestDeleteDenied,
		},
		{
			name: "immediate purge with manage messages in target channel is accepted",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: targetChannelTestViewOnly,
				resolved:            sameGuildTarget(targetChannelTestManageMessages, targetChannelTestCleanupCapable),
			},
			acceptedFor: targetChannelTestTargetChannelID,
		},
		{
			name: "timer setup with administrator in target channel is accepted",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "타이머 삭제",
				invokingPermissions: targetChannelTestViewOnly,
				resolved:            sameGuildTarget(disgodiscord.PermissionAdministrator, disgodiscord.PermissionAdministrator),
			},
			acceptedFor: targetChannelTestTargetChannelID,
		},
		{
			name: "inactive setup with manage messages only in invoking channel is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "비활성시 삭제",
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(targetChannelTestViewOnly, targetChannelTestCleanupCapable),
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: targetChannelTestDeleteDenied,
		},
		{
			name: "manage messages on a target the member cannot view is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "타이머 삭제",
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(disgodiscord.PermissionManageMessages, targetChannelTestCleanupCapable),
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: targetChannelTestDeleteDenied,
		},
		{
			name: "named role keeps bypassing channel permissions",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "타이머 삭제",
				invokingPermissions: targetChannelTestViewOnly,
				memberRoleName:      "풀봇",
				resolved:            sameGuildTarget(targetChannelTestViewOnly, targetChannelTestCleanupCapable),
			},
			acceptedFor: targetChannelTestTargetChannelID,
		},
		{
			name: "target without resolved data is rejected even for administrators",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: disgodiscord.PermissionAdministrator,
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: targetChannelTestUnverified,
		},
		{
			name: "target in another guild is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: disgodiscord.PermissionAdministrator,
				resolved: &targetChannelResolvedFixture{
					guildID:           "101",
					channelType:       disgodiscord.ChannelTypeGuildText,
					memberPermissions: disgodiscord.PermissionAdministrator,
					appPermissions:    disgodiscord.PermissionAdministrator,
				},
			},
			wantTitle:       "❌ 오류",
			wantDescription: targetChannelTestChannelNotFound,
		},
		{
			name: "target that is not a guild text channel is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: disgodiscord.PermissionAdministrator,
				resolved: &targetChannelResolvedFixture{
					guildID:           targetChannelTestGuildID,
					channelType:       disgodiscord.ChannelTypeGuildVoice,
					memberPermissions: disgodiscord.PermissionAdministrator,
					appPermissions:    disgodiscord.PermissionAdministrator,
				},
			},
			wantTitle:       "❌ 오류",
			wantDescription: targetChannelTestChannelNotFound,
		},
		{
			name: "setup on a target the bot cannot manage is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "타이머 삭제",
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(targetChannelTestManageMessages, disgodiscord.PermissionViewChannel),
			},
			deferredReject:  true,
			wantTitle:       "❌ 권한 없음",
			wantDescription: "봇에 대상 채널의 메시지 기록 보기, 메시지 관리 권한이 없어 메시지를 삭제할 수 없습니다.",
		},
		{
			name: "immediate purge on a target the bot cannot view is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(targetChannelTestManageMessages, disgodiscord.PermissionSendMessages),
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: "봇에 대상 채널의 채널 보기, 메시지 기록 보기, 메시지 관리 권한이 없어 메시지를 삭제할 수 없습니다.",
		},
		{
			name: "setup proceeds when discord reports zero and no authoritative state is available",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: targetChannelTestViewOnly,
				resolved:            sameGuildTarget(targetChannelTestManageMessages, 0),
			},
			acceptedFor:    targetChannelTestTargetChannelID,
			wantAppLookups: 1,
		},
		{
			name: "disable stays available on a target the bot lost access to",
			fixture: targetChannelCommandFixture{
				leaf: "끄기", channelOption: targetChannelTestTargetChannelID,
				invokingPermissions: targetChannelTestViewOnly,
				resolved:            sameGuildTarget(targetChannelTestManageMessages, 0),
			},
			acceptedFor: targetChannelTestTargetChannelID,
		},
		{
			name: "disable with manage messages only in invoking channel is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "끄기", channelOption: targetChannelTestTargetChannelID,
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(targetChannelTestViewOnly, targetChannelTestCleanupCapable),
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: targetChannelTestDeleteDenied,
		},
		{
			name: "status for another channel with manage messages only in invoking channel is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "상태", channelOption: targetChannelTestTargetChannelID,
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(targetChannelTestViewOnly, targetChannelTestCleanupCapable),
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: targetChannelTestDeleteDenied,
		},
		{
			name: "status without channel option keeps using invoking channel permissions",
			fixture: targetChannelCommandFixture{
				leaf:                "상태",
				invokingPermissions: disgodiscord.PermissionManageMessages,
			},
			acceptedFor: targetChannelTestInvokingChannelID,
		},
		{
			name: "status without channel option and without permission stays rejected",
			fixture: targetChannelCommandFixture{
				leaf:                "상태",
				invokingPermissions: targetChannelTestViewOnly,
			},
			wantTitle:       "❌ 권한 없음",
			wantDescription: targetChannelTestDeleteDenied,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.fixture.group = "삭제"
			outcome := tt.fixture.run(t)
			if outcome.permissionLookups != tt.wantAppLookups {
				t.Fatalf("app permission lookup count = %d, want %d", outcome.permissionLookups, tt.wantAppLookups)
			}
			if tt.acceptedFor != "" {
				outcome.requireAcceptedFor(t, tt.acceptedFor)
				return
			}
			if tt.deferredReject {
				outcome.requireDeferred(t)
				if outcome.title != tt.wantTitle || outcome.description != tt.wantDescription || len(outcome.lookedUpChannelIDs) != 0 {
					t.Fatalf("expected deferred permission rejection before channel lookup: %+v", outcome)
				}
				return
			}
			outcome.requireRejected(t, tt.wantTitle, tt.wantDescription)
		})
	}
}

const targetChannelTestBotID = "301"

type cleanupSetupPermissionTestCache struct {
	discordStateCache
	lookup func(userID, channelID string) (int64, error)
}

func (c cleanupSetupPermissionTestCache) User() *discordUser {
	return &discordUser{ID: targetChannelTestBotID, Bot: true}
}

func (c cleanupSetupPermissionTestCache) UserChannelPermissions(userID, channelID string) (int64, error) {
	return c.lookup(userID, channelID)
}

func cleanupSetupPermissionFixture(deleteOption string) targetChannelCommandFixture {
	return targetChannelCommandFixture{
		group: "삭제", leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: deleteOption,
		invokingPermissions: targetChannelTestViewOnly,
		resolved: &targetChannelResolvedFixture{
			guildID: targetChannelTestGuildID, channelType: disgodiscord.ChannelTypeGuildText,
			memberPermissions: targetChannelTestManageMessages,
		},
	}
}

func roleOnlyCleanupSetupPermissionFixture(deleteOption string) targetChannelCommandFixture {
	fixture := cleanupSetupPermissionFixture(deleteOption)
	fixture.resolved.memberPermissions = targetChannelTestViewOnly
	fixture.memberRoleName = "역할"
	return fixture
}

func TestCleanupSetupResolvesAmbiguousAppPermissionsOnSelectedChannel(t *testing.T) {
	for _, tt := range []struct {
		name, option  string
		permissions   disgodiscord.Permissions
		lookupErr     error
		wantMissing   string
		wantWriteMode string
		wantPurge     bool
	}{
		{name: "authoritative zero denies inactive setup", option: "비활성시 삭제", wantMissing: "채널 보기, 메시지 기록 보기, 메시지 관리"},
		{name: "authoritative partial denies timer setup", option: "타이머 삭제", permissions: targetChannelTestViewOnly, wantMissing: "메시지 기록 보기, 메시지 관리"},
		{name: "authoritative zero denies immediate purge", option: "즉시 삭제", wantMissing: "채널 보기, 메시지 기록 보기, 메시지 관리"},
		{name: "adequate allows timer write", option: "타이머 삭제", permissions: targetChannelTestCleanupCapable, wantWriteMode: CleanupModeTimer},
		{name: "unknown allows inactive write", option: "비활성시 삭제", lookupErr: errors.New("cache unavailable"), wantWriteMode: CleanupModeInactive},
		{name: "administrator allows immediate purge", option: "즉시 삭제", permissions: disgodiscord.PermissionAdministrator, wantPurge: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			var outcome targetChannelCommandOutcome
			var lookups [][2]string
			b.stateCache = cleanupSetupPermissionTestCache{lookup: func(userID, channelID string) (int64, error) {
				lookups = append(lookups, [2]string{userID, channelID})
				if len(outcome.responseTypes) != 1 || outcome.responseTypes[0] != disgodiscord.InteractionResponseTypeDeferredCreateMessage {
					t.Error("app permissions resolved before the interaction was deferred")
				}
				return int64(tt.permissions), tt.lookupErr
			}}
			b.getChannelFn = func(channelID string) (*discordChannel, error) {
				outcome.lookedUpChannelIDs = append(outcome.lookedUpChannelIDs, channelID)
				return &discordChannel{ID: channelID, GuildID: targetChannelTestGuildID, Name: "target", Type: discordChannelTypeGuildText}, nil
			}
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
			var writes []models.ChannelConfig
			recordWrite := func(config *models.ChannelConfig) error {
				writes = append(writes, *config)
				return nil
			}
			b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error { return recordWrite(config) }
			b.replaceTimerConfigAndRequeueMessageExpiriesFn = recordWrite
			b.launchTimerStartupRestoreFn = func(string, string, time.Duration) {}
			b.startInactiveCleanupRuntimeFn = func(*discordChannel, int, *time.Time) error { return nil }
			b.executeImmediateCleanupFn = func(_ context.Context, channel *discordChannel, _ *time.Duration) (int, error) {
				outcome.purgedChannelIDs = append(outcome.purgedChannelIDs, channel.ID)
				return 1, nil
			}
			followups := 0
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				followups++
				outcome.title, outcome.description = title, description
			}

			b.handleApplicationCommandInteractionHandle(cleanupSetupPermissionFixture(tt.option).captureHandle(t, &outcome))
			waitForBackgroundWork(t, b)
			outcome.requireDeferred(t)
			if len(lookups) != 1 || lookups[0] != [2]string{targetChannelTestBotID, targetChannelTestTargetChannelID} {
				t.Fatalf("permission lookup identities = %v, want bot and selected channel", lookups)
			}
			if followups != 1 {
				t.Fatalf("followup count = %d, want 1", followups)
			}
			if tt.wantMissing != "" {
				want := "봇에 대상 채널의 " + tt.wantMissing + " 권한이 없어 메시지를 삭제할 수 없습니다."
				if outcome.title != "❌ 권한 없음" || outcome.description != want || len(outcome.lookedUpChannelIDs) != 0 {
					t.Fatalf("expected permission denial before cleanup handoff: %+v", outcome)
				}
			} else {
				outcome.requireAcceptedFor(t, targetChannelTestTargetChannelID)
				wantTitle := "✅ target 채널 설정 완료"
				if tt.wantPurge {
					wantTitle = "✅ target 채널 청소 완료"
				}
				if outcome.title != wantTitle {
					t.Fatalf("followup title = %q, want %q", outcome.title, wantTitle)
				}
			}
			if tt.wantWriteMode == "" {
				if len(writes) != 0 {
					t.Fatalf("unexpected cleanup writes: %+v", writes)
				}
			} else if len(writes) != 1 || writes[0].GuildID != targetChannelTestGuildID || writes[0].ChannelID != targetChannelTestTargetChannelID || !writes[0].Enabled || writes[0].Option != tt.wantWriteMode || writes[0].Interval != 300 {
				t.Fatalf("expected one %s config write for selected channel, got %+v", tt.wantWriteMode, writes)
			}
			if tt.wantPurge {
				if len(outcome.purgedChannelIDs) != 1 || outcome.purgedChannelIDs[0] != targetChannelTestTargetChannelID {
					t.Fatalf("expected one purge of selected channel, got %v", outcome.purgedChannelIDs)
				}
			} else if len(outcome.purgedChannelIDs) != 0 {
				t.Fatalf("unexpected purges: %v", outcome.purgedChannelIDs)
			}
		})
	}
}

func TestCleanupSetupDoesNotResolvePermissionsWhenDeferralFails(t *testing.T) {
	for _, failure := range []string{"error", "panic"} {
		t.Run(failure, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			policyReads, roleLookups := 0, 0
			b.getChannelConfigFn = func(_, _ string) (*models.Channel, error) {
				policyReads++
				return nil, nil
			}
			b.getRoleFn = func(_, roleID string) (*discordRole, error) {
				roleLookups++
				return &discordRole{ID: roleID, Name: "역할"}, nil
			}
			fixture := roleOnlyCleanupSetupPermissionFixture("타이머 삭제")
			event := fixture.event(t)
			attempts := 0
			event.Respond = func(responseType disgodiscord.InteractionResponseType, _ disgodiscord.InteractionResponseData, _ ...disgorest.RequestOpt) error {
				attempts++
				if responseType != disgodiscord.InteractionResponseTypeDeferredCreateMessage {
					t.Errorf("unexpected response after a failed deferral: %v", responseType)
				}
				if failure == "panic" {
					panic("deferral panic")
				}
				return errors.New("deferral failed")
			}
			panicked := runRecovered("test_cleanup_setup_ack", func() {
				b.handleApplicationCommandInteractionHandle(newDisgoCommandInteractionHandle(event))
			})
			waitForBackgroundWork(t, b)
			if panicked != (failure == "panic") || attempts != 1 || b.cleanupSetupPermissionInFlight != 0 || policyReads != 0 || roleLookups != 0 {
				t.Fatalf("deferral failure: panicked=%v, attempts=%d, occupied slots=%d, policy reads=%d, role lookups=%d", panicked, attempts, b.cleanupSetupPermissionInFlight, policyReads, roleLookups)
			}

			var retry targetChannelCommandOutcome
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				retry.title, retry.description = title, description
			}
			b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &retry))
			waitForBackgroundWork(t, b)
			retry.requireDeferred(t)
			if retry.title != "❌ 권한 없음" || retry.description != targetChannelTestDeleteDenied {
				t.Fatalf("expected generic denial after retry: %+v", retry)
			}
			if policyReads != 1 || roleLookups != 1 {
				t.Fatalf("same caller's retry: policy reads=%d, role lookups=%d; want one each", policyReads, roleLookups)
			}
		})
	}
}

func TestCleanupSetupDefersBeforeNamedRoleAuthorization(t *testing.T) {
	for _, roleName := range []string{"풀봇", "다른 역할"} {
		t.Run(roleName, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			started := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			b.getRoleFn = func(guildID, roleID string) (*discordRole, error) {
				if guildID != targetChannelTestGuildID || roleID != targetChannelTestMemberRoleID {
					t.Errorf("role lookup = %s/%s, want invoker's guild and role", guildID, roleID)
				}
				close(started)
				<-release
				return &discordRole{ID: roleID, Name: roleName}, nil
			}
			b.stateCache = cleanupSetupPermissionTestCache{lookup: func(_, _ string) (int64, error) {
				select {
				case <-release:
				default:
					t.Error("app permission lookup ran before invoker role resolution")
				}
				if roleName != "풀봇" {
					t.Error("unauthorized invoker triggered app permission resolution")
				}
				return int64(targetChannelTestCleanupCapable), nil
			}}
			var outcome targetChannelCommandOutcome
			b.getChannelFn = func(channelID string) (*discordChannel, error) {
				outcome.lookedUpChannelIDs = append(outcome.lookedUpChannelIDs, channelID)
				return nil, errTargetChannelTestLookupStops
			}
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
				outcome.title, outcome.description = title, description
			}
			fixture := cleanupSetupPermissionFixture("타이머 삭제")
			fixture.memberRoleName = roleName
			fixture.resolved.memberPermissions = targetChannelTestViewOnly
			handle := fixture.captureHandle(t, &outcome)
			requireReturnsWhileWorkIsBlocked(t, "named-role cleanup setup callback", func() { b.handleApplicationCommandInteractionHandle(handle) })
			outcome.requireDeferred(t)
			requireSignal(t, started, "invoker role lookup to start")
			unblock()
			waitForBackgroundWork(t, b)
			if roleName == "풀봇" {
				outcome.requireAcceptedFor(t, targetChannelTestTargetChannelID)
			} else if outcome.title != "❌ 권한 없음" || outcome.description != targetChannelTestDeleteDenied || len(outcome.lookedUpChannelIDs) != 0 {
				t.Fatalf("expected invoker denial before cleanup handoff: %+v", outcome)
			}
		})
	}
}

func TestCleanupSetupPermissionLookupAllowsOtherCallbacksAndBoundsInFlightWork(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	started := make(chan struct{}, cleanupSetupPermissionLimit+1)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	var lookups atomic.Int32
	b.stateCache = cleanupSetupPermissionTestCache{lookup: func(_, _ string) (int64, error) {
		lookups.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return 0, nil
	}}
	var statusChannelID string
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != targetChannelTestInvokingChannelID {
			t.Errorf("cleanup proceeded for channel %s despite pending or denied permissions", channelID)
			return nil, errTargetChannelTestLookupStops
		}
		statusChannelID = channelID
		return nil, errTargetChannelTestLookupStops
	}
	followups := make(chan string, cleanupSetupPermissionLimit+3)
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) { followups <- description }

	fixture := cleanupSetupPermissionFixture("타이머 삭제")
	for range cleanupSetupPermissionLimit - 1 {
		var outcome targetChannelCommandOutcome
		handle := fixture.captureHandle(t, &outcome)
		requireReturnsWhileWorkIsBlocked(t, "cleanup setup callback", func() { b.handleApplicationCommandInteractionHandle(handle) })
		outcome.requireDeferred(t)
		requireSignal(t, started, "app permission lookup to start")
	}

	// The last slot is occupied before the deferred response returns; no lookup can start yet.
	ackStarted := make(chan struct{})
	ackRelease := make(chan struct{})
	unblockAck := sync.OnceFunc(func() { close(ackRelease) })
	t.Cleanup(unblockAck)
	var pendingOutcome targetChannelCommandOutcome
	pendingHandle := fixture.captureHandle(t, &pendingOutcome)
	respond := pendingHandle.respondSpecFn
	pendingHandle.respondSpecFn = func(spec commandMessageSpec, responseType commandInteractionResponseType) error {
		close(ackStarted)
		<-ackRelease
		return respond(spec, responseType)
	}
	pendingReturned := make(chan struct{})
	go func() {
		defer close(pendingReturned)
		b.handleApplicationCommandInteractionHandle(pendingHandle)
	}()
	requireSignal(t, ackStarted, "last admitted setup to start deferral")

	var statusOutcome targetChannelCommandOutcome
	status := targetChannelCommandFixture{group: "삭제", leaf: "상태", invokingPermissions: disgodiscord.PermissionAdministrator}
	statusHandle := status.captureHandle(t, &statusOutcome)
	requireReturnsWhileWorkIsBlocked(t, "unrelated cleanup status callback", func() { b.handleApplicationCommandInteractionHandle(statusHandle) })
	statusOutcome.requireDeferred(t)
	if statusChannelID != targetChannelTestInvokingChannelID || requireReceive(t, followups, "status followup") != targetChannelTestChannelNotFound {
		t.Fatal("status callback did not reach its regular handler while the lookups were blocked")
	}

	var busyOutcome targetChannelCommandOutcome
	busyHandle := fixture.captureHandle(t, &busyOutcome)
	requireReturnsWhileWorkIsBlocked(t, "saturated cleanup setup callback", func() { b.handleApplicationCommandInteractionHandle(busyHandle) })
	busyOutcome.requireRejected(t, "❌ 오류", cleanupSetupBusyMessage)
	select {
	case got := <-followups:
		t.Fatalf("unexpected followup while lookups are blocked: %q", got)
	default:
	}
	if got := lookups.Load(); got != cleanupSetupPermissionLimit-1 {
		t.Fatalf("started %d lookups while final ACK was blocked, want %d", got, cleanupSetupPermissionLimit-1)
	}

	unblockAck()
	requireSignal(t, pendingReturned, "final admitted callback to finish")
	pendingOutcome.requireDeferred(t)
	requireSignal(t, started, "last admitted permission lookup to start")
	unblock()
	waitForBackgroundWork(t, b)
	var retryOutcome targetChannelCommandOutcome
	b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &retryOutcome))
	waitForBackgroundWork(t, b)
	retryOutcome.requireDeferred(t)
	if got := lookups.Load(); got != cleanupSetupPermissionLimit+1 {
		t.Fatalf("retry did not claim a released slot: %d lookups", got)
	}
}

func TestCleanupSetupRoleOnlyAdmissionIsPerCaller(t *testing.T) {
	held := suspendedCleanupCommandConfig(CleanupModeTimer)
	b, _ := newCleanupReactivationCommandHarness(t, held)
	var reads, proofs, resumes atomic.Int32
	readConfig := b.getChannelConfigFn
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		reads.Add(1)
		return readConfig(guildID, channelID)
	}
	started := make(chan string, cleanupSetupPermissionLimit)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	b.freshCleanupReactivationPermissionsFn = func(_ context.Context, _, _, memberID string, _ []string) (int64, bool, error) {
		if proofs.Add(1) <= cleanupSetupPermissionLimit {
			started <- memberID
		}
		<-release
		return 0, false, nil
	}
	b.reactivateCleanupPermissionSuspensionFn = func(context.Context, string, string, int64, time.Time) (*models.Channel, error) {
		resumes.Add(1)
		return nil, errors.New("unexpected reactivation")
	}
	followups := make(chan string, cleanupSetupPermissionLimit+2)
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) {
		followups <- description
	}
	run := func(fixture targetChannelCommandFixture, guildID, memberID string) *targetChannelCommandOutcome {
		t.Helper()
		var outcome targetChannelCommandOutcome
		handle := fixture.captureHandle(t, &outcome)
		handle.contextOverride.MemberUserID = memberID
		handle.contextOverride.GuildID = guildID
		handle.contextOverride.ResolvedChannels[fixture.channelOption].GuildID = guildID
		requireReturnsWhileWorkIsBlocked(t, "cleanup setup callback", func() { b.handleApplicationCommandInteractionHandle(handle) })
		return &outcome
	}
	admit := func(fixture targetChannelCommandFixture, memberID, proofMemberID string) {
		t.Helper()
		run(fixture, targetChannelTestGuildID, memberID).requireDeferred(t)
		if got := requireReceive(t, started, "fresh proof to start"); got != proofMemberID {
			t.Fatalf("proof requested for member %q, want %q", got, proofMemberID)
		}
	}
	roleOnly := roleOnlyCleanupSetupPermissionFixture("타이머 삭제")
	admit(roleOnly, "300", "300")

	// Changing targets, guild, option or app permissions does not change the caller's reservation.
	otherTarget := roleOnlyCleanupSetupPermissionFixture("비활성시 삭제")
	otherTarget.channelOption = "202"
	otherTarget.resolved.appPermissions = targetChannelTestCleanupCapable
	immediate := roleOnlyCleanupSetupPermissionFixture("즉시 삭제")
	for range cleanupSetupPermissionLimit {
		run(otherTarget, "101", "300").requireRejected(t, "❌ 오류", cleanupSetupBusyMessage)
		run(immediate, targetChannelTestGuildID, "300").requireRejected(t, "❌ 오류", cleanupSetupBusyMessage)
	}
	for _, memberID := range []string{"", "0", "invalid"} {
		run(roleOnly, targetChannelTestGuildID, memberID).requireRejected(t, "❌ 권한 없음", targetChannelTestDeleteDenied)
		run(immediate, targetChannelTestGuildID, memberID).requireRejected(t, "❌ 권한 없음", targetChannelTestDeleteDenied)
	}

	admit(roleOnly, "301", "301")
	moderator := cleanupSetupPermissionFixture("타이머 삭제")
	admit(moderator, "300", "")
	admit(moderator, "300", "")
	run(roleOnly, targetChannelTestGuildID, "302").requireRejected(t, "❌ 오류", cleanupSetupBusyMessage)
	if gotReads, gotProofs, gotResumes := reads.Load(), proofs.Load(), resumes.Load(); gotReads != cleanupSetupPermissionLimit || gotProofs != cleanupSetupPermissionLimit || gotResumes != 0 || len(followups) != 0 {
		t.Fatalf("before proof release: reads=%d, proofs=%d, resumes=%d, followups=%d", gotReads, gotProofs, gotResumes, len(followups))
	}
	unblock()
	waitForBackgroundWork(t, b)
	for range cleanupSetupPermissionLimit {
		requireReceive(t, followups, "completed setup followup")
	}

	// Neither a denied proof nor a full pool leaves a caller reservation or caches a denial.
	for _, memberID := range []string{"300", "302"} {
		run(roleOnly, targetChannelTestGuildID, memberID).requireDeferred(t)
		waitForBackgroundWork(t, b)
		if got := requireReceive(t, followups, "retried setup followup"); got != targetChannelTestDeleteDenied {
			t.Fatalf("retry followup = %q, want generic denial", got)
		}
	}
	if gotReads, gotProofs, gotResumes := reads.Load(), proofs.Load(), resumes.Load(); gotReads != cleanupSetupPermissionLimit+2 || gotProofs != cleanupSetupPermissionLimit+2 || gotResumes != 0 || len(followups) != 0 {
		t.Fatalf("after retry: reads=%d, proofs=%d, resumes=%d, followups=%d", gotReads, gotProofs, gotResumes, len(followups))
	}
}

func TestCleanupSetupShutdownReleasesSlotWhileDeferralIsBlocked(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	b.getChannelConfigFn = func(_, _ string) (*models.Channel, error) {
		t.Error("policy lookup started without a successful deferral")
		return nil, errors.New("unexpected policy lookup")
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) {
		t.Errorf("unexpected cleanup setup followup during shutdown: %s", description)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	returned := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var outcome targetChannelCommandOutcome
	fixture := roleOnlyCleanupSetupPermissionFixture("타이머 삭제")
	handle := fixture.captureHandle(t, &outcome)
	respond := handle.respondSpecFn
	handle.respondSpecFn = func(spec commandMessageSpec, responseType commandInteractionResponseType) error {
		close(started)
		<-release
		return respond(spec, responseType)
	}
	go func() {
		defer close(returned)
		b.handleApplicationCommandInteractionHandle(handle)
	}()
	t.Cleanup(func() {
		unblock()
		requireSignal(t, returned, "setup callback to finish")
	})
	requireSignal(t, started, "setup callback to begin deferral")
	var duplicate targetChannelCommandOutcome
	duplicateHandle := fixture.captureHandle(t, &duplicate)
	requireReturnsWhileWorkIsBlocked(t, "duplicate cleanup setup callback", func() { b.handleApplicationCommandInteractionHandle(duplicateHandle) })
	duplicate.requireRejected(t, "❌ 오류", cleanupSetupBusyMessage)
	b.Stop()
	if slots, callers := b.cleanupSetupPermissionInFlight, len(b.cleanupSetupPermissionCallers); slots != 0 || callers != 0 {
		t.Fatalf("Stop retained %d setup slots and %d callers while deferral was blocked", slots, callers)
	}
	unblock()
	requireSignal(t, returned, "setup callback to finish after deferral")
	outcome.requireDeferred(t)
}

func TestCleanupSetupPermissionCancellationPreventsWrites(t *testing.T) {
	for _, blockedAt := range []string{"permission resolution", "channel lookup", "previous config snapshot"} {
		t.Run(blockedAt, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			started := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			b.stateCache = cleanupSetupPermissionTestCache{lookup: func(_, _ string) (int64, error) {
				if blockedAt == "permission resolution" {
					close(started)
					<-release
				}
				return int64(targetChannelTestCleanupCapable), nil
			}}
			b.getChannelFn = func(channelID string) (*discordChannel, error) {
				switch blockedAt {
				case "channel lookup":
					close(started)
					<-release
				case "permission resolution", "previous config snapshot":
					t.Error("cancelled permission or policy lookup continued into command channel lookup")
				}
				return &discordChannel{ID: channelID, GuildID: targetChannelTestGuildID, Name: "target", Type: discordChannelTypeGuildText}, nil
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				if blockedAt != "previous config snapshot" {
					return nil, nil
				}
				close(started)
				<-release
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 60}, nil
			}
			unexpectedWrite := func(*models.ChannelConfig) error {
				t.Error("cancelled cleanup setup reached the config write")
				return errors.New("unexpected config write")
			}
			b.replaceChannelConfigFn = func(config *models.ChannelConfig, _ time.Time) error { return unexpectedWrite(config) }
			b.replaceTimerConfigAndRequeueMessageExpiriesFn = unexpectedWrite
			b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) {
				t.Errorf("unexpected cleanup setup followup during shutdown: %s", description)
			}
			var outcome targetChannelCommandOutcome
			b.getRoleFn = func(_, roleID string) (*discordRole, error) {
				return &discordRole{ID: roleID, Name: "풀봇"}, nil
			}
			fixture := roleOnlyCleanupSetupPermissionFixture("타이머 삭제")
			handle := fixture.captureHandle(t, &outcome)
			requireReturnsWhileWorkIsBlocked(t, "cleanup setup callback", func() { b.handleApplicationCommandInteractionHandle(handle) })
			outcome.requireDeferred(t)
			requireSignal(t, started, blockedAt)

			stopped := make(chan struct{})
			go func() {
				b.Stop()
				close(stopped)
			}()
			requireSignal(t, b.backgroundContext().Done(), "shutdown cancellation")
			select {
			case <-stopped:
				t.Fatal("Stop returned before the cleanup setup worker finished")
			default:
			}
			unblock()
			requireSignal(t, stopped, "Stop after the in-flight lookup returned")
			waitForBackgroundWork(t, b)
			if slots, callers := b.cleanupSetupPermissionInFlight, len(b.cleanupSetupPermissionCallers); slots != 0 || callers != 0 {
				t.Fatalf("shutdown retained %d setup slots and %d callers", slots, callers)
			}
		})
	}
}

func TestCleanupSetupPermissionSlotsReturnAfterPanicAndAdmissionRefusal(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	lookups := 0
	b.stateCache = cleanupSetupPermissionTestCache{lookup: func(_, _ string) (int64, error) {
		lookups++
		panic("permission lookup panic")
	}}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, _, description string, _ int) {
		t.Errorf("unexpected followup for panicked or refused setup: %s", description)
	}
	b.getRoleFn = func(_, roleID string) (*discordRole, error) {
		return &discordRole{ID: roleID, Name: "풀봇"}, nil
	}
	fixture := roleOnlyCleanupSetupPermissionFixture("타이머 삭제")
	for range cleanupSetupPermissionLimit + 1 {
		var outcome targetChannelCommandOutcome
		b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &outcome))
		waitForBackgroundWork(t, b)
		outcome.requireDeferred(t)
	}
	if lookups != cleanupSetupPermissionLimit+1 {
		t.Fatalf("panics leaked admission slots: ran %d lookups", lookups)
	}

	// Model the tracker refusing work after both setup reservations are acquired.
	if !b.stopBackgroundWork(backgroundWorkTestTimeout) {
		t.Fatal("expected the tracker to be idle")
	}
	var trackerRefusal targetChannelCommandOutcome
	b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &trackerRefusal))
	trackerRefusal.requireRejected(t, "❌ 오류", cleanupSetupShutdownMessage)
	b.Stop()
	var shutdownRefusal targetChannelCommandOutcome
	b.handleApplicationCommandInteractionHandle(fixture.captureHandle(t, &shutdownRefusal))
	shutdownRefusal.requireRejected(t, "❌ 오류", cleanupSetupShutdownMessage)
	if slots, callers := b.cleanupSetupPermissionInFlight, len(b.cleanupSetupPermissionCallers); slots != 0 || callers != 0 || lookups != cleanupSetupPermissionLimit+1 {
		t.Fatalf("admission refusal: slots=%d, callers=%d, lookups=%d", slots, callers, lookups)
	}
}

func TestChannelConfigCommandsEvaluateAdministratorOnTargetChannel(t *testing.T) {
	target := func(guildID string, memberPermissions disgodiscord.Permissions) *targetChannelResolvedFixture {
		return &targetChannelResolvedFixture{
			guildID:           guildID,
			channelType:       disgodiscord.ChannelTypeGuildText,
			memberPermissions: memberPermissions,
		}
	}

	for _, group := range []string{"tts", "음악"} {
		tests := []struct {
			name            string
			fixture         targetChannelCommandFixture
			accepted        bool
			wantTitle       string
			wantDescription string
		}{
			{
				name: "administrator only in invoking channel is rejected",
				fixture: targetChannelCommandFixture{
					invokingPermissions: disgodiscord.PermissionAdministrator,
					resolved:            target(targetChannelTestGuildID, targetChannelTestManageMessages),
				},
				wantTitle:       "❌ 권한 없음",
				wantDescription: ttsConfigPermissionDeniedMessage,
			},
			{
				name: "administrator in target channel is accepted",
				fixture: targetChannelCommandFixture{
					invokingPermissions: targetChannelTestViewOnly,
					resolved:            target(targetChannelTestGuildID, disgodiscord.PermissionAdministrator),
				},
				accepted: true,
			},
			{
				name: "named role keeps bypassing channel permissions",
				fixture: targetChannelCommandFixture{
					invokingPermissions: targetChannelTestViewOnly,
					memberRoleName:      "봇 관리자",
					resolved:            target(targetChannelTestGuildID, targetChannelTestViewOnly),
				},
				accepted: true,
			},
			{
				name: "target without resolved data is rejected even for administrators",
				fixture: targetChannelCommandFixture{
					invokingPermissions: disgodiscord.PermissionAdministrator,
				},
				wantTitle:       "❌ 권한 없음",
				wantDescription: targetChannelTestUnverified,
			},
			{
				name: "target in another guild is rejected",
				fixture: targetChannelCommandFixture{
					invokingPermissions: disgodiscord.PermissionAdministrator,
					resolved:            target("101", disgodiscord.PermissionAdministrator),
				},
				wantTitle:       "❌ 오류",
				wantDescription: targetChannelTestChannelNotFound,
			},
		}

		for _, tt := range tests {
			t.Run(group+"/"+tt.name, func(t *testing.T) {
				tt.fixture.group = group
				tt.fixture.leaf = "채널"
				tt.fixture.channelOption = targetChannelTestTargetChannelID
				outcome := tt.fixture.run(t)
				if tt.accepted {
					outcome.requireAcceptedFor(t, targetChannelTestTargetChannelID)
					return
				}
				outcome.requireRejected(t, tt.wantTitle, tt.wantDescription)
			})
		}
	}
}
