package bot

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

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
}

func (f targetChannelCommandFixture) event(t *testing.T) *disgoevents.ApplicationCommandInteractionCreate {
	t.Helper()

	leafOptions := []map[string]any{}
	if f.channelOption != "" {
		leafOptions = append(leafOptions, map[string]any{"name": "채널", "type": 7, "value": f.channelOption})
	}
	if f.deleteOption != "" {
		leafOptions = append(leafOptions,
			map[string]any{"name": "옵션", "type": 3, "value": f.deleteOption},
			map[string]any{"name": "시간", "type": 3, "value": "5분"},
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

	event := f.event(t)
	event.Respond = func(responseType disgodiscord.InteractionResponseType, data disgodiscord.InteractionResponseData, _ ...disgorest.RequestOpt) error {
		outcome.responseTypes = append(outcome.responseTypes, responseType)
		message, ok := data.(disgodiscord.MessageCreate)
		if !ok {
			t.Fatalf("unexpected interaction response data %T", data)
		}
		outcome.ephemeral = message.Flags.Has(disgodiscord.MessageFlagEphemeral)
		if len(message.Embeds) > 0 {
			outcome.title = message.Embeds[0].Title
			outcome.description = message.Embeds[0].Description
		}
		return nil
	}

	b.handleApplicationCommandInteractionHandle(newDisgoCommandInteractionHandle(event))
	waitForBackgroundWork(t, b)
	return outcome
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

func (o targetChannelCommandOutcome) requireAcceptedFor(t *testing.T, channelID string) {
	t.Helper()

	if len(o.responseTypes) != 1 || o.responseTypes[0] != disgodiscord.InteractionResponseTypeDeferredCreateMessage {
		t.Fatalf("expected the command to be deferred, got %v (%s: %s)", o.responseTypes, o.title, o.description)
	}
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
		wantTitle       string
		wantDescription string
	}{
		{
			name: "immediate purge with manage messages only in invoking channel is rejected",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: targetChannelTestManageMessages,
				resolved:            sameGuildTarget(targetChannelTestViewOnly, targetChannelTestCleanupCapable),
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
			name: "setup proceeds when discord reports no app permissions for the target",
			fixture: targetChannelCommandFixture{
				leaf: "설정", channelOption: targetChannelTestTargetChannelID, deleteOption: "즉시 삭제",
				invokingPermissions: targetChannelTestViewOnly,
				resolved:            sameGuildTarget(targetChannelTestManageMessages, 0),
			},
			acceptedFor: targetChannelTestTargetChannelID,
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
			if tt.acceptedFor != "" {
				outcome.requireAcceptedFor(t, tt.acceptedFor)
				return
			}
			outcome.requireRejected(t, tt.wantTitle, tt.wantDescription)
		})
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
