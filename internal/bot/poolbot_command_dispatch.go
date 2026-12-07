package bot

import (
	"context"
	"errors"
	"fmt"

	"poolbot/internal/logger"
)

const (
	cleanupSetupPermissionLimit = 4
	cleanupSetupBusyMessage     = "삭제 설정 요청이 많습니다. 잠시 후 다시 시도해 주세요."
	cleanupSetupShutdownMessage = "봇이 종료 중이라 삭제 설정을 시작하지 못했습니다. 잠시 후 다시 시도해 주세요."
	deleteCommandDeniedMessage  = "이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할"
)

func (b *Bot) handlePoolBotCommandInvocationHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, invocation poolBotCommandInvocation) {
	target, err := resolveCommandTargetChannel(ctx, invocation.Options)
	if err != nil {
		b.respondCommandTargetChannelRejectionHandle(handle, err)
		return
	}
	permissionCtx := ctx
	permissionCtx.MemberPermissions = target.memberPermissions(ctx.MemberPermissions)

	switch invocation.PrimaryName {
	case "삭제":
		var req deleteCommandRequest
		var parseErr error
		isSetup := invocation.LeafName == "설정"
		if isSetup {
			req, parseErr = parseDeleteCommandRequest(invocation.Options)
		}
		explicitSetup := isSetup && target.explicit
		if explicitSetup {
			mode := persistentCleanupSetupMode(req.Option)
			// A persistent setup must read the policy before trusting either interaction mask.
			// Immediate cleanup keeps the existing zero-mask lookup path.
			if mode != "" || target.resolved.AppPermissions == 0 {
				b.startCleanupSetupWithPermissionLookup(handle, permissionCtx, target, req, mode, parseErr)
				return
			}
		}
		if !b.checkUserPermissionsContext(permissionCtx) {
			b.respondWithEmbedHandle(handle, "❌ 권한 없음", deleteCommandDeniedMessage, 0xED4245, true)
			return
		}
		if explicitSetup {
			if missing := missingCleanupAppPermissionLabels(target.resolved.AppPermissions); len(missing) > 0 {
				b.respondWithEmbedHandle(handle, "❌ 권한 없음", cleanupAppPermissionDeniedMessage(missing), 0xED4245, true)
				return
			}
		}

		if err := b.respondInteractionDeferredHandle(handle); err != nil {
			b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
			return
		}

		switch invocation.LeafName {
		case "설정":
			if parseErr != nil {
				b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(parseErr), 0xED4245)
				return
			}

			b.handleDeferredCleanupSetupHandle(context.Background(), handle, req)

		case "상태":
			req, err := parseDeleteStatusCommandRequest(invocation.Options, ctx.ChannelID)
			if err != nil {
				b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245)
				return
			}

			channel, err := b.getChannel(req.ChannelID)
			if err != nil {
				b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
				return
			}
			b.handleCleanupStatusTargetHandle(handle, newCleanupChannelTarget(channel))

		case "끄기":
			req, err := parseDeleteDisableCommandRequest(invocation.Options)
			if err != nil {
				b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245)
				return
			}

			channel, err := b.getChannel(req.ChannelID)
			if err != nil {
				b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
				return
			}
			b.handleDisableCleanupTargetHandle(handle, newCleanupChannelTarget(channel))

		default:
			b.followUpWithEmbedHandle(handle, "❌ 오류", deleteCommandShapeChangedMessage, 0xED4245)
		}

	case "tts":
		switch invocation.LeafName {
		case "채널":
			if !b.checkTTSConfigPermissionsContext(permissionCtx) {
				b.respondWithEmbedHandle(handle, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSChannelHandle(handle, invocation.Options)

		case "봇":
			if !b.checkTTSConfigPermissionsContext(ctx) {
				b.respondWithEmbedHandle(handle, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSExternalBotUserWithContextHandle(handle, ctx, invocation.Options)

		case "채팅역할":
			if !b.checkTTSConfigPermissionsContext(ctx) {
				b.respondWithEmbedHandle(handle, "❌ 권한 없음",
					ttsConfigPermissionDeniedMessage,
					0xED4245, true)
				return
			}
			b.handleTTSChatRoleWithContextHandle(handle, ctx, invocation.Options)

		case "목소리":
			b.handleTTSVoiceWithContextHandle(handle, ctx, invocation.Options)
		}

	case "음악":
		if invocation.LeafName == "채널" && !b.checkTTSConfigPermissionsContext(permissionCtx) {
			b.respondWithEmbedHandle(handle, "❌ 권한 없음",
				ttsConfigPermissionDeniedMessage,
				0xED4245, true)
			return
		}
		b.handleMusicCommandInvocationHandle(handle, ctx, invocation)
	}
}

func persistentCleanupSetupMode(option string) string {
	switch option {
	case "비활성시 삭제", discordDeleteOptionPeriodic:
		return CleanupModeInactive
	case "타이머 삭제":
		return CleanupModeTimer
	default:
		return ""
	}
}

func hasSelectedCleanupManagementPermission(ctx poolBotInteractionContext) bool {
	return ctx.MemberPermissions >= 0 && ctx.MemberPermissions&(discordPermissionAdministrator|discordPermissionManageMessages) != 0
}

func (b *Bot) reserveCleanupSetupPermission(memberID string) func() {
	b.cleanupSetupPermissionMu.Lock()
	defer b.cleanupSetupPermissionMu.Unlock()
	if _, busy := b.cleanupSetupPermissionCallers[memberID]; busy {
		return nil
	}
	if b.cleanupSetupPermissionInFlight >= cleanupSetupPermissionLimit {
		return nil
	}
	b.cleanupSetupPermissionInFlight++
	if memberID != "" {
		if b.cleanupSetupPermissionCallers == nil {
			b.cleanupSetupPermissionCallers = make(map[string]struct{})
		}
		b.cleanupSetupPermissionCallers[memberID] = struct{}{}
	}
	return func() {
		b.cleanupSetupPermissionMu.Lock()
		defer b.cleanupSetupPermissionMu.Unlock()
		delete(b.cleanupSetupPermissionCallers, memberID)
		b.cleanupSetupPermissionInFlight--
	}
}

func (b *Bot) startCleanupSetupWithPermissionLookup(handle commandInteractionHandle, permissionCtx poolBotInteractionContext, selected commandTargetChannel, req deleteCommandRequest, mode string, parseErr error) {
	var memberID string
	if !hasSelectedCleanupManagementPermission(permissionCtx) {
		id, err := parseDisgoSnowflake(permissionCtx.MemberUserID)
		if err != nil || id == 0 || len(permissionCtx.MemberRoleIDs) == 0 {
			b.respondWithEmbedHandle(handle, "❌ 권한 없음", deleteCommandDeniedMessage, 0xED4245, true)
			return
		}
		// A role snapshot permits only one outstanding attempt per authenticated caller.
		memberID = id.String()
	}
	ctx := b.backgroundContext()
	if ctx.Err() != nil {
		b.respondCleanupSetupAdmissionRejectionHandle(handle, cleanupSetupShutdownMessage)
		return
	}
	release := b.reserveCleanupSetupPermission(memberID)
	if release == nil {
		b.respondCleanupSetupAdmissionRejectionHandle(handle, cleanupSetupBusyMessage)
		return
	}

	// Admit the worker before sending the ACK, but do not let it proceed until the ACK succeeds.
	ack := make(chan struct{})
	acknowledged := false
	if !b.goBackground("cleanup_setup_permissions", func() {
		defer release()
		select {
		case <-ctx.Done():
			return
		case <-ack:
		}
		if !acknowledged || ctx.Err() != nil {
			return
		}
		if mode != "" && parseErr == nil {
			b.handleDeferredPersistentCleanupSetupHandle(ctx, handle, permissionCtx, selected, req, mode)
			return
		}
		if !b.allowOrdinaryCleanupSetupCaller(ctx, handle, permissionCtx) {
			return
		}
		if parseErr != nil {
			b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(parseErr), 0xED4245)
			return
		}
		if b.allowOrdinaryCleanupSetupBotPermissions(ctx, handle, req.ChannelID, selected.resolved.AppPermissions) {
			b.handleDeferredCleanupSetupHandle(ctx, handle, req)
		}
	}) {
		release()
		b.respondCleanupSetupAdmissionRejectionHandle(handle, cleanupSetupShutdownMessage)
		return
	}
	defer close(ack)
	if ctx.Err() != nil {
		b.respondCleanupSetupAdmissionRejectionHandle(handle, cleanupSetupShutdownMessage)
		return
	}
	if err := b.respondToInteractionHandle(handle, commandMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage); err != nil {
		logger.Warn("Failed to defer cleanup setup before checking target permissions: %v", err)
		return
	}
	acknowledged = true
}

func (b *Bot) allowOrdinaryCleanupSetupCaller(ctx context.Context, handle commandInteractionHandle, permissionCtx poolBotInteractionContext) bool {
	allowed := b.checkUserPermissionsContext(permissionCtx)
	if ctx.Err() != nil {
		return false
	}
	if !allowed {
		b.followUpWithEmbedHandle(handle, "❌ 권한 없음", deleteCommandDeniedMessage, 0xED4245)
	}
	return allowed
}

func (b *Bot) allowOrdinaryCleanupSetupBotPermissions(ctx context.Context, handle commandInteractionHandle, channelID string, appPermissions int64) bool {
	var err error
	// Only an interaction's zero mask is ambiguous. A successful lookup can prove zero.
	if appPermissions == 0 {
		appPermissions, err = b.ownedBotChannelPermissions(channelID)
	}
	if ctx.Err() != nil {
		return false
	}
	if err == nil {
		if missing := missingCleanupAppPermissionLabels(appPermissions); len(missing) > 0 {
			b.followUpWithEmbedHandle(handle, "❌ 권한 없음", cleanupAppPermissionDeniedMessage(missing), 0xED4245)
			return false
		}
	}
	return true
}

func (b *Bot) respondCleanupSetupAdmissionRejectionHandle(handle commandInteractionHandle, description string) {
	spec := newCommandEmbedMessageSpec("❌ 오류", description, 0xED4245, true)
	if err := b.respondToInteractionHandle(handle, spec, commandInteractionResponseCreateMessage); err != nil {
		logger.Warn("Failed to respond to refused cleanup setup: %v", err)
	}
}

func (b *Bot) handleDeferredCleanupSetupHandle(ctx context.Context, handle commandInteractionHandle, req deleteCommandRequest) {
	channel, err := b.getChannel(req.ChannelID)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}
	target := newCleanupChannelTarget(channel)

	switch req.Option {
	case "비활성시 삭제", discordDeleteOptionPeriodic:
		b.handleInactiveCleanupTargetHandle(ctx, handle, target, req.TimeStr)
	case "타이머 삭제":
		b.handleTimerCleanupTargetHandle(ctx, handle, target, req.TimeStr)
	case "즉시 삭제":
		b.handleImmediateCleanupTargetHandle(handle, target, req.TimeStr)
	default:
		b.followUpWithEmbedHandle(handle, "❌ 오류", autoCleanupUnknownOptionMessage, 0xED4245)
	}
}

func (b *Bot) respondCommandTargetChannelRejectionHandle(handle commandInteractionHandle, err error) {
	if errors.Is(err, errCommandTargetChannelUnverified) {
		b.respondWithEmbedHandle(handle, "❌ 권한 없음", commandTargetChannelUnverifiedMessage, 0xED4245, true)
		return
	}
	b.respondWithEmbedHandle(handle, "❌ 오류", commandTargetChannelNotFoundMessage, 0xED4245, true)
}

func (b *Bot) handleCleanupStatusTargetHandle(handle commandInteractionHandle, target cleanupChannelTarget) {
	config, err := b.getChannelConfig(target.GuildID, target.ID)
	if err != nil {
		logger.Error("Failed to get channel config: %v", err)
		b.followUpWithEmbedHandle(handle, "❌ 오류 발생",
			"상태를 확인하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}

	now := b.timerNow()
	description := buildCleanupStatusDescription(config, b.timezone, now)
	b.followUpWithEmbedHandle(handle, fmt.Sprintf("ℹ️ %s 채널 상태", target.Name), description, 0x5865F2)
}
