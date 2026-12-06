package bot

import (
	"errors"
	"fmt"

	"poolbot/internal/logger"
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
		if !b.checkUserPermissionsContext(permissionCtx) {
			b.respondWithEmbedHandle(handle, "❌ 권한 없음",
				"이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할",
				0xED4245, true)
			return
		}
		if invocation.LeafName == "설정" {
			if missing := target.missingCleanupAppPermissionLabels(); len(missing) > 0 {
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
			req, err := parseDeleteCommandRequest(invocation.Options)
			if err != nil {
				b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245)
				return
			}

			channel, err := b.getChannel(req.ChannelID)
			if err != nil {
				b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
				return
			}
			target := newCleanupChannelTarget(channel)

			switch req.Option {
			case "비활성시 삭제", discordDeleteOptionPeriodic:
				b.handleInactiveCleanupTargetHandle(handle, target, req.TimeStr)
			case "타이머 삭제":
				b.handleTimerCleanupTargetHandle(handle, target, req.TimeStr)
			case "즉시 삭제":
				b.handleImmediateCleanupTargetHandle(handle, target, req.TimeStr)
			default:
				b.followUpWithEmbedHandle(handle, "❌ 오류", autoCleanupUnknownOptionMessage, 0xED4245)
			}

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
