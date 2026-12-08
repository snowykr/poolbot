package bot

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/logger"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

const (
	autoCleanupTimeRequiredMessage  = "자동 삭제에는 시간을 입력하세요."
	timerCleanupMinimumTTLMessage   = "타이머 삭제는 최소 1분부터 설정할 수 있습니다."
	timerCleanupMaximumTTLMessage   = "타이머 삭제는 최대 10분까지 설정할 수 있습니다."
	autoCleanupInvalidTimeMessage   = "잘못된 시간 형식입니다.\n예: 30초, 10분, 1시간, 1일"
	autoCleanupDisabledMessage      = "✅ 자동 삭제가 비활성화되었습니다."
	autoCleanupDisabledStatus       = "이 채널에는 자동 삭제가 설정되어 있지 않습니다."
	autoCleanupInvalidConfigStatus  = "자동 삭제 설정이 손상되었습니다. 다시 설정해 주세요."
	autoCleanupUnknownOptionMessage = "알 수 없는 삭제 옵션입니다. 다시 시도해 주세요."
	commandInputErrorMessage        = "명령어 입력을 확인해 주세요."
)

const discordDeleteOptionPeriodic = "주기적 삭제"

const (
	cleanupReactivationProofTimeout = 5 * time.Second
	cleanupResumeExistingMessage    = "권한 문제로 자동 삭제가 일시 중지되었습니다. 봇 권한을 복구한 뒤 /풀봇 삭제 상태에서 모드와 시간을 확인하고, 같은 값으로 /풀봇 삭제 설정을 실행해 재개해 주세요."
	cleanupResumePolicyChanged      = "삭제 설정이 이미 변경되었거나 재개되었습니다. /풀봇 삭제 상태를 확인해 주세요."
	cleanupResumeInstallFailed      = "자동 삭제 설정의 일시 중지는 해제됐지만 실행 상태를 확인하지 못했습니다. /풀봇 삭제 상태를 확인해 주세요."
)

const ttsVoiceSaveExternalMessage = "목소리 설정을 저장했어요. 이 설정은 /풀봇 tts 봇에서 PoolBot을 선택한 경우에만 적용돼요."

const (
	discordPermissionAdministrator  int64 = 1 << 3
	discordPermissionManageMessages int64 = 1 << 13
	discordPermissionManageRoles    int64 = 1 << 28
)

func ttsVoiceDisplayName(voiceKey string) string {
	switch tts.NormalizeVoiceKey(voiceKey) {
	case tts.VoiceKeyEdgeFemale:
		return "Edge TTS 여성"
	case tts.VoiceKeyEdgeMale:
		return "Edge TTS 남성"
	case tts.VoiceKeyGTTSKo:
		return "gTTS 한국어(보조)"
	case tts.VoiceKeyCartesiaHaeun:
		return "Cartesia Haeun"
	case tts.VoiceKeyCartesiaMinji:
		return "Cartesia Minji"
	case tts.VoiceKeyCartesiaTaehyun:
		return "Cartesia Taehyun"
	case tts.VoiceKeyCartesiaJaewon:
		return "Cartesia Jaewon"
	default:
		return "Edge TTS 여성"
	}
}

var (
	deleteCommandRoleNames           = []string{"관리자", "봇 관리자", "봇관리자", "풀봇"}
	ttsConfigRoleNames               = []string{"관리자", "풀봇", "봇", "봇 관리자", "봇관리자"}
	ttsConfigPermissionDeniedMessage = buildRolePermissionDeniedMessage("서버 관리자(Administrator)", ttsConfigRoleNames)
)

func (b *Bot) registerCommands() error {
	logger.Info("Registering slash commands via bulk overwrite...")
	applicationID := b.resolvedApplicationID()
	if applicationID == "" {
		return fmt.Errorf("discord application id is unavailable")
	}

	probeContext, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	cartesiaOutcome := b.probeCartesiaVoiceCommands(probeContext)
	cancel()
	logger.Info("%s", cartesiaOutcome)
	cartesiaEnabled := cartesiaOutcome == cartesiaCommandCapabilityReady
	commandSnapshot := commandDefinitionsForCartesia(cartesiaEnabled)

	// Bulk overwrite: 모든 명령어를 한 번의 API 호출로 등록/업데이트
	// 기존 명령어는 자동으로 교체되며, 배열에 없는 명령어는 삭제됨
	registeredCommands, err := b.registerGlobalCommands(
		applicationID,
		commandSnapshot,
	)
	if err != nil {
		return fmt.Errorf("failed to register global commands: %w", err)
	}
	b.setCartesiaVoiceCommandsEnabled(cartesiaEnabled)

	logger.Info("Successfully registered %d command(s)", len(registeredCommands))
	for _, cmd := range registeredCommands {
		logger.Debug("Registered command: %s (ID: %s)", cmd.Name, cmd.ID)
	}

	return nil
}

func (b *Bot) handleApplicationCommandInteractionHandle(handle commandInteractionHandle) {
	data, err := handle.applicationCommandData()
	if err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245, true)
		return
	}

	switch data.Name {
	case "풀봇":
		invocation, err := parsePoolBotCommandInvocationHandle(handle)
		if err != nil {
			b.respondWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245, true)
			return
		}
		ctx, err := parsePoolBotInteractionContextHandle(handle)
		if err != nil {
			b.respondWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245, true)
			return
		}
		b.handlePoolBotCommandInvocationHandle(handle, ctx, invocation)
	}
}

func (b *Bot) handleInactiveCleanupTargetHandle(ctx context.Context, handle commandInteractionHandle, channel cleanupChannelTarget, timeStr string) {
	b.handleOrdinaryCleanupSetupTargetHandle(ctx, handle, channel, CleanupModeInactive, timeStr)
}

func (b *Bot) handleTimerCleanupTargetHandle(ctx context.Context, handle commandInteractionHandle, channel cleanupChannelTarget, timeStr string) {
	b.handleOrdinaryCleanupSetupTargetHandle(ctx, handle, channel, CleanupModeTimer, timeStr)
}

func (b *Bot) handleOrdinaryCleanupSetupTargetHandle(ctx context.Context, handle commandInteractionHandle, channel cleanupChannelTarget, mode, timeStr string) {
	interval, _, validationMessage := parseAutoCleanupTime(mode, timeStr)
	if validationMessage != "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", validationMessage, 0xED4245)
		return
	}
	b.finishOrdinaryCleanupSetupHandle(ctx, handle, channel, mode, timeStr, b.applyAutoCleanupConfigTarget(ctx, channel, mode, interval))
}

func (b *Bot) finishOrdinaryCleanupSetupHandle(ctx context.Context, handle commandInteractionHandle, channel cleanupChannelTarget, mode, timeStr string, err error) {
	modeLabel := "비활성시 삭제"
	if mode == CleanupModeTimer {
		modeLabel = "타이머 삭제"
	}
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, database.ErrCleanupPermissionSuspended) || errors.Is(err, database.ErrCleanupTopologyChanged) {
			b.followUpWithEmbedHandle(handle, "❌ 삭제 설정 변경됨", "삭제 설정이 변경되었습니다. /풀봇 삭제 상태를 확인해 주세요.", 0xED4245)
			return
		}
		logger.Error("Failed to configure %s cleanup: %v", mode, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", modeLabel+" 설정에 실패했습니다.", 0xED4245)
		return
	}

	formattedTime := formatTimeDisplay(timeStr)
	description := buildInactiveEnableDescription(formattedTime)
	if mode == CleanupModeTimer {
		description = buildTimerEnableDescription(formattedTime)
	}
	b.followUpWithEmbedHandle(handle, fmt.Sprintf("✅ %s 채널 설정 완료", channel.Name), description, 0x57F287)
}

func (b *Bot) handleDeferredPersistentCleanupSetupHandle(ctx context.Context, handle commandInteractionHandle, permissionCtx poolBotInteractionContext, selected commandTargetChannel, req deleteCommandRequest, mode string) {
	if req.ChannelID != selected.resolved.ID {
		b.followUpWithEmbedHandle(handle, "❌ 오류", commandTargetChannelNotFoundMessage, 0xED4245)
		return
	}
	interval, _, validationMessage := parseAutoCleanupTime(mode, req.TimeStr)
	if validationMessage != "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", validationMessage, 0xED4245)
		return
	}
	guildID, channelID := permissionCtx.GuildID, req.ChannelID
	scope := cleanupChannelTarget{GuildID: guildID, ID: channelID, Name: channelID}
	version, err := b.readSetupTopology(ctx, scope)
	if err != nil {
		b.finishOrdinaryCleanupSetupHandle(ctx, handle, scope, mode, req.TimeStr, err)
		return
	}
	// This confidential probe selects the authorization path; it is not the
	// ordinary setup baseline. Publish intent only after the selected path
	// has authorized the caller and bot.
	previous, err := b.getChannelConfig(guildID, channelID)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		logger.Error("Failed to read cleanup config before setup: %v", err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "자동 삭제 설정을 확인하지 못했습니다.", 0xED4245)
		return
	}
	if previous != nil && previous.PermissionSuspendedAt != nil {
		target := cleanupChannelTarget{GuildID: guildID, ID: channelID, Name: channelID}
		b.handleCleanupPermissionReactivationHandle(ctx, handle, permissionCtx, target, mode, interval, previous)
		return
	}

	if !b.allowOrdinaryCleanupSetupCaller(ctx, handle, permissionCtx) ||
		!b.allowOrdinaryCleanupSetupBotPermissions(ctx, handle, channelID, selected.resolved.AppPermissions) {
		return
	}
	channel, err := b.getChannel(channelID)
	if ctx.Err() != nil {
		return
	}
	if err != nil || channel == nil || channel.ID != channelID || channel.GuildID != guildID || channel.Type != discordChannelTypeGuildText {
		b.followUpWithEmbedHandle(handle, "❌ 오류", commandTargetChannelNotFoundMessage, 0xED4245)
		return
	}
	target := newCleanupChannelTarget(channel)
	err = b.applyAutoCleanupConfigInTopology(ctx, target, mode, interval, version)
	b.finishOrdinaryCleanupSetupHandle(ctx, handle, target, mode, req.TimeStr, err)
}

func (b *Bot) handleCleanupPermissionReactivationHandle(ctx context.Context, handle commandInteractionHandle, permissionCtx poolBotInteractionContext, target cleanupChannelTarget, mode string, interval int, held *models.Channel) {
	var memberID string
	var roleIDs []string
	if !hasSelectedCleanupManagementPermission(permissionCtx) {
		memberID, roleIDs = permissionCtx.MemberUserID, permissionCtx.MemberRoleIDs
		if strings.TrimSpace(memberID) == "" || len(roleIDs) == 0 {
			b.followUpWithEmbedHandle(handle, "❌ 권한 없음", deleteCommandDeniedMessage, 0xED4245)
			return
		}
	}
	observedRevision, observedGeneration := held.PolicyRevision, held.ConfigGeneration
	observedOwner := b.currentCleanupTask(target.taskKey())
	proofCtx, cancelProof := context.WithTimeout(ctx, cleanupReactivationProofTimeout)
	defer cancelProof()
	freshPermissions := b.freshCleanupReactivationPermissions
	if b.freshCleanupReactivationPermissionsFn != nil {
		freshPermissions = b.freshCleanupReactivationPermissionsFn
	}
	var permissions int64
	var err error
	if memberID != "" {
		var roleAllowed bool
		permissions, roleAllowed, err = freshPermissions(proofCtx, target.GuildID, target.ID, memberID, roleIDs)
		if ctx.Err() != nil {
			return
		}
		// Only disclose the held policy to an authorized caller.
		if err != nil || proofCtx.Err() != nil || !roleAllowed {
			b.followUpWithEmbedHandle(handle, "❌ 권한 없음", deleteCommandDeniedMessage, 0xED4245)
			return
		}
	}

	storedMode, configErr := normalizePersistedCleanupConfig(held.Option, held.Interval)
	if configErr != nil || !held.Enabled || held.PolicyRevision <= 0 || held.ConfigGeneration <= 0 ||
		held.GuildID != target.GuildID || held.ChannelID != target.ID {
		b.followUpWithEmbedHandle(handle, "❌ 오류", autoCleanupInvalidConfigStatus, 0xED4245)
		return
	}
	if mode != storedMode || interval != held.Interval {
		b.followUpWithEmbedHandle(handle, "❌ 삭제 설정 일시 중지", cleanupResumeExistingMessage, 0xED4245)
		return
	}

	if memberID == "" {
		permissions, _, err = freshPermissions(proofCtx, target.GuildID, target.ID, "", nil)
	}
	if ctx.Err() != nil {
		return
	}
	if err != nil || proofCtx.Err() != nil || permissions < 0 {
		b.followUpWithEmbedHandle(handle, "❌ 권한 확인 실패", commandTargetChannelUnverifiedMessage, 0xED4245)
		return
	}
	if missing := missingCleanupAppPermissionLabels(permissions); len(missing) > 0 {
		b.followUpWithEmbedHandle(handle, "❌ 권한 없음", cleanupAppPermissionDeniedMessage(missing), 0xED4245)
		return
	}

	intent, err := b.beginCleanupPolicyIntent(proofCtx, target, observedRevision)
	result := inactiveActivityPolicyUnchanged
	defer func() { b.finishCleanupPolicyIntent(intent, result, true) }()
	var committed *models.Channel
	if err == nil {
		if proofCtx.Err() == nil && (b.db != nil || b.reactivateCleanupPermissionSuspensionFn != nil) {
			result = inactiveActivityPolicyAmbiguous
		}
		committed, err = b.reactivateCleanupPermissionSuspension(proofCtx, target.GuildID, target.ID, observedRevision, b.cleanupNow())
		if err == nil {
			result = inactiveActivityPolicyUnchanged // The reactivation CAS missed.
			if committed != nil {
				result = inactiveActivityPolicyCommitted
			}
		} else if result == inactiveActivityPolicyAmbiguous {
			result = cleanupPolicyWriteFailure(intent, err, b.db != nil && b.reactivateCleanupPermissionSuspensionFn == nil)
		}
	}
	if err != nil {
		logger.Error("Failed to reactivate cleanup after permission proof: %v", err)
		if ctx.Err() == nil {
			b.followUpWithEmbedHandle(handle, "❌ 오류", "자동 삭제 재개에 실패했습니다. /풀봇 삭제 상태를 확인해 주세요.", 0xED4245)
		}
		return
	}
	cancelProof()
	if ctx.Err() != nil {
		return
	}
	if committed == nil {
		b.followUpWithEmbedHandle(handle, "❌ 삭제 설정 변경됨", cleanupResumePolicyChanged, 0xED4245)
		return
	}

	committedMode, err := normalizePersistedCleanupConfig(committed.Option, committed.Interval)
	if err != nil || committedMode != mode || committed.Interval != interval ||
		committed.GuildID != target.GuildID || committed.ChannelID != target.ID || !committed.Enabled ||
		committed.PolicyRevision <= observedRevision || committed.ConfigGeneration <= observedGeneration ||
		committed.PermissionSuspendedAt != nil || committed.DeniedRetryAt != nil || committed.DeniedAttempts != 0 ||
		(committedMode == CleanupModeInactive && committed.LastActivity == nil) {
		logger.Error("Invalid committed cleanup reactivation state for channel %s", target.ID)
		b.followUpWithEmbedHandle(handle, "❌ 실행 상태 확인 실패", cleanupResumeInstallFailed, 0xED4245)
		return
	}
	current, err := b.installReactivatedCleanupRuntimeTarget(ctx, target, committedMode, committed, observedOwner)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		logger.Error("Failed to install reactivated cleanup runtime for channel %s: %v", target.ID, err)
		b.followUpWithEmbedHandle(handle, "❌ 실행 상태 확인 실패", cleanupResumeInstallFailed, 0xED4245)
		return
	}
	if !current {
		b.followUpWithEmbedHandle(handle, "❌ 삭제 설정 변경됨", cleanupResumePolicyChanged, 0xED4245)
		return
	}
	b.followUpWithEmbedHandle(handle, "✅ 자동 삭제 재개", fmt.Sprintf("<#%s> 채널의 자동 삭제를 기존 설정으로 재개했습니다.", target.ID), 0x57F287)
}

func (b *Bot) reactivateCleanupPermissionSuspension(ctx context.Context, guildID, channelID string, policyRevision int64, now time.Time) (*models.Channel, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.reactivateCleanupPermissionSuspensionFn != nil {
		return b.reactivateCleanupPermissionSuspensionFn(ctx, guildID, channelID, policyRevision, now)
	}
	if b.db == nil {
		return nil, fmt.Errorf("database is unavailable")
	}
	return b.db.ReactivateCleanupPermissionSuspension(ctx, guildID, channelID, policyRevision, now)
}

func (b *Bot) installReactivatedCleanupRuntimeTarget(ctx context.Context, target cleanupChannelTarget, mode string, committed *models.Channel, observedOwner *CleanupTask) (bool, error) {
	taskKey := target.taskKey()
	topology, open := b.captureCleanupTopology(taskKey)
	for open && b.waitForCleanupTaskStopResolution(ctx, taskKey, nil) && ctx.Err() == nil && b.cleanupTopologyMatches(topology) {
		owner := b.currentCleanupTask(taskKey)
		current, err := b.currentReactivatedCleanupConfig(ctx, target, mode, committed)
		if err != nil || current == nil || ctx.Err() != nil {
			return false, err
		}
		if mode == CleanupModeTimer {
			ownerGeneration := inactiveCleanupTaskGeneration(owner)
			if owner != nil {
				if owner != observedOwner || ownerGeneration >= committed.ConfigGeneration {
					return false, nil
				}
				removedTask, removed := b.removeObservedCleanupTask(taskKey, observedOwner)
				if !removed && b.currentCleanupTask(taskKey) != nil {
					return false, nil
				}
				cancelObservedCleanupTask(removedTask)
			}
			// Cancellation can run while a competing policy is installed. Recheck before admitting recovery.
			if !b.waitForCleanupTaskStopResolution(ctx, taskKey, nil) || ctx.Err() != nil {
				return false, nil
			}
			current, err = b.currentReactivatedCleanupConfig(ctx, target, mode, committed)
			if err != nil || current == nil || ctx.Err() != nil {
				return false, err
			}
			if b.cleanupStopInProgress(taskKey) {
				continue
			}
			if b.currentCleanupTask(taskKey) != nil {
				return false, nil
			}
			// The CAS already requeued existing expiry rows. Only scan for messages missed during the hold.
			b.launchReactivatedTimerRestore(target, committed)
			return true, nil
		}

		if matchesInactiveCleanupTaskPolicy(owner, current) {
			_, owned, err := b.inactiveCleanupRunOwner(ctx, taskKey, owner)
			if owned {
				return true, nil
			}
			if err != nil && !errors.Is(err, errInactiveCleanupStopOverlap) {
				return false, err
			}
			continue
		}
		if owner != nil && owner != observedOwner {
			return false, fmt.Errorf("inactive cleanup runtime ownership changed")
		}
		installed := b.installInactiveCleanupRuntime(b.backgroundContext(), target, current, owner, topology)
		if installed || matchesInactiveCleanupTaskPolicy(b.currentCleanupTask(taskKey), current) {
			current, err = b.currentReactivatedCleanupConfig(ctx, target, mode, committed)
			return current != nil && ctx.Err() == nil && matchesInactiveCleanupTaskPolicy(b.currentCleanupTask(taskKey), current), err
		}
		if b.cleanupStopInProgress(taskKey) || (owner != nil && b.currentCleanupTask(taskKey) == nil) {
			continue
		}
		current, err = b.currentReactivatedCleanupConfig(ctx, target, mode, committed)
		if err != nil || current == nil {
			return false, err
		}
		return false, fmt.Errorf("inactive cleanup runtime did not converge")
	}
	return false, nil
}

func (b *Bot) currentReactivatedCleanupConfig(ctx context.Context, target cleanupChannelTarget, mode string, committed *models.Channel) (*models.Channel, error) {
	current, err := b.getInactiveCleanupChannelConfig(ctx, target.GuildID, target.ID)
	if err != nil {
		return nil, err
	}
	if current == nil || !current.Enabled || current.PermissionSuspendedAt != nil ||
		current.GuildID != committed.GuildID || current.ChannelID != committed.ChannelID ||
		current.PolicyRevision != committed.PolicyRevision || current.ConfigGeneration != committed.ConfigGeneration ||
		current.Interval != committed.Interval || !timestampsEqual(current.LastActivity, committed.LastActivity) {
		return nil, nil
	}
	currentMode, err := normalizePersistedCleanupConfig(current.Option, current.Interval)
	if err != nil || currentMode != mode {
		return nil, nil
	}
	return current, nil
}

func (b *Bot) handleDisableCleanupTargetHandle(handle commandInteractionHandle, channel cleanupChannelTarget) {
	if err := b.stopCleanupTask(channel.GuildID, channel.ID); err != nil {
		logger.Error("Failed to disable cleanup: %v", err)
		b.followUpWithEmbedHandle(handle, "❌ 오류",
			"자동 삭제 비활성화에 실패했습니다.", 0xED4245)
		return
	}

	b.followUpWithEmbedHandle(handle, fmt.Sprintf("%s 채널 설정", channel.Name),
		autoCleanupDisabledMessage, 0x57F287)
}

func (b *Bot) readSetupTopology(ctx context.Context, channel cleanupChannelTarget) (database.CleanupTopologyVersion, error) {
	if b.db == nil {
		return database.CleanupTopologyVersion{}, nil
	}
	witness, open := b.captureCleanupTopology(channel.taskKey())
	if !open {
		return database.CleanupTopologyVersion{}, database.ErrCleanupTopologyChanged
	}
	version, active, err := b.db.ReadCleanupTopology(ctx, channel.GuildID, channel.ID)
	if err != nil {
		return database.CleanupTopologyVersion{}, err
	}
	if !active || !b.cleanupTopologyMatches(witness) {
		return database.CleanupTopologyVersion{}, database.ErrCleanupTopologyChanged
	}
	return version, nil
}

func (b *Bot) applyAutoCleanupConfigTarget(ctx context.Context, channel cleanupChannelTarget, mode string, interval int) error {
	version, err := b.readSetupTopology(ctx, channel)
	if err != nil {
		return err
	}
	return b.applyAutoCleanupConfigInTopology(ctx, channel, mode, interval, version)
}

func (b *Bot) applyAutoCleanupConfigInTopology(ctx context.Context, channel cleanupChannelTarget, mode string, interval int, version database.CleanupTopologyVersion) error {
	intent, err := b.beginCleanupPolicyIntent(ctx, channel, 0)
	if err != nil {
		return err
	}
	result := inactiveActivityPolicyUnchanged
	observedPolicy := false
	defer func() { b.finishCleanupPolicyIntent(intent, result, observedPolicy) }()

	now := normalizeTimestamp(time.Now())
	taskKey := channel.taskKey()
	observedOwner := b.currentCleanupTask(taskKey)
	var previousConfig *models.Channel
	previousSnapshotKnown := observedOwner != nil
	persistedSnapshotLoaded := false
	previousSnapshotLookupFailed := false
	shouldLoadPersistedSnapshot := observedOwner == nil || mode == CleanupModeTimer || observedOwner.Mode != CleanupModeTimer
	if shouldLoadPersistedSnapshot && (b.getInactiveCleanupChannelConfigFn != nil || b.getChannelConfigFn != nil || b.db != nil) {
		previousConfig, err = b.getInactiveCleanupChannelConfig(ctx, channel.GuildID, channel.ID)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			logger.Warn("Proceeding with cleanup config apply for channel %s without previous config snapshot: %v", channel.ID, err)
			previousConfig = nil
			previousSnapshotKnown = false
			previousSnapshotLookupFailed = true
		} else {
			previousSnapshotKnown = true
			persistedSnapshotLoaded = true
			observedPolicy = inactiveActivityReconcileMode(previousConfig) != "" &&
				previousConfig.GuildID == channel.GuildID && previousConfig.ChannelID == channel.ID
		}
	}
	if previousConfig != nil && previousConfig.PermissionSuspendedAt != nil {
		return database.ErrCleanupPermissionSuspended
	}
	config := &models.ChannelConfig{
		GuildID:   channel.GuildID,
		ChannelID: channel.ID,
		Enabled:   true,
		Option:    mode,
		Interval:  interval,
	}

	previousModeHint := ""
	if observedOwner != nil {
		previousModeHint = observedOwner.Mode
	}
	hadTimerConfig := previousModeHint == CleanupModeTimer
	if persistedSnapshotLoaded {
		if previousConfig != nil && previousConfig.Enabled {
			normalizedMode, err := normalizePersistedCleanupConfig(previousConfig.Option, previousConfig.Interval)
			if err == nil {
				hadTimerConfig = normalizedMode == CleanupModeTimer
			}
		} else {
			hadTimerConfig = false
		}
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	timerQueueReconciled := mode == CleanupModeTimer && (!previousSnapshotKnown || hadTimerConfig)
	authoritativeWrite := b.db != nil && b.replaceChannelConfigFn == nil
	result = inactiveActivityPolicyAmbiguous
	if timerQueueReconciled {
		authoritativeWrite = b.db != nil && b.replaceTimerConfigAndRequeueMessageExpiriesFn == nil
		err = b.replaceTimerConfigAndRequeueMessageExpiries(ctx, config, version)
	} else {
		err = b.replaceChannelConfig(ctx, config, now, version)
	}
	if err != nil {
		result = cleanupPolicyWriteFailure(intent, err, authoritativeWrite)
		return err
	}
	result = inactiveActivityPolicyCommitted
	if timerQueueReconciled && !previousSnapshotKnown {
		b.launchTimerStartupRestore(channel.GuildID, channel.ID, 0)
	}
	b.supersedeCleanupRecoveryBackoff(channel.GuildID, channel.ID)

	var requestedLastActivity *time.Time
	if mode == CleanupModeInactive {
		requestedLastActivity = &now
	}

	persistedGeneration := defaultTimerGeneration
	if config.ConfigGeneration != nil {
		persistedGeneration = *config.ConfigGeneration
	}
	if !timerQueueReconciled {
		if err := b.reconcileTimerQueueForConfigChangeTarget(channel, previousConfig, previousSnapshotKnown, previousSnapshotLookupFailed, previousModeHint, mode, interval, persistedGeneration); err != nil {
			return err
		}
	}
	overlappingStopObserved := b.cleanupStopInProgress(taskKey)

	if err := b.dispatchCommandCleanupRuntimeForCommandTarget(channel, mode, interval, requestedLastActivity, observedOwner, persistedGeneration); err != nil {
		return err
	}

	return b.ensureCommandCleanupRuntimeForCommandTarget(channel, mode, interval, requestedLastActivity, observedOwner, persistedGeneration, overlappingStopObserved)
}

func (b *Bot) reconcileTimerQueueForConfigChangeTarget(channel cleanupChannelTarget, previousConfig *models.Channel, previousSnapshotKnown bool, previousSnapshotLookupFailed bool, previousModeHint, newMode string, newInterval int, newGeneration int64) error {
	if channel.ID == "" {
		return nil
	}

	previousMode := previousModeHint
	hadTimerConfig := previousMode == CleanupModeTimer
	if previousConfig != nil && previousConfig.Enabled {
		normalizedMode, err := normalizePersistedCleanupConfig(previousConfig.Option, previousConfig.Interval)
		if err == nil {
			previousMode = normalizedMode
			hadTimerConfig = normalizedMode == CleanupModeTimer
		}
	}

	if newMode == CleanupModeTimer {
		if previousSnapshotKnown && !hadTimerConfig {
			b.launchTimerStartupRestore(channel.GuildID, channel.ID, 0)
			return nil
		}

		_, err := b.requeueMessageExpiriesForChannel(
			channel.GuildID,
			channel.ID,
			time.Duration(newInterval)*time.Second,
			normalizeTimerGeneration(newGeneration),
		)
		if err != nil {
			return fmt.Errorf("failed to reconcile timer expiry queue for channel %s after config update: %w", channel.ID, err)
		}
		return nil
	}

	if previousMode != CleanupModeTimer && !previousSnapshotLookupFailed {
		return nil
	}

	_, err := b.invalidateMessageExpiriesForChannel(channel.GuildID, channel.ID)
	if err != nil {
		return fmt.Errorf("failed to invalidate timer expiry queue for channel %s after timer disable: %w", channel.ID, err)
	}

	return nil
}

func (b *Bot) dispatchCommandCleanupRuntimeForCommandTarget(channel cleanupChannelTarget, mode string, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generationHint int64) error {
	if mode == CleanupModeInactive {
		if observedOwner == nil && b.startInactiveCleanupRuntimeFn != nil {
			return b.startInactiveCleanupRuntimeFn(channel.discordChannel(), interval, lastActivity)
		}

		return b.startInactiveCleanupRuntimeWithGenerationHintTarget(channel, interval, lastActivity, observedOwner, generationHint)
	}
	if mode == CleanupModeTimer {
		taskKey := channel.taskKey()
		removedTask, _ := b.removeObservedCleanupTask(taskKey, observedOwner)
		cancelObservedCleanupTask(removedTask)
		return nil
	}

	return fmt.Errorf("unknown cleanup mode: %q", mode)
}

func (b *Bot) currentCommandCleanupRuntimeMatches(taskKey, mode string, interval int, lastActivity *time.Time, generation int64) bool {
	currentTask := b.currentCleanupTask(taskKey)

	switch mode {
	case CleanupModeInactive:
		return matchesInactiveCleanupTask(currentTask, interval, lastActivity, generation)
	case CleanupModeTimer:
		return currentTask == nil
	default:
		return false
	}
}

func (b *Bot) persistedCommandCleanupConfigMatches(guildID, channelID, mode string, interval int, lastActivity *time.Time, generation int64) (bool, error) {
	switch mode {
	case CleanupModeInactive:
		_, matches, err := b.currentInactiveSnapshotConfig(guildID, channelID, interval, lastActivity, generation)
		if err != nil {
			return false, err
		}

		return matches, nil
	case CleanupModeTimer:
		matches, checked := b.isExpectedTimerCleanupConfig(guildID, channelID, interval, generation)
		if !checked {
			return false, nil
		}

		return matches, nil
	default:
		return false, fmt.Errorf("unknown cleanup mode: %q", mode)
	}
}

func (b *Bot) ensureCommandCleanupRuntimeForCommandTarget(channel cleanupChannelTarget, mode string, interval int, lastActivity *time.Time, observedOwner *CleanupTask, generation int64, overlappingStopObserved bool) error {
	taskKey := channel.taskKey()
	if b.currentCommandCleanupRuntimeMatches(taskKey, mode, interval, lastActivity, generation) {
		return nil
	}

	stopWasInProgress := b.cleanupStopInProgress(taskKey)
	if stopWasInProgress {
		if !b.waitForCleanupTaskStopResolution(b.backgroundContext(), taskKey, nil) {
			return nil
		}
	}

	if b.currentCommandCleanupRuntimeMatches(taskKey, mode, interval, lastActivity, generation) {
		return nil
	}
	if !overlappingStopObserved && !stopWasInProgress {
		return nil
	}
	if b.backgroundContext().Err() != nil {
		return nil
	}
	currentTask := b.currentCleanupTask(taskKey)
	if currentTask != nil && currentTask != observedOwner {
		return nil
	}

	if err := b.dispatchCommandCleanupRuntimeForCommandTarget(channel, mode, interval, lastActivity, currentTask, generation); err != nil {
		return err
	}

	if b.currentCommandCleanupRuntimeMatches(taskKey, mode, interval, lastActivity, generation) {
		return nil
	}
	if b.getChannelConfigFn == nil && b.db == nil {
		return nil
	}

	matchesPersistedConfig, err := b.persistedCommandCleanupConfigMatches(channel.GuildID, channel.ID, mode, interval, lastActivity, generation)
	if err != nil {
		return err
	}
	if !matchesPersistedConfig {
		return nil
	}

	return fmt.Errorf("cleanup runtime for channel %s did not converge to requested %s config", channel.ID, mode)
}

func parseAutoCleanupTime(mode string, timeStr string) (int, bool, string) {
	normalizedTime := strings.TrimSpace(strings.ToLower(timeStr))
	if normalizedTime == "" {
		return 0, false, autoCleanupTimeRequiredMessage
	}

	if normalizedTime == "전체" || normalizedTime == "all" || normalizedTime == "off" {
		return 0, false, autoCleanupTimeRequiredMessage
	}

	interval := parseTimeString(normalizedTime)
	if interval <= 0 {
		return 0, false, autoCleanupInvalidTimeMessage
	}

	if mode == CleanupModeTimer && interval < models.TimerCleanupMinimumIntervalSeconds {
		return 0, false, timerCleanupMinimumTTLMessage
	}
	if mode == CleanupModeTimer && interval > models.TimerCleanupMaximumIntervalSeconds {
		return 0, false, timerCleanupMaximumTTLMessage
	}

	return interval, false, ""
}

func normalizeImmediateCleanupInput(timeStr string) (*time.Duration, string, bool) {
	if timeStr == "" {
		return nil, "", true
	}

	normalizedTime := strings.TrimSpace(strings.ToLower(timeStr))
	if normalizedTime == "" {
		return nil, "", false
	}
	if normalizedTime == "전체" || normalizedTime == "all" {
		return nil, "", true
	}

	seconds := parseTimeString(normalizedTime)
	if seconds <= 0 {
		return nil, "", false
	}

	duration := time.Duration(seconds) * time.Second
	return &duration, formatTimeDisplay(normalizedTime), true
}

func (b *Bot) handleImmediateCleanupTargetHandle(handle commandInteractionHandle, channel cleanupChannelTarget, timeStr string) {
	duration, formattedTime, ok := normalizeImmediateCleanupInput(timeStr)
	if !ok {
		b.followUpWithEmbedHandle(handle, "❌ 잘못된 시간 형식",
			"올바른 시간 형식을 입력해주세요.\n예: 30초, 10분, 1시간, 1일", 0xED4245)
		return
	}

	release, reserved := b.immediateCleanups.reserve(channel.ID)
	if !reserved {
		b.followUpWithEmbedHandle(handle, immediateCleanupBusyTitle, immediateCleanupBusyMessage, 0x5865F2)
		return
	}
	started := b.goBackground("immediate_cleanup", func() {
		defer release()
		if runRecovered("immediate_cleanup", func() { b.runImmediateCleanup(handle, channel, duration, formattedTime) }) {
			b.followUpWithEmbedHandle(handle, "❌ 오류 발생", immediateCleanupFailureMessage, 0xED4245)
		}
	})
	if !started {
		release()
		b.followUpWithEmbedHandle(handle, "❌ 오류 발생", immediateCleanupShutdownMessage, 0xED4245)
	}
}

func (b *Bot) runImmediateCleanup(handle commandInteractionHandle, channel cleanupChannelTarget, duration *time.Duration, formattedTime string) {
	deleted, err := b.executeImmediateCleanupTarget(b.backgroundContext(), channel, duration)
	if errors.Is(err, errImmediateCleanupInterrupted) {
		logger.Warn("Immediate cleanup for channel %s was interrupted after deleting %d messages: %v", channel.ID, deleted, err)
		b.followUpWithEmbedHandle(handle, immediateCleanupInterruptedTitle, fmt.Sprintf(immediateCleanupInterruptedMessage, deleted), 0xED4245)
		return
	}
	if err != nil {
		logger.Error("Failed to execute immediate cleanup for channel %s after deleting %d messages: %v", channel.ID, deleted, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류 발생", immediateCleanupFailureMessage, 0xED4245)
		return
	}

	var description string
	if duration == nil {
		description = fmt.Sprintf("모든 메시지 %d개가 삭제되었습니다.", deleted)
	} else {
		description = fmt.Sprintf("%s 동안의 메시지 %d개가 삭제되었습니다.", formattedTime, deleted)
	}

	b.followUpWithEmbedHandle(handle, fmt.Sprintf("✅ %s 채널 청소 완료", channel.Name), description, 0x57F287)
}

func buildInactiveEnableDescription(formattedTime string) string {
	return fmt.Sprintf("비활성시 삭제가 설정되었습니다.\n\n• 비활성 기준 시간: %s\n\n마지막 활동 후 %s 뒤에 메시지를 정리합니다.",
		formattedTime, formattedTime)
}

func buildTimerEnableDescription(formattedTime string) string {
	return fmt.Sprintf("타이머 삭제가 설정되었습니다.\n\n• 메시지 보관 시간: %s\n\n각 메시지는 저장된 만료 시각에 맞춰 가능한 한 가깝게 삭제됩니다.",
		formattedTime)
}

func buildCleanupStatusDescription(config *models.Channel, timezone *time.Location, now time.Time) string {
	if config == nil || !config.Enabled {
		return autoCleanupDisabledStatus
	}

	normalizedMode, err := NormalizeCleanupMode(config.Option)
	if err != nil || !isAutoCleanupIntervalValid(normalizedMode, config.Interval) {
		return autoCleanupInvalidConfigStatus
	}

	if config.PermissionSuspendedAt != nil {
		modeLabel := "비활성시 삭제"
		if normalizedMode == CleanupModeTimer {
			modeLabel = "타이머 삭제"
		}
		return fmt.Sprintf("**• 상태**: 권한 문제로 일시 중지\n**• 삭제 모드**: %s\n**• 설정 시간**: %s\n\n봇 권한을 복구한 뒤 같은 모드, 시간 `%d초`로 /풀봇 삭제 설정을 실행해 재개해 주세요.", modeLabel, formatInterval(config.Interval), config.Interval)
	}

	if normalizedMode == CleanupModeInactive {
		return buildInactiveStatusDescription(config.Interval, config.LastActivity, timezone, now)
	}

	if normalizedMode == CleanupModeTimer {
		return buildTimerStatusDescription(config.Interval)
	}

	return autoCleanupInvalidConfigStatus
}

func isAutoCleanupIntervalValid(mode string, interval int) bool {
	if interval <= 0 {
		return false
	}
	if mode == CleanupModeTimer && (interval < models.TimerCleanupMinimumIntervalSeconds || interval > models.TimerCleanupMaximumIntervalSeconds) {
		return false
	}
	return true
}

func buildInactiveStatusDescription(intervalSeconds int, lastActivity *time.Time, timezone *time.Location, now time.Time) string {
	if timezone == nil {
		timezone = time.UTC
	}

	intervalStr := formatInterval(intervalSeconds)

	var lastActivityStr, timeElapsedStr string
	if lastActivity != nil {
		lastActivityStr = lastActivity.In(timezone).Format("2006-01-02 15:04:05")
		elapsed := now.UTC().Sub(*lastActivity)
		timeElapsedStr = formatDuration(elapsed)
	} else {
		lastActivityStr = "기록 없음"
		timeElapsedStr = "알 수 없음"
	}

	description := fmt.Sprintf("**• 비활성 기준 시간**: %s\n**• 마지막 활동 시간**: %s\n**• 마지막 활동으로부터 경과**: %s\n\n",
		intervalStr, lastActivityStr, timeElapsedStr)

	if lastActivity != nil {
		nextCleanup := lastActivity.Add(time.Duration(intervalSeconds) * time.Second)
		timeUntil := nextCleanup.Sub(now.UTC())

		if timeUntil > 0 {
			description += fmt.Sprintf("**• 다음 청소까지 남은 시간**: %s", formatDuration(timeUntil))
		} else {
			description += "**• 상태**: 곧 청소될 예정입니다."
		}
	}

	return description
}

func buildTimerStatusDescription(intervalSeconds int) string {
	ttlStr := formatInterval(intervalSeconds)
	return fmt.Sprintf("**• 메시지 보관 시간**: %s\n\n각 메시지는 저장된 만료 시각에 맞춰 가능한 한 가깝게 삭제됩니다.",
		ttlStr)
}

func (b *Bot) checkUserPermissionsContext(ctx poolBotInteractionContext) bool {
	permissions := ctx.MemberPermissions
	if permissions&discordPermissionAdministrator != 0 || permissions&discordPermissionManageMessages != 0 {
		return true
	}
	if ctx.GuildID == "" || len(ctx.MemberRoleIDs) == 0 {
		return false
	}
	return b.memberHasNamedRole(ctx.GuildID, ctx.MemberRoleIDs, deleteCommandRoleNames)
}

func (b *Bot) checkTTSConfigPermissionsContext(ctx poolBotInteractionContext) bool {
	permissions := ctx.MemberPermissions
	if permissions&discordPermissionAdministrator != 0 {
		return true
	}
	if ctx.GuildID == "" || len(ctx.MemberRoleIDs) == 0 {
		return false
	}
	return b.memberHasNamedRole(ctx.GuildID, ctx.MemberRoleIDs, ttsConfigRoleNames)
}

func buildRolePermissionDeniedMessage(administratorLabel string, roleNames []string) string {
	administratorLabel = strings.TrimSpace(administratorLabel)
	quotedRoles := make([]string, 0, len(roleNames))
	for _, roleName := range roleNames {
		roleName = strings.TrimSpace(roleName)
		if roleName == "" {
			continue
		}
		quotedRoles = append(quotedRoles, fmt.Sprintf("'%s'", roleName))
	}

	roleRequirement := strings.Join(quotedRoles, " or ")
	switch {
	case administratorLabel != "" && roleRequirement != "":
		return fmt.Sprintf("이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: %s 또는 %s 역할", administratorLabel, roleRequirement)
	case administratorLabel != "":
		return fmt.Sprintf("이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: %s", administratorLabel)
	case roleRequirement != "":
		return fmt.Sprintf("이 명령어를 실행할 권한이 없습니다.\n\n필요한 권한: %s 역할", roleRequirement)
	default:
		return "이 명령어를 실행할 권한이 없습니다."
	}
}

func (b *Bot) memberHasNamedRole(guildID string, memberRoleIDs []string, requiredRoles []string) bool {
	for _, roleID := range memberRoleIDs {
		guildRole, err := b.resolveGuildRole(guildID, roleID)
		if err != nil {
			continue
		}
		for _, requiredRole := range requiredRoles {
			if strings.EqualFold(guildRole.Name, requiredRole) {
				return true
			}
		}
	}

	return false
}

func (b *Bot) interactionMemberCanTargetRole(guildID string, memberPermissions int64, memberRoleIDs []string, rolePosition int) (bool, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false, nil
	}

	if memberPermissions&discordPermissionAdministrator != 0 {
		return true, nil
	}

	highestPosition := 0
	for _, memberRoleID := range memberRoleIDs {
		memberRole, err := b.resolveGuildRole(guildID, memberRoleID)
		if err != nil {
			return false, fmt.Errorf("failed to resolve requesting member role %s in guild %s: %w", memberRoleID, guildID, err)
		}
		if memberRole != nil && memberRole.Position > highestPosition {
			highestPosition = memberRole.Position
		}
	}

	return rolePosition < highestPosition, nil
}

func (b *Bot) respondWithEmbedHandle(handle commandInteractionHandle, title, description string, color int, ephemeral bool) {
	description = sanitizeEphemeralErrorDescription(title, description, ephemeral)
	spec := newCommandEmbedMessageSpec(title, description, color, ephemeral)
	err := b.respondToInteractionHandle(handle, spec, commandInteractionResponseCreateMessage)
	if err != nil {
		logger.Warn("Failed to send interaction response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := b.respondToInteractionHandle(handle, spec, commandInteractionResponseCreateMessage); err != nil {
			logger.Error("Failed to send interaction response after retry: %v", err)
		}
	}
}

func (b *Bot) respondInteractionDeferredHandle(handle commandInteractionHandle) error {
	spec := commandMessageSpec{Ephemeral: true}
	err := b.respondToInteractionHandle(handle, spec, commandInteractionResponseDeferredMessage)
	if err != nil {
		logger.Warn("Failed to send deferred response, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if err := b.respondToInteractionHandle(handle, spec, commandInteractionResponseDeferredMessage); err != nil {
			logger.Error("Failed to send deferred response after retry: %v", err)
			return err
		}
	}
	return nil
}

func (b *Bot) followUpWithEmbedHandle(handle commandInteractionHandle, title, description string, color int) {
	description = sanitizeEphemeralErrorDescription(title, description, true)
	if b.followUpWithEmbedHandleFn != nil {
		b.followUpWithEmbedHandleFn(handle, title, description, color)
		return
	}
	spec := newCommandEmbedMessageSpec(title, description, color, true)
	_, err := b.createFollowupMessageHandle(handle, true, spec)
	if err != nil {
		logger.Warn("Failed to send followup message, retrying once: %v", err)
		time.Sleep(RetryDelay)
		if _, err := b.createFollowupMessageHandle(handle, true, spec); err != nil {
			logger.Error("Failed to send followup message after retry: %v", err)
		}
	}
}

func commandInputErrorDescription(err error) string {
	if err == nil {
		return commandInputErrorMessage
	}
	description := strings.TrimSpace(err.Error())
	if containsOperationalErrorDetail(description) {
		return commandInputErrorMessage
	}
	return description
}

func parseTimeString(timeStr string) int {
	timeStr = strings.TrimSpace(strings.ToLower(timeStr))

	if timeStr == "끄기" || timeStr == "off" {
		return 0
	}

	if timeStr == "전체" || timeStr == "all" {
		return 0
	}

	// Seconds
	if strings.HasSuffix(timeStr, "초") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "초"))
		if err == nil {
			return val
		}
	}

	if strings.HasSuffix(timeStr, "s") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "s"))
		if err == nil {
			return val
		}
	}

	// Minutes (convert to seconds)
	if strings.HasSuffix(timeStr, "분") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "분"))
		if err == nil {
			return val * SecondsPerMinute
		}
	}

	if strings.HasSuffix(timeStr, "m") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "m"))
		if err == nil {
			return val * SecondsPerMinute
		}
	}

	// Hours (convert to seconds)
	if strings.HasSuffix(timeStr, "시간") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "시간"))
		if err == nil {
			return val * SecondsPerHour
		}
	}

	if strings.HasSuffix(timeStr, "h") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "h"))
		if err == nil {
			return val * SecondsPerHour
		}
	}

	// Days (convert to seconds)
	if strings.HasSuffix(timeStr, "일") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "일"))
		if err == nil {
			return val * SecondsPerDay
		}
	}

	if strings.HasSuffix(timeStr, "d") {
		val, err := strconv.Atoi(strings.TrimSuffix(timeStr, "d"))
		if err == nil {
			return val * SecondsPerDay
		}
	}

	// If no unit specified, treat as minutes (convert to seconds)
	val, err := strconv.Atoi(timeStr)
	if err == nil {
		return val * SecondsPerMinute
	}

	return -1
}

func formatTimeDisplay(timeStr string) string {
	timeStr = strings.TrimSpace(strings.ToLower(timeStr))

	if timeStr == "끄기" || timeStr == "off" || timeStr == "전체" || timeStr == "all" {
		return timeStr
	}

	if strings.HasSuffix(timeStr, "초") || strings.HasSuffix(timeStr, "분") ||
		strings.HasSuffix(timeStr, "시간") || strings.HasSuffix(timeStr, "일") ||
		strings.HasSuffix(timeStr, "s") || strings.HasSuffix(timeStr, "m") ||
		strings.HasSuffix(timeStr, "h") || strings.HasSuffix(timeStr, "d") {
		return timeStr
	}

	if _, err := strconv.Atoi(timeStr); err == nil {
		return timeStr + "분"
	}

	return timeStr
}

func formatInterval(seconds int) string {
	if seconds < 60 {
		return fmt.Sprintf("%d초", seconds)
	}

	minutes := seconds / 60
	remainingSeconds := seconds % 60

	if minutes < 60 {
		if remainingSeconds == 0 {
			return fmt.Sprintf("%d분", minutes)
		}
		return fmt.Sprintf("%d분 %d초", minutes, remainingSeconds)
	}

	hours := minutes / 60
	remainingMinutes := minutes % 60

	if hours < 24 {
		if remainingMinutes == 0 && remainingSeconds == 0 {
			return fmt.Sprintf("%d시간", hours)
		} else if remainingSeconds == 0 {
			return fmt.Sprintf("%d시간 %d분", hours, remainingMinutes)
		} else if remainingMinutes == 0 {
			return fmt.Sprintf("%d시간 %d초", hours, remainingSeconds)
		}
		return fmt.Sprintf("%d시간 %d분 %d초", hours, remainingMinutes, remainingSeconds)
	}

	days := hours / 24
	remainingHours := hours % 24

	parts := []string{fmt.Sprintf("%d일", days)}
	if remainingHours > 0 {
		parts = append(parts, fmt.Sprintf("%d시간", remainingHours))
	}
	if remainingMinutes > 0 {
		parts = append(parts, fmt.Sprintf("%d분", remainingMinutes))
	}
	if remainingSeconds > 0 {
		parts = append(parts, fmt.Sprintf("%d초", remainingSeconds))
	}

	return strings.Join(parts, " ")
}

func formatDuration(d time.Duration) string {
	totalSeconds := int(d.Seconds())
	days := totalSeconds / SecondsPerDay
	hours := (totalSeconds % SecondsPerDay) / SecondsPerHour
	minutes := (totalSeconds % SecondsPerHour) / SecondsPerMinute
	seconds := totalSeconds % SecondsPerMinute

	parts := []string{}
	if days > 0 {
		parts = append(parts, fmt.Sprintf("%d일", days))
	}
	if hours > 0 {
		parts = append(parts, fmt.Sprintf("%d시간", hours))
	}
	if minutes > 0 {
		parts = append(parts, fmt.Sprintf("%d분", minutes))
	}
	if seconds > 0 || len(parts) == 0 {
		parts = append(parts, fmt.Sprintf("%d초", seconds))
	}

	return strings.Join(parts, " ")
}

func (b *Bot) triggerTTSAccessReconcileAfterConfigSave(guildID string) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}

	b.scheduleGuildTTSAccessReconcile(guildID)
}

func appendTTSConfigReloadFallbackNotice(description string) string {
	return description + "\n\n설정 저장은 완료되었습니다. 현재 전체 설정 상태를 다시 확인하지 못했지만, 동기화가 예약되었습니다."
}

func hasConfiguredTTSValue(value *string) bool {
	return value != nil && strings.TrimSpace(*value) != ""
}

func selectedTTSBotUserID(config *models.TTSChannel) string {
	if config == nil {
		return ""
	}
	return normalizeOptionalString(config.ExternalBotUserID)
}

func selectedTTSBotUsesExternalPlayback(selfUserID string, config *models.TTSChannel) bool {
	selfUserID = strings.TrimSpace(selfUserID)
	selectedBotUserID := selectedTTSBotUserID(config)
	return selfUserID != "" && selectedBotUserID != "" && selectedBotUserID != selfUserID
}

func ttsSelectedBotSavePlaybackModeDescription(selfUserID, selectedUserID string) string {
	selfUserID = strings.TrimSpace(selfUserID)
	selectedUserID = strings.TrimSpace(selectedUserID)
	if selfUserID != "" && selectedUserID == selfUserID {
		return "**재생 모드**: PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다."
	}
	return "**재생 모드**: PoolBot의 직접 음성 참여가 비활성화되었습니다. 선택한 봇이 TTS 재생을 담당합니다."
}

func (b *Bot) ttsPlaybackModeDescription(selfUserID string, config *models.TTSChannel) string {
	selectedBotUserID := selectedTTSBotUserID(config)
	if selectedBotUserID == "" {
		return "**재생 모드**: 아직 활성화되지 않았습니다. `/풀봇 tts 봇`에서 PoolBot 자신을 선택해야 음성 참여가 활성화됩니다."
	}

	selfUserID = strings.TrimSpace(selfUserID)
	if selfUserID != "" && selectedBotUserID == selfUserID {
		return "**재생 모드**: PoolBot이 직접 음성 채널에 참여하여 TTS를 재생합니다."
	}
	if selfUserID == "" {
		return fmt.Sprintf("**재생 모드**: 현재 선택된 TTS 봇은 <@%s> 입니다. PoolBot이 직접 재생하도록 하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 선택하세요.", selectedBotUserID)
	}

	return fmt.Sprintf("**재생 모드**: 현재 선택된 TTS 봇은 <@%s> 입니다. PoolBot의 직접 음성 참여는 비활성화되어 있습니다. PoolBot으로 재생하려면 `/풀봇 tts 봇`에서 PoolBot 자신을 다시 선택하세요.", selectedBotUserID)
}

func (b *Bot) handleTTSChannelHandle(handle commandInteractionHandle, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}

	req, err := parseTTSChannelCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245)
		return
	}

	channel, err := b.getChannel(req.ChannelID)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", 0xED4245)
		return
	}

	selectedChannelID := channel.ID
	if conflicts, err := b.musicChannelConflictsWithTTSChannel(channel.GuildID, selectedChannelID); err != nil {
		logger.Error("Failed to verify TTS/music channel separation for guild %s: %v", channel.GuildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 채널과 음악 채널 분리 여부를 확인하지 못했습니다. 잠시 후 다시 시도해 주세요.", 0xED4245)
		return
	} else if conflicts {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "이 채널은 이미 음악 채널로 설정되어 있습니다. TTS 채널은 음악 채널과 다른 텍스트 채널을 선택해 주세요.", 0xED4245)
		return
	}
	if err := b.upsertTTSChannelID(channel.GuildID, selectedChannelID); err != nil {
		logger.Error("Failed to save TTS channel config for guild %s: %v", channel.GuildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 채널 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	b.triggerTTSAccessReconcileAfterConfigSave(channel.GuildID)
	config, err := b.getTTSChannelConfig(channel.GuildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", channel.GuildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: channel.GuildID, ChannelID: &selectedChannelID, Enabled: true}
	}
	currentBotUserID := b.currentBotUserIDHandle(handle)

	description := fmt.Sprintf("**선택한 채널**: %s", channel.Mention())
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else {
		description += "\n" + b.ttsPlaybackModeDescription(currentBotUserID, config)
		if hasConfiguredTTSValue(config.ExternalBotUserID) && hasConfiguredTTSValue(config.ChatRoleID) {
			description += "\n**접근 제어 상태**: 완료\n\n선택된 TTS 봇과 채팅 역할까지 모두 설정되어 있습니다."
		} else {
			missing := make([]string, 0, 2)
			if !hasConfiguredTTSValue(config.ExternalBotUserID) {
				missing = append(missing, "선택된 TTS 봇")
			}
			if !hasConfiguredTTSValue(config.ChatRoleID) {
				missing = append(missing, "채팅 역할")
			}
			description += fmt.Sprintf("\n**접근 제어 상태**: 역할 설정 대기 중\n\n아직 %s 설정이 완료되지 않았습니다. 나중에 설정해도 됩니다.", strings.Join(missing, " 및 "))
		}
	}

	b.followUpWithEmbedHandle(handle, "🔊 TTS 채널 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSExternalBotUserWithContextHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := ctx.GuildID
	if guildID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "서버 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}

	req, err := parseTTSExternalBotUserCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
		return
	}

	user, ok := ctx.ResolvedUsers[req.UserID]
	if !ok || user == nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "봇을 찾을 수 없습니다.", 0xED4245)
		return
	}
	if member, ok := ctx.ResolvedMembers[req.UserID]; !ok || member == nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 계정은 서버 멤버가 아닙니다.", 0xED4245)
		return
	}
	if !userIsBot(user) {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 계정은 봇 계정이 아닙니다.", 0xED4245)
		return
	}

	currentBotUserID := b.currentBotUserIDHandle(handle)

	selectedUserID := req.UserID
	if err := b.upsertTTSExternalBotUserID(guildID, selectedUserID); err != nil {
		logger.Error("Failed to save TTS external bot config for guild %s: %v", guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 봇 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	b.triggerTTSAccessReconcileAfterConfigSave(guildID)
	config, err := b.getTTSChannelConfig(guildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", guildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedUserID, Enabled: true}
	}

	description := fmt.Sprintf("**선택한 봇**: <@%s>", req.UserID)
	description += "\n" + ttsSelectedBotSavePlaybackModeDescription(currentBotUserID, selectedUserID)
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else if hasConfiguredTTSValue(config.ChannelID) && hasConfiguredTTSValue(config.ChatRoleID) {
		description += "\n**접근 제어 상태**: 완료\n\n채널과 채팅 역할까지 모두 설정되어 있습니다."
	} else {
		missing := make([]string, 0, 2)
		if !hasConfiguredTTSValue(config.ChannelID) {
			missing = append(missing, "TTS 채널")
		}
		if !hasConfiguredTTSValue(config.ChatRoleID) {
			missing = append(missing, "채팅 역할")
		}
		description += fmt.Sprintf("\n**접근 제어 상태**: 역할 설정 대기 중\n\n아직 %s 설정이 완료되지 않았습니다. 나중에 설정해도 됩니다.", strings.Join(missing, " 및 "))
	}

	b.followUpWithEmbedHandle(handle, "🛡️ TTS 봇 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSChatRoleWithContextHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := ctx.GuildID
	if guildID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "서버 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}

	req, err := parseTTSChatRoleCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245)
		return
	}

	selectedRole, err := b.resolveGuildRole(guildID, req.RoleID)
	if err != nil {
		logger.Error("Failed to load TTS chat role %s for guild %s: %v", req.RoleID, guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "역할을 찾는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if selectedRole == nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "역할을 찾을 수 없습니다.", 0xED4245)
		return
	}
	if strings.TrimSpace(selectedRole.ID) == guildID {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할은 @everyone 역할이라 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}

	hasManageRoles, assignable, err := b.canAssignRole(guildID, selectedRole)
	if err != nil {
		logger.Error("Failed to validate TTS chat role %s for guild %s: %v", selectedRole.ID, guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "채팅 역할을 검증하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if !hasManageRoles {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "봇에 역할 관리 권한이 없어 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	if selectedRole.Managed {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할은 관리형 역할이라 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	if !assignable {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할이 봇의 최고 역할보다 높거나 같아 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}
	requesterCanTargetRole, err := b.interactionMemberCanTargetRole(guildID, ctx.MemberPermissions, ctx.MemberRoleIDs, selectedRole.Position)
	if err != nil {
		logger.Error("Failed to validate requesting member hierarchy for TTS chat role %s in guild %s: %v", selectedRole.ID, guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "요청자의 역할 권한을 검증하는 중 오류가 발생했습니다.", 0xED4245)
		return
	}
	if !requesterCanTargetRole {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "선택한 역할이 요청자의 최고 역할보다 높거나 같아 채팅 역할로 설정할 수 없습니다.", 0xED4245)
		return
	}

	selectedRoleID := selectedRole.ID
	if err := b.upsertTTSChatRoleID(guildID, selectedRoleID); err != nil {
		logger.Error("Failed to save TTS chat role config for guild %s: %v", guildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 채팅 역할 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	b.triggerTTSAccessReconcileAfterConfigSave(guildID)
	config, err := b.getTTSChannelConfig(guildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", guildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: guildID, ChatRoleID: &selectedRoleID, Enabled: true}
	}
	currentBotUserID := b.currentBotUserIDHandle(handle)

	description := fmt.Sprintf("**선택한 채팅 역할**: <@&%s>", selectedRole.ID)
	if !configSnapshotKnown {
		description = appendTTSConfigReloadFallbackNotice(description)
	} else {
		description += "\n" + b.ttsPlaybackModeDescription(currentBotUserID, config)
		if hasConfiguredTTSValue(config.ChannelID) && hasConfiguredTTSValue(config.ExternalBotUserID) {
			description += "\n**접근 제어 상태**: 완료\n\n채널과 선택된 TTS 봇까지 모두 설정되어 있습니다."
		} else {
			missing := make([]string, 0, 2)
			if !hasConfiguredTTSValue(config.ChannelID) {
				missing = append(missing, "TTS 채널")
			}
			if !hasConfiguredTTSValue(config.ExternalBotUserID) {
				missing = append(missing, "선택된 TTS 봇")
			}
			description += fmt.Sprintf("\n**접근 제어 상태**: 역할 설정 대기 중\n\n아직 %s 설정이 완료되지 않았습니다. 나중에 설정해도 됩니다.", strings.Join(missing, " 및 "))
		}
	}

	b.followUpWithEmbedHandle(handle, "💬 TTS 채팅 역할 설정 완료", description, 0x57F287)
}

func (b *Bot) handleTTSVoiceWithContextHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", 0xED4245, true)
		return
	}
	guildID := ctx.GuildID
	if guildID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "서버에서만 사용할 수 있는 명령어입니다.", 0xED4245)
		return
	}
	if ctx.MemberUserID == "" {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "사용자 정보를 찾을 수 없습니다.", 0xED4245)
		return
	}
	currentBotUserID := b.currentBotUserIDHandle(handle)

	req, err := parseTTSVoiceCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), 0xED4245)
		return
	}
	voiceKey := req.VoiceKey
	if !tts.IsCanonicalVoiceKey(voiceKey) && voiceKey != tts.LegacyVoiceKeyKRDefault {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "지원하지 않는 목소리입니다.", 0xED4245)
		return
	}
	voiceKey = tts.NormalizeVoiceKey(voiceKey)
	if tts.IsCartesiaVoice(voiceKey) {
		probeContext, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		b.refreshCartesiaVoiceCommands(probeContext)
		cancel()
	}
	if !b.ttsVoiceCommandEnabled(voiceKey) {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "현재 사용할 수 없는 목소리입니다.", 0xED4245)
		return
	}

	if err := b.upsertTTSUserVoice(guildID, ctx.MemberUserID, voiceKey); err != nil {
		logger.Error("Failed to save TTS voice for guild %s user %s: %v", guildID, ctx.MemberUserID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 목소리 설정을 저장하지 못했습니다.", 0xED4245)
		return
	}
	config, err := b.getTTSChannelConfig(guildID)
	configSnapshotKnown := err == nil && config != nil
	if err != nil {
		logger.Warn("Failed to reload TTS channel config for guild %s after save, continuing with fallback response: %v", guildID, err)
	}
	if config == nil {
		config = &models.TTSChannel{GuildID: guildID, ExternalBotUserID: nil, Enabled: true}
	}

	description := fmt.Sprintf("**선택한 목소리**: %s (`%s`)\n\n설정이 저장되었습니다.", ttsVoiceDisplayName(voiceKey), voiceKey)
	if configSnapshotKnown && selectedTTSBotUsesExternalPlayback(currentBotUserID, config) {
		description += "\n\n" + ttsVoiceSaveExternalMessage
	}
	b.followUpWithEmbedHandle(handle, "🎤 TTS 목소리 설정 완료", description, 0x57F287)
}
