package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"sort"
	"strings"
)

const (
	ttsLogEventAdmission = "tts_admission"
	ttsLogEventPlayback  = "tts_playback"
	ttsLogEventSession   = "tts_session"
	ttsLogEventAccess    = "tts_access"

	ttsLogOutcomeAccept    = "accept"
	ttsLogOutcomeDrop      = "drop"
	ttsLogOutcomeSuccess   = "success"
	ttsLogOutcomeFailure   = "failure"
	ttsLogOutcomeScheduled = "scheduled"
	ttsLogOutcomeSkipped   = "skipped"

	ttsLogReasonAccepted                 = "accepted"
	ttsLogReasonQueueFull                = "queue_full"
	ttsLogReasonSynthSuccess             = "synth_success"
	ttsLogReasonSynthFailure             = "synth_failure"
	ttsLogReasonConnectFailure           = "connect_failure"
	ttsLogReasonDiagnosticVoiceReconnect = "diagnostic_voice_reconnect"
	ttsLogReasonPlaybackSenderCompletion = "playback_sender_completion"
	ttsLogReasonAuthorLeft               = "author_left"
	ttsLogReasonAuthorMoved              = "author_moved"
	ttsLogReasonConfigGenerationMismatch = "config_generation_mismatch"
	ttsLogReasonSelectedBotNotSelf       = "selected_bot_not_self"
	ttsLogReasonSidecarNotReady          = "sidecar_not_ready"
	ttsLogReasonConnectPermissionDenied  = "connect_permission_denied"
	ttsLogReasonSpeakPermissionDenied    = "speak_permission_denied"
	ttsLogReasonFFmpegFailure            = "ffmpeg_failure"
	ttsLogReasonIdleDisconnect           = "idle_disconnect"
	ttsLogReasonBotAloneDisconnect       = "bot_alone_disconnect"
	ttsLogReasonGatewayDisconnect        = "gateway_disconnect"
	ttsLogReasonManualCancel             = "manual_cancel"
	ttsLogReasonShutdown                 = "shutdown"
	ttsLogReasonTerminalPlaybackFailure  = "terminal_playback_failure"
	ttsLogReasonVoiceChannelChanged      = "voice_channel_changed"
	ttsLogReasonVoiceStateUnavailable    = "voice_state_unavailable"
	ttsLogReasonAuthorUnavailable        = "author_unavailable"
	ttsLogReasonPacketReadFailed         = "packet_read_failed"
	ttsLogReasonNoPackets                = "no_packets"
	ttsLogReasonSpeakFailure             = "speak_failure"
	ttsLogReasonSendFailure              = "send_failure"
	ttsLogReasonDisconnectFailure        = "disconnect_failure"
	ttsLogReasonPlaybackCanceled         = "playback_canceled"
	ttsLogReasonVoiceMembershipChanged   = "voice_membership_changed"
	ttsLogReasonConfigLookupFailed       = "config_lookup_failed"
	ttsLogReasonConfigInactive           = "config_inactive"
	ttsLogReasonMemberHydrated           = "member_hydrated"
	ttsLogReasonCandidateSnapshot        = "candidate_snapshot"
	ttsLogReasonManualRoleAlreadyPresent = "manual_role_already_present"
	ttsLogReasonRoleAddAttempt           = "role_add_attempt"
	ttsLogReasonRoleAddSuccess           = "role_add_success"
	ttsLogReasonRoleAddFailure           = "role_add_failure"
	ttsLogReasonReconcileCompleted       = "reconcile_completed"
	ttsLogReasonUnknown                  = "unknown"

	ttsLogLevelDebug ttsLogLevel = iota
	ttsLogLevelInfo
	ttsLogLevelWarn
)

type ttsLogLevel int

type ttsSessionClearReason string

const (
	ttsSessionClearReasonManualCancel            ttsSessionClearReason = ttsLogReasonManualCancel
	ttsSessionClearReasonShutdown                ttsSessionClearReason = ttsLogReasonShutdown
	ttsSessionClearReasonTerminalPlaybackFailure ttsSessionClearReason = ttsLogReasonTerminalPlaybackFailure
	ttsSessionClearReasonIdleDisconnect          ttsSessionClearReason = ttsLogReasonIdleDisconnect
	ttsSessionClearReasonBotAloneDisconnect      ttsSessionClearReason = ttsLogReasonBotAloneDisconnect
	ttsSessionClearReasonGatewayDisconnect       ttsSessionClearReason = ttsLogReasonGatewayDisconnect
	ttsSessionClearReasonVoiceChannelChanged     ttsSessionClearReason = ttsLogReasonVoiceChannelChanged
	ttsSessionClearReasonPlaybackCanceled        ttsSessionClearReason = ttsLogReasonPlaybackCanceled
)

func ttsIngressLogFields(job *ttsIngressJob) map[string]string {
	if job == nil {
		return ttsTimingLogFields(nil)
	}
	fields := map[string]string{
		"author_id":               strings.TrimSpace(job.AuthorID),
		"config_generation":       fmt.Sprintf("%d", job.ConfigGeneration),
		"guild_id":                strings.TrimSpace(job.GuildID),
		"job_id":                  strings.TrimSpace(job.JobID),
		"message_id":              strings.TrimSpace(job.MessageID),
		"target_voice_channel_id": strings.TrimSpace(job.TargetVoiceChannelID),
		"text_channel_id":         strings.TrimSpace(job.TextChannelID),
		"voice_key":               strings.TrimSpace(job.VoiceKey),
	}
	for key, value := range ttsTimingLogFields(job) {
		fields[key] = value
	}
	return fields
}

func ttsIngressMessageLogFields(handle ttsIngressMessageHandle) map[string]string {
	fields := map[string]string{}
	if guildID := strings.TrimSpace(handle.guildID); guildID != "" {
		fields["guild_id"] = guildID
	}
	if messageID := strings.TrimSpace(handle.messageID); messageID != "" {
		fields["message_id"] = messageID
	}
	if channelID := strings.TrimSpace(handle.channelID); channelID != "" {
		fields["text_channel_id"] = channelID
	}
	if authorID := strings.TrimSpace(handle.authorID); authorID != "" {
		fields["author_id"] = authorID
	}
	return fields
}

func ttsAccessVoiceStateLogFields(handle liveVoiceStateHandle) map[string]string {
	return map[string]string{
		"current_voice_channel_id":  strings.TrimSpace(handle.currentChannelID),
		"guild_id":                  strings.TrimSpace(handle.guildID),
		"membership_changed":        fmt.Sprintf("%t", handle.membershipChanged),
		"previous_voice_channel_id": strings.TrimSpace(handle.previousChannelID),
		"user_id":                   strings.TrimSpace(handle.userID),
	}
}

func ttsAccessReconcileLogFields(guildID, externalBotUserID, chatRoleID string, desiredMembers map[string]*discordMember, unresolvedDesiredMemberCount int, desiredMemberResolutionIncomplete bool) map[string]string {
	desiredUserIDs := make([]string, 0, len(desiredMembers))
	for userID := range desiredMembers {
		userID = strings.TrimSpace(userID)
		if userID != "" {
			desiredUserIDs = append(desiredUserIDs, userID)
		}
	}
	sort.Strings(desiredUserIDs)

	return map[string]string{
		"chat_role_id":                         strings.TrimSpace(chatRoleID),
		"desired_member_count":                 fmt.Sprintf("%d", len(desiredUserIDs)),
		"desired_member_resolution_incomplete": fmt.Sprintf("%t", desiredMemberResolutionIncomplete),
		"desired_user_ids":                     strings.Join(desiredUserIDs, ","),
		"external_bot_user_id":                 strings.TrimSpace(externalBotUserID),
		"guild_id":                             strings.TrimSpace(guildID),
		"unresolved_desired_member_count":      fmt.Sprintf("%d", unresolvedDesiredMemberCount),
	}
}

func ttsAccessRoleLogFields(guildID, userID, roleID, grantState, memberResolution string, extras map[string]string) map[string]string {
	fields := map[string]string{
		"chat_role_id":      strings.TrimSpace(roleID),
		"grant_state":       strings.TrimSpace(grantState),
		"guild_id":          strings.TrimSpace(guildID),
		"member_resolution": strings.TrimSpace(memberResolution),
		"user_id":           strings.TrimSpace(userID),
	}
	return mergeTTSLogFields(fields, extras)
}

func ttsSessionLogFields(guildID string, session *guildTTSSession) map[string]string {
	fields := map[string]string{
		"guild_id": strings.TrimSpace(guildID),
	}
	if session == nil {
		return fields
	}
	fields["current_job_present"] = fmt.Sprintf("%t", session.currentJob != nil)
	fields["queue_depth"] = fmt.Sprintf("%d", len(session.queue))
	fields["state"] = string(session.state)
	fields["target_voice_channel_id"] = strings.TrimSpace(session.targetVoiceChannelID)
	fields["voice_connection_attached"] = fmt.Sprintf("%t", session.voiceConn != nil)
	return fields
}

func ttsSessionClearReasonValue(reason ttsSessionClearReason) string {
	value := strings.TrimSpace(string(reason))
	if value == "" {
		return ttsLogReasonUnknown
	}
	return value
}

func ttsSessionClearReasonForTerminalPlaybackFailure(err error) ttsSessionClearReason {
	if stdErrors.Is(err, errTTSPlaybackVoiceChannelChanged) {
		return ttsSessionClearReasonVoiceChannelChanged
	}
	return ttsSessionClearReasonTerminalPlaybackFailure
}

func (m *ttsSessionManager) activeSessionSnapshots() []map[string]string {
	if m == nil {
		return nil
	}

	m.mux.Lock()
	defer m.mux.Unlock()

	guildIDs := make([]string, 0, len(m.sessions))
	for guildID, session := range m.sessions {
		if session != nil {
			guildIDs = append(guildIDs, guildID)
		}
	}
	sort.Strings(guildIDs)

	snapshots := make([]map[string]string, 0, len(guildIDs))
	for _, guildID := range guildIDs {
		snapshots = append(snapshots, ttsSessionLogFields(guildID, m.sessions[guildID]))
	}
	return snapshots
}

func ttsPlaybackLogFields(job *ttsIngressJob, extras map[string]string) map[string]string {
	fields := ttsIngressLogFields(job)
	for key, value := range extras {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		fields[key] = value
	}
	return fields
}

func ttsPlaybackErrorLogFields(job *ttsIngressJob, err error, extras map[string]string) map[string]string {
	return ttsPlaybackLogFields(job, mergeTTSLogFields(ttsLogErrorDiagnosticFields(err, ttsJobPrivateLogText(job)...), extras))
}

func ttsIngressErrorLogFields(handle ttsIngressMessageHandle, err error) map[string]string {
	return mergeTTSLogFields(ttsIngressMessageLogFields(handle), ttsLogErrorDiagnosticFields(err, handle.payload.Content))
}

func ttsSessionErrorLogFields(guildID string, err error, extras map[string]string) map[string]string {
	fields := mergeTTSLogFields(map[string]string{"guild_id": strings.TrimSpace(guildID)}, ttsLogErrorDiagnosticFields(err))
	return mergeTTSLogFields(fields, extras)
}

func mergeTTSLogFields(first, second map[string]string) map[string]string {
	fields := make(map[string]string, len(first)+len(second))
	for key, value := range first {
		fields[key] = value
	}
	for key, value := range second {
		fields[key] = value
	}
	return fields
}

func ttsJobPrivateLogText(job *ttsIngressJob) []string {
	if job == nil || strings.TrimSpace(job.NormalizedText) == "" {
		return nil
	}
	return []string{job.NormalizedText}
}

func ttsPlaybackFailureReason(err error) string {
	switch {
	case err == nil:
		return ""
	case stdErrors.Is(err, errTTSPlaybackConfigGeneration):
		return ttsLogReasonConfigGenerationMismatch
	case stdErrors.Is(err, errTTSPlaybackSelectedBotUnavailable):
		return ttsLogReasonSelectedBotNotSelf
	case stdErrors.Is(err, errTTSPlaybackSidecarNotReady):
		return ttsLogReasonSidecarNotReady
	case stdErrors.Is(err, errTTSPlaybackConnectPermission):
		return ttsLogReasonConnectPermissionDenied
	case stdErrors.Is(err, errTTSPlaybackSpeakPermission):
		return ttsLogReasonSpeakPermissionDenied
	case stdErrors.Is(err, errTTSPlaybackConnectFailed):
		return ttsLogReasonConnectFailure
	case stdErrors.Is(err, errTTSPlaybackSynthFailed):
		return ttsLogReasonSynthFailure
	case stdErrors.Is(err, errTTSPlaybackFFmpegFailed):
		return ttsLogReasonFFmpegFailure
	case stdErrors.Is(err, errTTSPlaybackVoiceStateUnavailable):
		return ttsLogReasonVoiceStateUnavailable
	case stdErrors.Is(err, errTTSPlaybackAuthorUnavailable):
		return ttsLogReasonAuthorUnavailable
	case stdErrors.Is(err, errTTSPlaybackPacketReadFailed):
		return ttsLogReasonPacketReadFailed
	case stdErrors.Is(err, errTTSPlaybackNoPackets):
		return ttsLogReasonNoPackets
	case stdErrors.Is(err, errTTSPlaybackSpeakFailed):
		return ttsLogReasonSpeakFailure
	case stdErrors.Is(err, errTTSPlaybackAuthorLeft):
		return ttsLogReasonAuthorLeft
	case stdErrors.Is(err, errTTSPlaybackAuthorMoved):
		return ttsLogReasonAuthorMoved
	case stdErrors.Is(err, errTTSPlaybackVoiceChannelChanged):
		return ttsLogReasonVoiceChannelChanged
	case stdErrors.Is(err, context.Canceled):
		return ttsLogReasonPlaybackCanceled
	default:
		return ttsLogReasonUnknown
	}
}
