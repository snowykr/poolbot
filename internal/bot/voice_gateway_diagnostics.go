package bot

import (
	"fmt"
	"sort"
	"strings"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func (b *Bot) logVoiceGatewayResumeDiagnostics() {
	b.logActiveVoiceGatewaySessionSnapshots("resume", voiceGatewayCloseDiagnostics{}, true)
}

func (b *Bot) logVoiceGatewayCloseDiagnostics(guildID string, voiceChannelID string, reconnect bool, err error) {
	b.logVoiceGatewayCloseDiagnosticsWithSource(guildID, voiceChannelID, reconnect, err, voiceGatewayCloseSourceAny)
}

func (b *Bot) logTTSVoiceGatewayCloseDiagnostics(guildID string, voiceChannelID string, reconnect bool, err error) {
	b.logVoiceGatewayCloseDiagnosticsWithSource(guildID, voiceChannelID, reconnect, err, voiceGatewayCloseSourceTTS)
}

func (b *Bot) logMusicVoiceGatewayCloseDiagnostics(guildID string, voiceChannelID string, reconnect bool, err error) {
	b.logVoiceGatewayCloseDiagnosticsWithSource(guildID, voiceChannelID, reconnect, err, voiceGatewayCloseSourceMusic)
}

func (b *Bot) logVoiceGatewayCloseDiagnosticsWithSource(guildID string, voiceChannelID string, reconnect bool, err error, source voiceGatewayCloseSource) {
	b.logActiveVoiceGatewaySessionSnapshots("close", voiceGatewayCloseDiagnostics{
		guildID:        strings.TrimSpace(guildID),
		voiceChannelID: strings.TrimSpace(voiceChannelID),
		reconnect:      reconnect,
		err:            err,
		present:        true,
		source:         source,
	}, false)
}

func (b *Bot) logVoiceGatewayCloseDiagnosticsFromDependencyLog(reconnect bool, err error) {
	b.logActiveVoiceGatewaySessionSnapshots("close", voiceGatewayCloseDiagnostics{
		reconnect: reconnect,
		err:       err,
		present:   true,
	}, false)
}

type voiceGatewayCloseDiagnostics struct {
	guildID        string
	voiceChannelID string
	reconnect      bool
	err            error
	present        bool
	source         voiceGatewayCloseSource
}

type voiceGatewayCloseSource string

const (
	voiceGatewayCloseSourceAny   voiceGatewayCloseSource = ""
	voiceGatewayCloseSourceTTS   voiceGatewayCloseSource = "tts"
	voiceGatewayCloseSourceMusic voiceGatewayCloseSource = "music"
)

func (d voiceGatewayCloseDiagnostics) allowsTTSCleanup() bool {
	return d.source == voiceGatewayCloseSourceAny || d.source == voiceGatewayCloseSourceTTS
}

func (d voiceGatewayCloseDiagnostics) allowsMusicStop() bool {
	return d.source == voiceGatewayCloseSourceAny || d.source == voiceGatewayCloseSourceMusic
}

func (b *Bot) logActiveVoiceGatewaySessionSnapshots(action string, closeDiagnostics voiceGatewayCloseDiagnostics, includePersistedMusicConfigs bool) {
	ttsSnapshots := b.activeTTSSessionDiagnosticSnapshots()
	musicGuildIDs := b.musicGatewayDiagnosticGuildIDs(closeDiagnostics.guildID, ttsSnapshots, includePersistedMusicConfigs)
	logSnapshots := make([]map[string]string, 0, len(ttsSnapshots)+len(musicGuildIDs))

	for _, snapshot := range ttsSnapshots {
		fields := voiceGatewayDiagnosticFields(action, "tts", snapshot, closeDiagnostics)
		logSnapshots = append(logSnapshots, fields)
		if isVoiceGatewayCloseAction(action, closeDiagnostics) {
			if b.clearTTSSessionForNonReconnectableGatewayClose(snapshot, closeDiagnostics) {
				continue
			}
			if ttsGatewayCloseMatchesSnapshot(snapshot, closeDiagnostics) {
				logTTSEvent(ttsLogLevelInfo, ttsLogEventSession, ttsLogOutcomeSuccess, ttsLogReasonGatewayDisconnect, snapshot)
			}
		}
	}

	for _, guildID := range musicGuildIDs {
		snapshot := b.existingMusicSessionSnapshot(guildID)
		fields, ok := musicVoiceGatewayDiagnosticFields(action, guildID, snapshot, closeDiagnostics)
		if ok {
			logSnapshots = append(logSnapshots, fields)
			b.requestMusicStopForNonReconnectableGatewayClose(action, guildID, snapshot, closeDiagnostics)
		}
	}

	for _, fields := range logSnapshots {
		logVoiceGatewayDiagnosticFields(fields)
	}
}

func isVoiceGatewayCloseAction(action string, closeDiagnostics voiceGatewayCloseDiagnostics) bool {
	return closeDiagnostics.present && strings.TrimSpace(action) == "close"
}

func (b *Bot) clearTTSSessionForNonReconnectableGatewayClose(snapshot map[string]string, closeDiagnostics voiceGatewayCloseDiagnostics) bool {
	if b == nil || closeDiagnostics.reconnect || !ttsGatewayCloseMatchesSnapshot(snapshot, closeDiagnostics) {
		return false
	}
	guildID := strings.TrimSpace(snapshot["guild_id"])

	b.ttsSessionManagerMux.Lock()
	manager := b.ttsSessionManager
	b.ttsSessionManagerMux.Unlock()
	if manager == nil {
		return false
	}
	manager.CancelGuildWithReason(guildID, ttsSessionClearReasonGatewayDisconnect)
	return true
}

func ttsGatewayCloseMatchesSnapshot(snapshot map[string]string, closeDiagnostics voiceGatewayCloseDiagnostics) bool {
	if !closeDiagnostics.allowsTTSCleanup() {
		return false
	}
	guildID := strings.TrimSpace(snapshot["guild_id"])
	if guildID == "" || strings.TrimSpace(closeDiagnostics.guildID) != guildID {
		return false
	}
	closeVoiceChannelID := strings.TrimSpace(closeDiagnostics.voiceChannelID)
	return closeVoiceChannelID == "" || closeVoiceChannelID == strings.TrimSpace(snapshot["target_voice_channel_id"])
}

func (b *Bot) activeTTSSessionDiagnosticSnapshots() []map[string]string {
	if b == nil {
		return nil
	}
	b.ttsSessionManagerMux.Lock()
	manager := b.ttsSessionManager
	b.ttsSessionManagerMux.Unlock()
	if manager == nil {
		return nil
	}
	return manager.activeSessionSnapshots()
}

func (b *Bot) musicGatewayDiagnosticGuildIDs(closeGuildID string, ttsSnapshots []map[string]string, includePersistedMusicConfigs bool) []string {
	guilds := map[string]struct{}{}
	if guildID := strings.TrimSpace(closeGuildID); guildID != "" {
		guilds[guildID] = struct{}{}
	}
	for _, snapshot := range ttsSnapshots {
		if guildID := strings.TrimSpace(snapshot["guild_id"]); guildID != "" {
			guilds[guildID] = struct{}{}
		}
	}
	if includePersistedMusicConfigs {
		for _, config := range b.musicChannelConfigsForGatewayDiagnostics() {
			if config != nil {
				if guildID := strings.TrimSpace(config.GuildID); guildID != "" {
					guilds[guildID] = struct{}{}
				}
			}
		}
	}
	for _, guildID := range b.activeMusicSessionGuildIDsForGatewayDiagnostics() {
		if guildID := strings.TrimSpace(guildID); guildID != "" {
			guilds[guildID] = struct{}{}
		}
	}

	guildIDs := make([]string, 0, len(guilds))
	for guildID := range guilds {
		guildIDs = append(guildIDs, guildID)
	}
	sort.Strings(guildIDs)
	return guildIDs
}

func (b *Bot) musicChannelConfigsForGatewayDiagnostics() []*models.MusicChannel {
	if b == nil {
		return nil
	}
	if b.listAllMusicChannelConfigsFn != nil {
		configs, err := b.listAllMusicChannelConfigsFn()
		if err != nil {
			return nil
		}
		return configs
	}
	if b.db == nil {
		return nil
	}
	configs, err := b.db.ListAllMusicChannelConfigs()
	if err != nil {
		return nil
	}
	return configs
}

func (b *Bot) activeMusicSessionGuildIDsForGatewayDiagnostics() []string {
	if b == nil {
		return nil
	}
	b.musicSessionManagerMux.Lock()
	manager := b.musicSessionManager
	b.musicSessionManagerMux.Unlock()
	if manager == nil {
		return nil
	}
	return manager.ActiveGuildIDs()
}

func (b *Bot) existingMusicSessionSnapshot(guildID string) music.SessionSnapshot {
	if b == nil || strings.TrimSpace(guildID) == "" {
		return music.SessionSnapshot{}
	}
	b.musicSessionManagerMux.Lock()
	manager := b.musicSessionManager
	b.musicSessionManagerMux.Unlock()
	if manager == nil {
		return music.SessionSnapshot{}
	}
	return manager.Snapshot(guildID)
}

func voiceGatewayDiagnosticFields(action string, kind string, snapshot map[string]string, closeDiagnostics voiceGatewayCloseDiagnostics) map[string]string {
	fields := map[string]string{
		"event":   "voice_gateway_diagnostics",
		"action":  strings.TrimSpace(action),
		"outcome": "snapshot",
		"kind":    strings.TrimSpace(kind),
	}
	for key, value := range snapshot {
		if key = strings.TrimSpace(key); key != "" {
			fields[key] = strings.TrimSpace(value)
		}
	}
	addVoiceGatewayCloseDiagnosticFields(fields, closeDiagnostics)
	return fields
}

func musicVoiceGatewayDiagnosticFields(action string, guildID string, snapshot music.SessionSnapshot, closeDiagnostics voiceGatewayCloseDiagnostics) (map[string]string, bool) {
	if !musicSessionSnapshotActive(snapshot) {
		return nil, false
	}
	targetVoiceChannelID := musicSnapshotTargetVoiceChannelID(snapshot)
	if targetVoiceChannelID == "" && strings.TrimSpace(closeDiagnostics.guildID) == strings.TrimSpace(guildID) {
		targetVoiceChannelID = closeDiagnostics.voiceChannelID
	}
	fields := map[string]string{
		"event":                   "voice_gateway_diagnostics",
		"action":                  strings.TrimSpace(action),
		"outcome":                 "snapshot",
		"kind":                    "music",
		"guild_id":                strings.TrimSpace(guildID),
		"target_voice_channel_id": targetVoiceChannelID,
		"queue_depth":             fmt.Sprintf("%d", len(snapshot.Queue)),
		"current_track_present":   fmt.Sprintf("%t", snapshot.Current != nil),
		"playing":                 fmt.Sprintf("%t", snapshot.Playing),
		"paused":                  fmt.Sprintf("%t", snapshot.Paused),
	}
	addVoiceGatewayCloseDiagnosticFields(fields, closeDiagnostics)
	return fields, true
}

func musicSessionSnapshotActive(snapshot music.SessionSnapshot) bool {
	return snapshot.Current != nil || len(snapshot.Queue) > 0 || snapshot.Playing || snapshot.Paused
}
