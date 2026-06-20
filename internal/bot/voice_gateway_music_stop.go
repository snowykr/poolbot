package bot

import (
	"strings"

	"poolbot/internal/music"
)

func musicSnapshotTargetVoiceChannelID(snapshot music.SessionSnapshot) string {
	if snapshot.Current != nil {
		if voiceChannelID := strings.TrimSpace(snapshot.Current.VoiceChannelID); voiceChannelID != "" {
			return voiceChannelID
		}
	}
	for _, track := range snapshot.Queue {
		if voiceChannelID := strings.TrimSpace(track.VoiceChannelID); voiceChannelID != "" {
			return voiceChannelID
		}
	}
	return ""
}

func (b *Bot) requestMusicStopForNonReconnectableGatewayClose(action string, guildID string, snapshot music.SessionSnapshot, closeDiagnostics voiceGatewayCloseDiagnostics) {
	if b == nil || !isVoiceGatewayCloseAction(action, closeDiagnostics) || closeDiagnostics.reconnect || !closeDiagnostics.allowsMusicStop() {
		return
	}
	if strings.TrimSpace(closeDiagnostics.guildID) == "" || strings.TrimSpace(closeDiagnostics.guildID) != strings.TrimSpace(guildID) {
		return
	}
	b.musicSessionManagerMux.Lock()
	manager := b.musicSessionManager
	b.musicSessionManagerMux.Unlock()
	if manager == nil {
		return
	}
	closeVoiceChannelID := strings.TrimSpace(closeDiagnostics.voiceChannelID)
	targetVoiceChannelID := musicSnapshotTargetVoiceChannelID(snapshot)
	if targetVoiceChannelID == "" {
		targetVoiceChannelID = manager.CurrentTargetVoiceChannelID(guildID)
	}
	if closeVoiceChannelID != "" && targetVoiceChannelID != "" && closeVoiceChannelID != targetVoiceChannelID {
		return
	}
	b.discardMusicPlaybackFailureNotifiersForGuild(guildID)
	manager.RequestStop(guildID)
}
