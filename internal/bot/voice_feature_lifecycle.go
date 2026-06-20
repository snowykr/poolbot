package bot

import (
	"strings"

	"poolbot/internal/logger"
)

func (b *Bot) currentTTSTargetVoiceChannelID(guildID string) string {
	if b == nil {
		return ""
	}
	if b.currentTTSTargetVoiceChannelIDFn == nil {
		b.ttsSessionManagerMux.Lock()
		manager := b.ttsSessionManager
		b.ttsSessionManagerMux.Unlock()
		if manager == nil {
			return ""
		}
		return manager.CurrentTargetVoiceChannelID(guildID)
	}

	return strings.TrimSpace(b.currentTTSTargetVoiceChannelIDFn(guildID))
}

func (b *Bot) getTTSSessionManager() *ttsSessionManager {
	if b == nil {
		return nil
	}

	b.ttsSessionManagerMux.Lock()
	defer b.ttsSessionManagerMux.Unlock()

	if b.ttsSessionManager == nil {
		if b.isVoiceFeatureShutdownStarted() {
			return nil
		}
		b.ttsSessionManager = newTTSSessionManager(b)
	}

	return b.ttsSessionManager
}

func (b *Bot) shutdownTTSSessionManager() {
	if b == nil {
		return
	}

	b.markVoiceFeatureShutdownStarted()
	b.ttsSessionManagerMux.Lock()
	manager := b.ttsSessionManager
	b.ttsSessionManagerMux.Unlock()

	if manager != nil {
		manager.Shutdown()
	}

	b.ttsSessionManagerMux.Lock()
	if b.ttsSessionManager == manager {
		b.ttsSessionManager = nil
	}
	b.ttsSessionManagerMux.Unlock()
}

func (b *Bot) shutdownMusicSessionManager() {
	if b == nil {
		return
	}

	b.markVoiceFeatureShutdownStarted()
	b.discardAllMusicPlaybackFailureNotifiers()
	b.musicSessionManagerMux.Lock()
	manager := b.musicSessionManager
	b.musicSessionManagerMux.Unlock()

	if manager != nil {
		manager.Shutdown()
	}

	b.musicSessionManagerMux.Lock()
	if b.musicSessionManager == manager {
		b.musicSessionManager = nil
	}
	b.musicSessionManagerMux.Unlock()
}

func (b *Bot) markVoiceFeatureShutdownStarted() {
	if b == nil {
		return
	}
	b.voiceFeatureShutdownMux.Lock()
	b.voiceFeaturesStopping = true
	b.voiceFeatureShutdownMux.Unlock()
}

func (b *Bot) isVoiceFeatureShutdownStarted() bool {
	if b == nil {
		return true
	}
	b.voiceFeatureShutdownMux.RLock()
	defer b.voiceFeatureShutdownMux.RUnlock()
	return b.voiceFeaturesStopping
}

func (b *Bot) cancelSelfModeTTSIfDeselected(guildID, previousSelectedBotUserID, nextSelectedBotUserID string, previousLookupFailed bool) {
	selfUserID := b.ownedBotUserID()
	if selfUserID == "" {
		return
	}
	if nextSelectedBotUserID == selfUserID {
		return
	}
	if previousSelectedBotUserID != selfUserID && !previousLookupFailed {
		return
	}

	manager := b.getTTSSessionManager()
	if manager == nil {
		return
	}
	manager.CancelGuild(guildID)
	logger.Info("Cancelled in-memory TTS session for guild %s after deselecting PoolBot self mode", guildID)
}
