package bot

import "poolbot/internal/logger"

// FatalErrors reports process-fatal bot failures to the process supervisor.
// The channel is buffered and receives at most one error.
func (b *Bot) FatalErrors() <-chan error {
	if b == nil {
		return nil
	}
	return b.fatalCh
}

func (b *Bot) reportFatal(err error) {
	if b == nil || err == nil {
		return
	}
	b.fatalOnce.Do(func() {
		if b.fatalCh != nil {
			b.fatalCh <- err
		}
	})
}

// Stop shuts down background workers, voice sessions, and the Discord runtime.
// It is safe to call more than once.
func (b *Bot) Stop() {
	if b == nil {
		return
	}
	b.stopOnce.Do(b.stop)
}

func (b *Bot) stop() {
	if b.lifecycleCancel != nil {
		b.lifecycleCancel()
	}
	b.markVoiceFeatureShutdownStarted()
	if !b.stopBackgroundWork(backgroundWorkStopTimeout) {
		logger.Warn("event=%q outcome=%q timeout=%s", "background_work", "stop_wait_timed_out", backgroundWorkStopTimeout)
	}

	b.cleanupTasksMux.Lock()
	tasks := make([]*CleanupTask, 0, len(b.cleanupTasks))
	for _, task := range b.cleanupTasks {
		tasks = append(tasks, task)
	}
	b.cleanupTasks = make(map[string]*CleanupTask)
	b.cleanupTasksMux.Unlock()

	b.timerQueueRecoveriesMux.Lock()
	b.timerQueueRecoveries = make(map[string]*timerQueueRecoveryState)
	b.timerQueueRecoveriesMux.Unlock()

	b.guildTTSAccessReconcilesMux.Lock()
	b.guildTTSAccessReconciles = make(map[string]*guildTTSAccessReconcileState)
	b.guildTTSAccessReconcilesMux.Unlock()

	b.ttsAccessInterestedGuildsMux.Lock()
	b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	b.ttsAccessInterestedGuildsReady = false
	b.ttsAccessInterestedGuildsMux.Unlock()

	b.shutdownMusicSessionManager()
	b.shutdownMusicDisgoVoiceManager()
	b.shutdownTTSSessionManager()
	b.shutdownTTSDisgoVoiceManager()

	for _, task := range tasks {
		cancelObservedCleanupTask(task)
	}

	if b.sessionCloseFn != nil {
		if err := b.sessionCloseFn(); err != nil {
			logger.Error("Failed to close Discord session: %v", err)
		}
	} else if b.runtime != nil {
		if err := b.runtime.Close(); err != nil {
			logger.Error("Failed to close Discord runtime: %v", err)
		}
	}
	if b.musicRuntime != nil {
		if err := b.musicRuntime.Close(); err != nil {
			logger.Error("Failed to close music Discord runtime: %v", err)
		}
	}
	logger.Info("Bot disconnected from Discord")
}
