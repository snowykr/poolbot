package bot

import (
	"fmt"
	"strings"
)

func (m *ttsSessionManager) Enqueue(job *ttsIngressJob) error {
	if m == nil {
		return fmt.Errorf("TTS session manager is unavailable")
	}
	job = cloneTTSIngressJob(job)
	if job == nil {
		return fmt.Errorf("TTS ingress job is nil")
	}
	if strings.TrimSpace(job.GuildID) == "" {
		return fmt.Errorf("TTS ingress job guild ID is required")
	}
	if err := m.jobMatchesLiveSelfMode(job); err != nil {
		return errTTSJobStale
	}

	jobVoiceChannelID := strings.TrimSpace(job.TargetVoiceChannelID)
	if m.bot != nil {
		unlock := m.bot.lockVoiceFeatureAdmission()
		defer unlock()
		lockedMusicVoiceChannelID := m.bot.currentMusicTargetVoiceChannelID(job.GuildID)
		if lockedMusicVoiceChannelID != "" && lockedMusicVoiceChannelID != jobVoiceChannelID {
			return errTTSVoiceChannelConflict
		}
	}

	m.mux.Lock()
	session := m.ensureSessionLocked(job.GuildID)
	if session.clearing {
		m.mux.Unlock()
		return errTTSJobStale
	}
	if session.targetVoiceChannelID == "" {
		session.targetVoiceChannelID = jobVoiceChannelID
	} else if session.targetVoiceChannelID != jobVoiceChannelID {
		m.mux.Unlock()
		return errTTSVoiceChannelConflict
	}
	if len(session.queue) >= m.queueCapacity {
		logTTSEvent(ttsLogLevelWarn, ttsLogEventAdmission, ttsLogOutcomeDrop, ttsLogReasonQueueFull, ttsPlaybackLogFields(job, map[string]string{"queue_capacity": fmt.Sprintf("%d", m.queueCapacity), "queue_depth": fmt.Sprintf("%d", len(session.queue))}))
		m.mux.Unlock()
		return errTTSQueueFull
	}
	shouldPrewarm := session.currentJob != nil || len(session.queue) > 0
	session.queue = append(session.queue, job)
	session.configGeneration = job.ConfigGeneration
	wakeCh := session.wakeCh
	shouldPrimeLookahead := session.currentJob != nil && session.state == ttsSessionStatePlaying
	m.mux.Unlock()

	select {
	case wakeCh <- struct{}{}:
	default:
	}
	if shouldPrewarm {
		m.prewarmSynthReadiness(job)
	}
	if shouldPrimeLookahead {
		m.startBufferedLookahead(job.GuildID, nil)
	}

	return nil
}
