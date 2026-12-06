package bot

import (
	"context"
	"fmt"
	"testing"
	"time"

	"poolbot/internal/tts"
)

func TestTTSSessionFailedJobsDoNotRestartIdleTimeout(t *testing.T) {
	b := newTTSSessionLifecycleTestBot()
	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	jobFailed := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(_ context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		jobFailed <- struct{}{}
		return fmt.Errorf("%w: author=%s", errTTSPlaybackAuthorLeft, job.AuthorID)
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	idleWaitAfterFailedJob := func(messageID string) time.Duration {
		t.Helper()
		if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: messageID, AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: 1, NormalizedText: "안녕하세요"}); err != nil {
			t.Fatalf("enqueue %s returned error: %v", messageID, err)
		}
		select {
		case <-jobFailed:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for %s to fail", messageID)
		}
		awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateConnected)
		manager.mux.Lock()
		defer manager.mux.Unlock()
		return manager.nextIdleWaitLocked(manager.sessions["guild-1"])
	}

	firstWait := idleWaitAfterFailedJob("job-fails-1")
	if firstWait >= manager.idleTimeout {
		t.Fatalf("expected the idle timeout to count from the voice connection, got a full %s wait", manager.idleTimeout)
	}
	if secondWait := idleWaitAfterFailedJob("job-fails-2"); secondWait >= firstWait {
		t.Fatalf("expected a later failed job not to extend the idle wait, got %s after %s", secondWait, firstWait)
	}
}
