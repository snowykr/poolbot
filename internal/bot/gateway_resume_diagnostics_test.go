package bot

import (
	"sync"
	"testing"

	"poolbot/internal/models"
)

func TestResumedHandlerReturnsWhileResumeDiagnosticsQueryIsBlocked(t *testing.T) {
	b, _ := newGatewayBootstrapTestBot(t)
	blocked := make(chan struct{})
	release := make(chan struct{})
	var blockOnce, releaseOnce sync.Once
	releaseQuery := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseQuery)
	b.listAllMusicChannelConfigsFn = func() ([]*models.MusicChannel, error) {
		blockOnce.Do(func() {
			close(blocked)
			<-release
		})
		return nil, nil
	}

	requireReturnsWhileWorkIsBlocked(t, "RESUMED handler", func() { b.handleResumedEvent(&discordResumed{}) })
	requireSignal(t, blocked, "resume diagnostics query to start in the background")

	releaseQuery()
	waitForBackgroundWork(t, b)
}
