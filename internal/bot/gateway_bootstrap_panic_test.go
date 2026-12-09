package bot

import (
	"slices"
	"sync"
	"testing"

	"poolbot/internal/models"
)

func TestPendingGatewayBootstrapSurvivesAPanickingBootstrap(t *testing.T) {
	ready := func(b *Bot) { b.handleReadyEvent("poolbot", "bot-1", 1) }
	resumed := func(b *Bot) { b.handleResumedEvent(&discordResumed{}) }

	tests := []struct {
		name       string
		pending    func(b *Bot)
		wantStages []string
	}{
		{
			name:       "pending READY",
			pending:    ready,
			wantStages: []string{"commands", "commands", "cleanup", "tts", "music_configs"},
		},
		{
			name:       "pending RESUMED",
			pending:    resumed,
			wantStages: []string{"commands", "music_configs", "music_configs", "tts"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b, recorder := newGatewayBootstrapTestBot(t)
			blocked := make(chan struct{})
			release := make(chan struct{})
			var blockOnce, releaseOnce, panicOnce sync.Once
			releaseBootstrap := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseBootstrap)
			b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
				recorder.record("commands")
				blockOnce.Do(func() {
					close(blocked)
					<-release
				})
				return []registeredCommand{}, nil
			}
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				panicOnce.Do(func() { panic("boom") })
				recorder.record("cleanup")
				return nil, nil
			}

			requireReturnsWhileWorkIsBlocked(t, "READY handler", func() { ready(b) })
			requireSignal(t, blocked, "bootstrap to start in the background")
			requireReturnsWhileWorkIsBlocked(t, "gateway event during a running bootstrap", func() { test.pending(b) })

			releaseBootstrap()
			waitForBackgroundWork(t, b)

			if got := recorder.snapshot(); !slices.Equal(got, test.wantStages) {
				t.Fatalf("bootstrap stages after a panicking bootstrap = %v, want %v", got, test.wantStages)
			}
		})
	}
}
