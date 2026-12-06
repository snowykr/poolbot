package bot

import (
	"slices"
	"sync"
	"testing"

	"poolbot/internal/models"
)

type gatewayBootstrapRecorder struct {
	mu     sync.Mutex
	stages []string
}

func (r *gatewayBootstrapRecorder) record(stage string) {
	r.mu.Lock()
	r.stages = append(r.stages, stage)
	r.mu.Unlock()
}

func (r *gatewayBootstrapRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.stages)
}

func newGatewayBootstrapTestBot(t *testing.T) (*Bot, *gatewayBootstrapRecorder) {
	t.Helper()
	b := newTestBot()
	t.Cleanup(b.Stop)
	bindTestDiscordSession(b, newSessionWithUser("bot-1"))
	recorder := &gatewayBootstrapRecorder{}
	b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		recorder.record("commands")
		return []registeredCommand{}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		recorder.record("cleanup")
		return nil, nil
	}
	b.loadPersistentTTSAccessDataFn = func() error {
		recorder.record("tts")
		return nil
	}
	b.listAllMusicChannelConfigsFn = func() ([]*models.MusicChannel, error) {
		recorder.record("music_configs")
		return nil, nil
	}
	return b, recorder
}

func TestGatewayBootstrapRunsOffTheGatewayGoroutine(t *testing.T) {
	ready := func(b *Bot) { b.handleReadyEvent("poolbot", "bot-1", 1) }
	resumed := func(b *Bot) { b.handleResumedEvent(&discordResumed{}) }
	readyBootstrap := []string{"commands", "cleanup", "tts", "music_configs"}
	resumeDiagnostics := []string{"music_configs"}
	resumedBootstrap := []string{"music_configs", "tts"}

	tests := []struct {
		name             string
		trigger          func(b *Bot)
		blockedStage     string
		duringBlock      []func(b *Bot)
		wantWhileBlocked []string
		wantStages       []string
	}{
		{
			name:             "READY returns while command registration is blocked",
			trigger:          ready,
			blockedStage:     "commands",
			wantWhileBlocked: []string{"commands"},
			wantStages:       readyBootstrap,
		},
		{
			name:             "RESUMED returns while the TTS access reload is blocked",
			trigger:          resumed,
			blockedStage:     "tts",
			wantWhileBlocked: slices.Concat(resumeDiagnostics, resumedBootstrap),
			wantStages:       slices.Concat(resumeDiagnostics, resumedBootstrap),
		},
		{
			name:             "READY events during a running bootstrap coalesce into one serialized rerun",
			trigger:          ready,
			blockedStage:     "commands",
			duringBlock:      []func(b *Bot){ready, ready},
			wantWhileBlocked: []string{"commands"},
			wantStages:       slices.Concat(readyBootstrap, readyBootstrap),
		},
		{
			name:             "RESUMED during a running READY bootstrap reloads after it",
			trigger:          ready,
			blockedStage:     "commands",
			duringBlock:      []func(b *Bot){resumed},
			wantWhileBlocked: slices.Concat([]string{"commands"}, resumeDiagnostics),
			wantStages:       slices.Concat([]string{"commands"}, resumeDiagnostics, readyBootstrap[1:], resumedBootstrap),
		},
		{
			name:             "READY supersedes a pending RESUMED reload",
			trigger:          ready,
			blockedStage:     "commands",
			duringBlock:      []func(b *Bot){resumed, ready},
			wantWhileBlocked: slices.Concat([]string{"commands"}, resumeDiagnostics),
			wantStages:       slices.Concat([]string{"commands"}, resumeDiagnostics, readyBootstrap[1:], readyBootstrap),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b, recorder := newGatewayBootstrapTestBot(t)
			blocked := make(chan struct{})
			release := make(chan struct{})
			var blockOnce, releaseOnce sync.Once
			releaseBootstrap := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseBootstrap)
			blockFirst := func() {
				blockOnce.Do(func() {
					close(blocked)
					<-release
				})
			}
			switch test.blockedStage {
			case "commands":
				b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
					recorder.record("commands")
					blockFirst()
					return []registeredCommand{}, nil
				}
			case "tts":
				b.loadPersistentTTSAccessDataFn = func() error {
					recorder.record("tts")
					blockFirst()
					return nil
				}
			}

			requireReturnsWhileWorkIsBlocked(t, test.name, func() { test.trigger(b) })
			requireSignal(t, blocked, "bootstrap to start in the background")
			for _, event := range test.duringBlock {
				requireReturnsWhileWorkIsBlocked(t, "gateway event during a running bootstrap", func() { event(b) })
			}
			if got := recorder.snapshot(); !slices.Equal(got, test.wantWhileBlocked) {
				t.Fatalf("stages while bootstrap is blocked = %v, want %v", got, test.wantWhileBlocked)
			}

			releaseBootstrap()
			waitForBackgroundWork(t, b)

			if got := recorder.snapshot(); !slices.Equal(got, test.wantStages) {
				t.Fatalf("bootstrap stages = %v, want %v", got, test.wantStages)
			}
		})
	}
}

func TestHandleReadyEventRemembersBotIdentityBeforeBootstrapFinishes(t *testing.T) {
	b, _ := newGatewayBootstrapTestBot(t)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseBootstrap := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseBootstrap)
	blocked := make(chan struct{})
	b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		close(blocked)
		<-release
		return []registeredCommand{}, nil
	}

	requireReturnsWhileWorkIsBlocked(t, "READY handler", func() { b.handleReadyEvent("poolbot", "bot-1", 1) })
	requireSignal(t, blocked, "bootstrap to start in the background")

	if got := b.readyBotUserIDSnapshot(); got != "bot-1" {
		t.Fatalf("ready bot user id before bootstrap finished = %q, want bot-1", got)
	}

	releaseBootstrap()
	waitForBackgroundWork(t, b)
}

func TestGatewayBootstrapRunsAgainAfterAPanickingBootstrap(t *testing.T) {
	b, recorder := newGatewayBootstrapTestBot(t)
	var panicOnce sync.Once
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		panicOnce.Do(func() { panic("boom") })
		recorder.record("cleanup")
		return nil, nil
	}

	b.handleReadyEvent("poolbot", "bot-1", 1)
	waitForBackgroundWork(t, b)
	b.handleReadyEvent("poolbot", "bot-1", 1)
	waitForBackgroundWork(t, b)

	want := []string{"commands", "commands", "cleanup", "tts", "music_configs"}
	if got := recorder.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("bootstrap stages after a panicking bootstrap = %v, want %v", got, want)
	}
}
