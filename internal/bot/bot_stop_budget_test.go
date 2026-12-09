package bot

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	disgogateway "github.com/disgoorg/disgo/gateway"
	"poolbot/internal/disgovoice"
	"poolbot/internal/models"
)

const stopBudgetTestLimit = 8 * time.Second

type blockingVoiceManager struct {
	mu            sync.Mutex
	closeStarted  time.Time
	closeDeadline time.Time
}

func (m *blockingVoiceManager) HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate)   {}
func (m *blockingVoiceManager) HandleVoiceServerUpdate(disgogateway.EventVoiceServerUpdate) {}
func (m *blockingVoiceManager) Join(context.Context, string, string, disgovoice.JoinConfig) (disgovoice.Connection, error) {
	return nil, errors.New("join is not part of this test")
}

func (m *blockingVoiceManager) Close(ctx context.Context) {
	m.mu.Lock()
	m.closeStarted = time.Now()
	m.closeDeadline, _ = ctx.Deadline()
	m.mu.Unlock()
	<-ctx.Done()
}

func (m *blockingVoiceManager) snapshot() (started, deadline time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closeStarted, m.closeDeadline
}

func TestStopStaysWithinItsBudgetWhenTeardownBlocks(t *testing.T) {
	tests := []struct {
		name              string
		blockSessionClose bool
	}{
		{name: "background work and both voice managers block"},
		{name: "the Discord session close blocks as well", blockSessionClose: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				release := make(chan struct{})
				defer close(release)
				musicVoice := &blockingVoiceManager{}
				ttsVoice := &blockingVoiceManager{}
				b.musicDisgoVoiceManager = musicVoice
				b.ttsDisgoVoiceManager = ttsVoice
				if test.blockSessionClose {
					b.sessionCloseFn = func() error {
						<-release
						return nil
					}
				}
				if !b.goBackground("blocked_work", func() { <-release }) {
					t.Fatal("expected background work to start before shutdown")
				}

				started := time.Now()
				b.Stop()
				elapsed := time.Since(started)

				if elapsed > stopBudgetTestLimit {
					t.Fatalf("Stop took %s, want at most %s", elapsed, stopBudgetTestLimit)
				}
				musicStarted, musicDeadline := musicVoice.snapshot()
				ttsStarted, ttsDeadline := ttsVoice.snapshot()
				if musicStarted.IsZero() || ttsStarted.IsZero() {
					t.Fatalf("voice manager closes started at music=%v tts=%v, want both closed", musicStarted, ttsStarted)
				}
				if !musicStarted.Equal(ttsStarted) {
					t.Fatalf("voice manager closes started %s apart, want them to run in parallel", ttsStarted.Sub(musicStarted).Abs())
				}
				latest := started.Add(stopBudgetTestLimit)
				if musicDeadline.After(latest) || ttsDeadline.After(latest) {
					t.Fatalf("voice manager close deadlines music=+%s tts=+%s, want both within %s of Stop starting", musicDeadline.Sub(started), ttsDeadline.Sub(started), stopBudgetTestLimit)
				}
			})
		})
	}
}

func TestStopDuringPersistentDataLoadRestoresNothingAfterwards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, recorder := newGatewayBootstrapTestBot(t)
		lastActivity := time.Now().Add(-time.Hour)
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			recorder.record("cleanup")
			return []*models.Channel{
				{GuildID: "guild-1", ChannelID: "inactive-1", Enabled: true, Option: CleanupModeInactive, Interval: 3600, LastActivity: &lastActivity},
				{GuildID: "guild-1", ChannelID: "timer-1", Enabled: true, Option: CleanupModeTimer, Interval: 3600},
			}, nil
		}
		lookupStarted := make(chan struct{})
		releaseLookup := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseLookup) }) }
		defer release()
		b.getCachedChannelFn = func(string) (*discordChannel, error) { return nil, errors.New("not cached") }
		b.getChannelFn = func(string) (*discordChannel, error) {
			close(lookupStarted)
			<-releaseLookup
			return nil, errors.New("temporary lookup failure")
		}
		b.launchInactiveStartupRestoreFn = func(_, channelID string, _ int, _ *time.Time) {
			recorder.record("restore:" + channelID)
		}
		b.launchTimerStartupRestoreFn = func(_, channelID string, _ time.Duration) {
			recorder.record("restore:" + channelID)
		}

		b.handleReadyEvent("poolbot", "bot-1", 1)
		<-lookupStarted

		started := time.Now()
		b.Stop()
		if elapsed := time.Since(started); elapsed > stopBudgetTestLimit {
			t.Fatalf("Stop took %s with a bootstrap blocked mid-load, want at most %s", elapsed, stopBudgetTestLimit)
		}
		stagesAtStop := recorder.snapshot()

		release()
		synctest.Wait()

		if got := recorder.snapshot(); !slices.Equal(got, stagesAtStop) {
			t.Fatalf("bootstrap stages after Stop = %v, want nothing beyond %v", got, stagesAtStop)
		}
		if want := []string{"commands", "cleanup"}; !slices.Equal(stagesAtStop, want) {
			t.Fatalf("bootstrap stages when Stop returned = %v, want %v", stagesAtStop, want)
		}
	})
}
