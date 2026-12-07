package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgorest "github.com/disgoorg/disgo/rest"
	"poolbot/internal/config"
)

func TestNewUsesDisgoBackendWithRequiredGatewayIntents(t *testing.T) {
	previousNewDisgoClientFn := newDisgoClientFn
	defer func() { newDisgoClientFn = previousNewDisgoClientFn }()

	newDisgoClientFn = func(token string, discordLogLevel string, observer voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
		if token != "token" {
			t.Fatalf("expected raw discord token to be passed to disgo, got %q", token)
		}
		if discordLogLevel != "warning" {
			t.Fatalf("expected discord log level to be passed to disgo, got %q", discordLogLevel)
		}
		if observer == nil {
			t.Fatal("expected primary Discord gateway close diagnostics observer")
		}
		return &disgobot.Client{
			Rest: disgorest.New(disgorest.NewClient("Bot test-token")),
			Caches: disgocache.New(disgocache.WithCaches(
				disgocache.FlagGuilds,
				disgocache.FlagMembers,
				disgocache.FlagChannels,
				disgocache.FlagRoles,
				disgocache.FlagVoiceStates,
			)),
		}, nil
	}

	b, err := New(&config.Config{DiscordToken: "token", Timezone: "UTC", DiscordLogLevel: "warning"}, nil)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if _, ok := b.runtime.(*disgoRuntime); !ok {
		t.Fatalf("expected disgo runtime backend, got %T", b.runtime)
	}
	if b.stateCache == nil {
		t.Fatal("expected state cache to be wired from discord backend")
	}
	if b.commandRegistrar == nil {
		t.Fatal("expected command registrar to be wired from discord backend")
	}
	intents := poolbotDisgoGatewayIntents()
	if !intents.Has(disgogateway.IntentGuildMessages) {
		t.Fatalf("expected guild message intent to be enabled, got intents=%d", intents)
	}
	if !intents.Has(disgogateway.IntentGuildVoiceStates) {
		t.Fatalf("expected guild voice state intent to be enabled, got intents=%d", intents)
	}
	if !intents.Has(disgogateway.IntentMessageContent) {
		t.Fatalf("expected message content intent to be enabled, got intents=%d", intents)
	}
	if intents.Has(disgogateway.IntentGuildMembers) {
		t.Fatalf("expected guild members intent to remain disabled, got intents=%d", intents)
	}
}

func TestMusicDisgoGatewayIntentsAvoidMessageContent(t *testing.T) {
	intents := musicDisgoGatewayIntents()
	if !intents.Has(disgogateway.IntentGuilds) {
		t.Fatalf("expected music bot guild intent to be enabled, got intents=%d", intents)
	}
	if !intents.Has(disgogateway.IntentGuildVoiceStates) {
		t.Fatalf("expected music bot voice-state intent to be enabled, got intents=%d", intents)
	}
	if intents.Has(disgogateway.IntentGuildMessages) {
		t.Fatalf("expected music bot guild-message intent to remain disabled, got intents=%d", intents)
	}
	if intents.Has(disgogateway.IntentMessageContent) {
		t.Fatalf("expected music bot message-content intent to remain disabled, got intents=%d", intents)
	}
}

func TestNewCreatesSeparateMusicRuntimeWhenMusicTokenConfigured(t *testing.T) {
	previousNewDisgoClientFn := newDisgoClientFn
	previousNewMusicDisgoClientFn := newMusicDisgoClientFn
	defer func() {
		newDisgoClientFn = previousNewDisgoClientFn
		newMusicDisgoClientFn = previousNewMusicDisgoClientFn
	}()

	var primaryTokens []string
	newDisgoClientFn = func(token string, _ string, observer voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
		if observer == nil {
			t.Fatal("expected primary Discord gateway close diagnostics observer")
		}
		primaryTokens = append(primaryTokens, token)
		return &disgobot.Client{
			Rest:   disgorest.New(disgorest.NewClient("Bot test-token")),
			Caches: disgocache.New(),
		}, nil
	}
	var musicTokens []string
	newMusicDisgoClientFn = func(token string, _ string, observer voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
		if observer == nil {
			t.Fatal("expected music Discord gateway close diagnostics observer")
		}
		musicTokens = append(musicTokens, token)
		return &disgobot.Client{
			Rest:   disgorest.New(disgorest.NewClient("Bot test-token")),
			Caches: disgocache.New(),
		}, nil
	}

	b, err := New(&config.Config{DiscordToken: "primary-token", MusicDiscordToken: "music-token", Timezone: "UTC"}, nil)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if len(primaryTokens) != 1 || primaryTokens[0] != "primary-token" {
		t.Fatalf("expected primary token to create primary client, got %v", primaryTokens)
	}
	if len(musicTokens) != 1 || musicTokens[0] != "music-token" {
		t.Fatalf("expected music token to create music client, got %v", musicTokens)
	}
	if b.musicRuntime == nil {
		t.Fatal("expected separate music runtime to be configured")
	}
}

func TestNewRejectsMusicTokenMatchingPrimaryToken(t *testing.T) {
	_, err := newMusicDisgoClientIfConfigured("same-token", "same-token", "info", nil)
	if err == nil {
		t.Fatal("expected matching music token to be rejected")
	}
	if !strings.Contains(err.Error(), "MUSIC_DISCORD_TOKEN") {
		t.Fatalf("unexpected error: %v", err)
	}
}

type recordingDiscordRuntime struct {
	openErr    error
	openFn     func(context.Context) error
	closeFn    func(context.Context) error
	openCalls  atomic.Int32
	closeCalls atomic.Int32
}

func (r *recordingDiscordRuntime) SupportsGuildMemberHydration() bool { return false }
func (r *recordingDiscordRuntime) Open(ctx context.Context) error {
	r.openCalls.Add(1)
	if r.openFn != nil {
		return r.openFn(ctx)
	}
	return r.openErr
}
func (r *recordingDiscordRuntime) Close(ctx context.Context) error {
	r.closeCalls.Add(1)
	if r.closeFn != nil {
		return r.closeFn(ctx)
	}
	return nil
}
func (r *recordingDiscordRuntime) Channel(string) (*discordChannel, error) { return nil, nil }
func (r *recordingDiscordRuntime) Guild(string) (*discordGuild, error)     { return nil, nil }
func (r *recordingDiscordRuntime) GuildRoles(string) ([]*discordRole, error) {
	return nil, nil
}
func (r *recordingDiscordRuntime) GuildMember(string, string) (*discordMember, error) {
	return nil, nil
}
func (r *recordingDiscordRuntime) GuildMemberRoleAdd(string, string, string) error {
	return nil
}
func (r *recordingDiscordRuntime) GuildMemberRoleRemove(string, string, string) error {
	return nil
}
func (r *recordingDiscordRuntime) ChannelMessages(string, int, string, string, string) ([]*discordMessage, error) {
	return nil, nil
}
func (r *recordingDiscordRuntime) ChannelMessage(string, string) (*discordMessage, error) {
	return nil, nil
}
func (r *recordingDiscordRuntime) CreateChannelMessage(string, discordMessageSpec) (*discordMessage, error) {
	return nil, nil
}
func (r *recordingDiscordRuntime) EditChannelMessage(string, string, discordMessageSpec) (*discordMessage, error) {
	return nil, nil
}
func (r *recordingDiscordRuntime) ClassifyMessageRESTError(err error) discordMessageRESTErrorKind {
	return classifyDiscordMessageRESTError(err)
}
func (r *recordingDiscordRuntime) ChannelMessageDelete(string, string) error {
	return nil
}
func (r *recordingDiscordRuntime) ChannelMessagesBulkDelete(string, []string) error {
	return nil
}

func TestStopClosesBothRuntimesAfterMusicRuntimeOpenFails(t *testing.T) {
	primaryRuntime := &recordingDiscordRuntime{}
	musicRuntime := &recordingDiscordRuntime{openErr: fmt.Errorf("music gateway failed")}
	b := &Bot{runtime: primaryRuntime, musicRuntime: musicRuntime}

	err := b.Start(t.Context())
	b.Stop()
	b.Stop()
	if err == nil {
		t.Fatal("expected music runtime open failure")
	}
	if !strings.Contains(err.Error(), "failed to open music Discord session") {
		t.Fatalf("unexpected start error: %v", err)
	}
	if primaryRuntime.openCalls.Load() != 1 {
		t.Fatalf("expected primary runtime to open once, got %d", primaryRuntime.openCalls.Load())
	}
	if musicRuntime.openCalls.Load() != 1 {
		t.Fatalf("expected music runtime to open once, got %d", musicRuntime.openCalls.Load())
	}
	if primaryRuntime.closeCalls.Load() != 1 || musicRuntime.closeCalls.Load() != 1 {
		t.Fatalf("close calls after partial startup = %d/%d, want one each", primaryRuntime.closeCalls.Load(), musicRuntime.closeCalls.Load())
	}
}

func TestStartContextAcrossDiscordRuntimes(t *testing.T) {
	for _, phase := range []string{"primary", "music", "started"} {
		t.Run(phase, func(t *testing.T) {
			b := newTestBot()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			open := func(name string) func(context.Context) error {
				return func(received context.Context) error {
					if received != ctx {
						t.Errorf("%s did not receive the startup context", name)
					}
					if name == phase {
						cancel()
						select {
						case <-b.lifecycleCtx.Done():
						case <-time.After(2 * time.Second):
							t.Error("lifecycle must cancel before the gateway open returns")
						}
						b.handleReadyEvent("late", "1234", 1)
						b.handleMusicReadyEvent("late-music", "5678", 1)
						if b.readyBotUserIDSnapshot() != "" || b.readyMusicBotUserIDSnapshot() != "" {
							t.Error("late READY changed bot identity after startup cancellation")
						}
						return received.Err()
					}
					return nil
				}
			}
			primary := &recordingDiscordRuntime{openFn: open("primary")}
			music := &recordingDiscordRuntime{openFn: open("music")}
			b.runtime, b.musicRuntime = primary, music
			t.Cleanup(b.Stop)
			err := b.Start(ctx)
			cancel()
			if phase == "started" {
				if err != nil || b.lifecycleCtx.Err() != nil {
					t.Fatalf("successful startup cancellation reached runtime: startup=%v lifecycle=%v", err, b.lifecycleCtx.Err())
				}
			} else if !stdErrors.Is(err, context.Canceled) || b.lifecycleCtx.Err() == nil {
				t.Fatalf("interrupted startup did not cancel work: startup=%v lifecycle=%v", err, b.lifecycleCtx.Err())
			}
			var wantMusicOpens int32 = 1
			if phase == "primary" {
				wantMusicOpens = 0
			}
			if got := music.openCalls.Load(); got != wantMusicOpens {
				t.Fatalf("music open count = %d, want %d in phase %s", got, wantMusicOpens, phase)
			}
		})
	}
}

func TestReadyRejectsCanceledStartupBeforeLifecycleCancellation(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	startup, cancel := context.WithCancel(t.Context())
	b.startupCtx = startup
	cancel()
	b.handleReadyEvent("late", "1234", 1)
	b.handleMusicReadyEvent("late-music", "5678", 1)
	if b.lifecycleCtx.Err() != nil || b.readyBotUserIDSnapshot() != "" || b.readyMusicBotUserIDSnapshot() != "" {
		t.Fatal("READY must use the active startup context before lifecycle cancellation propagates")
	}
}

func TestStopStartsBothRuntimeClosesBeforeSharedDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		entered := make(chan time.Time, 2)
		finished := make(chan error, 2)
		closeFn := func(ctx context.Context) error {
			deadline, _ := ctx.Deadline()
			entered <- deadline
			<-ctx.Done()
			finished <- ctx.Err()
			return nil
		}
		b.runtime = &recordingDiscordRuntime{closeFn: closeFn}
		b.musicRuntime = &recordingDiscordRuntime{closeFn: closeFn}
		start := time.Now()
		done := make(chan struct{})
		go func() { b.Stop(); close(done) }()
		synctest.Wait()
		if time.Since(start) != 0 || len(entered) != 2 {
			t.Fatalf("runtime closes entered=%d at %v, want both before timeout", len(entered), time.Since(start))
		}
		for range 2 {
			if got := <-entered; !got.Equal(start.Add(stopBudget)) {
				t.Fatalf("close deadline = %v, want shared Stop deadline", got)
			}
		}
		<-done
		synctest.Wait()
		for range 2 {
			if got := <-finished; !stdErrors.Is(got, context.DeadlineExceeded) {
				t.Fatalf("close cancellation = %v, want deadline exceeded", got)
			}
		}
	})
}
