package bot

import (
	"context"
	"encoding/json"
	stdErrors "errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/disgoorg/disgo"
	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgorest "github.com/disgoorg/disgo/rest"
	"poolbot/internal/config"
	botlogger "poolbot/internal/logger"
	"poolbot/internal/models"
)

func terminalChannelLookupError(statusCode int, code int, message string) error {
	return &discordRESTError{
		Response: &http.Response{StatusCode: statusCode},
		Message:  &discordAPIErrorMessage{Code: code, Message: message},
	}
}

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
	b := &Bot{
		runtime:                 primaryRuntime,
		musicRuntime:            musicRuntime,
		inactiveActivity:        newInactiveActivityFence(1, 1),
		getAllEnabledChannelsFn: func() ([]*models.Channel, error) { return nil, nil },
	}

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
			b.inactiveActivity = newInactiveActivityFence(1, 1)
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) { return nil, nil }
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

func TestStartCleanupInventoryFailureDoesNotOpenDiscord(t *testing.T) {
	readErr := stdErrors.New("inventory unavailable")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"read error", readErr},
		{"canceled read", context.Canceled},
		{"deadline during read", context.DeadlineExceeded},
	} {
		for _, useHook := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/session hook=%t", tc.name, useHook), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := newTestBot()
					defer b.Stop()
					b.inactiveActivity = newInactiveActivityFence(1, 1)
					primary, music := &recordingDiscordRuntime{}, &recordingDiscordRuntime{}
					b.runtime, b.musicRuntime = primary, music
					hookCalls := 0
					if useHook {
						b.sessionOpenFn = func(context.Context) error { hookCalls++; return nil }
					}

					var ctx context.Context
					var cancel context.CancelFunc
					if tc.want == context.DeadlineExceeded {
						ctx, cancel = context.WithTimeout(t.Context(), time.Second)
					} else {
						ctx, cancel = context.WithCancel(t.Context())
					}
					defer cancel()
					readStarted := make(chan struct{})
					reads := 0
					b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
						reads++
						if reads == 1 {
							close(readStarted)
						}
						rows := []*models.Channel{{GuildID: "g", ChannelID: "timer", Enabled: true, Option: CleanupModeTimer, Interval: 600}}
						if tc.want == readErr {
							return rows, readErr
						}
						<-ctx.Done()
						// Even a successful late result cannot open either gateway.
						return rows, nil
					}

					started := make(chan error, 1)
					go func() { started <- b.Start(ctx) }()
					synctest.Wait()
					select {
					case <-readStarted:
					default:
						t.Fatal("startup never read the inventory")
					}
					if tc.want == context.Canceled {
						cancel()
					}
					err := <-started
					if !stdErrors.Is(err, tc.want) || !strings.Contains(err.Error(), "failed to seed cleanup policy inventory") {
						t.Fatalf("Start error = %v, want wrapped inventory failure %v", err, tc.want)
					}
					if reads != 1 || hookCalls != 0 || primary.openCalls.Load() != 0 || music.openCalls.Load() != 0 {
						t.Fatalf("inventory attempts=%d; gateway opens hook/primary/music=%d/%d/%d", reads, hookCalls, primary.openCalls.Load(), music.openCalls.Load())
					}
					if s := b.inactiveActivity.snapshot("timer"); s.cell != nil || s.ready || b.lifecycleCtx.Err() == nil {
						t.Fatalf("failed startup installed a policy or kept lifecycle alive: %+v", s)
					}
				})
			})
		}
	}
}

func TestStartRejectsConflictingCleanupInventoryBeforeOpeningDiscord(t *testing.T) {
	b := newTestBot()
	t.Cleanup(b.Stop)
	b.inactiveActivity = newInactiveActivityFence(1, 1)
	primary, music := &recordingDiscordRuntime{}, &recordingDiscordRuntime{}
	b.runtime, b.musicRuntime = primary, music
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "first", ChannelID: "shared", Enabled: true, Option: CleanupModeInactive, Interval: 600},
			{GuildID: "second", ChannelID: "shared", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		}, nil
	}
	err := b.Start(t.Context())
	if err == nil || !strings.Contains(err.Error(), `could not register cleanup policy for guild "second" channel "shared"`) {
		t.Fatalf("Start error = %v, want conflicting cleanup identity", err)
	}
	if primary.openCalls.Load() != 0 || music.openCalls.Load() != 0 {
		t.Fatal("a Discord gateway opened with conflicting cleanup identities")
	}
	fence := b.inactiveActivity
	fence.mu.Lock()
	seeded, ready := fence.startupInventorySeeded, fence.ready
	fence.mu.Unlock()
	if seeded || ready || b.lifecycleCtx.Err() == nil {
		t.Fatalf("failed inventory left startup active: seeded=%t ready=%t lifecycle=%v", seeded, ready, b.lifecycleCtx.Err())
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

func TestShouldSuppressDiscordLogSuppressesLowValueInfoNoise(t *testing.T) {
	tests := []struct {
		name     string
		level    int
		message  string
		expected bool
	}{
		{name: "suppress called info", level: discordLogInformational, message: "called", expected: true},
		{name: "suppress done info", level: discordLogInformational, message: "done", expected: true},
		{name: "suppress exiting info", level: discordLogInformational, message: "exiting", expected: true},
		{name: "suppress voice channel start time update warning", level: discordLogWarning, message: "unknown event: Op: 0, Seq: 14, Type: VOICE_CHANNEL_START_TIME_UPDATE, Data: {\"voice_start_time\":null}", expected: true},
		{name: "suppress voice channel status update warning", level: discordLogWarning, message: "unknown event: Op: 0, Seq: 15, Type: VOICE_CHANNEL_STATUS_UPDATE, Data: {\"status\":null}", expected: true},
		{name: "keep other unknown event warnings", level: discordLogWarning, message: "unknown event: Op: 0, Seq: 16, Type: SOME_FUTURE_EVENT, Data: {}", expected: false},
		{name: "keep informative voice log", level: discordLogInformational, message: "connecting to voice endpoint wss://example.discord.media", expected: false},
		{name: "keep debug logs untouched", level: discordLogDebug, message: "called", expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldSuppressDiscordGatewayLog(tt.level, tt.message); got != tt.expected {
				t.Fatalf("shouldSuppressDiscordGatewayLog(%d, %q) = %t, want %t", tt.level, tt.message, got, tt.expected)
			}
		})
	}
}

func TestDisgoLoggerRespectsConfiguredLevel(t *testing.T) {
	tests := []struct {
		name         string
		configured   string
		enabledLevel slog.Level
		expected     bool
	}{
		{name: "debug enables debug", configured: "debug", enabledLevel: slog.LevelDebug, expected: true},
		{name: "trace aliases debug", configured: "trace", enabledLevel: slog.LevelDebug, expected: true},
		{name: "info suppresses debug", configured: "info", enabledLevel: slog.LevelDebug, expected: false},
		{name: "warning suppresses info", configured: "warning", enabledLevel: slog.LevelInfo, expected: false},
		{name: "warning enables warning", configured: "warning", enabledLevel: slog.LevelWarn, expected: true},
		{name: "error suppresses warning", configured: "error", enabledLevel: slog.LevelWarn, expected: false},
		{name: "invalid falls back to info", configured: "verbose", enabledLevel: slog.LevelInfo, expected: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := newDisgoLogger(tt.configured)
			if got := logger.Enabled(context.Background(), tt.enabledLevel); got != tt.expected {
				t.Fatalf("logger.Enabled(%s, %s) = %t, want %t", tt.configured, tt.enabledLevel, got, tt.expected)
			}
		})
	}
}

func TestProductionDisgoClientOptionsInstallConfiguredLogger(t *testing.T) {
	client, err := disgo.New("MQ.cHJvb2Y.c2ln", productionDisgoClientOptions("debug")...)
	if err != nil {
		t.Fatalf("disgo.New returned error: %v", err)
	}
	t.Cleanup(func() { client.Close(context.Background()) })

	if client.Logger == nil {
		t.Fatal("expected production disgo options to install a logger")
	}
	if !client.Logger.Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("expected production disgo logger to honor DISCORD_LOG_LEVEL=debug")
	}
}

func TestProductionDisgoClientOptionsObserverSeesGatewayCloseReceived(t *testing.T) {
	observed := false
	client, err := disgo.New("MQ.cHJvb2Y.c2ln", productionDisgoClientOptionsWithObserver("error", func(reconnect bool, err error) {
		observed = true
		if !reconnect {
			t.Fatal("expected reconnect=true")
		}
		if err == nil {
			t.Fatal("expected bounded gateway close error")
		}
	})...)
	if err != nil {
		t.Fatalf("disgo.New returned error: %v", err)
	}
	t.Cleanup(func() { client.Close(context.Background()) })

	client.Logger.Warn("gateway close received", slog.Bool("reconnect", true), slog.String("error", "server crashed"))

	if !observed {
		t.Fatal("expected production disgo logger observer to see gateway close received")
	}
}

func TestDisgoLoggerBypassesGlobalLogLevel(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}
	botlogger.Init("warn")
	defer func() { _ = botlogger.Close() }()

	logger := newDisgoLogger("debug")
	logger.Debug("gateway detail")

	logData, err := os.ReadFile(filepath.Join(tmpDir, "logs", "poolbot.log"))
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	if !strings.Contains(string(logData), "disgo[debug] gateway detail") {
		t.Fatalf("expected disgo debug log to bypass global warn level, got %q", string(logData))
	}
}

func TestDisgoLogHandlerKeepsExistingAttrsOutOfLaterGroups(t *testing.T) {
	base := poolbotDisgoLogHandler{minLevel: slog.LevelDebug}
	withName := base.WithAttrs([]slog.Attr{slog.String("name", "bot")})
	grouped := withName.WithGroup("gateway")
	record := slog.NewRecord(time.Time{}, slog.LevelInfo, "connected", 0)
	record.AddAttrs(slog.String("shard", "0"))

	fields := grouped.(poolbotDisgoLogHandler).formatAttrs(record, "connected")
	if fields != "name=<redacted> gateway.shard=0" {
		t.Fatalf("formatted fields = %q, want %q", fields, "name=<redacted> gateway.shard=0")
	}
}

func TestDisgoLoggerRedactsStructuredAttrSecrets(t *testing.T) {
	handler := poolbotDisgoLogHandler{minLevel: slog.LevelDebug}
	disgoLog := slog.New(handler).With(
		slog.String("proxy", "http://token@proxy.local:8080"),
		slog.Group("nested", slog.String("path", "/tmp/poolbot/SECRET.sock")),
	)

	logs := captureBotLogsAtLevel(t, "info", func() {
		disgoLog.Warn("dependency detail", slog.String("url", "https://stream.example/videoplayback?token=SECRET"), slog.String("title", "private song title"), slog.String("query", "private search query"))
	})

	for _, leaked := range []string{"token@proxy.local", "/tmp/poolbot/SECRET.sock", "token=SECRET", "stream.example/videoplayback", "private song title", "private search query"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected disgo dependency attrs to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{"proxy=<redacted>", "nested=<redacted>", "url=<redacted>", "title=<redacted>", "query=<redacted>"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected disgo dependency attrs to contain %q, got logs:\n%s", want, logs)
		}
	}
}

func TestDisgoLoggerRedactsMessageSecrets(t *testing.T) {
	disgoLog := slog.New(poolbotDisgoLogHandler{minLevel: slog.LevelDebug})

	logs := captureBotLogsAtLevel(t, "info", func() {
		disgoLog.Warn("dependency failed https://stream.example/videoplayback?token=SECRET path=/tmp/poolbot/SECRET.sock")
	})

	for _, leaked := range []string{"token=SECRET", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected disgo dependency message to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{"disgo[warn] dependency failed http://<redacted_url> path=<path>"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected disgo dependency message to contain %q, got logs:\n%s", want, logs)
		}
	}
}

func TestDisgoLoggerPreservesSafeNonCloseDependencyMessageDetail(t *testing.T) {
	disgoLog := slog.New(poolbotDisgoLogHandler{minLevel: slog.LevelDebug})

	logs := captureBotLogsAtLevel(t, "info", func() {
		disgoLog.Warn("gateway heartbeat delayed: seq=44 latency=250ms")
	})

	for _, want := range []string{"disgo[warn] gateway heartbeat delayed: seq=44 latency=250ms"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected disgo dependency message to contain %q, got logs:\n%s", want, logs)
		}
	}
}

func TestBotExposesTTSAccessFunctionHooks(t *testing.T) {
	configResult := &models.TTSChannel{GuildID: "guild-1", Enabled: true}
	configListResult := []*models.TTSChannel{{GuildID: "guild-1", Enabled: true}}
	grantListResult := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1"}}
	replaceConfig := &models.TTSChannelConfig{GuildID: "guild-1", Enabled: true}
	grant := &models.TTSRoleGrant{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1"}
	voiceKey := "kr-default"

	b := newTestBot()
	getConfigCalls := 0
	listConfigCalls := 0
	replaceConfigCalls := 0
	listGrantCalls := 0
	upsertGrantCalls := 0
	deleteGrantCalls := 0
	upsertVoiceCalls := 0
	deleteVoiceCalls := 0
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		getConfigCalls++
		if guildID != "guild-1" {
			t.Fatalf("unexpected getTTSChannelConfig guild %s", guildID)
		}
		return configResult, nil
	}
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		listConfigCalls++
		return configListResult, nil
	}
	b.replaceTTSChannelConfigFn = func(config *models.TTSChannelConfig) error {
		replaceConfigCalls++
		if config != replaceConfig {
			t.Fatalf("expected replace config pointer %p, got %p", replaceConfig, config)
		}
		return nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		listGrantCalls++
		if guildID != "guild-1" {
			t.Fatalf("unexpected listTTSRoleGrants guild %s", guildID)
		}
		return grantListResult, nil
	}
	b.upsertTTSRoleGrantFn = func(actual *models.TTSRoleGrant) error {
		upsertGrantCalls++
		if actual != grant {
			t.Fatalf("expected upsert grant pointer %p, got %p", grant, actual)
		}
		return nil
	}
	b.upsertTTSUserVoiceFn = func(guildID, userID, gotVoiceKey string) error {
		upsertVoiceCalls++
		if guildID != "guild-1" || userID != "user-1" || gotVoiceKey != voiceKey {
			t.Fatalf("unexpected upsert voice args: %s/%s/%s", guildID, userID, gotVoiceKey)
		}
		return nil
	}
	b.deleteTTSUserVoiceFn = func(guildID, userID string) error {
		deleteVoiceCalls++
		if guildID != "guild-1" || userID != "user-1" {
			t.Fatalf("unexpected delete voice args: %s/%s", guildID, userID)
		}
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteGrantCalls++
		if guildID != "guild-1" || userID != "user-1" || roleID != "role-1" {
			t.Fatalf("unexpected delete grant args: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}

	gotConfig, err := b.getTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("getTTSChannelConfig returned error: %v", err)
	}
	if gotConfig != configResult {
		t.Fatalf("expected injected getTTSChannelConfig result %p, got %p", configResult, gotConfig)
	}

	var gotConfigs []*models.TTSChannel
	if b.listAllTTSChannelConfigsFn != nil {
		gotConfigs, err = b.listAllTTSChannelConfigsFn()
	} else if b.db == nil {
		gotConfigs = nil
	} else {
		gotConfigs, err = b.db.ListAllTTSChannelConfigs()
	}
	if err != nil {
		t.Fatalf("direct TTS config list lookup returned error: %v", err)
	}
	if !slices.Equal(gotConfigs, configListResult) {
		t.Fatalf("expected injected TTS config list %v, got %v", configListResult, gotConfigs)
	}

	if err := b.replaceTTSChannelConfigFn(replaceConfig); err != nil {
		t.Fatalf("replaceTTSChannelConfigFn returned error: %v", err)
	}

	gotGrants, err := b.listTTSRoleGrants("guild-1")
	if err != nil {
		t.Fatalf("listTTSRoleGrants returned error: %v", err)
	}
	if !slices.Equal(gotGrants, grantListResult) {
		t.Fatalf("expected injected TTS grant list %v, got %v", grantListResult, gotGrants)
	}

	if err := b.upsertTTSRoleGrant(grant); err != nil {
		t.Fatalf("upsertTTSRoleGrant returned error: %v", err)
	}
	if err := b.upsertTTSUserVoice("guild-1", "user-1", voiceKey); err != nil {
		t.Fatalf("upsertTTSUserVoice returned error: %v", err)
	}
	if err := b.deleteTTSUserVoice("guild-1", "user-1"); err != nil {
		t.Fatalf("deleteTTSUserVoice returned error: %v", err)
	}
	if err := b.deleteTTSRoleGrant("guild-1", "user-1", "role-1"); err != nil {
		t.Fatalf("deleteTTSRoleGrant returned error: %v", err)
	}

	if getConfigCalls != 1 || listConfigCalls != 1 || replaceConfigCalls != 1 || listGrantCalls != 2 || upsertGrantCalls != 1 || upsertVoiceCalls != 1 || deleteVoiceCalls != 1 || deleteGrantCalls != 1 {
		t.Fatalf("expected voice and grant wrappers to be wired, got get=%d listConfigs=%d replace=%d listGrants=%d upsertGrant=%d upsertVoice=%d deleteVoice=%d deleteGrant=%d", getConfigCalls, listConfigCalls, replaceConfigCalls, listGrantCalls, upsertGrantCalls, upsertVoiceCalls, deleteVoiceCalls, deleteGrantCalls)
	}
}

func TestAddMemberRoleUsesInjectedFunction(t *testing.T) {
	b := newTestBot()
	called := 0
	expectedErr := stdErrors.New("boom")
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		called++
		if guildID != "guild-1" || userID != "user-1" || roleID != "role-1" {
			t.Fatalf("unexpected addMemberRole args: %s/%s/%s", guildID, userID, roleID)
		}
		return expectedErr
	}

	if err := b.addMemberRole("guild-1", "user-1", "role-1"); !stdErrors.Is(err, expectedErr) {
		t.Fatalf("addMemberRole returned %v, want %v", err, expectedErr)
	}
	if called != 1 {
		t.Fatalf("expected injected addMemberRole function once, got %d", called)
	}
}

func TestRemoveMemberRoleFallsBackToSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Fatalf("expected DELETE request, got %s", r.Method)
		}
		if !strings.Contains(r.URL.Path, "/guilds/guild-1/members/user-1/roles/role-1") {
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	originalGuildsEndpoint := discordEndpointGuilds
	defer func() { discordEndpointGuilds = originalGuildsEndpoint }()
	discordEndpointGuilds = server.URL + "/guilds/"

	session, err := newDiscordSession("Bot token")
	if err != nil {
		t.Fatalf("discord.New returned error: %v", err)
	}
	session.Client = server.Client()

	b := newTestBot()
	bindTestDiscordSession(b, session)

	if err := b.removeMemberRole("guild-1", "user-1", "role-1"); err != nil {
		t.Fatalf("removeMemberRole returned error: %v", err)
	}
}

func TestHandleReadyEventKeepsCleanupLoadAndAddsTTSStartupHook(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()

	order := make([]string, 0, 3)
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		order = append(order, "cleanup")
		return nil, nil
	}
	b.loadPersistentTTSAccessDataFn = func() error {
		order = append(order, "tts")
		return nil
	}
	b.registerGlobalCommandsFn = func(applicationID string, commands []commandSpec) ([]registeredCommand, error) {
		order = append(order, "commands")
		if applicationID != "bot-user" {
			t.Fatalf("expected application ID bot-user, got %s", applicationID)
		}
		if len(commands) == 0 {
			t.Fatal("expected slash commands to be registered")
		}
		return []registeredCommand{{ID: "command-1", Name: commands[0].Name}}, nil
	}
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) {
		return nil, nil
	}
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		return nil, nil
	}
	b.authorizeClaimedMessageExpiriesForDeleteFn = func(ctx context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
		return claimed, nil
	}
	b.deleteClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry) (int64, error) {
		return 0, nil
	}
	b.releaseClaimedMessageExpiriesFn = func(context.Context, []*models.MessageExpiry, time.Duration, string) (int64, error) {
		return 0, nil
	}
	b.markClaimedMessageExpiriesFailedFn = func(context.Context, []*models.MessageExpiry, string) (int64, error) {
		return 0, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) {
		return 0, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		<-ctx.Done()
		return false
	}

	session := &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-user", Username: "poolbot"}}}}
	bindTestDiscordSession(b, session)

	b.handleReadyEvent("poolbot", "bot-user", 1)
	waitForBackgroundWork(t, b)

	if !slices.Equal(order, []string{"commands", "cleanup", "tts"}) {
		t.Fatalf("expected handleReadyEvent order [commands cleanup tts], got %v", order)
	}

	b.expiryWorkerMux.Lock()
	started := b.expiryWorkerStarted
	b.expiryWorkerMux.Unlock()
	if !started {
		t.Fatal("expected handleReadyEvent to keep expiry worker startup after TTS hook")
	}
}

func TestOnResumedReloadsPersistentTTSAccessData(t *testing.T) {
	b := newTestBot()
	loads := 0
	b.loadPersistentTTSAccessDataFn = func() error {
		loads++
		return nil
	}

	b.onResumed(&discordResumed{Trace: []string{"resume"}})
	waitForBackgroundWork(t, b)

	if loads != 1 {
		t.Fatalf("expected resumed event to reload persistent TTS access data once, got %d", loads)
	}
}

func TestOnResumedTTSAccessUsesCurrentSnapshotForCleanup(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: "tracked-user"}, Roles: []string{chatRoleID}}},
		[]*discordVoiceState{},
	)
	bindTestDiscordSession(b, session)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		t.Fatalf("hydrated resumed snapshot should not use startup-safe reconcile for %s", guildID)
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("resumed reconcile returned error: %v", err)
		}
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected resumed cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		grants = nil
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("quiet resumed reconcile should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("quiet resumed reconcile should not upsert grants: %+v", grant)
		return nil
	}

	b.onResumed(&discordResumed{Trace: []string{"resume"}})
	waitForBackgroundWork(t, b)

	if !removed {
		t.Fatal("expected resumed TTS access reconcile to use the current snapshot and clean up stale tracked grant")
	}
	if len(grants) != 0 {
		t.Fatalf("expected resumed reconcile to delete stale tracked grant, got %+v", grants)
	}
}

func TestReconcileTTSAccessBotChannelGrantsHumanOccupantsOnly(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil},
			{GuildID: "guild-1", User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"role-music-bot"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config guild: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected grants guild: %s", guildID)
		}
		return nil, nil
	}

	addCalls := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected add args: %s/%s/%s", guildID, userID, roleID)
		}
		addCalls[userID] = roleID
		return nil
	}
	upserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		upserts[grant.UserID] = grant.RoleID
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("unexpected removeMemberRole call: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("unexpected deleteTTSRoleGrant call: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(addCalls) != 1 || addCalls["listener"] != chatRoleID {
		t.Fatalf("expected chat role add for only the human bot-channel occupant, got %v", addCalls)
	}
	if len(upserts) != 1 || upserts["listener"] != chatRoleID {
		t.Fatalf("expected tracked grant only for the human bot-channel occupant, got %v", upserts)
	}
	if _, granted := addCalls[botRoleID]; granted {
		t.Fatalf("external bot %s must never receive the chat role, got %v", botRoleID, addCalls)
	}
	if _, granted := addCalls["music-bot"]; granted {
		t.Fatalf("unrelated bot must be excluded from role grants, got %v", addCalls)
	}
}

func TestReconcileTTSAccessIdleGrantsAllHumanVoiceParticipants(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-1"}, Roles: nil},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-2"}, Roles: nil},
			{GuildID: "guild-1", User: &discordUser{ID: "stale-user"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "music-bot", Bot: true}, Roles: nil},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
			{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-2"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return nil, nil
	}

	addCalls := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls[userID] = roleID
		return nil
	}
	upserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		upserts[grant.UserID] = grant.RoleID
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("idle reconcile should not remove roles while granting humans: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("idle reconcile should not delete grants while granting humans: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(addCalls) != 2 || addCalls["listener-1"] != chatRoleID || addCalls["listener-2"] != chatRoleID {
		t.Fatalf("expected idle reconcile to grant all human voice occupants, got %v", addCalls)
	}
	if len(upserts) != 2 || upserts["listener-1"] != chatRoleID || upserts["listener-2"] != chatRoleID {
		t.Fatalf("expected idle reconcile to track all human voice occupants, got %v", upserts)
	}
}

func TestReconcileTTSAccessIdleFailsClosedForInvalidExternalBotConfig(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: []string{"role-chat"}},
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	invalidExternalBotUserID := "  "
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &invalidExternalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("invalid external bot config must fail closed instead of granting idle access: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("invalid external bot config must fail closed instead of tracking new grants: %+v", grant)
		return nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removed = true
		if guildID != "guild-1" || userID != "listener" || roleID != chatRoleID {
			t.Fatalf("unexpected invalid-config cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}
	deleted := false
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleted = true
		if guildID != "guild-1" || userID != "listener" || roleID != chatRoleID {
			t.Fatalf("unexpected invalid-config delete args: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !removed || !deleted {
		t.Fatalf("expected invalid external bot config to fail closed and clean up tracked grant, removed=%t deleted=%t", removed, deleted)
	}
	manualHolder, err := session.State.Member("guild-1", "manual-holder")
	if err != nil {
		t.Fatalf("failed to load manual holder from session state: %v", err)
	}
	if !memberHasRole(manualHolder, chatRoleID) {
		t.Fatal("invalid external bot config must preserve manual chat-role assignments")
	}
}

func TestReconcileTTSAccessMissingBotConfigFailsClosedAndPreservesManualAssignments(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "tracked-user"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: []string{"role-chat"}},
		},
		nil,
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: nil, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("missing external bot config must fail closed instead of granting access: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("missing external bot config must not create or mutate desired grants: %+v", grant)
		return nil
	}
	removeCalls := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID] = roleID
		return setSessionMemberRole(session, guildID, userID, roleID, false)
	}
	deleteCalls := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls[userID] = roleID
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(removeCalls) != 1 || removeCalls["tracked-user"] != chatRoleID {
		t.Fatalf("expected missing bot config to clean only tracked grants, got removals %v", removeCalls)
	}
	if len(deleteCalls) != 1 || deleteCalls["tracked-user"] != chatRoleID {
		t.Fatalf("expected missing bot config to delete only tracked grants, got deletes %v", deleteCalls)
	}
	manualHolder, err := session.State.Member("guild-1", "manual-holder")
	if err != nil {
		t.Fatalf("failed to load manual holder from session state: %v", err)
	}
	if !memberHasRole(manualHolder, chatRoleID) {
		t.Fatal("missing bot config must preserve manual chat-role assignments")
	}
}

func TestReconcileTTSAccessRemovesTrackedIneligibleMembers(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "eligible"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "eligible", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat-new"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{
			{GuildID: guildID, UserID: "eligible", RoleID: "role-chat-old"},
			{GuildID: guildID, UserID: "ineligible", RoleID: "role-chat-new"},
		}, nil
	}

	addCalls := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls[userID] = roleID
		return nil
	}
	upserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		upserts[grant.UserID] = grant.RoleID
		return nil
	}
	removeCalls := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID] = roleID
		return nil
	}
	deletes := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deletes[userID] = roleID
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(addCalls) != 1 || addCalls["eligible"] != chatRoleID {
		t.Fatalf("expected eligible member to gain current tracked chat role, got %v", addCalls)
	}
	if len(upserts) != 1 || upserts["eligible"] != chatRoleID {
		t.Fatalf("expected only current eligible grant to be tracked, got %v", upserts)
	}
	if len(removeCalls) != 2 || removeCalls["eligible"] != "role-chat-old" || removeCalls["ineligible"] != "role-chat-new" {
		t.Fatalf("expected tracked stale grants removed by recorded role ID, got %v", removeCalls)
	}
	if len(deletes) != 2 || deletes["eligible"] != "role-chat-old" || deletes["ineligible"] != "role-chat-new" {
		t.Fatalf("expected tracked grant deletes to match removals, got %v", deletes)
	}
}

func TestReconcileTTSAccessSkipsManualUntrackedRoleHolders(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: []string{"role-bot", "role-chat"}}},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "manual-holder", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "manual-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return nil, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("manual untracked holder should not be re-added: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("manual untracked holder should not be claimed: %+v", grant)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("manual untracked holder should not be removed: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("manual untracked holder should not have tracked grant deleted: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
}

func TestReconcileTTSAccessBotChannelCleansUpUnrelatedTrackedGrantWithHydratedZeroRoleListener(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot", "role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "stale-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	addCalls := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls[userID] = roleID
		return nil
	}
	upserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		upserts[grant.UserID] = grant.RoleID
		return nil
	}
	removed := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removed[userID] = roleID
		return nil
	}
	deleted := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleted[userID] = roleID
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(addCalls) != 1 || addCalls["listener"] != chatRoleID {
		t.Fatalf("expected hydrated zero-role listener to still receive the chat role, got %v", addCalls)
	}
	if len(upserts) != 1 || upserts["listener"] != chatRoleID {
		t.Fatalf("expected hydrated zero-role listener to still be tracked, got %v", upserts)
	}
	if len(removed) != 1 || removed["stale-user"] != chatRoleID {
		t.Fatalf("expected hydrated zero-role listener to preserve its own flow while cleaning unrelated stale grant, got removals %v", removed)
	}
	if len(deleted) != 1 || deleted["stale-user"] != chatRoleID {
		t.Fatalf("expected hydrated zero-role listener to preserve its own flow while deleting unrelated stale grant, got %v", deleted)
	}
}

func TestReconcileTTSAccessDeletesTrackedGrantAfterTerminalCleanupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{
			name: "unknown guild",
			err: &discordRESTError{
				Response: &http.Response{StatusCode: http.StatusNotFound},
				Message:  &discordAPIErrorMessage{Code: discordErrCodeUnknownGuild, Message: "Unknown Guild"},
			},
		},
		{
			name: "unknown member",
			err: &discordRESTError{
				Response: &http.Response{StatusCode: http.StatusNotFound},
				Message:  &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"},
			},
		},
		{
			name: "unknown role",
			err: &discordRESTError{
				Response: &http.Response{StatusCode: http.StatusNotFound},
				Message:  &discordAPIErrorMessage{Code: discordErrCodeUnknownRole, Message: "Unknown Role"},
			},
		},
		{
			name: "http 404 without discord code",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				if guildID != "guild-1" {
					t.Fatalf("unexpected guild lookup %s", guildID)
				}
				return nil, nil
			}
			b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
				if guildID != "guild-1" {
					t.Fatalf("unexpected tracked-grant lookup %s", guildID)
				}
				return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
			}
			removeCalls := 0
			b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
				removeCalls++
				if guildID != "guild-1" || userID != "tracked-user" || roleID != "role-chat" {
					t.Fatalf("unexpected cleanup args: %s/%s/%s", guildID, userID, roleID)
				}
				return tt.err
			}
			deleted := false
			b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
				if guildID != "guild-1" || userID != "tracked-user" || roleID != "role-chat" {
					t.Fatalf("unexpected tracked-grant delete args: %s/%s/%s", guildID, userID, roleID)
				}
				deleted = true
				return nil
			}
			b.addMemberRoleFn = func(guildID, userID, roleID string) error {
				t.Fatalf("cleanup path should not add roles: %s/%s/%s", guildID, userID, roleID)
				return nil
			}
			b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
				t.Fatalf("cleanup path should not upsert grants: %+v", grant)
				return nil
			}

			if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
				t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
			}
			if removeCalls != 1 {
				t.Fatalf("expected one tracked role removal attempt, got %d", removeCalls)
			}
			if !deleted {
				t.Fatal("expected terminal cleanup failure to still delete the tracked grant row")
			}
		})
	}
}

func TestIsTerminalTTSRoleRemovalErrorFallsBackToHTTPStatus(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "not found without Discord code",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}},
			want: true,
		},
		{
			name: "forbidden without Discord code",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}},
			want: false,
		},
		{
			name: "server error remains retryable",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusInternalServerError}},
			want: false,
		},
		{
			name: "non-rest error remains retryable",
			err:  fmt.Errorf("temporary api failure"),
			want: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isTerminalTTSRoleRemovalError(test.err); got != test.want {
				t.Fatalf("expected %v, got %v", test.want, got)
			}
		})
	}
}

func TestReconcileTTSAccessCleanupKeepsStillEligibleTrackedUsersDuringBotModeChange(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	ttsState := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-1"}, Roles: []string{"role-member", chatRoleID}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-2"}, Roles: []string{"role-member", chatRoleID}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		},
		[]*models.TTSRoleGrant{
			{GuildID: "guild-1", UserID: "listener-1", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
			{GuildID: "guild-1", UserID: "listener-2", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
		},
	)
	bindTestDiscordSession(b, ttsState.session)
	ttsState.bind(t, b)
	removeCalls := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID] = roleID
		return setSessionMemberRole(ttsState.session, guildID, userID, roleID, false)
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(removeCalls) != 1 || removeCalls["listener-2"] != chatRoleID {
		t.Fatalf("expected bot-mode cleanup to remove only stale tracked grants, got %v", removeCalls)
	}
	ttsState.assertTrackedUsers(t, "listener-1")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-1")
}

func TestReconcileTTSAccessTrackedCleanupSelfHealsAcrossConfiguredBotIDChanges(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	configuredBotUserID := "wrong-bot"
	actualExternalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &configuredBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	ttsState := newLiveTTSAccessState(t, "guild-1", actualExternalBotUserID, chatRoleID,
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: actualExternalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-1"}, Roles: []string{"role-member", chatRoleID}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-2"}, Roles: []string{"role-member", chatRoleID}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: actualExternalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		},
		[]*models.TTSRoleGrant{
			{GuildID: "guild-1", UserID: "listener-1", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
			{GuildID: "guild-1", UserID: "listener-2", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
		},
	)
	bindTestDiscordSession(b, ttsState.session)
	ttsState.bind(t, b)
	removeCalls := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID] = roleID
		return setSessionMemberRole(ttsState.session, guildID, userID, roleID, false)
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("wrong-bot reconcile returned error: %v", err)
	}
	ttsState.assertTrackedUsers(t, "listener-1", "listener-2")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-1", "listener-2")
	if len(removeCalls) != 0 {
		t.Fatalf("expected wrong-bot idle fallback to keep currently eligible tracked users, got removals %v", removeCalls)
	}

	configuredBotUserID = actualExternalBotUserID
	ttsState.externalBotUserID = actualExternalBotUserID
	clear(removeCalls)

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("self-heal reconcile returned error: %v", err)
	}

	if len(removeCalls) != 1 || removeCalls["listener-2"] != chatRoleID {
		t.Fatalf("expected corrected bot config to remove only stale tracked grants, got %v", removeCalls)
	}
	ttsState.assertTrackedUsers(t, "listener-1")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-1")
}

func TestOnVoiceStateUpdateReconcilesEligibleChannel(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	type reconcileCall struct {
		guildID                  string
		allowTrackedGrantCleanup bool
	}
	reconciled := make(chan reconcileCall, 2)
	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		reconciled <- reconcileCall{guildID: guildID, allowTrackedGrantCleanup: allowTrackedGrantCleanup}
		return nil
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1"}})

	select {
	case call := <-reconciled:
		if call.guildID != "guild-1" {
			t.Fatalf("expected guild-1 reconcile, got %s", call.guildID)
		}
		if !call.allowTrackedGrantCleanup {
			t.Fatal("expected live voice-state reconcile to preserve destructive cleanup mode")
		}
	case <-time.After(time.Second):
		t.Fatal("expected voice state update to schedule reconciliation")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, exists := b.guildTTSAccessReconciles["guild-1"]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.guildTTSAccessReconcilesMux.Lock()
	_, exists := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if exists {
		t.Fatal("expected guild reconcile state to clear after reconciliation finishes")
	}
}

func TestOnVoiceStateUpdateSkipsSameChannelNonMembershipUpdates(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	called := false
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		called = true
		if guildID != "guild-1" {
			t.Fatalf("expected guild-1 reconcile scheduling, got %s", guildID)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"},
	})

	if called {
		t.Fatal("expected same-channel voice-state update to skip reconcile scheduling")
	}
}

func TestOnVoiceStateUpdateSchedulesMembershipChanges(t *testing.T) {
	tests := []struct {
		name        string
		voiceState  *discordVoiceStateUpdate
		expectCalls int
	}{
		{
			name: "join schedules reconcile",
			voiceState: &discordVoiceStateUpdate{
				VoiceState:   &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"},
				BeforeUpdate: &discordVoiceState{GuildID: "guild-1", ChannelID: "", UserID: "user-1"},
			},
			expectCalls: 1,
		},
		{
			name: "leave schedules reconcile",
			voiceState: &discordVoiceStateUpdate{
				VoiceState:   &discordVoiceState{GuildID: "guild-1", ChannelID: "", UserID: "user-1"},
				BeforeUpdate: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"},
			},
			expectCalls: 1,
		},
		{
			name: "move schedules reconcile",
			voiceState: &discordVoiceStateUpdate{
				VoiceState:   &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-2", UserID: "user-1"},
				BeforeUpdate: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"},
			},
			expectCalls: 1,
		},
		{
			name: "missing before-update still schedules conservatively",
			voiceState: &discordVoiceStateUpdate{
				VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"},
			},
			expectCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			channelID := "tts-channel"
			botRoleID := "role-bot"
			chatRoleID := "role-chat"
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				if guildID != "guild-1" {
					t.Fatalf("unexpected TTS config lookup guild %s", guildID)
				}
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
			}

			calls := 0
			b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
				calls++
				if guildID != "guild-1" {
					t.Fatalf("expected guild-1 reconcile scheduling, got %s", guildID)
				}
			}

			b.onVoiceStateUpdate(tt.voiceState)

			if calls != tt.expectCalls {
				t.Fatalf("expected %d reconcile schedules, got %d", tt.expectCalls, calls)
			}
		})
	}
}

func TestOnVoiceStateUpdateSkipsGuildWithoutActiveTTSAccessConfig(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		channelID := "tts-channel"
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		t.Fatalf("expected inactive TTS config to skip live reconcile scheduling for %s", guildID)
	}
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		t.Fatalf("expected inactive TTS config to skip live hydration lookup for %s/%s", guildID, userID)
		return nil, nil
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1", Member: &discordMember{User: &discordUser{ID: "user-1"}}}})
}

func TestOnVoiceStateUpdateSchedulesTrackedGrantCleanupWithoutActiveTTSConfig(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		channelID := "tts-channel"
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		t.Fatalf("expected cleanup-only tracked-grant reconcile to skip live hydration lookup for %s/%s", guildID, userID)
		return nil, nil
	}

	called := false
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		called = true
		if guildID != "guild-1" {
			t.Fatalf("expected tracked-grant cleanup scheduling for guild-1, got %s", guildID)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1", Member: &discordMember{User: &discordUser{ID: "user-1"}}}})

	if !called {
		t.Fatal("expected inactive TTS config with tracked grants to still schedule live reconcile cleanup")
	}
}

func TestOnVoiceStateUpdateChecksIncompleteConfigAfterPersistedInterestLoad(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected live TTS config lookup for guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup for guild %s", guildID)
		}
		return nil, nil
	}
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		t.Fatalf("expected no live hydration lookup for uninterested guild %s/%s after persisted interest load", guildID, userID)
		return nil, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(string) {}
	scheduled := 0

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		scheduled++
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1", Member: &discordMember{User: &discordUser{ID: "user-1"}}}})

	if scheduled != 0 {
		t.Fatalf("expected incomplete config without tracked grants to skip live reconcile scheduling, got %d", scheduled)
	}
}

func TestOnVoiceStateUpdateSchedulesActiveConfigDespiteStaleInterest(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{"guild-1": {}}
	b.ttsAccessInterestedGuildsReady = true
	channelID := "tts-channel"
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}
		scheduled++
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"}})

	if scheduled != 1 {
		t.Fatalf("expected active config to schedule despite stale interest, got %d schedules", scheduled)
	}
}

func TestOnVoiceStateUpdateSchedulesTrackedGrantCleanupWithPersistedTrackedGrantInterestAfterLoad(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return []string{"guild-1"}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		channelID := "tts-channel"
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
	}
	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	scheduled = 0

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"}})

	if scheduled != 1 {
		t.Fatalf("expected tracked-grant interest to keep live cleanup scheduling after persisted interest load, got %d", scheduled)
	}
}

func TestShouldScheduleLiveGuildTTSAccessReconcileIncludesRecoveryOnlyGuilds(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{"guild-1": {hasTrackedGrant: true}}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected config lookup guild %s", guildID)
		}
		return nil, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return nil, nil
	}
	b.listTTSRoleGrantRecoveriesFn = func(guildID string) ([]*models.TTSRoleGrantRecovery, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected recovery lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrantRecovery{{GuildID: guildID, UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}

	shouldSchedule, allowCleanup, err := b.shouldScheduleLiveGuildTTSAccessReconcile("guild-1")
	if err != nil {
		t.Fatalf("shouldScheduleLiveGuildTTSAccessReconcile returned error: %v", err)
	}
	if !shouldSchedule || allowCleanup {
		t.Fatalf("expected recovery-only guild to schedule live tracked-grant cleanup reconcile, got shouldSchedule=%t allowCleanup=%t", shouldSchedule, allowCleanup)
	}
}

func TestShouldScheduleLiveGuildTTSAccessReconcileIncludesReceiptOnlyGuilds(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{"guild-1": {hasTrackedGrant: true}}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) { return nil, nil }
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(guildID string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: guildID, UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}
	b.listTTSRoleGrantJournalReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }

	shouldSchedule, allowCleanup, err := b.shouldScheduleLiveGuildTTSAccessReconcile("guild-1")
	if err != nil {
		t.Fatalf("shouldScheduleLiveGuildTTSAccessReconcile returned error: %v", err)
	}
	if !shouldSchedule || allowCleanup {
		t.Fatalf("expected receipt-only guild to schedule live tracked-grant cleanup reconcile, got shouldSchedule=%t allowCleanup=%t", shouldSchedule, allowCleanup)
	}
}

func TestShouldScheduleLiveGuildTTSAccessReconcileIncludesJournalOnlyGuilds(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{"guild-1": {hasTrackedGrant: true}}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) { return nil, nil }
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(guildID string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	b.listTTSRoleGrantJournalReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: guildID, UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}

	shouldSchedule, allowCleanup, err := b.shouldScheduleLiveGuildTTSAccessReconcile("guild-1")
	if err != nil {
		t.Fatalf("shouldScheduleLiveGuildTTSAccessReconcile returned error: %v", err)
	}
	if !shouldSchedule || allowCleanup {
		t.Fatalf("expected journal-only guild to schedule live tracked-grant cleanup reconcile, got shouldSchedule=%t allowCleanup=%t", shouldSchedule, allowCleanup)
	}
}

func TestShouldScheduleLiveGuildTTSAccessReconcileTreatsJournalReceiptReadFailureAsBestEffort(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{"guild-1": {hasTrackedGrant: true}}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) { return nil, nil }
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(guildID string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	b.listTTSRoleGrantJournalReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return nil, fmt.Errorf("journal unreadable")
	}

	shouldSchedule, allowCleanup, err := b.shouldScheduleLiveGuildTTSAccessReconcile("guild-1")
	if err != nil {
		t.Fatalf("shouldScheduleLiveGuildTTSAccessReconcile returned error: %v", err)
	}
	if shouldSchedule || allowCleanup {
		t.Fatalf("expected journal read failure to behave like empty best-effort journal state, got shouldSchedule=%t allowCleanup=%t", shouldSchedule, allowCleanup)
	}
}

func TestRecoveryMarkerUpsertAndDeleteRefreshTrackedGrantInterest(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{}
	recoveries := []*models.TTSRoleGrantRecovery{}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(guildID string) ([]*models.TTSRoleGrantRecovery, error) {
		return recoveries, nil
	}
	b.upsertTTSRoleGrantRecoveryFn = func(recovery *models.TTSRoleGrantRecovery) error {
		recoveries = []*models.TTSRoleGrantRecovery{{GuildID: recovery.GuildID, UserID: recovery.UserID, RoleID: recovery.RoleID, State: recovery.State}}
		return nil
	}
	b.deleteTTSRoleGrantRecoveryFn = func(guildID, userID, roleID string) error {
		recoveries = nil
		return nil
	}

	if err := b.upsertTTSRoleGrantRecovery(&models.TTSRoleGrantRecovery{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}); err != nil {
		t.Fatalf("upsertTTSRoleGrantRecovery returned error: %v", err)
	}
	state := b.ttsAccessInterestedGuilds["guild-1"]
	if !state.hasTrackedGrant {
		t.Fatal("expected recovery upsert to set tracked-grant interest")
	}
	if err := b.deleteTTSRoleGrantRecovery("guild-1", "listener", "role-chat"); err != nil {
		t.Fatalf("deleteTTSRoleGrantRecovery returned error: %v", err)
	}
	state = b.ttsAccessInterestedGuilds["guild-1"]
	if state.hasTrackedGrant {
		t.Fatal("expected recovery delete to clear tracked-grant interest when no grants remain")
	}
}

func TestReceiptAndJournalDeleteRefreshTrackedGrantInterestWhenAnotherMarkerRemains(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{}
	receipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "listener-1", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}, {GuildID: "guild-1", UserID: "listener-2", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}
	journalReceipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-2", UserID: "listener-1", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}, {GuildID: "guild-2", UserID: "listener-2", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(guildID string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
		if guildID == "guild-1" {
			return receipts, nil
		}
		return nil, nil
	}
	b.listTTSRoleGrantJournalReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
		if guildID == "guild-2" {
			return journalReceipts, nil
		}
		return nil, nil
	}
	b.upsertTTSRoleGrantReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		receipts = append(receipts, receipt)
		return nil
	}
	b.upsertTTSRoleGrantJournalReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		journalReceipts = append(journalReceipts, receipt)
		return nil
	}
	b.deleteTTSRoleGrantReceiptFn = func(guildID, userID, roleID string) error {
		receipts = []*models.TTSRoleGrantReceipt{{GuildID: guildID, UserID: "listener-2", RoleID: roleID, State: models.TTSRoleGrantStatePending}}
		return nil
	}
	b.deleteTTSRoleGrantJournalReceiptFn = func(guildID, userID, roleID string) error {
		journalReceipts = []*models.TTSRoleGrantReceipt{{GuildID: guildID, UserID: "listener-2", RoleID: roleID, State: models.TTSRoleGrantStatePending}}
		return nil
	}

	if err := b.upsertTTSRoleGrantReceipt(&models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "listener-1", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}); err != nil {
		t.Fatalf("upsertTTSRoleGrantReceipt returned error: %v", err)
	}
	if err := b.deleteTTSRoleGrantReceipt("guild-1", "listener-1", "role-chat"); err != nil {
		t.Fatalf("deleteTTSRoleGrantReceipt returned error: %v", err)
	}
	if !b.ttsAccessInterestedGuilds["guild-1"].hasTrackedGrant {
		t.Fatal("expected receipt delete to keep tracked-grant interest while another receipt remains")
	}
	if err := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: "guild-2", UserID: "listener-1", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}); err != nil {
		t.Fatalf("upsertTTSRoleGrantJournalReceipt returned error: %v", err)
	}
	if err := b.deleteTTSRoleGrantJournalReceipt("guild-2", "listener-1", "role-chat"); err != nil {
		t.Fatalf("deleteTTSRoleGrantJournalReceipt returned error: %v", err)
	}
	if !b.ttsAccessInterestedGuilds["guild-2"].hasTrackedGrant {
		t.Fatal("expected journal delete to keep tracked-grant interest while another journal receipt remains")
	}
}

func TestDeleteTTSRoleGrantMarkerHelpersCanDeferTrackedGrantRefresh(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.ttsAccessInterestedGuilds = map[string]ttsAccessInterestedGuildState{"guild-1": {hasTrackedGrant: true}}
	refreshLookups := 0
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		refreshLookups++
		return nil, nil
	}
	b.listTTSRoleGrantRecoveriesFn = func(guildID string) ([]*models.TTSRoleGrantRecovery, error) {
		refreshLookups++
		return nil, nil
	}
	b.listTTSRoleGrantReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
		refreshLookups++
		return nil, nil
	}
	b.listTTSRoleGrantJournalReceiptsFn = func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
		refreshLookups++
		return nil, nil
	}
	b.deleteTTSRoleGrantRecoveryFn = func(guildID, userID, roleID string) error { return nil }
	b.deleteTTSRoleGrantReceiptFn = func(guildID, userID, roleID string) error { return nil }
	b.deleteTTSRoleGrantJournalReceiptFn = func(guildID, userID, roleID string) error { return nil }

	if err := b.deleteTTSRoleGrantRecoveryWithRefresh("guild-1", "listener", "role-chat", false); err != nil {
		t.Fatalf("deleteTTSRoleGrantRecoveryWithRefresh returned error: %v", err)
	}
	if err := b.deleteTTSRoleGrantReceiptWithRefresh("guild-1", "listener", "role-chat", false); err != nil {
		t.Fatalf("deleteTTSRoleGrantReceiptWithRefresh returned error: %v", err)
	}
	if err := b.deleteTTSRoleGrantJournalReceiptWithRefresh("guild-1", "listener", "role-chat", false); err != nil {
		t.Fatalf("deleteTTSRoleGrantJournalReceiptWithRefresh returned error: %v", err)
	}
	if refreshLookups != 0 {
		t.Fatalf("expected deferred cleanup helpers to avoid interest refresh scans, got %d lookup calls", refreshLookups)
	}
	if !b.ttsAccessInterestedGuilds["guild-1"].hasTrackedGrant {
		t.Fatal("expected deferred cleanup helpers to leave tracked-grant interest untouched until caller refreshes")
	}

	if err := b.refreshTTSAccessGuildTrackedGrantInterest("guild-1"); err != nil {
		t.Fatalf("refreshTTSAccessGuildTrackedGrantInterest returned error: %v", err)
	}
	if refreshLookups != 4 {
		t.Fatalf("expected one consolidated refresh pass across four marker sources, got %d lookups", refreshLookups)
	}
	if b.ttsAccessInterestedGuilds["guild-1"].hasTrackedGrant {
		t.Fatal("expected consolidated refresh to clear tracked-grant interest after marker cleanup")
	}
}

func TestReconcileTTSAccessKeepsSameUserDifferentRoleMarkersForCleanup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat", "role-other"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) {
		return []*models.TTSRoleGrantRecovery{{GuildID: "guild-1", UserID: "listener", RoleID: "role-other", State: models.TTSRoleGrantStateAppliedUnconfirmed}}, nil
	}
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	b.listTTSRoleGrantJournalReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	removedRoles := make(map[string]bool)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removedRoles[roleID] = true
		return nil
	}
	deletedRecovery := false
	b.deleteTTSRoleGrantRecoveryFn = func(guildID, userID, roleID string) error {
		if roleID == "role-other" {
			deletedRecovery = true
		}
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if roleID != "role-chat" {
			t.Fatalf("unexpected tracked-grant delete role %s", roleID)
		}
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !removedRoles["role-chat"] {
		t.Fatal("expected tracked role to be removed during inactive cleanup")
	}
	if !deletedRecovery {
		t.Fatal("expected same-user different-role recovery marker to be cleaned up independently")
	}
}

func TestReconcileTTSAccessDeletesJournalReceiptWhenTrackedGrantForSameKeyExists(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	b.listTTSRoleGrantJournalReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}
	deletedJournal := false
	b.deleteTTSRoleGrantJournalReceiptFn = func(guildID, userID, roleID string) error { deletedJournal = true; return nil }
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error { return nil }
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error { return nil }

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !deletedJournal {
		t.Fatal("expected journal receipt to be deleted when tracked grant for same key already exists")
	}
}

func TestReconcileTTSAccessTreatsJournalReceiptReadFailureAsBestEffort(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	b.listTTSRoleGrantJournalReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return nil, fmt.Errorf("journal unreadable")
	}
	b.deleteTTSRoleGrantJournalReceiptFn = func(string, string, string) error {
		t.Fatal("best-effort journal read fallback should behave like an empty journal receipt list")
		return nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "listener" || roleID != "role-chat" {
			t.Fatalf("unexpected tracked-grant cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		return nil
	}
	deleted := false
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "listener" || roleID != "role-chat" {
			t.Fatalf("unexpected tracked-grant delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deleted = true
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !removed || !deleted {
		t.Fatalf("expected tracked-grant cleanup to continue after journal read failure, removed=%t deleted=%t", removed, deleted)
	}
}

func TestReconcileTTSAccessDeletesReceiptWhenRecoveryMarkerForSameKeyExists(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) {
		return []*models.TTSRoleGrantRecovery{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}
	b.listTTSRoleGrantJournalReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	deletedReceipt := false
	b.deleteTTSRoleGrantReceiptFn = func(guildID, userID, roleID string) error { deletedReceipt = true; return nil }
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error { return nil }
	b.deleteTTSRoleGrantRecoveryFn = func(guildID, userID, roleID string) error { return nil }

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !deletedReceipt {
		t.Fatal("expected receipt marker to be deleted when recovery marker for same key already exists")
	}
}

func TestJournalReceiptConcurrentUpsertsAndDeletesPreserveRemainingEntries(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}

	b := newTestBot()
	b.listTTSRoleGrantJournalReceiptsFn = nil
	b.upsertTTSRoleGrantJournalReceiptFn = nil
	b.deleteTTSRoleGrantJournalReceiptFn = nil
	receiptA := &models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-a", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}
	receiptB := &models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-b", RoleID: "role-chat", State: models.TTSRoleGrantStateAppliedUnconfirmed}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := b.upsertTTSRoleGrantJournalReceipt(receiptA); err != nil {
			t.Errorf("upsertTTSRoleGrantJournalReceipt(receiptA) returned error: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := b.upsertTTSRoleGrantJournalReceipt(receiptB); err != nil {
			t.Errorf("upsertTTSRoleGrantJournalReceipt(receiptB) returned error: %v", err)
		}
	}()
	wg.Wait()

	receipts, err := b.listTTSRoleGrantJournalReceipts("guild-1")
	if err != nil {
		t.Fatalf("listTTSRoleGrantJournalReceipts returned error: %v", err)
	}
	if len(receipts) != 2 {
		t.Fatalf("expected two journal receipts after concurrent upserts, got %+v", receipts)
	}
	if err := b.deleteTTSRoleGrantJournalReceipt("guild-1", "user-a", "role-chat"); err != nil {
		t.Fatalf("deleteTTSRoleGrantJournalReceipt returned error: %v", err)
	}
	receipts, err = b.listTTSRoleGrantJournalReceipts("guild-1")
	if err != nil {
		t.Fatalf("listTTSRoleGrantJournalReceipts returned error after delete: %v", err)
	}
	if len(receipts) != 1 || receipts[0].UserID != "user-b" {
		t.Fatalf("expected journal delete to preserve remaining receipt, got %+v", receipts)
	}
}

func TestJournalReceiptUpsertNormalizesKeysBeforeReplacingExistingEntry(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}

	b := newTestBot()
	b.listTTSRoleGrantJournalReceiptsFn = nil
	b.upsertTTSRoleGrantJournalReceiptFn = nil
	b.deleteTTSRoleGrantJournalReceiptFn = nil

	if err := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: " guild-1 ", UserID: " user-1 ", RoleID: " role-chat ", State: models.TTSRoleGrantStatePending}); err != nil {
		t.Fatalf("first upsertTTSRoleGrantJournalReceipt returned error: %v", err)
	}
	if err := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-1", RoleID: "role-chat", State: models.TTSRoleGrantStateAppliedUnconfirmed}); err != nil {
		t.Fatalf("second upsertTTSRoleGrantJournalReceipt returned error: %v", err)
	}

	receipts, err := b.listTTSRoleGrantJournalReceipts("guild-1")
	if err != nil {
		t.Fatalf("listTTSRoleGrantJournalReceipts returned error: %v", err)
	}
	if len(receipts) != 1 {
		t.Fatalf("expected one normalized journal receipt after logical overwrite, got %+v", receipts)
	}
	if receipts[0].GuildID != "guild-1" || receipts[0].UserID != "user-1" || receipts[0].RoleID != "role-chat" {
		t.Fatalf("expected normalized journal receipt identifiers, got %+v", receipts[0])
	}
	if receipts[0].State != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected latest journal receipt state to win, got %+v", receipts[0])
	}
}

func TestJournalReceiptDeleteMatchesDiscordWhitespacePaddedStoredEntry(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}

	b := newTestBot()
	b.listTTSRoleGrantJournalReceiptsFn = nil
	b.upsertTTSRoleGrantJournalReceiptFn = nil
	b.deleteTTSRoleGrantJournalReceiptFn = nil
	if err := writeTTSRoleGrantJournal(ttsRoleGrantJournalPath(), []*models.TTSRoleGrantReceipt{{GuildID: " guild-1 ", UserID: " user-1 ", RoleID: " role-chat ", State: models.TTSRoleGrantStatePending}}); err != nil {
		t.Fatalf("writeTTSRoleGrantJournal returned error: %v", err)
	}

	if err := b.deleteTTSRoleGrantJournalReceipt("guild-1", "user-1", "role-chat"); err != nil {
		t.Fatalf("deleteTTSRoleGrantJournalReceipt returned error: %v", err)
	}

	receipts, err := readTTSRoleGrantJournal(ttsRoleGrantJournalPath())
	if err != nil {
		t.Fatalf("readTTSRoleGrantJournal returned error: %v", err)
	}
	if len(receipts) != 0 {
		t.Fatalf("expected delete to remove discord whitespace-padded journal entry, got %+v", receipts)
	}
}

func TestWriteTTSRoleGrantJournalRoundTripsReceipts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tts_role_grant_receipts.json")
	receipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}}

	if err := writeTTSRoleGrantJournal(path, receipts); err != nil {
		t.Fatalf("writeTTSRoleGrantJournal returned error: %v", err)
	}
	stored, err := readTTSRoleGrantJournal(path)
	if err != nil {
		t.Fatalf("readTTSRoleGrantJournal returned error: %v", err)
	}
	if len(stored) != 1 || stored[0] == nil {
		t.Fatalf("expected one stored receipt after round trip, got %+v", stored)
	}
	if stored[0].GuildID != receipts[0].GuildID || stored[0].UserID != receipts[0].UserID || stored[0].RoleID != receipts[0].RoleID || stored[0].State != receipts[0].State {
		t.Fatalf("expected round-tripped receipt %+v, got %+v", receipts[0], stored[0])
	}
}

func TestWriteTTSRoleGrantJournalSyncFailureLeavesExistingFileUntouched(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tts_role_grant_receipts.json")
	originalReceipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}}
	if err := writeTTSRoleGrantJournal(path, originalReceipts); err != nil {
		t.Fatalf("initial writeTTSRoleGrantJournal returned error: %v", err)
	}

	originalSyncTempFile := syncTTSRoleGrantJournalTempFile
	syncTTSRoleGrantJournalTempFile = func(*os.File) error {
		return fmt.Errorf("sync failed")
	}
	t.Cleanup(func() {
		syncTTSRoleGrantJournalTempFile = originalSyncTempFile
	})

	replacementReceipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "user-2", RoleID: "role-2", State: models.TTSRoleGrantStateAppliedUnconfirmed}}
	if err := writeTTSRoleGrantJournal(path, replacementReceipts); err == nil {
		t.Fatal("expected writeTTSRoleGrantJournal to fail when temp-file sync fails")
	}
	stored, err := readTTSRoleGrantJournal(path)
	if err != nil {
		t.Fatalf("readTTSRoleGrantJournal returned error after sync failure: %v", err)
	}
	if len(stored) != 1 || stored[0] == nil {
		t.Fatalf("expected original journal contents to remain after sync failure, got %+v", stored)
	}
	if stored[0].UserID != originalReceipts[0].UserID || stored[0].RoleID != originalReceipts[0].RoleID || stored[0].State != originalReceipts[0].State {
		t.Fatalf("expected sync failure to preserve original journal receipt %+v, got %+v", originalReceipts[0], stored[0])
	}
}

func TestOnVoiceStateUpdateFailsOpenAfterFieldScopedConfigRefreshFailure(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	chatRoleID := "role-chat"
	channelID := "tts-channel"
	externalBotUserID := "tts-bot"
	configLookups := 0
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		configLookups++
		if configLookups == 1 {
			return nil, fmt.Errorf("refresh failed")
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		t.Fatalf("expected active config retry path to avoid tracked-grant lookup for %s", guildID)
		return nil, nil
	}
	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}

	if err := b.upsertTTSChatRoleID("guild-1", chatRoleID); err != nil {
		t.Fatalf("upsertTTSChatRoleID returned error: %v", err)
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"}})

	if scheduled != 1 {
		t.Fatalf("expected live voice-state update to fail open after field-scoped config refresh failure, got %d schedules", scheduled)
	}
	if configLookups != 2 {
		t.Fatalf("expected exactly 2 config lookups (failed refresh + live retry), got %d", configLookups)
	}
}

func TestOnVoiceStateUpdateRetriesLiveReconcileWhenTTSConfigLookupFails(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	var lookups atomic.Int32
	var waits atomic.Int32
	reconciled := make(chan struct{}, 1)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		switch lookups.Add(1) {
		case 1, 2:
			return nil, fmt.Errorf("boom")
		case 3, 4:
			return nil, nil
		default:
			t.Fatalf("unexpected extra TTS config lookup")
			return nil, nil
		}
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected listTTSRoleGrants guild %s", guildID)
		}
		select {
		case reconciled <- struct{}{}:
		default:
		}
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waits.Add(1)
		if delay != computeTimerRetryDelay(0) {
			t.Fatalf("expected first retry delay %v, got %v", computeTimerRetryDelay(0), delay)
		}
		return true
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"}})

	select {
	case <-reconciled:
	case <-time.After(time.Second):
		t.Fatal("expected live reconcile to succeed after bounded retry")
	}

	if got := lookups.Load(); got != 4 {
		t.Fatalf("expected preflight lookup, failed config confirmation, successful confirmation, and reconcile lookup, got %d", got)
	}
	if got := waits.Load(); got != 1 {
		t.Fatalf("expected exactly one retry wait before successful reconcile, got %d", got)
	}
}

func TestOnVoiceStateUpdateBurstCoalescesLookupFailureRetry(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	var lookups atomic.Int32
	waitStarted := make(chan struct{})
	releaseWait := make(chan struct{})
	var waitOnce sync.Once
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		lookups.Add(1)
		return nil, fmt.Errorf("boom")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != computeTimerRetryDelay(0) {
			t.Fatalf("expected first retry delay %v, got %v", computeTimerRetryDelay(0), delay)
		}
		waitOnce.Do(func() { close(waitStarted) })
		<-releaseWait
		return false
	}

	voiceState := &discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1"}}
	b.onVoiceStateUpdate(voiceState)

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected retry loop to begin waiting after first reconcile lookup failure")
	}

	for range 3 {
		b.onVoiceStateUpdate(voiceState)
	}

	if got := lookups.Load(); got != 5 {
		t.Fatalf("expected one preflight lookup per membership event plus one in-flight reconcile lookup during burst, got %d", got)
	}

	b.guildTTSAccessReconcilesMux.Lock()
	remaining := len(b.guildTTSAccessReconciles)
	state := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if remaining != 1 {
		t.Fatalf("expected one in-flight guild TTS reconcile state during retry window, got %d entries", remaining)
	}
	if state == nil || !state.pending || !state.pendingAllowTrackedGrantCleanup {
		t.Fatalf("expected burst events to coalesce into one destructive pending rerun, got %+v", state)
	}

	b.Stop()
	close(releaseWait)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, exists := b.guildTTSAccessReconciles["guild-1"]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !exists {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("expected retry state to clear after lifecycle cancellation")
}

func TestOnVoiceStateUpdateCoalescesConcurrentEvents(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	var reconcileCalls int32

	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}
		if !allowTrackedGrantCleanup {
			t.Fatal("expected live voice-state reconcile to retain destructive cleanup mode")
		}

		switch atomic.AddInt32(&reconcileCalls, 1) {
		case 1:
			close(firstStarted)
			<-releaseFirst
		case 2:
			select {
			case secondStarted <- struct{}{}:
			default:
			}
		default:
			return fmt.Errorf("unexpected extra reconcile run")
		}

		return nil
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1"}})

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first voice-state reconcile to start")
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1"}})
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1"}})

	select {
	case <-secondStarted:
		t.Fatal("expected concurrent voice-state events to coalesce while first reconcile is active")
	default:
	}

	b.guildTTSAccessReconcilesMux.Lock()
	state := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if state == nil {
		t.Fatal("expected in-flight guild reconcile state to exist")
	}
	if !state.pending {
		t.Fatal("expected one pending guild reconcile rerun while first reconcile is active")
	}

	close(releaseFirst)

	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("expected coalesced guild reconcile rerun after first reconcile finishes")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, exists := b.guildTTSAccessReconciles["guild-1"]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.guildTTSAccessReconcilesMux.Lock()
	_, exists := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if exists {
		t.Fatal("expected guild reconcile state to clear after coalesced rerun finishes")
	}
	if got := atomic.LoadInt32(&reconcileCalls); got != 2 {
		t.Fatalf("expected exactly two reconciles for coalesced burst, got %d", got)
	}
}

func TestOnVoiceStateUpdateHumanJoinLeaveIdleSnapshotReconcile(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	ttsState := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{User: &discordUser{ID: "listener-1"}, Roles: []string{"role-member", chatRoleID}},
			{User: &discordUser{ID: "listener-2"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"}},
		[]*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener-1", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}},
	)
	bindTestDiscordSession(b, ttsState.session)
	ttsState.bind(t, b)
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("idle live reconcile returned error: %v", err)
		}
	}

	ttsState.setVoiceStates(t,
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
	)
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: ""},
	})
	ttsState.assertTrackedUsers(t, "listener-1", "listener-2")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-1", "listener-2")

	ttsState.setVoiceStates(t, &discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"})
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
	})
	ttsState.assertTrackedUsers(t, "listener-2")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-2")
}

func TestOnVoiceStateUpdateBotJoinNarrowsSnapshotReconcile(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	ttsState := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{User: &discordUser{ID: "listener-1"}, Roles: []string{"role-member", chatRoleID}},
			{User: &discordUser{ID: "listener-2"}, Roles: []string{"role-member", chatRoleID}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		},
		[]*models.TTSRoleGrant{
			{GuildID: "guild-1", UserID: "listener-1", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
			{GuildID: "guild-1", UserID: "listener-2", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
		},
	)
	bindTestDiscordSession(b, ttsState.session)
	ttsState.bind(t, b)
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("bot-join live reconcile returned error: %v", err)
		}
	}

	ttsState.setVoiceStates(t,
		&discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
	)
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: ""},
	})

	ttsState.assertTrackedUsers(t, "listener-1")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-1")
}

func TestOnVoiceStateUpdateBotMoveSwitchesSnapshotReconcile(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	ttsState := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{User: &discordUser{ID: "listener-1"}, Roles: []string{"role-member", chatRoleID}},
			{User: &discordUser{ID: "listener-2"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		},
		[]*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener-1", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}},
	)
	bindTestDiscordSession(b, ttsState.session)
	ttsState.bind(t, b)
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("bot-move live reconcile returned error: %v", err)
		}
	}

	ttsState.setVoiceStates(t,
		&discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-2"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
	)
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-2"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
	})

	ttsState.assertTrackedUsers(t, "listener-2")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-2")
}

func TestOnVoiceStateUpdateBotLeaveExpandsSnapshotReconcile(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	ttsState := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{User: &discordUser{ID: "listener-1"}, Roles: []string{"role-member", chatRoleID}},
			{User: &discordUser{ID: "listener-2"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		},
		[]*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener-1", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}},
	)
	bindTestDiscordSession(b, ttsState.session)
	ttsState.bind(t, b)
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("bot-leave live reconcile returned error: %v", err)
		}
	}

	ttsState.setVoiceStates(t,
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
	)
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
	})

	ttsState.assertTrackedUsers(t, "listener-1", "listener-2")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "listener-1", "listener-2")
}

func TestOnVoiceStateUpdateLatestSnapshotWinsTTSBurst(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-1"}, Roles: []string{"role-member"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-2"}, Roles: []string{"role-member"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-3"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		},
	)
	bindTestDiscordSession(b, session)

	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	snapshots := make(chan []string, 2)
	var reconcileCalls int32

	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}
		if !allowTrackedGrantCleanup {
			t.Fatal("expected live burst reconcile to retain destructive cleanup mode")
		}

		desiredMembers, _, _, _, err := b.computeDesiredTTSAccessMembers(context.Background(), guildID, externalBotUserID)
		if err != nil {
			return err
		}
		userIDs := make([]string, 0, len(desiredMembers))
		for userID := range desiredMembers {
			userIDs = append(userIDs, userID)
		}
		slices.Sort(userIDs)
		snapshots <- userIDs

		switch atomic.AddInt32(&reconcileCalls, 1) {
		case 1:
			close(firstStarted)
			<-releaseFirst
		case 2:
			select {
			case secondStarted <- struct{}{}:
			default:
			}
		default:
			return fmt.Errorf("unexpected extra reconcile run")
		}

		return nil
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: ""},
	})

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first live reconcile to start")
	}

	recordedFirst := <-snapshots
	if !slices.Equal(recordedFirst, []string{"listener-1"}) {
		t.Fatalf("expected first reconcile snapshot [listener-1], got %v", recordedFirst)
	}

	setSessionGuildVoiceStates(t, session, "guild-1",
		&discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-2"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
	)
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-2"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
	})

	setSessionGuildVoiceStates(t, session, "guild-1",
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
		&discordVoiceState{GuildID: "guild-1", UserID: "listener-3", ChannelID: "voice-3"},
	)
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-2"},
	})

	close(releaseFirst)

	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("expected pending live reconcile rerun after releasing first run")
	}

	recordedSecond := <-snapshots
	if !slices.Equal(recordedSecond, []string{"listener-1", "listener-2", "listener-3"}) {
		t.Fatalf("expected rerun to use latest idle snapshot, got %v", recordedSecond)
	}

	if got := atomic.LoadInt32(&reconcileCalls); got != 2 {
		t.Fatalf("expected exactly two reconciles for burst, got %d", got)
	}
	select {
	case extraSnapshot := <-snapshots:
		t.Fatalf("expected coalesced burst to keep only latest rerun snapshot, got extra snapshot %v", extraSnapshot)
	default:
	}
}

func TestReconcileTTSAccessHookReceivesCleanupMode(t *testing.T) {
	b := newTestBot()

	type reconcileCall struct {
		guildID                  string
		allowTrackedGrantCleanup bool
	}
	var calls []reconcileCall
	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		calls = append(calls, reconcileCall{guildID: guildID, allowTrackedGrantCleanup: allowTrackedGrantCleanup})
		return nil
	}

	if err := b.reconcileGuildTTSAccessWithCleanupMode("guild-startup", false); err != nil {
		t.Fatalf("reconcileGuildTTSAccessWithCleanupMode returned error: %v", err)
	}
	if err := b.reconcileGuildTTSAccess("guild-live"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(calls) != 2 {
		t.Fatalf("expected two injected reconcile calls, got %d", len(calls))
	}
	if calls[0].guildID != "guild-startup" || calls[0].allowTrackedGrantCleanup {
		t.Fatalf("expected startup-safe reconcile hook call, got %+v", calls[0])
	}
	if calls[1].guildID != "guild-live" || !calls[1].allowTrackedGrantCleanup {
		t.Fatalf("expected live destructive reconcile hook call, got %+v", calls[1])
	}
}

func TestGuildTTSAccessReconcileCoalescesStartupSafeRunIntoDestructiveRerun(t *testing.T) {
	b := newTestBot()

	if !b.tryBeginGuildTTSAccessReconcile("guild-1", false) {
		t.Fatal("expected startup-safe reconcile to begin")
	}
	if b.tryBeginGuildTTSAccessReconcile("guild-1", true) {
		t.Fatal("expected destructive reconcile request to coalesce while startup-safe run is active")
	}

	shouldRerun, allowTrackedGrantCleanup := b.finishGuildTTSAccessReconcile("guild-1")
	if !shouldRerun {
		t.Fatal("expected coalesced rerun after startup-safe reconcile")
	}
	if !allowTrackedGrantCleanup {
		t.Fatal("expected live destructive reconcile request to preserve cleanup capability on rerun")
	}

	shouldRerun, allowTrackedGrantCleanup = b.finishGuildTTSAccessReconcile("guild-1")
	if shouldRerun || allowTrackedGrantCleanup {
		t.Fatalf("expected reconcile state to clear after queued rerun, got rerun=%t cleanup=%t", shouldRerun, allowTrackedGrantCleanup)
	}

	b.guildTTSAccessReconcilesMux.Lock()
	defer b.guildTTSAccessReconcilesMux.Unlock()
	if len(b.guildTTSAccessReconciles) != 0 {
		t.Fatalf("expected no remaining guild TTS reconcile state, got %+v", b.guildTTSAccessReconciles)
	}
}

func TestGuildTTSAccessReconcileCoalescesDestructiveRunIntoStartupSafeRerun(t *testing.T) {
	b := newTestBot()

	if !b.tryBeginGuildTTSAccessReconcile("guild-1", true) {
		t.Fatal("expected destructive reconcile to begin")
	}
	if b.tryBeginGuildTTSAccessReconcile("guild-1", false) {
		t.Fatal("expected startup-safe reconcile request to coalesce while destructive run is active")
	}

	shouldRerun, allowTrackedGrantCleanup := b.finishGuildTTSAccessReconcile("guild-1")
	if !shouldRerun {
		t.Fatal("expected coalesced rerun after destructive reconcile")
	}
	if !allowTrackedGrantCleanup {
		t.Fatal("expected destructive cleanup capability to survive startup-safe coalescing")
	}

	shouldRerun, allowTrackedGrantCleanup = b.finishGuildTTSAccessReconcile("guild-1")
	if shouldRerun || allowTrackedGrantCleanup {
		t.Fatalf("expected reconcile state to clear after queued rerun, got rerun=%t cleanup=%t", shouldRerun, allowTrackedGrantCleanup)
	}

	b.guildTTSAccessReconcilesMux.Lock()
	defer b.guildTTSAccessReconcilesMux.Unlock()
	if len(b.guildTTSAccessReconciles) != 0 {
		t.Fatalf("expected no remaining guild TTS reconcile state, got %+v", b.guildTTSAccessReconciles)
	}
}

func TestScheduleGuildTTSAccessReconcileDoesNotRestartAfterLifecycleCancelWithQueuedRerun(t *testing.T) {
	b := newTestBot()
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstReturned := make(chan struct{})
	var reconcileCalls atomic.Int32

	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}

		switch reconcileCalls.Add(1) {
		case 1:
			close(firstStarted)
			<-releaseFirst
			close(firstReturned)
			return nil
		default:
			t.Fatalf("expected queued rerun and post-cancel schedules to stop before a second reconcile run")
			return nil
		}
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode("guild-1", false)

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("expected initial guild TTS reconcile to start")
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode("guild-1", true)

	b.guildTTSAccessReconcilesMux.Lock()
	state := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if state == nil || !state.pending || !state.pendingAllowTrackedGrantCleanup {
		t.Fatalf("expected queued destructive rerun before lifecycle cancellation, got %+v", state)
	}

	b.lifecycleCancel()
	b.scheduleGuildTTSAccessReconcileWithCleanupMode("guild-1", true)
	close(releaseFirst)

	select {
	case <-firstReturned:
	case <-time.After(time.Second):
		t.Fatal("expected initial reconcile to return after release")
	}

	time.Sleep(50 * time.Millisecond)

	if got := reconcileCalls.Load(); got != 1 {
		t.Fatalf("expected exactly one reconcile run after lifecycle cancellation, got %d", got)
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode("guild-1", true)
	time.Sleep(50 * time.Millisecond)

	if got := reconcileCalls.Load(); got != 1 {
		t.Fatalf("expected post-cancel scheduling to create no additional reconcile runs, got %d", got)
	}
	if err := b.backgroundContext().Err(); !stdErrors.Is(err, context.Canceled) {
		t.Fatalf("expected lifecycle context to remain canceled after queued rerun shutdown, got %v", err)
	}
}

func TestStopClearsGuildTTSAccessReconcileStateWhileQueuedRerunPending(t *testing.T) {
	b := newTestBot()
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstReturned := make(chan struct{})
	var reconcileCalls atomic.Int32

	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}

		switch reconcileCalls.Add(1) {
		case 1:
			close(firstStarted)
			<-releaseFirst
			close(firstReturned)
			return nil
		default:
			t.Fatalf("expected Stop to prevent queued guild TTS reruns from starting")
			return nil
		}
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode("guild-1", false)

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("expected initial guild TTS reconcile to start")
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode("guild-1", true)

	b.guildTTSAccessReconcilesMux.Lock()
	state := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if state == nil || !state.pending || !state.pendingAllowTrackedGrantCleanup {
		t.Fatalf("expected queued destructive rerun before stop, got %+v", state)
	}

	b.Stop()

	b.guildTTSAccessReconcilesMux.Lock()
	remaining := len(b.guildTTSAccessReconciles)
	b.guildTTSAccessReconcilesMux.Unlock()
	if remaining != 0 {
		t.Fatalf("expected Stop to clear guild TTS reconcile state immediately, got %d entries", remaining)
	}

	b.scheduleGuildTTSAccessReconcileWithCleanupMode("guild-1", true)
	close(releaseFirst)

	select {
	case <-firstReturned:
	case <-time.After(time.Second):
		t.Fatal("expected in-flight reconcile to return after Stop release")
	}

	time.Sleep(50 * time.Millisecond)

	if got := reconcileCalls.Load(); got != 1 {
		t.Fatalf("expected Stop to prevent additional reconcile runs, got %d", got)
	}

	b.guildTTSAccessReconcilesMux.Lock()
	remaining = len(b.guildTTSAccessReconciles)
	b.guildTTSAccessReconcilesMux.Unlock()
	if remaining != 0 {
		t.Fatalf("expected Stop-cleared guild TTS reconcile state to remain cleared after in-flight reconcile exits, got %d entries", remaining)
	}
}

func TestOnGuildCreateStartupSafeRunCoalescesLiveVoiceStateEvent(t *testing.T) {
	b := newTestBot()
	var liveLookups atomic.Int32
	channelID := "tts-channel"
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected live TTS config lookup guild %s", guildID)
		}
		liveLookups.Add(1)
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	var reconcileCalls int32

	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}

		switch atomic.AddInt32(&reconcileCalls, 1) {
		case 1:
			if allowTrackedGrantCleanup {
				t.Fatal("expected GuildCreate-triggered reconcile to start in startup-safe mode when hydration is unknown")
			}
			close(firstStarted)
			<-releaseFirst
		case 2:
			if !allowTrackedGrantCleanup {
				t.Fatal("expected live voice-state event rerun to preserve destructive cleanup mode")
			}
			select {
			case secondStarted <- struct{}{}:
			default:
			}
		default:
			return fmt.Errorf("unexpected extra reconcile run")
		}

		return nil
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("expected GuildCreate event to start startup-safe reconcile")
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "guild-1"}})
	if got := liveLookups.Load(); got != 1 {
		t.Fatalf("expected live event during startup-safe reconcile to confirm active config, got %d lookups", got)
	}

	select {
	case <-secondStarted:
		t.Fatal("expected live voice-state event to coalesce while startup-safe reconcile is active")
	default:
	}

	b.guildTTSAccessReconcilesMux.Lock()
	state := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if state == nil {
		t.Fatal("expected in-flight guild reconcile state to exist")
	}
	if !state.pending {
		t.Fatal("expected live voice-state event to queue a rerun while guild-create reconcile is active")
	}
	if !state.pendingAllowTrackedGrantCleanup {
		t.Fatal("expected queued rerun to preserve destructive cleanup capability after live voice-state event")
	}

	close(releaseFirst)

	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("expected destructive rerun after guild-create reconcile finishes")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, exists := b.guildTTSAccessReconciles["guild-1"]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.guildTTSAccessReconcilesMux.Lock()
	_, exists := b.guildTTSAccessReconciles["guild-1"]
	b.guildTTSAccessReconcilesMux.Unlock()
	if exists {
		t.Fatal("expected guild reconcile state to clear after upgraded rerun finishes")
	}
	if got := atomic.LoadInt32(&reconcileCalls); got != 2 {
		t.Fatalf("expected exactly two reconciles for GuildCreate plus live voice-state burst, got %d", got)
	}
}

func TestOnGuildCreateCleansUpTrackedGrantAfterHydratedState(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: "tracked-user"}, Roles: []string{chatRoleID}}},
		nil,
	)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup-safe guild-create reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("destructive guild-create reconcile returned error: %v", err)
		}
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected guild-create cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		grants = nil
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("quiet hydrated guild-create should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("quiet hydrated guild-create should not upsert grants: %+v", grant)
		return nil
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{}}})

	if !removed {
		t.Fatal("expected hydrated guild-create reconcile to clean up stale tracked grant")
	}
	if len(grants) != 0 {
		t.Fatalf("expected hydrated guild-create reconcile to delete stale grant, got %+v", grants)
	}
}

func TestGuildAvailableTTSAccessUsesCurrentStateSnapshotForCleanup(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: "tracked-user"}, Roles: []string{chatRoleID}}},
		[]*discordVoiceState{},
	)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		t.Fatalf("hydrated current-state snapshot should not use startup-safe guild-available reconcile for %s", guildID)
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("guild-available reconcile returned error: %v", err)
		}
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected guild-available cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		grants = nil
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("quiet guild-available reconcile should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("quiet guild-available reconcile should not upsert grants: %+v", grant)
		return nil
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if !removed {
		t.Fatal("expected guild-available reconcile to use the current cached snapshot and clean up stale tracked grant")
	}
	if len(grants) != 0 {
		t.Fatalf("expected guild-available reconcile to delete stale tracked grant, got %+v", grants)
	}
}

func TestOnVoiceStateUpdateIgnoresBlankGuildID(t *testing.T) {
	b := newTestBot()
	b.reconcileGuildTTSAccessFn = func(string, bool) error {
		t.Fatal("blank guild ID should not reconcile")
		return nil
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "  "}})
	b.onVoiceStateUpdate(nil)

	time.Sleep(50 * time.Millisecond)

	b.guildTTSAccessReconcilesMux.Lock()
	defer b.guildTTSAccessReconcilesMux.Unlock()
	if len(b.guildTTSAccessReconciles) != 0 {
		t.Fatalf("expected no guild reconcile state for blank guild ID, got %+v", b.guildTTSAccessReconciles)
	}
}

func TestReconcileTTSAccessIgnoresPartialConfig(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: nil, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{
			{GuildID: guildID, UserID: "user-1", RoleID: "role-chat-old"},
			{GuildID: guildID, UserID: "user-2", RoleID: "role-chat-other"},
		}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("partial config should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("partial config should not upsert tracked grants: %+v", grant)
		return nil
	}
	removeCalls := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID] = roleID
		return nil
	}
	deletes := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deletes[userID] = roleID
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(removeCalls) != 2 || removeCalls["user-1"] != "role-chat-old" || removeCalls["user-2"] != "role-chat-other" {
		t.Fatalf("expected partial config to reconcile tracked grants as empty desired set, got removals %v", removeCalls)
	}
	if len(deletes) != 2 || deletes["user-1"] != "role-chat-old" || deletes["user-2"] != "role-chat-other" {
		t.Fatalf("expected partial config tracked deletes to match removals, got %v", deletes)
	}
}

func TestReconcileTTSAccessReturnsCanceledBeforeStartingWhenLifecycleIsCanceled(t *testing.T) {
	b := newTestBot()
	b.lifecycleCancel()
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		t.Fatalf("canceled reconcile should not load TTS config for %s", guildID)
		return nil, nil
	}

	err := b.reconcileGuildTTSAccess("guild-1")
	if !stdErrors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled reconcile to return context.Canceled, got %v", err)
	}
}

func TestReconcileTTSAccessStopsAfterLifecycleCancelDuringTrackedGrantCleanup(t *testing.T) {
	b := newTestBot()
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return nil, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{
			{GuildID: guildID, UserID: "user-1", RoleID: "role-chat-1", State: models.TTSRoleGrantStateTracked},
			{GuildID: guildID, UserID: "user-2", RoleID: "role-chat-2", State: models.TTSRoleGrantStateTracked},
		}, nil
	}
	removeCalls := 0
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls++
		if removeCalls == 1 {
			b.lifecycleCancel()
			return nil
		}
		t.Fatalf("expected reconcile to stop before removing additional roles after cancellation: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleteCalls := 0
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls++
		if guildID != "guild-1" || userID != "user-1" || roleID != "role-chat-1" {
			t.Fatalf("unexpected tracked grant delete after cancellation: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}

	err := b.reconcileGuildTTSAccess("guild-1")
	if !stdErrors.Is(err, context.Canceled) {
		t.Fatalf("expected mid-cleanup cancellation to return context.Canceled, got %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("expected exactly one tracked-role removal before cancellation, got %d", removeCalls)
	}
	if deleteCalls != 1 {
		t.Fatalf("expected only the in-flight tracked grant delete before cancellation, got %d", deleteCalls)
	}
}

func TestLoadPersistentTTSAccessDataReconcilesStartupState(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-1"}, Roles: nil},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-2"}, Roles: nil},
			{GuildID: "guild-1", User: &discordUser{ID: "stale-user"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"role-music-bot"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-2", ChannelID: "voice-2"},
			{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-2"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		blankGuild := "  "
		return []*models.TTSChannel{
			nil,
			{GuildID: blankGuild, Enabled: true},
			{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true},
		}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "stale-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}

	scheduledGuilds := make([]string, 0, 1)
	reconcileStartup := func(guildID string) {
		scheduledGuilds = append(scheduledGuilds, guildID)
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("startup hydrated TTS reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		t.Fatalf("hydrated startup should use full reconcile, got startup-safe schedule for %s", guildID)
	}
	addedRoles := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected startup add args: %s/%s/%s", guildID, userID, roleID)
		}
		addedRoles[userID] = roleID
		return nil
	}
	trackedUpserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.State == models.TTSRoleGrantStateTracked {
			trackedUpserts[grant.UserID] = grant.RoleID
		}
		return nil
	}
	removedRoles := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected startup remove args: %s/%s/%s", guildID, userID, roleID)
		}
		removedRoles[userID] = roleID
		return nil
	}
	deletedGrants := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected startup delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deletedGrants[userID] = roleID
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	if !slices.Equal(scheduledGuilds, []string{"guild-1"}) {
		t.Fatalf("expected only the valid guild to be scheduled at startup, got %v", scheduledGuilds)
	}
	if len(addedRoles) != 2 || addedRoles["listener-1"] != chatRoleID || addedRoles["listener-2"] != chatRoleID {
		t.Fatalf("expected idle startup reconcile to grant chat role to all human voice occupants, got %v", addedRoles)
	}
	if len(trackedUpserts) != 2 || trackedUpserts["listener-1"] != chatRoleID || trackedUpserts["listener-2"] != chatRoleID {
		t.Fatalf("expected idle startup reconcile to track all human startup grants, got %v", trackedUpserts)
	}
	if len(removedRoles) != 1 || removedRoles["stale-user"] != chatRoleID {
		t.Fatalf("expected idle startup reconcile to clean up only stale tracked grants, got %v", removedRoles)
	}
	if len(deletedGrants) != 1 || deletedGrants["stale-user"] != chatRoleID {
		t.Fatalf("expected idle startup reconcile to delete only stale tracked grants, got %v", deletedGrants)
	}
}

func TestLoadPersistentTTSAccessDataBotPresentNarrowsToBotChannelAndRepairsTrackedGrants(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-same"}, Roles: []string{"role-member"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener-other"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "stale-user"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: []string{"role-chat"}},
			{GuildID: "guild-1", User: &discordUser{ID: "music-bot", Bot: true}, Roles: []string{"role-music-bot"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-same", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener-other", ChannelID: "voice-2"},
			{GuildID: "guild-1", UserID: "music-bot", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{
			{GuildID: guildID, UserID: "listener-other", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
			{GuildID: guildID, UserID: "stale-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
		}, nil
	}

	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("startup hydrated reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		t.Fatalf("hydrated startup should use full reconcile, got startup-safe schedule for %s", guildID)
	}
	addedRoles := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected hydrated startup add args: %s/%s/%s", guildID, userID, roleID)
		}
		addedRoles[userID] = roleID
		return nil
	}
	trackedUpserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.State == models.TTSRoleGrantStateTracked {
			trackedUpserts[grant.UserID] = grant.RoleID
		}
		return nil
	}
	removedRoles := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected hydrated startup remove args: %s/%s/%s", guildID, userID, roleID)
		}
		removedRoles[userID] = roleID
		return nil
	}
	deletedGrants := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected hydrated startup delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deletedGrants[userID] = roleID
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	if len(addedRoles) != 1 || addedRoles["listener-same"] != chatRoleID {
		t.Fatalf("expected hydrated startup reconcile to grant only the human in the external bot channel, got %v", addedRoles)
	}
	if len(trackedUpserts) != 1 || trackedUpserts["listener-same"] != chatRoleID {
		t.Fatalf("expected hydrated startup reconcile to track only the human in the external bot channel, got %v", trackedUpserts)
	}
	if len(removedRoles) != 2 || removedRoles["listener-other"] != chatRoleID || removedRoles["stale-user"] != chatRoleID {
		t.Fatalf("expected hydrated startup reconcile to remove only tracked out-of-channel grants, got %v", removedRoles)
	}
	if len(deletedGrants) != 2 || deletedGrants["listener-other"] != chatRoleID || deletedGrants["stale-user"] != chatRoleID {
		t.Fatalf("expected hydrated startup reconcile to delete only tracked out-of-channel grants, got %v", deletedGrants)
	}
}

func TestLoadPersistentTTSAccessDataHydratesSparseStartupStateViaGuildMemberFallback(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	fetchedMembers := make(map[string]int)
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected REST member lookup guild: %s", guildID)
		}
		fetchedMembers[userID]++
		switch userID {
		case "bot-holder":
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID, Bot: true}, Roles: []string{"role-bot"}}, nil
		case "listener":
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
		default:
			t.Fatalf("unexpected REST member lookup user: %s", userID)
			return nil, nil
		}
	}

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return nil, nil
	}

	addedRoles := make(map[string]string)
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup sparse-state reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addedRoles[userID] = roleID
		return nil
	}
	trackedUpserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.State == models.TTSRoleGrantStateTracked {
			trackedUpserts[grant.UserID] = grant.RoleID
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup sparse-state reconcile should not remove roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup sparse-state reconcile should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	if len(fetchedMembers) != 1 || fetchedMembers["listener"] != 1 {
		t.Fatalf("expected sparse startup reconcile to hydrate the sparse listener, got %v", fetchedMembers)
	}
	if len(addedRoles) != 1 || addedRoles["listener"] != chatRoleID {
		t.Fatalf("expected sparse startup reconcile to grant the hydrated listener, got %v", addedRoles)
	}
	if len(trackedUpserts) != 1 || trackedUpserts["listener"] != chatRoleID {
		t.Fatalf("expected sparse startup reconcile to track the hydrated listener grant, got %v", trackedUpserts)
	}
}

func TestLoadPersistentTTSAccessDataHydratesSparseCachedManualGrantHolderBeforeStartupReconcile(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: nil},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "manual-holder", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup sparse cached manual-holder reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || userID != "manual-holder" {
			t.Fatalf("unexpected startup sparse-manual hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{chatRoleID}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup sparse cached manual holder should not trigger add: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("startup sparse cached manual holder should not claim ownership: %+v", grant)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup sparse cached manual holder should not remove role: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup sparse cached manual holder should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if hydrationCalls != 1 {
		t.Fatalf("expected one startup hydration lookup for sparse cached manual holder, got %d", hydrationCalls)
	}
}

func TestLoadPersistentTTSAccessDataDoesNotRemoveTrackedGrantsWhenVoiceStateCacheIsCold(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return []string{"guild-1"}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	startupSchedules := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		t.Fatalf("cold startup cache should not schedule destructive reconcile without voice-state evidence: %s", guildID)
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected cold-start startup reconcile guild %s", guildID)
		}
		startupSchedules++
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("cold startup cache should not grant roles without voice-state evidence: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("cold startup cache should not mutate tracked grants: %+v", grant)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("cold startup cache must not strip tracked grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("cold startup cache must not delete tracked grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if startupSchedules != 1 {
		t.Fatalf("expected cold startup cache to schedule one startup-safe retry, got %d", startupSchedules)
	}
}

func TestLoadPersistentTTSAccessDataSchedulesRecoveryOnlyGuilds(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) { return nil, nil }
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantRecoveryGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	startupSchedules := 0
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected recovery-only startup reconcile guild %s", guildID)
		}
		startupSchedules++
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		t.Fatalf("recovery-only startup should use startup-safe reconcile, got %s", guildID)
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if startupSchedules != 1 {
		t.Fatalf("expected one startup reconcile for recovery-only guild, got %d", startupSchedules)
	}
}

func TestLoadPersistentTTSAccessDataSchedulesReceiptOnlyGuilds(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) { return nil, nil }
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantRecoveryGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantReceiptGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	startupSchedules := 0
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected receipt-only startup reconcile guild %s", guildID)
		}
		startupSchedules++
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		t.Fatalf("receipt-only startup should use startup-safe reconcile, got %s", guildID)
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if startupSchedules != 1 {
		t.Fatalf("expected one startup reconcile for receipt-only guild, got %d", startupSchedules)
	}
}

func TestLoadPersistentTTSAccessDataSchedulesJournalOnlyGuilds(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) { return nil, nil }
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantRecoveryGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantReceiptGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantJournalGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	startupSchedules := 0
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) { startupSchedules++ }
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		t.Fatalf("journal-only startup should use startup-safe reconcile, got %s", guildID)
	}
	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if startupSchedules != 1 {
		t.Fatalf("expected one startup reconcile for journal-only guild, got %d", startupSchedules)
	}
}

func TestLoadPersistentTTSAccessDataDeduplicatesGuildAcrossMarkerLists(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) { return nil, nil }
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	b.listAllTTSRoleGrantRecoveryGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	b.listAllTTSRoleGrantReceiptGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	b.listAllTTSRoleGrantJournalGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	startupSchedules := 0
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected deduplicated startup reconcile guild %s", guildID)
		}
		startupSchedules++
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		t.Fatalf("marker-list startup should use startup-safe reconcile, got %s", guildID)
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if startupSchedules != 1 {
		t.Fatalf("expected one startup reconcile across duplicated marker lists, got %d", startupSchedules)
	}
}

func TestLoadPersistentTTSAccessDataContinuesWhenJournalGuildListFails(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) { return nil, nil }
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	b.listAllTTSRoleGrantRecoveryGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantReceiptGuildIDsFn = func() ([]string, error) { return nil, nil }
	b.listAllTTSRoleGrantJournalGuildIDsFn = func() ([]string, error) { return nil, fmt.Errorf("corrupt journal") }
	startupSchedules := 0
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected startup reconcile guild %s", guildID)
		}
		startupSchedules++
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		t.Fatalf("db-backed startup load should still use startup-safe reconcile, got %s", guildID)
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if startupSchedules != 1 {
		t.Fatalf("expected db-backed tracked-grant guild to still schedule startup reconcile, got %d", startupSchedules)
	}
	state := b.ttsAccessInterestedGuilds["guild-1"]
	if !state.hasTrackedGrant {
		t.Fatal("expected db-backed tracked-grant interest to survive journal-list failure")
	}
}

func TestTriggerTTSAccessReconcileAfterConfigSaveUsesLiveSchedulingWhenStartupDisabled(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
	liveSchedules := 0
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		t.Fatalf("config-save reconcile should not use startup-safe scheduling, got %s", guildID)
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected live reconcile guild %s", guildID)
		}
		liveSchedules++
	}

	b.triggerTTSAccessReconcileAfterConfigSave("guild-1")

	if liveSchedules != 1 {
		t.Fatalf("expected config-save reconcile trigger to use live scheduling once, got %d", liveSchedules)
	}
}

func TestOnGuildCreateReconcilesHydratedVoiceStateAfterColdStartup(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil},
		},
		nil,
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return nil, nil
	}

	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup-safe hydrate reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	addedRoles := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected guild-create add args: %s/%s/%s", guildID, userID, roleID)
		}
		addedRoles[userID] = roleID
		return nil
	}
	trackedUpserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.State == models.TTSRoleGrantStateTracked {
			trackedUpserts[grant.UserID] = grant.RoleID
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("guild-create hydration should not remove roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("guild-create hydration should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if len(addedRoles) != 0 {
		t.Fatalf("expected cold startup reconcile to defer grants until guild hydration, got %v", addedRoles)
	}

	hydratedVoiceStates := []*discordVoiceState{
		{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
		{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
	}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: hydratedVoiceStates}); err != nil {
		t.Fatalf("failed to hydrate guild state: %v", err)
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1", VoiceStates: hydratedVoiceStates}})

	if len(addedRoles) != 1 || addedRoles["listener"] != chatRoleID {
		t.Fatalf("expected hydrated active reconcile to grant chat role only to the human bot-channel occupant, got %v", addedRoles)
	}
	if len(trackedUpserts) != 1 || trackedUpserts["listener"] != chatRoleID {
		t.Fatalf("expected hydrated active reconcile to track only the human bot-channel occupant, got %v", trackedUpserts)
	}
}

func TestOnGuildCreateSkipsTTSReconcileWithoutPersistedInterestAfterLoad(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(string) {
		scheduled++
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 0 {
		t.Fatalf("expected no guild-create TTS reconcile without persisted interest, got %d schedules", scheduled)
	}
}

func TestOnGuildCreateSchedulesTTSReconcileWithPersistedActiveConfigInterestAfterLoad(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		channelID := "tts-channel"
		externalBotUserID := "bot-1"
		chatRoleID := "role-1"
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	scheduled = 0

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected exactly one guild-create TTS reconcile for persisted active config interest, got %d", scheduled)
	}
}

func TestOnGuildCreateSchedulesTTSReconcileWithPersistedTrackedGrantInterestAfterLoad(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return []string{"guild-1"}, nil
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	scheduled = 0

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected exactly one guild-create TTS reconcile for persisted tracked-grant interest, got %d", scheduled)
	}
}

func TestOnGuildCreateFailsOpenAfterFieldScopedConfigRefreshFailure(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	chatRoleID := "role-chat"
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		if guildID != "guild-1" || roleID != chatRoleID {
			t.Fatalf("unexpected field upsert args: %s/%s", guildID, roleID)
		}
		return nil
	}
	configLookups := 0
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		configLookups++
		return nil, fmt.Errorf("refresh failed")
	}
	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	if err := b.upsertTTSChatRoleID("guild-1", chatRoleID); err != nil {
		t.Fatalf("upsertTTSChatRoleID returned error: %v", err)
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected guild-create to fail open after field-scoped config refresh failure, got %d schedules", scheduled)
	}
	if configLookups != 1 {
		t.Fatalf("expected exactly 1 config lookup for the failed post-write refresh, got %d", configLookups)
	}
}

func TestOnGuildCreateFailsOpenBeforePersistentInterestLoads(t *testing.T) {
	b := newTestBot()
	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(string) {
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected guild-create to fail open before persisted interest is loaded, got %d schedules", scheduled)
	}
}

func TestLoadPersistentTTSAccessDataPreservesActiveConfigWriteDuringReload(t *testing.T) {
	b := newTestBot()
	loadStarted := make(chan struct{})
	allowLoadToFinish := make(chan struct{})
	loadDone := make(chan error, 1)

	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		close(loadStarted)
		<-allowLoadToFinish
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	channelID := "channel-1"
	externalBotUserID := "bot-1"
	chatRoleID := "role-1"
	b.replaceTTSChannelConfigFn = func(config *models.TTSChannelConfig) error {
		if config == nil {
			t.Fatal("expected active TTS config write during reload")
		}
		if config.GuildID != "guild-1" {
			t.Fatalf("unexpected replace config guild during reload: %s", config.GuildID)
		}
		if config.ChannelID == nil || *config.ChannelID != channelID || config.ExternalBotUserID == nil || *config.ExternalBotUserID != externalBotUserID || config.ChatRoleID == nil || *config.ChatRoleID != chatRoleID || !config.Enabled {
			t.Fatalf("unexpected active config write during reload: %+v", config)
		}
		return nil
	}

	go func() {
		loadDone <- b.loadPersistentTTSAccessData()
	}()

	<-loadStarted
	if err := b.replaceTTSChannelConfigFn(&models.TTSChannelConfig{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}); err != nil {
		t.Fatalf("replaceTTSChannelConfigFn returned error during reload: %v", err)
	}
	hasConfig, _, _ := activeTTSAccessConfigIDs(&models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true})
	b.setTTSAccessGuildConfigInterest("guild-1", hasConfig)
	close(allowLoadToFinish)

	if err := <-loadDone; err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected guild-create reconcile to preserve active config interest written during reload, got %d schedules", scheduled)
	}
}

func TestUpsertTTSExternalBotUserIDCancelsSelfModeTTSSessionAndDisconnects(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))

	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild lookup: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		if guildID != "guild-1" || userID != "external-bot" {
			t.Fatalf("unexpected selected-bot upsert args: %s/%s", guildID, userID)
		}
		selectedBotUserID = userID
		return nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case cancelled <- struct{}{}:
		default:
		}
		return ctx.Err()
	}

	manager := b.getTTSSessionManager()

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for self-mode playback to start")
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}

	if err := b.upsertTTSExternalBotUserID("guild-1", "external-bot"); err != nil {
		t.Fatalf("upsertTTSExternalBotUserID returned error: %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected self-mode session context to be cancelled after switching to external bot")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, ok := manager.sessionSnapshot("guild-1")
		if !ok {
			if conn.disconnectCalls.Load() != 1 {
				t.Fatalf("expected one voice disconnect after external-bot switch, got %d", conn.disconnectCalls.Load())
			}
			if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
				t.Fatalf("expected no locked voice channel after cancellation, got %q", got)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected external-bot switch to clear the in-memory TTS session")
}

func TestReplaceTTSChannelConfigCancelsSelfModeTTSSessionAndDisconnects(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))

	selectedBotUserID := "poolbot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ChatRoleID: &chatRoleID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.replaceTTSChannelConfigFn = func(config *models.TTSChannelConfig) error {
		if config == nil {
			t.Fatal("expected replacement config")
		}
		selectedBotUserID = *config.ExternalBotUserID
		return nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case cancelled <- struct{}{}:
		default:
		}
		return ctx.Err()
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for self-mode playback to start")
	}

	externalBotUserID := "external-bot"
	previousSelectedBotUserID, previousLookupErr := b.currentSelectedTTSBotUserID("guild-1")
	if err := b.replaceTTSChannelConfigFn(&models.TTSChannelConfig{GuildID: "guild-1", ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}); err != nil {
		t.Fatalf("replaceTTSChannelConfigFn returned error: %v", err)
	}
	b.invalidateTTSChannelConfigCache("guild-1")
	hasConfig, _, _ := activeTTSAccessConfigIDs(&models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true})
	b.setTTSAccessGuildConfigInterest("guild-1", hasConfig)
	b.cancelSelfModeTTSIfDeselected("guild-1", previousSelectedBotUserID, normalizeOptionalString(&externalBotUserID), previousLookupErr != nil)

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected replaceTTSChannelConfig to cancel active self-mode session")
	}
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one voice disconnect after replaceTTSChannelConfig, got %d", conn.disconnectCalls.Load())
	}
}

func TestBotStopCancelsTTSSessionWorkersAndDisconnectsVoice(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case cancelled <- struct{}{}:
		default:
		}
		return ctx.Err()
	}

	closed := false
	b.sessionCloseFn = func() error {
		closed = true
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session before stop")
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}

	b.Stop()

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected Bot.Stop to cancel active guild TTS workers")
	}
	if !closed {
		t.Fatal("expected Bot.Stop to close the Discord session")
	}
	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected Bot.Stop to disconnect active TTS voice connection once, got %d", conn.disconnectCalls.Load())
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("expected no locked voice channel after Bot.Stop, got %q", got)
	}
}

func TestOnVoiceStateUpdateCancelsTTSSessionWhenBotBecomesAlone(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot became alone, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateKeepsTTSSessionWhenHumanListenerRemains(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
		{GuildID: "guild-1", UserID: "user-2", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-2", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-2", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-2", Bot: false}}},
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	})

	time.Sleep(50 * time.Millisecond)
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected active TTS session to remain while another human listener is still present")
	}
	if conn.disconnectCalls.Load() != 0 {
		t.Fatalf("expected no disconnect while another human remains, got %d", conn.disconnectCalls.Load())
	}

	manager.CancelGuild("guild-1")
	awaitTTSSessionClear(t, manager, "guild-1")
}

func TestOnVoiceStateUpdateCancelsTTSSessionWhenBotLeavesTargetChannel(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot left target channel, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateCancelsTTSSessionWhenBotLeavesTargetChannelWithoutVoiceStateSnapshot(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot left target channel without current snapshot, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateCancelsConnectedTTSSessionWhenBotMovesWithoutBeforeUpdate(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot moved away from target channel without before snapshot, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateKeepsReservedTTSSessionWhenBotNotYetPresent(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}},
		{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	playbackBlocked := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		<-playbackBlocked
		return context.Canceled
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-reserved", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateReserved)

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	})

	time.Sleep(50 * time.Millisecond)
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected reserved TTS session to remain while bot is not yet present in voice")
	}

	close(playbackBlocked)
	awaitTTSSessionClear(t, manager, "guild-1")
}

func TestOnVoiceStateUpdateKeepsReservedOrConnectingTTSSessionWhenBotMoveLacksBeforeUpdate(t *testing.T) {
	tests := []struct {
		name           string
		awaitState     ttsSessionState
		runPlaybackJob func(*ttsSessionPlaybackControl, <-chan struct{})
	}{
		{
			name:       "reserved",
			awaitState: ttsSessionStateReserved,
			runPlaybackJob: func(_ *ttsSessionPlaybackControl, playbackBlocked <-chan struct{}) {
				<-playbackBlocked
			},
		},
		{
			name:       "connecting",
			awaitState: ttsSessionStateConnecting,
			runPlaybackJob: func(control *ttsSessionPlaybackControl, playbackBlocked <-chan struct{}) {
				control.SetConnecting()
				<-playbackBlocked
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
			session := newTestSessionWithUser("poolbot", "PoolBot", true)
			bindTestDiscordSession(b, session)

			selectedBotUserID := "poolbot"
			channelID := "tts-text"
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
			}
			b.scheduleGuildTTSAccessReconcileFn = func(string) {}

			if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
				{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}},
				{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
			}}); err != nil {
				t.Fatalf("failed to seed guild state: %v", err)
			}

			playbackBlocked := make(chan struct{})
			b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
				tt.runPlaybackJob(control, playbackBlocked)
				return context.Canceled
			}

			manager := b.getTTSSessionManager()
			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-state", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			awaitPlaybackState(t, manager, "guild-1", tt.awaitState)

			guild, err := session.State.Guild("guild-1")
			if err != nil {
				t.Fatalf("failed to fetch seeded guild state: %v", err)
			}
			guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}}}

			b.onVoiceStateUpdate(&discordVoiceStateUpdate{
				VoiceState: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
			})

			time.Sleep(50 * time.Millisecond)
			if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
				t.Fatalf("expected %s TTS session to remain while bot move lacked before snapshot", tt.awaitState)
			}

			close(playbackBlocked)
			awaitTTSSessionClear(t, manager, "guild-1")
		})
	}
}

func TestOnVoiceStateUpdateKeepsConnectingTTSSessionWhenBotNotYetPresent(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}},
		{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	playbackBlocked := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnecting()
		<-playbackBlocked
		return context.Canceled
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-connecting", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnecting)

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	})

	time.Sleep(50 * time.Millisecond)
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected connecting TTS session to remain while bot is not yet present in voice")
	}

	close(playbackBlocked)
	awaitTTSSessionClear(t, manager, "guild-1")
}

func TestLoadPersistentTTSAccessDataIgnoresPartialConfigWriteDuringReload(t *testing.T) {
	b := newTestBot()
	loadStarted := make(chan struct{})
	allowLoadToFinish := make(chan struct{})
	loadDone := make(chan error, 1)

	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		close(loadStarted)
		<-allowLoadToFinish
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected upsert args during reload: %s/%s", guildID, channelID)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild during partial write reload: %s", guildID)
		}
		channelID := "channel-1"
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, Enabled: true}, nil
	}

	go func() {
		loadDone <- b.loadPersistentTTSAccessData()
	}()

	<-loadStarted
	if err := b.upsertTTSChannelID("guild-1", "channel-1"); err != nil {
		t.Fatalf("upsertTTSChannelID returned error during reload: %v", err)
	}
	close(allowLoadToFinish)

	if err := <-loadDone; err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 0 {
		t.Fatalf("expected guild-create to ignore partial config interest written during reload, got %d schedules", scheduled)
	}
}

func TestLoadPersistentTTSAccessDataAppliesPartialConfigWriteOverStaleLoadedActiveConfig(t *testing.T) {
	b := newTestBot()
	loadStarted := make(chan struct{})
	allowLoadToFinish := make(chan struct{})
	loadDone := make(chan error, 1)

	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		close(loadStarted)
		<-allowLoadToFinish
		channelID := "channel-1"
		externalBotUserID := "bot-1"
		chatRoleID := "role-1"
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	b.replaceTTSChannelConfigFn = func(config *models.TTSChannelConfig) error {
		if config == nil {
			t.Fatal("expected partial config write during reload")
		}
		if config.GuildID != "guild-1" {
			t.Fatalf("unexpected replace config guild during reload: %s", config.GuildID)
		}
		if config.ChannelID == nil || *config.ChannelID != "channel-2" || config.ExternalBotUserID != nil || config.ChatRoleID != nil || !config.Enabled {
			t.Fatalf("unexpected partial config write during reload: %+v", config)
		}
		return nil
	}

	go func() {
		loadDone <- b.loadPersistentTTSAccessData()
	}()

	<-loadStarted
	channelID := "channel-2"
	if err := b.replaceTTSChannelConfigFn(&models.TTSChannelConfig{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}); err != nil {
		t.Fatalf("replaceTTSChannelConfigFn returned error during reload: %v", err)
	}
	hasConfig, _, _ := activeTTSAccessConfigIDs(&models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true})
	b.setTTSAccessGuildConfigInterest("guild-1", hasConfig)
	close(allowLoadToFinish)

	if err := <-loadDone; err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 0 {
		t.Fatalf("expected partial config write during reload to override stale loaded active config interest, got %d schedules", scheduled)
	}
}

func TestLoadPersistentTTSAccessDataPreservesTrackedGrantWriteDuringReload(t *testing.T) {
	b := newTestBot()
	loadStarted := make(chan struct{})
	allowLoadToFinish := make(chan struct{})
	loadDone := make(chan error, 1)

	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		close(loadStarted)
		<-allowLoadToFinish
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant == nil || grant.GuildID != "guild-1" || grant.UserID != "user-1" || grant.RoleID != "role-1" {
			t.Fatalf("unexpected tracked grant during reload: %+v", grant)
		}
		return nil
	}

	go func() {
		loadDone <- b.loadPersistentTTSAccessData()
	}()

	<-loadStarted
	if err := b.upsertTTSRoleGrant(&models.TTSRoleGrant{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStateTracked}); err != nil {
		t.Fatalf("upsertTTSRoleGrant returned error during reload: %v", err)
	}
	close(allowLoadToFinish)

	if err := <-loadDone; err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected guild-create reconcile to preserve tracked-grant interest written during reload, got %d schedules", scheduled)
	}
}

func TestLoadPersistentTTSAccessDataPreservesStaleConfigInterestWriteDuringReload(t *testing.T) {
	b := newTestBot()
	loadStarted := make(chan struct{})
	allowLoadToFinish := make(chan struct{})
	loadDone := make(chan error, 1)

	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		close(loadStarted)
		<-allowLoadToFinish
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return nil, nil
	}
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error {
		if guildID != "guild-1" || roleID != "role-1" {
			t.Fatalf("unexpected chat-role upsert during reload: %s/%s", guildID, roleID)
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild during stale write reload: %s", guildID)
		}
		return nil, fmt.Errorf("refresh failed")
	}

	go func() {
		loadDone <- b.loadPersistentTTSAccessData()
	}()

	<-loadStarted
	if err := b.upsertTTSChatRoleID("guild-1", "role-1"); err != nil {
		t.Fatalf("upsertTTSChatRoleID returned error during reload: %v", err)
	}
	close(allowLoadToFinish)

	if err := <-loadDone; err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected guild-create reconcile to preserve stale config interest written during reload, got %d schedules", scheduled)
	}
}

func TestSetTTSAccessGuildTrackedGrantInterestDoesNotDropStaleConfigInterest(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.markTTSAccessGuildConfigInterestStale("guild-1")

	b.ttsAccessInterestedGuildsMux.Lock()
	state := b.ttsAccessInterestedGuilds["guild-1"]
	state.hasTrackedGrant = false
	state.grantInterestTouched = true
	b.ttsAccessInterestedGuilds["guild-1"] = state
	b.ttsAccessInterestedGuildsMux.Unlock()

	b.ttsAccessInterestedGuildsMux.RLock()
	shouldSchedule := b.ttsAccessInterestedGuilds["guild-1"].configInterestStale || b.ttsAccessInterestedGuilds["guild-1"].hasConfig || b.ttsAccessInterestedGuilds["guild-1"].hasTrackedGrant
	b.ttsAccessInterestedGuildsMux.RUnlock()
	if !shouldSchedule {
		t.Fatal("expected stale config interest to keep guild-create scheduling enabled after tracked-grant cleanup")
	}
	b.ttsAccessInterestedGuildsMux.RLock()
	state, ok := b.ttsAccessInterestedGuilds["guild-1"]
	b.ttsAccessInterestedGuildsMux.RUnlock()
	if !ok {
		t.Fatal("expected stale config interest entry to remain in cache")
	}
	if !state.configInterestStale {
		t.Fatal("expected stale config interest flag to remain set")
	}
}

func TestReplaceTTSChannelConfigClearsStaleConfigInterest(t *testing.T) {
	b := newTestBot()
	b.ttsAccessInterestedGuildsReady = true
	b.markTTSAccessGuildConfigInterestStale("guild-1")
	b.replaceTTSChannelConfigFn = func(config *models.TTSChannelConfig) error {
		if config == nil || config.GuildID != "guild-1" {
			t.Fatalf("unexpected replace config args: %+v", config)
		}
		return nil
	}
	channelID := "channel-1"

	if err := b.replaceTTSChannelConfigFn(&models.TTSChannelConfig{GuildID: "guild-1", ChannelID: &channelID, Enabled: true}); err != nil {
		t.Fatalf("replaceTTSChannelConfigFn returned error: %v", err)
	}
	hasConfig, _, _ := activeTTSAccessConfigIDs(&models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, Enabled: true})
	b.setTTSAccessGuildConfigInterest("guild-1", hasConfig)

	b.ttsAccessInterestedGuildsMux.RLock()
	shouldSchedule := b.ttsAccessInterestedGuilds["guild-1"].configInterestStale || b.ttsAccessInterestedGuilds["guild-1"].hasConfig || b.ttsAccessInterestedGuilds["guild-1"].hasTrackedGrant
	b.ttsAccessInterestedGuildsMux.RUnlock()
	if shouldSchedule {
		t.Fatal("expected successful partial config write to clear stale fail-open state")
	}
	b.ttsAccessInterestedGuildsMux.RLock()
	_, ok := b.ttsAccessInterestedGuilds["guild-1"]
	b.ttsAccessInterestedGuildsMux.RUnlock()
	if ok {
		t.Fatal("expected known-uninterested guild to be removed from ready cache after stale state clears")
	}
}

func TestLoadPersistentTTSAccessDataAppliesTrackedGrantDeleteOverStaleLoadedInterest(t *testing.T) {
	b := newTestBot()
	loadStarted := make(chan struct{})
	allowLoadToFinish := make(chan struct{})
	loadDone := make(chan error, 1)
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStateTracked}}

	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		close(loadStarted)
		<-allowLoadToFinish
		return []string{"guild-1"}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild during delete reload: %s", guildID)
		}
		return grants, nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "user-1" || roleID != "role-1" {
			t.Fatalf("unexpected tracked-grant delete during reload: %s/%s/%s", guildID, userID, roleID)
		}
		filtered := grants[:0]
		for _, grant := range grants {
			if grant != nil && grant.GuildID == guildID && grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}

	go func() {
		loadDone <- b.loadPersistentTTSAccessData()
	}()

	<-loadStarted
	if err := b.deleteTTSRoleGrant("guild-1", "user-1", "role-1"); err != nil {
		t.Fatalf("deleteTTSRoleGrant returned error during reload: %v", err)
	}
	close(allowLoadToFinish)

	if err := <-loadDone; err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild reconcile schedule for %s", guildID)
		}
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild startup schedule for %s", guildID)
		}
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 0 {
		t.Fatalf("expected tracked-grant delete during reload to override stale loaded grant interest, got %d schedules", scheduled)
	}
}

func TestOnGuildCreateFailsOpenAfterPersistentInterestReloadError(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, fmt.Errorf("boom")
	}

	if err := b.loadPersistentTTSAccessData(); err == nil {
		t.Fatal("expected persistent interest reload to fail")
	}

	scheduled := 0
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		scheduled++
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(string) {
		scheduled++
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1"}})

	if scheduled != 1 {
		t.Fatalf("expected guild-create to fail open after persistent interest reload error, got %d schedules", scheduled)
	}
}

func TestStartupTTSReconcileRemovesTrackedGrantsForIncompleteConfig(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: []string{"role-chat"}}},
		nil,
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, Enabled: true}}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: "role-chat"}}, nil
	}
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup incomplete-config reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("incomplete startup config should not grant roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("incomplete startup config should not claim grants: %+v", grant)
		return nil
	}
	removeCalls := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" {
			t.Fatalf("unexpected remove guild %s", guildID)
		}
		removeCalls[userID] = roleID
		return nil
	}
	deletedGrants := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" {
			t.Fatalf("unexpected delete guild %s", guildID)
		}
		deletedGrants[userID] = roleID
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}

	if len(removeCalls) != 1 || removeCalls["tracked-user"] != "role-chat" {
		t.Fatalf("expected incomplete startup config to remove only tracked grants, got %v", removeCalls)
	}
	if len(deletedGrants) != 1 || deletedGrants["tracked-user"] != "role-chat" {
		t.Fatalf("expected incomplete startup config to delete only tracked grants, got %v", deletedGrants)
	}
}

func TestLoadPersistentTTSAccessDataDeletesTrackedGrantAfterUnknownGuildCleanupFailure(t *testing.T) {
	b := newTestBot()
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return nil, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return []string{"missing-guild"}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "missing-guild" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return nil, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "missing-guild" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
	}
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup unknown-guild reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	removeCalls := 0
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls++
		if guildID != "missing-guild" || userID != "tracked-user" || roleID != "role-chat" {
			t.Fatalf("unexpected unknown-guild cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		return &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusNotFound},
			Message:  &discordAPIErrorMessage{Code: discordErrCodeUnknownGuild, Message: "Unknown Guild"},
		}
	}
	deleted := false
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "missing-guild" || userID != "tracked-user" || roleID != "role-chat" {
			t.Fatalf("unexpected unknown-guild tracked-grant delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deleted = true
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup unknown-guild cleanup should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("startup unknown-guild cleanup should not upsert grants: %+v", grant)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one unknown-guild cleanup attempt, got %d", removeCalls)
	}
	if !deleted {
		t.Fatal("expected startup unknown-guild cleanup failure to still delete stale tracked grant")
	}
}

func TestReconcileTTSAccessTreatsMissingActiveUnknownGuildAsInactiveForCleanup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("expected GET for guild lookup, got %s", r.Method)
		}
		if r.URL.Path != "/guilds/missing-guild" {
			t.Fatalf("unexpected guild lookup path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		if err := json.NewEncoder(w).Encode(map[string]any{"message": "Unknown Guild", "code": discordErrCodeUnknownGuild}); err != nil {
			t.Fatalf("failed to encode unknown guild response: %v", err)
		}
	}))
	defer server.Close()

	originalGuildsEndpoint := discordEndpointGuilds
	defer func() { discordEndpointGuilds = originalGuildsEndpoint }()
	discordEndpointGuilds = server.URL + "/guilds/"

	session, err := newDiscordSession("Bot token")
	if err != nil {
		t.Fatalf("discord.New returned error: %v", err)
	}
	session.Client = server.Client()
	session.State = newDiscordState()

	b := newTestBot()
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "missing-guild" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "missing-guild" {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	removeCalls := 0
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls++
		if guildID != "missing-guild" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected remove args: %s/%s/%s", guildID, userID, roleID)
		}
		return &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusNotFound},
			Message:  &discordAPIErrorMessage{Code: discordErrCodeUnknownGuild, Message: "Unknown Guild"},
		}
	}
	deleted := false
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "missing-guild" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deleted = true
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("missing unknown guild should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("missing unknown guild should not upsert grants: %+v", grant)
		return nil
	}

	if err := b.reconcileGuildTTSAccessWithCleanupMode("missing-guild", false); err != nil {
		t.Fatalf("reconcileGuildTTSAccessWithCleanupMode returned error: %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one tracked-grant cleanup attempt, got %d", removeCalls)
	}
	if !deleted {
		t.Fatal("expected reconcile to delete the stale tracked grant for an unknown active guild")
	}
}

func TestComputeDesiredTTSAccessMembersClassifiesMissingStateCacheAsRetryable(t *testing.T) {
	b := &Bot{}

	_, _, _, _, err := b.computeDesiredTTSAccessMembers(context.Background(), "guild-1", "bot-holder")
	if !stdErrors.Is(err, errTTSAccessCachedGuildStateUnavailable) {
		t.Fatalf("expected missing state cache to be retryable, got %v", err)
	}
}

func TestReconcileTTSAccessKeepsActiveConfigWhenGuildFetchSucceedsAfterCacheMiss(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("expected GET for guild lookup, got %s", r.Method)
		}
		if r.URL.Path != "/guilds/guild-1" {
			t.Fatalf("unexpected guild lookup path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(&discordGuild{ID: "guild-1"}); err != nil {
			t.Fatalf("failed to encode guild response: %v", err)
		}
	}))
	defer server.Close()

	originalGuildsEndpoint := discordEndpointGuilds
	defer func() { discordEndpointGuilds = originalGuildsEndpoint }()
	discordEndpointGuilds = server.URL + "/guilds/"

	session, err := newDiscordSession("Bot token")
	if err != nil {
		t.Fatalf("discord.New returned error: %v", err)
	}
	session.Client = server.Client()
	session.State = newDiscordState()

	b := newTestBot()
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("reachable guild cache miss should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("reachable guild cache miss should not upsert grants: %+v", grant)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("reachable guild cache miss should not remove roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("reachable guild cache miss should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	var retryableMemberResolutionErr *retryableTTSAccessMemberResolutionError
	err = b.reconcileGuildTTSAccessWithCleanupMode("guild-1", false)
	if !stdErrors.As(err, &retryableMemberResolutionErr) {
		t.Fatalf("expected retryable member-resolution error when guild exists but cache is cold, got %v", err)
	}
}

func TestRunPersistentDataRecoveryRetriesTTSAccessLoad(t *testing.T) {
	b := newTestBot()
	var cleanupLoads int32
	var ttsLoads int32
	waitStarted := make(chan struct{}, 1)
	releaseWait := make(chan struct{})
	done := make(chan struct{})

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		atomic.AddInt32(&cleanupLoads, 1)
		return nil, nil
	}
	b.loadPersistentTTSAccessDataFn = func() error {
		call := atomic.AddInt32(&ttsLoads, 1)
		if call == 1 {
			return fmt.Errorf("temporary TTS startup failure")
		}
		return nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		select {
		case <-releaseWait:
			return true
		case <-ctx.Done():
			return false
		}
	}

	go func() {
		defer close(done)
		b.runPersistentDataRecovery(context.Background())
	}()

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected TTS startup load failure to trigger persistent-data retry")
	}

	close(releaseWait)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected persistent-data recovery to finish after TTS startup retry succeeded")
	}

	if got := atomic.LoadInt32(&cleanupLoads); got != 2 {
		t.Fatalf("expected cleanup startup load to retry alongside TTS access load, got %d attempts", got)
	}
	if got := atomic.LoadInt32(&ttsLoads); got != 2 {
		t.Fatalf("expected TTS startup load to retry once after failure, got %d attempts", got)
	}
}

func TestRunGuildTTSAccessRetriesTransientTrackedGrantCleanupFailure(t *testing.T) {
	b := newTestBot()
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return nil, nil
	}
	grants := []*models.TTSRoleGrant{
		{GuildID: "guild-1", UserID: "retry-user", RoleID: "role-chat-retry"},
		{GuildID: "guild-1", UserID: "cleanup-user", RoleID: "role-chat-cleanup"},
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}

	removeCalls := make(map[string]int)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID]++
		if userID == "retry-user" {
			if removeCalls[userID] == 1 {
				return fmt.Errorf("discord remove failed")
			}
		} else if userID != "cleanup-user" {
			return fmt.Errorf("discord remove failed")
		}
		return nil
	}
	deletedGrants := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deletedGrants[userID] = roleID
		filtered := grants[:0]
		for _, grant := range grants {
			if grant == nil || grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if delay != computeTimerRetryDelay(0) {
			t.Fatalf("expected first retry delay %v, got %v", computeTimerRetryDelay(0), delay)
		}
		return true
	}

	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", false); err != nil {
		t.Fatalf("runGuildTTSAccessReconcile returned error: %v", err)
	}

	if len(removeCalls) != 2 || removeCalls["retry-user"] != 2 || removeCalls["cleanup-user"] != 1 {
		t.Fatalf("expected retry-user cleanup to retry once and cleanup-user to run once, got %v", removeCalls)
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait after transient cleanup failure, got %d", waitCalls)
	}
	if len(deletedGrants) != 2 || deletedGrants["cleanup-user"] != "role-chat-cleanup" || deletedGrants["retry-user"] != "role-chat-retry" {
		t.Fatalf("expected both tracked grants to be deleted after retryable cleanup recovered, got %v", deletedGrants)
	}
	if len(grants) != 0 {
		t.Fatalf("expected cleanup retry to drain tracked grants, got %+v", grants)
	}
}

func TestRunGuildTTSAccessRetryLogPreservesGrantAddContext(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}
	botlogger.Init("warn")
	defer func() { _ = botlogger.Close() }()

	b := newTestBot()
	attempts := 0
	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		attempts++
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}
		if allowTrackedGrantCleanup {
			t.Fatal("expected retry to preserve startup-safe cleanup mode")
		}
		if attempts == 1 {
			return &retryableTTSRoleGrantAddError{guildID: guildID, err: fmt.Errorf("transient add failure")}
		}
		return nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		return true
	}

	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", false); err != nil {
		t.Fatalf("runGuildTTSAccessReconcile returned error: %v", err)
	}

	logData, err := os.ReadFile(filepath.Join(tmpDir, "logs", "poolbot.log"))
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	logOutput := string(logData)
	if !strings.Contains(logOutput, "failed to add TTS role in guild guild-1: transient add failure") {
		t.Fatalf("expected retry log to preserve add context, got %q", logOutput)
	}
}

func TestRunGuildTTSAccessRetrySkipsPermanentCleanupFailuresAfterFirstPass(t *testing.T) {
	b := newTestBot()
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return nil, nil
	}
	grants := []*models.TTSRoleGrant{
		{GuildID: "guild-1", UserID: "retry-user", RoleID: "role-chat-retry"},
		{GuildID: "guild-1", UserID: "permanent-user", RoleID: "role-chat-permanent"},
		{GuildID: "guild-1", UserID: "cleanup-user", RoleID: "role-chat-cleanup"},
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}

	removeCalls := make(map[string]int)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID]++
		switch userID {
		case "retry-user":
			if removeCalls[userID] == 1 {
				return fmt.Errorf("discord remove failed")
			}
			return nil
		case "permanent-user":
			return &discordRESTError{
				Response: &http.Response{StatusCode: http.StatusForbidden},
				Message:  &discordAPIErrorMessage{Code: discordErrCodeMissingPermissions, Message: "Missing Permissions"},
			}
		case "cleanup-user":
			return nil
		default:
			return fmt.Errorf("unexpected user %s", userID)
		}
	}
	deletedGrants := make(map[string]string)
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deletedGrants[userID] = roleID
		filtered := grants[:0]
		for _, grant := range grants {
			if grant == nil || grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if delay != computeTimerRetryDelay(0) {
			t.Fatalf("expected first retry delay %v, got %v", computeTimerRetryDelay(0), delay)
		}
		return true
	}

	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", false); err != nil {
		t.Fatalf("runGuildTTSAccessReconcile returned error: %v", err)
	}

	if len(removeCalls) != 3 || removeCalls["retry-user"] != 2 || removeCalls["permanent-user"] != 1 || removeCalls["cleanup-user"] != 1 {
		t.Fatalf("expected retry to skip permanent cleanup after first pass, got %v", removeCalls)
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait after mixed cleanup failures, got %d", waitCalls)
	}
	if len(deletedGrants) != 2 || deletedGrants["retry-user"] != "role-chat-retry" || deletedGrants["cleanup-user"] != "role-chat-cleanup" {
		t.Fatalf("expected retryable and clean grants to be deleted, got %v", deletedGrants)
	}
	if _, deletedPermanent := deletedGrants["permanent-user"]; deletedPermanent {
		t.Fatalf("expected permanent cleanup failure to keep its grant, got %v", deletedGrants)
	}
	if len(grants) != 1 || grants[0].UserID != "permanent-user" {
		t.Fatalf("expected only permanent grant to remain tracked, got %+v", grants)
	}
}

func TestRunGuildTTSAccessRetriesIncompleteDesiredMemberResolutionWithoutCleanup(t *testing.T) {
	b := newTestBot()
	attempts := 0
	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		attempts++
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}
		if allowTrackedGrantCleanup {
			t.Fatal("expected startup-safe retry to preserve non-cleanup mode")
		}
		if attempts == 1 {
			return &retryableTTSAccessMemberResolutionError{guildID: guildID}
		}
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if delay != computeTimerRetryDelay(0) {
			t.Fatalf("expected first retry delay %v, got %v", computeTimerRetryDelay(0), delay)
		}
		return true
	}

	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", false); err != nil {
		t.Fatalf("runGuildTTSAccessReconcile returned error: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("expected incomplete desired-member resolution to retry once, got %d attempts", attempts)
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait after incomplete desired-member resolution, got %d", waitCalls)
	}
}

func TestRunGuildTTSAccessSchedulesDeferredRetryAfterIncompleteDesiredMemberResolutionExhaustsBudget(t *testing.T) {
	b := newTestBot()
	attempts := 0
	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		attempts++
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile guild %s", guildID)
		}
		if allowTrackedGrantCleanup {
			t.Fatal("expected startup-safe retry exhaustion test to preserve non-cleanup mode")
		}
		return &retryableTTSAccessMemberResolutionError{guildID: guildID}
	}
	waitCalls := 0
	scheduled := make(chan string, 1)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		return true
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) {
		scheduled <- guildID
	}

	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", false); err != nil {
		t.Fatalf("runGuildTTSAccessReconcile returned error: %v", err)
	}
	if attempts != maxLiveTTSAccessConfigLookupRetries+1 {
		t.Fatalf("expected %d attempts before deferred retry scheduling, got %d", maxLiveTTSAccessConfigLookupRetries+1, attempts)
	}
	select {
	case guildID := <-scheduled:
		if guildID != "guild-1" {
			t.Fatalf("expected deferred startup reconcile for guild-1, got %s", guildID)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("expected deferred startup reconcile to be scheduled after retry exhaustion")
	}
	if waitCalls != maxLiveTTSAccessConfigLookupRetries+1 {
		t.Fatalf("expected retry exhaustion to perform %d waits including deferred scheduling delay, got %d", maxLiveTTSAccessConfigLookupRetries+1, waitCalls)
	}
}

func TestRunGuildTTSAccessRetriesTransientRoleGrantAddFailure(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)
	chatRoleID := "role-chat"
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "listener" {
			if len(grants) == 0 {
				grants = []*models.TTSRoleGrant{{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}}
			} else {
				grants[0].State = grant.State
			}
		}
		return nil
	}
	addAttempts := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addAttempts++
		if addAttempts == 1 {
			return fmt.Errorf("transient add failure")
		}
		return setSessionMemberRole(session, guildID, userID, roleID, true)
	}
	waitCalls := 0
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		return true
	}

	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", true); err != nil {
		t.Fatalf("runGuildTTSAccessReconcile returned error: %v", err)
	}
	if addAttempts != 2 {
		t.Fatalf("expected transient add failure to retry once, got %d attempts", addAttempts)
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait after transient add failure, got %d", waitCalls)
	}
	if len(grants) != 1 || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected retry-recovered add failure to end tracked, got %+v", grants)
	}
}

func TestRunGuildTTSAccessSchedulesDeferredRetryAfterRoleGrantAddFailureExhaustsBudget(t *testing.T) {
	b := newTestBot()
	b.reconcileGuildTTSAccessFn = func(guildID string, allowTrackedGrantCleanup bool) error {
		return &retryableTTSRoleGrantAddError{guildID: guildID, err: fmt.Errorf("transient add failure")}
	}
	waitCalls := 0
	scheduled := make(chan string, 1)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		return true
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		scheduled <- guildID
	}

	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", true); err != nil {
		t.Fatalf("runGuildTTSAccessReconcile returned error: %v", err)
	}
	select {
	case guildID := <-scheduled:
		if guildID != "guild-1" {
			t.Fatalf("expected deferred reconcile for guild-1 after add-failure exhaustion, got %s", guildID)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("expected deferred reconcile to be scheduled after add-failure retry exhaustion")
	}
	if waitCalls != maxLiveTTSAccessConfigLookupRetries+1 {
		t.Fatalf("expected add-failure retry exhaustion to perform %d waits including deferred scheduling delay, got %d", maxLiveTTSAccessConfigLookupRetries+1, waitCalls)
	}
}

func TestReconcileTTSAccessPermissionCleanupFailureKeepsTrackedGrantBookkeepingConsistent(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	ttsState := newLiveTTSAccessState(t, "guild-1", "external-bot", chatRoleID,
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "retry-user"}, Roles: []string{chatRoleID}},
			{GuildID: "guild-1", User: &discordUser{ID: "cleanup-user"}, Roles: []string{chatRoleID}},
		},
		nil,
		[]*models.TTSRoleGrant{
			{GuildID: "guild-1", UserID: "retry-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
			{GuildID: "guild-1", UserID: "cleanup-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked},
		},
	)
	bindTestDiscordSession(b, ttsState.session)
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) { return nil, nil }
	ttsState.bind(t, b)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if userID == "retry-user" {
			return &discordRESTError{
				Response: &http.Response{StatusCode: http.StatusForbidden},
				Message:  &discordAPIErrorMessage{Code: discordErrCodeMissingPermissions, Message: "Missing Permissions"},
			}
		}
		return setSessionMemberRole(ttsState.session, guildID, userID, roleID, false)
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	ttsState.assertTrackedUsers(t, "retry-user")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "retry-user")
}

func TestReconcileTTSAccessBotChannelKeepsUnconfirmedGrantOnAddFailure(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	grants := []*models.TTSRoleGrant{}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}

	addCalls := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls[userID] = roleID
		if userID == "listener" {
			return fmt.Errorf("discord add failed")
		}
		return nil
	}
	trackedUpserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := *grant
		replaced := false
		for idx, existing := range grants {
			if existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = &copied
				replaced = true
				break
			}
		}
		if !replaced {
			grants = append(grants, &copied)
		}
		if grant.State == models.TTSRoleGrantStateTracked {
			trackedUpserts[grant.UserID] = grant.RoleID
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("add-failure reconcile should not remove roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleteCalls := 0
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls++
		filtered := grants[:0]
		for _, grant := range grants {
			if grant.GuildID == guildID && grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected reconcileGuildTTSAccess to surface retryable add error, got %v", err)
	}

	if len(addCalls) != 1 || addCalls["listener"] != chatRoleID {
		t.Fatalf("expected reconcile to attempt only the human bot-channel grant, got %v", addCalls)
	}
	if len(trackedUpserts) != 0 {
		t.Fatalf("expected tracked grant promotion only after successful add, got %v", trackedUpserts)
	}
	if deleteCalls != 0 {
		t.Fatalf("expected add failure to preserve unconfirmed ownership without deleting grant, got %d deletes", deleteCalls)
	}
	if len(grants) != 1 || grants[0] == nil || grants[0].UserID != "listener" || grants[0].RoleID != chatRoleID || grants[0].State != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected add failure to keep an unconfirmed TTS role grant for retry, got %+v", grants)
	}
}

func TestReconcileTTSAccessRecoversUnconfirmedFallbackWhenIntentOnlyAndUnconfirmedWritesFail(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		return fmt.Errorf("ambiguous add failure")
	}
	grantStates := make([]string, 0, 2)
	recoveryStates := make([]string, 0, 1)
	receiptStates := make([]string, 0, 1)
	journalStates := make([]string, 0, 1)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID != "listener" {
			return nil
		}
		grantStates = append(grantStates, grant.State)
		return fmt.Errorf("write failed for %s", grant.State)
	}
	b.upsertTTSRoleGrantRecoveryFn = func(recovery *models.TTSRoleGrantRecovery) error {
		recoveryStates = append(recoveryStates, recovery.State)
		return fmt.Errorf("recovery write failed")
	}
	b.upsertTTSRoleGrantReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		receiptStates = append(receiptStates, receipt.State)
		return fmt.Errorf("receipt write failed")
	}
	b.upsertTTSRoleGrantJournalReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		journalStates = append(journalStates, receipt.State)
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected ambiguous add failure to remain retryable even after unconfirmed fallback, got %v", err)
	}
	if len(grantStates) != 2 || grantStates[0] != models.TTSRoleGrantStateIntentOnly || grantStates[1] != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected intent_only then unconfirmed main-row attempts, got %v", grantStates)
	}
	if len(recoveryStates) != 1 || recoveryStates[0] != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected one unconfirmed recovery marker, got %v", recoveryStates)
	}
	if len(receiptStates) != 1 || receiptStates[0] != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected one unconfirmed receipt marker, got %v", receiptStates)
	}
	if len(journalStates) != 1 || journalStates[0] != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected one unconfirmed journal marker, got %v", journalStates)
	}
}

func TestReconcileTTSAccessDoesNotPromoteUnconfirmedGrantAfterAmbiguousAddFailure(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			listener,
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }

	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		if userID == "listener" && !memberHasRole(listener, roleID) {
			listener.Roles = append(listener.Roles, roleID)
			return fmt.Errorf("discord add timed out after applying role")
		}
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := *grant
		replaced := false
		for idx, existing := range grants {
			if existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = &copied
				replaced = true
				break
			}
		}
		if !replaced {
			grants = append(grants, &copied)
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("ambiguous add failure recovery should not remove roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleteCalls := 0
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls++
		filtered := grants[:0]
		for _, grant := range grants {
			if grant.GuildID == guildID && grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected first reconcile to return retryable add error, got %v", err)
	}
	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}

	if addCalls != 1 {
		t.Fatalf("expected exactly one Discord add attempt before unconfirmed observation, got %d", addCalls)
	}
	if deleteCalls != 0 {
		t.Fatalf("expected ambiguous add failure to preserve unconfirmed ownership, got %d deletes", deleteCalls)
	}
	if !memberHasRole(listener, chatRoleID) {
		t.Fatal("expected listener to still have the chat role after ambiguous add failure")
	}
	if len(grants) != 1 || grants[0] == nil || grants[0].State != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected ambiguous add failure to remain unconfirmed on passive role observation, got %+v", grants)
	}
}

func TestReconcileTTSAccessAmbiguousAddFailureDoesNotClaimLaterManualGrant(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			listener,
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }

	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		if addCalls == 1 {
			return fmt.Errorf("discord add timed out")
		}
		t.Fatalf("manual role presence should prevent later discord re-add attempts: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := *grant
		replaced := false
		for idx, existing := range grants {
			if existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = &copied
				replaced = true
				break
			}
		}
		if !replaced {
			grants = append(grants, &copied)
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("manual grant after ambiguous add failure should not be removed: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleteCalls := 0
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls++
		filtered := grants[:0]
		for _, grant := range grants {
			if grant != nil && grant.GuildID == guildID && grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected first reconcile to return retryable add error, got %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected exactly one ambiguous add attempt before manual intervention, got %d", addCalls)
	}
	if err := setSessionMemberRole(session, "guild-1", "listener", chatRoleID, true); err != nil {
		t.Fatalf("failed to apply later manual grant: %v", err)
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}

	setSessionGuildVoiceStates(t, session, "guild-1", &discordVoiceState{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"})

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("third reconcile returned error: %v", err)
	}

	listener, err := session.State.Member("guild-1", "listener")
	if err != nil {
		t.Fatalf("failed to load listener from session state: %v", err)
	}
	if !memberHasRole(listener, chatRoleID) {
		t.Fatal("expected later manual grant to remain after ambiguous add failure")
	}
	if deleteCalls != 1 {
		t.Fatalf("expected later ineligible manual grant to drop only stale ambiguous ownership bookkeeping, got %d deletes", deleteCalls)
	}
	if len(grants) != 0 {
		t.Fatalf("expected no lingering ownership rows after ineligible manual grant cleanup, got %+v", grants)
	}
}

func TestReconcileTTSAccessBotChannelRecoversTrackedGrantAfterInitialGrantWriteFailure(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return nil, nil
	}

	addCalls := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls[userID] = roleID
		return nil
	}
	removeCalls := make(map[string]string)
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removeCalls[userID] = roleID
		return nil
	}
	grantStates := make([]string, 0, 2)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "listener" {
			grantStates = append(grantStates, grant.State)
		}
		if grant.UserID == "listener" && grant.State == models.TTSRoleGrantStateIntentOnly {
			return fmt.Errorf("database write failed")
		}
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("grant-upsert rollback should not delete tracked grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(addCalls) != 1 || addCalls["listener"] != chatRoleID {
		t.Fatalf("expected reconcile to fail-open Discord add when unconfirmed write fails, got %v", addCalls)
	}
	if len(removeCalls) != 0 {
		t.Fatalf("expected unconfirmed write failure to avoid rollback path entirely, got %v", removeCalls)
	}
	if len(grantStates) != 3 || grantStates[0] != models.TTSRoleGrantStateIntentOnly || grantStates[1] != models.TTSRoleGrantStatePending || grantStates[2] != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected reconcile to recover tracked ownership after initial grant write failure and successful add, got %v", grantStates)
	}
}

func TestReconcileTTSAccessRecoversAppliedUnconfirmedAfterInitialGrantWriteFailureForUnresolvedDesiredUser(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{
			GuildID:   "guild-1",
			UserID:    "listener",
			ChannelID: "voice-1",
			Member:    &discordMember{User: &discordUser{ID: "listener"}},
		}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
	}
	addCalls := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls[userID] = roleID
		return nil
	}
	grantStates := make([]string, 0, 2)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "listener" {
			grantStates = append(grantStates, grant.State)
		}
		if grant.UserID == "listener" && grant.State == models.TTSRoleGrantStateIntentOnly {
			return fmt.Errorf("database write failed")
		}
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("unexpected delete during unresolved recovered-row test: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if len(addCalls) != 1 || addCalls["listener"] != chatRoleID {
		t.Fatalf("expected unresolved desired user to still receive fail-open add after initial write failure, got %v", addCalls)
	}
	if len(grantStates) != 2 || grantStates[0] != models.TTSRoleGrantStateIntentOnly || grantStates[1] != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected unresolved desired user to recover applied-unconfirmed persistence after initial write failure, got %v", grantStates)
	}
}

func TestReconcileTTSAccessKeepsResolvedGrantWhenNoDurableRowCanBePersisted(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("successful resolved add must not be rolled back solely because durable persistence failed: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID != "listener" {
			return nil
		}
		return fmt.Errorf("all writes failed for %s", grant.State)
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("resolved no-durable-row path should not delete nonexistent row: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected resolved no-durable-row fallback to preserve grant but still surface retryable bookkeeping error, got %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected one add and no rollback when no durable row can be persisted, got %d adds", addCalls)
	}
}

func TestReconcileTTSAccessPersistsResolvedFallbackMarkersWhenNoDurableGrantRowExists(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error { addCalls++; return nil }
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("successful resolved add must not attempt rollback before fallback markers are written: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	grantStates := make([]string, 0, 5)
	recoveryStates := make([]string, 0, 1)
	receiptStates := make([]string, 0, 1)
	journalStates := make([]string, 0, 1)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID != "listener" {
			return nil
		}
		grantStates = append(grantStates, grant.State)
		if len(grantStates) <= 4 {
			return fmt.Errorf("write failed for %s", grant.State)
		}
		return nil
	}
	b.upsertTTSRoleGrantRecoveryFn = func(recovery *models.TTSRoleGrantRecovery) error {
		recoveryStates = append(recoveryStates, recovery.State)
		return fmt.Errorf("recovery marker write failed")
	}
	b.upsertTTSRoleGrantReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		receiptStates = append(receiptStates, receipt.State)
		return fmt.Errorf("receipt write failed")
	}
	b.upsertTTSRoleGrantJournalReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		journalStates = append(journalStates, receipt.State)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("resolved recovery-row fallback should not delete nonexistent grants")
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected retryable add error when resolved rollback fallback is needed, got %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected one add before resolved fallback markers are written, got %d", addCalls)
	}
	if len(grantStates) != 4 || grantStates[0] != models.TTSRoleGrantStateIntentOnly || grantStates[1] != models.TTSRoleGrantStatePending || grantStates[2] != models.TTSRoleGrantStateTracked || grantStates[3] != models.TTSRoleGrantStatePending {
		t.Fatalf("expected resolved fallback path to persist pending recovery row last, got %v", grantStates)
	}
	if len(recoveryStates) != 1 || recoveryStates[0] != models.TTSRoleGrantStatePending {
		t.Fatalf("expected resolved fallback path to persist one pending recovery marker, got %v", recoveryStates)
	}
	if len(receiptStates) != 1 || receiptStates[0] != models.TTSRoleGrantStatePending {
		t.Fatalf("expected resolved fallback path to persist one pending receipt marker after recovery-marker failure, got %v", receiptStates)
	}
	if len(journalStates) != 1 || journalStates[0] != models.TTSRoleGrantStatePending {
		t.Fatalf("expected resolved fallback path to persist one pending journal receipt after receipt failure, got %v", journalStates)
	}
}

func TestReconcileTTSAccessKeepsUnresolvedGrantWhenNoDurableRowCanBePersisted(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener"}}}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("successful unresolved add must not be rolled back solely because durable persistence failed: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID != "listener" {
			return nil
		}
		return fmt.Errorf("all writes failed for %s", grant.State)
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("unresolved no-durable-row path should not delete nonexistent row: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("expected unresolved no-durable-row fallback to preserve grant and complete once final fallback persists, got %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected one add and no rollback when unresolved durable persistence fails, got %d adds", addCalls)
	}
}

func TestReconcileTTSAccessPersistsUnresolvedFallbackMarkersWhenNoDurableGrantRowExists(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener"}}}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error { addCalls++; return nil }
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("successful unresolved add must not attempt rollback before fallback markers are written: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	grantStates := make([]string, 0, 3)
	recoveryStates := make([]string, 0, 1)
	receiptStates := make([]string, 0, 1)
	journalStates := make([]string, 0, 1)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID != "listener" {
			return nil
		}
		grantStates = append(grantStates, grant.State)
		if len(grantStates) <= 2 {
			return fmt.Errorf("write failed for %s", grant.State)
		}
		return nil
	}
	b.upsertTTSRoleGrantRecoveryFn = func(recovery *models.TTSRoleGrantRecovery) error {
		recoveryStates = append(recoveryStates, recovery.State)
		return fmt.Errorf("recovery marker write failed")
	}
	b.upsertTTSRoleGrantReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		receiptStates = append(receiptStates, receipt.State)
		return fmt.Errorf("receipt write failed")
	}
	b.upsertTTSRoleGrantJournalReceiptFn = func(receipt *models.TTSRoleGrantReceipt) error {
		journalStates = append(journalStates, receipt.State)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("unresolved recovery-row fallback should not delete nonexistent grants")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("expected unresolved fallback path to complete once recovery markers persist, got %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected one add before unresolved fallback markers are written, got %d", addCalls)
	}
	if len(grantStates) != 2 || grantStates[0] != models.TTSRoleGrantStateIntentOnly || grantStates[1] != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected unresolved fallback path to persist applied-unconfirmed recovery row last, got %v", grantStates)
	}
	if len(recoveryStates) != 1 || recoveryStates[0] != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected unresolved fallback path to persist one applied-unconfirmed recovery marker, got %v", recoveryStates)
	}
	if len(receiptStates) != 1 || receiptStates[0] != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected unresolved fallback path to persist one applied-unconfirmed receipt marker after recovery-marker failure, got %v", receiptStates)
	}
	if len(journalStates) != 1 || journalStates[0] != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected unresolved fallback path to persist one applied-unconfirmed journal receipt after receipt failure, got %v", journalStates)
	}
}

func TestReconcileTTSAccessDefinitiveAddFailureClearsPendingGrantOwnership(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "external-bot", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "external-bot", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		grants[0] = &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		return &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}, Message: &discordAPIErrorMessage{Code: discordErrCodeMissingPermissions, Message: "Missing Permissions"}}
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("definitive add failure should not trigger role cleanup: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleteCalls := 0
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls++
		filtered := grants[:0]
		for _, grant := range grants {
			if grant != nil && grant.GuildID == guildID && grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if deleteCalls != 1 {
		t.Fatalf("expected definitive add failure to clear pending ownership exactly once, got %d deletes", deleteCalls)
	}
	if len(grants) != 0 {
		t.Fatalf("expected definitive add failure to clear tracked ownership, got %+v", grants)
	}
	listener, err := session.State.Member("guild-1", "listener")
	if err != nil {
		t.Fatalf("failed to load listener from session state: %v", err)
	}
	if memberHasRole(listener, chatRoleID) {
		t.Fatal("definitive add failure must not leave an untracked chat role assignment behind")
	}
}

func TestReconcileTTSAccessDefinitiveAddFailureDoesNotClaimLaterManualGrant(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "external-bot", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "external-bot", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	externalBotUserID := "external-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		return &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}, Message: &discordAPIErrorMessage{Code: discordErrCodeMissingPermissions, Message: "Missing Permissions"}}
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := *grant
		replaced := false
		for idx, existing := range grants {
			if existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = &copied
				replaced = true
				break
			}
		}
		if !replaced {
			grants = append(grants, &copied)
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("manual grant after definitive add failure should not be removed: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleteCalls := 0
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls++
		filtered := grants[:0]
		for _, grant := range grants {
			if grant != nil && grant.GuildID == guildID && grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("first reconcile returned error: %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected exactly one definitive Discord add attempt, got %d", addCalls)
	}
	if deleteCalls != 1 {
		t.Fatalf("expected definitive add failure to clear pending ownership, got %d deletes", deleteCalls)
	}
	if len(grants) != 0 {
		t.Fatalf("expected no tracked ownership after definitive add failure, got %+v", grants)
	}
	if err := setSessionMemberRole(session, "guild-1", "listener", chatRoleID, true); err != nil {
		t.Fatalf("failed to apply later manual grant: %v", err)
	}
	setSessionGuildVoiceStates(t, session, "guild-1", &discordVoiceState{GuildID: "guild-1", UserID: "external-bot", ChannelID: "voice-1"})

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}

	listener, err := session.State.Member("guild-1", "listener")
	if err != nil {
		t.Fatalf("failed to load listener from session state: %v", err)
	}
	if !memberHasRole(listener, chatRoleID) {
		t.Fatal("expected later manual grant to remain after definitive add failure ownership was cleared")
	}
	if deleteCalls != 1 {
		t.Fatalf("expected no additional ownership deletes after later manual grant, got %d", deleteCalls)
	}
}

func TestReconcileTTSAccessDefinitiveAddFailurePreservesExistingGrantForUnresolvedDesiredUser(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{
			GuildID:   "guild-1",
			UserID:    "listener",
			ChannelID: "voice-1",
			Member:    &discordMember{User: &discordUser{ID: "listener"}},
		}},
	)
	bindTestDiscordSession(b, session)
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if guildID != "guild-1" || userID != "listener" {
			t.Fatalf("unexpected unresolved member lookup: %s/%s", guildID, userID)
		}
		return nil, &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusNotFound},
			Message:  &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"},
		}
	}

	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "listener" || roleID != chatRoleID {
			t.Fatalf("unexpected unresolved definitive add args: %s/%s/%s", guildID, userID, roleID)
		}
		return &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}, Message: &discordAPIErrorMessage{Code: discordErrCodeMissingPermissions, Message: "Missing Permissions"}}
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("unresolved definitive add failure should not trigger cleanup: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleteCalls := 0
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		deleteCalls++
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if deleteCalls != 0 {
		t.Fatalf("expected unresolved definitive add failure to preserve existing grant bookkeeping, got %d deletes", deleteCalls)
	}
	if len(grants) != 1 || grants[0] == nil || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected unresolved definitive add failure to preserve prior tracked grant, got %+v", grants)
	}
}

func TestReconcileTTSAccessRecoversPersistedPendingGrantAfterRollbackFailure(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder"}, Roles: []string{"role-bot", "role-chat"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}

	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if userID == "listener" && !memberHasRole(listener, roleID) {
			listener.Roles = append(listener.Roles, roleID)
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if userID == "listener" {
			return fmt.Errorf("discord rollback failed")
		}
		return nil
	}
	upsertCalls := 0
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "listener" {
			upsertCalls++
			if upsertCalls == 2 {
				return fmt.Errorf("database write failed")
			}
		}
		copied := *grant
		replaced := false
		for idx, existing := range grants {
			if existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = &copied
				replaced = true
				break
			}
		}
		if !replaced {
			grants = append(grants, &copied)
		}
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		filtered := grants[:0]
		for _, grant := range grants {
			if grant.GuildID == guildID && grant.UserID == userID && grant.RoleID == roleID {
				continue
			}
			filtered = append(filtered, grant)
		}
		grants = filtered
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected first reconcile to return retryable tracked-write error, got %v", err)
	}
	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}

	if !memberHasRole(listener, chatRoleID) {
		t.Fatal("expected listener to retain chat role after rollback failure so recovery can re-track it")
	}
	if upsertCalls != 3 {
		t.Fatalf("expected pending insert, failed tracked promote, and recovery promote after tracked write failure, got %d upsert attempts", upsertCalls)
	}
	listenerGrantTracked := false
	for _, grant := range grants {
		if grant != nil && grant.UserID == "listener" && grant.RoleID == chatRoleID && grant.State == models.TTSRoleGrantStateTracked {
			listenerGrantTracked = true
		}
	}
	if !listenerGrantTracked {
		t.Fatalf("expected persisted pending grant to be promoted to tracked, got %+v", grants)
	}
}

func TestReconcileTTSAccessRecoversTrackedGrantAfterPostAddTrackedWriteFailure(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			listener,
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if userID == "listener" && !memberHasRole(listener, roleID) {
			listener.Roles = append(listener.Roles, roleID)
		}
		return nil
	}
	upsertCalls := 0
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "listener" {
			upsertCalls++
			if upsertCalls == 2 {
				return fmt.Errorf("tracked persistence failed")
			}
		}
		copied := *grant
		replaced := false
		for idx, existing := range grants {
			if existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = &copied
				replaced = true
				break
			}
		}
		if !replaced {
			grants = append(grants, &copied)
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("tracked persistence recovery should preserve the granted role: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("tracked persistence recovery should not delete ownership: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected first reconcile to return retryable tracked-write error, got %v", err)
	}
	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}
	if !memberHasRole(listener, chatRoleID) {
		t.Fatal("expected listener to retain chat role after tracked persistence failure")
	}
	if len(grants) != 1 || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected pending recovery to promote back to tracked, got %+v", grants)
	}
}

func TestReconcileTTSAccessRetriesPersistedPendingGrantWhenRoleMissing(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder"}, Roles: []string{"role-bot", "role-chat"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }

	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		listener.Roles = append(listener.Roles, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		grants[0] = &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		return nil
	}
	b.removeMemberRoleFn = func(string, string, string) error {
		t.Fatal("pending desired user without role should not remove role")
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("pending desired user without role should not delete grant")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected one retry add for persisted pending grant, got %d", addCalls)
	}
	if len(grants) != 1 || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected pending grant to promote to tracked after role add, got %+v", grants)
	}
}

func TestReconcileTTSAccessRecoversTrackedGrantAfterAppliedUnconfirmedWriteFailure(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener"}}}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if hydrationCalls == 1 {
			return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		return nil
	}
	upsertCalls := 0
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "listener" {
			upsertCalls++
			if upsertCalls == 2 {
				return fmt.Errorf("applied-unconfirmed persistence failed")
			}
		}
		copied := *grant
		replaced := false
		for idx, existing := range grants {
			if existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = &copied
				replaced = true
				break
			}
		}
		if !replaced {
			grants = append(grants, &copied)
		}
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("applied-unconfirmed recovery should not delete ownership: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected first reconcile to return retryable applied-unconfirmed write error, got %v", err)
	}
	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}
	if addCalls != 2 {
		t.Fatalf("expected later resolved missing-role reconcile to re-add before reclaiming ownership, got %d add calls", addCalls)
	}
	if len(grants) != 1 || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected applied-unconfirmed write recovery to end tracked, got %+v", grants)
	}
}

func TestReconcileTTSAccessReclaimsIntentOnlyOwnershipWhenRoleIsLaterPresent(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener"}}}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if hydrationCalls == 1 {
			return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{chatRoleID}}, nil
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		return nil
	}
	upsertCalls := 0
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		upsertCalls++
		if upsertCalls == 2 {
			return fmt.Errorf("applied-unconfirmed persistence failed")
		}
		copied := *grant
		if len(grants) == 0 {
			grants = []*models.TTSRoleGrant{&copied}
		} else {
			grants[0] = &copied
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("reclaimed intent-only role must not be removed while still desired: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("reclaimed intent-only grant must not delete bookkeeping while still desired: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	var retryableAddErr *retryableTTSRoleGrantAddError
	if err := b.reconcileGuildTTSAccess("guild-1"); !stdErrors.As(err, &retryableAddErr) {
		t.Fatalf("expected first reconcile to return retryable applied-unconfirmed write error, got %v", err)
	}
	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("second reconcile returned error: %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected later passive role presence to avoid a second add attempt, got %d", addCalls)
	}
	if len(grants) != 1 || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected later role presence to reclaim intent-only ownership after applied-unconfirmed write failure, got %+v", grants)
	}
}

func TestReconcileTTSAccessDeletesPersistedPendingGrantWhenUserBecomesIneligible(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		removed = true
		listener.Roles = nil
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("ineligible pending-grant reconcile should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("ineligible pending-grant reconcile should not upsert grants: %+v", grant)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		grants = nil
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if !removed {
		t.Fatal("expected pending untracked bot-owned role to be removed when user is no longer eligible")
	}
	if memberHasRole(listener, chatRoleID) {
		t.Fatal("expected pending role cleanup to remove the lingering chat role")
	}
	if len(grants) != 0 {
		t.Fatalf("expected pending grant row to be deleted after cleanup, got %+v", grants)
	}
}

func TestLoadPersistentTTSAccessDataRecoversPersistedPendingGrantOnStartup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	botHolder.Roles = append(botHolder.Roles, chatRoleID)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return []string{"guild-1"}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStatePending}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup pending reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup recovery should not add roles for already-desired humans or excluded bots, got add %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.removeMemberRoleFn = func(string, string, string) error {
		t.Fatal("startup recovery should not remove desired pending role")
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("startup recovery should not delete desired pending grant")
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		for idx, existing := range grants {
			if existing != nil && existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = copied
				return nil
			}
		}
		grants = append(grants, copied)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	listenerGrantTracked := false
	for _, grant := range grants {
		if grant != nil && grant.UserID == "listener" && grant.RoleID == chatRoleID && grant.State == models.TTSRoleGrantStateTracked {
			listenerGrantTracked = true
		}
	}
	if !listenerGrantTracked {
		t.Fatalf("expected startup to promote persisted pending grant to tracked, got %+v", grants)
	}
}

func TestLoadPersistentTTSAccessDataDoesNotPromotePersistedUnconfirmedGrantOnStartup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	botHolder.Roles = append(botHolder.Roles, chatRoleID)
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return []string{"guild-1"}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateUnconfirmed}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup unconfirmed reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup should not add roles for already-present persisted unconfirmed grant, got add %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.removeMemberRoleFn = func(string, string, string) error {
		t.Fatal("startup should not remove persisted unconfirmed role")
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("startup should not delete desired persisted unconfirmed grant")
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		for idx, existing := range grants {
			if existing != nil && existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = copied
				return nil
			}
		}
		grants = append(grants, copied)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if len(grants) != 1 || grants[0] == nil || grants[0].State != models.TTSRoleGrantStateUnconfirmed {
		t.Fatalf("expected startup to preserve persisted unconfirmed grant without promotion, got %+v", grants)
	}
}

func TestLoadPersistentTTSAccessDataPromotesPersistedAppliedUnconfirmedGrantOnStartup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot", "role-chat"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) {
		return []string{"guild-1"}, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateAppliedUnconfirmed}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup applied-unconfirmed reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup should not add roles for already-present persisted applied-unconfirmed grant, got add %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.removeMemberRoleFn = func(string, string, string) error {
		t.Fatal("startup should not remove persisted applied-unconfirmed role")
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("startup should not delete desired persisted applied-unconfirmed grant")
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		for idx, existing := range grants {
			if existing != nil && existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = copied
				return nil
			}
		}
		grants = append(grants, copied)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if len(grants) != 1 || grants[0] == nil || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected startup to promote persisted applied-unconfirmed grant to tracked, got %+v", grants)
	}
}

func TestLoadPersistentTTSAccessDataPromotesPersistedIntentOnlyGrantOnStartup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		return []*models.TTSChannel{{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}}, nil
	}
	b.listAllTTSRoleGrantGuildIDsFn = func() ([]string, error) { return []string{"guild-1"}, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateIntentOnly}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	reconcileStartup := func(guildID string) {
		if err := b.reconcileGuildTTSAccessWithCleanupMode(guildID, false); err != nil {
			t.Fatalf("startup intent-only reconcile returned error: %v", err)
		}
	}
	b.scheduleGuildTTSAccessReconcileFn = reconcileStartup
	b.scheduleGuildTTSAccessStartupReconcileFn = reconcileStartup
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("startup should not add roles for already-present persisted intent-only grant, got add %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.removeMemberRoleFn = func(string, string, string) error {
		t.Fatal("startup should not remove persisted intent-only role")
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("startup should not delete desired persisted intent-only grant")
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		copied := &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		for idx, existing := range grants {
			if existing != nil && existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
				grants[idx] = copied
				return nil
			}
		}
		grants = append(grants, copied)
		return nil
	}

	if err := b.loadPersistentTTSAccessData(); err != nil {
		t.Fatalf("loadPersistentTTSAccessData returned error: %v", err)
	}
	if len(grants) != 1 || grants[0] == nil || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected startup to promote persisted intent-only grant to tracked, got %+v", grants)
	}
}

func TestReconcileTTSAccessDeletesIntentOnlyGrantWithoutRemovingManualRoleWhenUserBecomesIneligible(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			listener,
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateIntentOnly}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("ineligible intent-only grant should not trigger add: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("intent-only cleanup must not remove manual role: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		grants = nil
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("intent-only cleanup should not upsert grants: %+v", grant)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if len(grants) != 0 {
		t.Fatalf("expected intent-only bookkeeping row to be deleted when user becomes ineligible, got %+v", grants)
	}
	if !memberHasRole(listener, chatRoleID) {
		t.Fatal("expected manual chat role to remain after intent-only cleanup")
	}
}

func TestReconcileTTSAccessDeletesRecoveryMarkerWhenConfigIsInactive(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) {
		return []*models.TTSRoleGrantRecovery{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStateAppliedUnconfirmed}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("inactive recovery marker should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("non-owning recovery marker should not remove role on inactive config cleanup: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deleted := false
	b.deleteTTSRoleGrantRecoveryFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "listener" || roleID != "role-chat" {
			t.Fatalf("unexpected recovery-marker delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deleted = true
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("inactive recovery marker should not delete nonexistent grant row: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("inactive recovery marker should not upsert grant rows: %+v", grant)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !deleted {
		t.Fatal("expected inactive recovery marker to be deleted during cleanup pass")
	}
	if !memberHasRole(listener, "role-chat") {
		t.Fatal("expected manual-looking role to remain when non-owning recovery marker is cleaned up")
	}
}

func TestReconcileTTSAccessDeletesReceiptWhenConfigIsInactive(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStateAppliedUnconfirmed}}, nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("non-owning receipt cleanup must not remove role: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deletedReceipt := false
	b.deleteTTSRoleGrantReceiptFn = func(guildID, userID, roleID string) error {
		deletedReceipt = true
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("receipt cleanup should not delete nonexistent grant row")
		return nil
	}
	b.deleteTTSRoleGrantRecoveryFn = func(string, string, string) error {
		t.Fatal("receipt cleanup should not delete recovery row")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !deletedReceipt {
		t.Fatal("expected inactive receipt marker to be deleted during cleanup pass")
	}
}

func TestReconcileTTSAccessDeletesJournalReceiptWhenConfigIsInactive(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	b.listTTSRoleGrantJournalReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStateAppliedUnconfirmed}}, nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("non-owning journal cleanup must not remove role: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	deletedJournal := false
	b.deleteTTSRoleGrantJournalReceiptFn = func(guildID, userID, roleID string) error { deletedJournal = true; return nil }
	b.deleteTTSRoleGrantFn = func(string, string, string) error { t.Fatal("journal cleanup should not delete grant row"); return nil }
	b.deleteTTSRoleGrantRecoveryFn = func(string, string, string) error {
		t.Fatal("journal cleanup should not delete recovery row")
		return nil
	}
	b.deleteTTSRoleGrantReceiptFn = func(string, string, string) error {
		t.Fatal("journal cleanup should not delete receipt row")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !deletedJournal {
		t.Fatal("expected inactive journal receipt to be deleted during cleanup pass")
	}
}

func TestReconcileTTSAccessDeletesPendingRecoveryMarkerAfterOwnedCleanup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) {
		return []*models.TTSRoleGrantRecovery{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("pending recovery marker cleanup should not add roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "listener" || roleID != "role-chat" {
			t.Fatalf("unexpected pending recovery cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		return nil
	}
	deletedRecovery := false
	b.deleteTTSRoleGrantRecoveryFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "listener" || roleID != "role-chat" {
			t.Fatalf("unexpected pending recovery delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deletedRecovery = true
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("pending recovery cleanup should not delete nonexistent grant row: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !removed || !deletedRecovery {
		t.Fatalf("expected owned pending recovery marker to remove role and delete recovery row, removed=%t deletedRecovery=%t", removed, deletedRecovery)
	}
}

func TestReconcileTTSAccessDeletesPendingReceiptAfterOwnedCleanup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error { removed = true; return nil }
	deletedReceipt := false
	b.deleteTTSRoleGrantReceiptFn = func(guildID, userID, roleID string) error { deletedReceipt = true; return nil }
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("pending receipt cleanup should not delete nonexistent grant row")
		return nil
	}
	b.deleteTTSRoleGrantRecoveryFn = func(string, string, string) error {
		t.Fatal("pending receipt cleanup should not delete recovery row")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !removed || !deletedReceipt {
		t.Fatalf("expected owned pending receipt to remove role and delete receipt, removed=%t deletedReceipt=%t", removed, deletedReceipt)
	}
}

func TestReconcileTTSAccessDeletesPendingJournalReceiptAfterOwnedCleanup(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{"role-chat"}}
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{listener}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, Enabled: false}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	b.listTTSRoleGrantRecoveriesFn = func(string) ([]*models.TTSRoleGrantRecovery, error) { return nil, nil }
	b.listTTSRoleGrantReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) { return nil, nil }
	b.listTTSRoleGrantJournalReceiptsFn = func(string) ([]*models.TTSRoleGrantReceipt, error) {
		return []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "listener", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}}, nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error { removed = true; return nil }
	deletedJournal := false
	b.deleteTTSRoleGrantJournalReceiptFn = func(guildID, userID, roleID string) error { deletedJournal = true; return nil }
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("pending journal cleanup should not delete grant row")
		return nil
	}
	b.deleteTTSRoleGrantRecoveryFn = func(string, string, string) error {
		t.Fatal("pending journal cleanup should not delete recovery row")
		return nil
	}
	b.deleteTTSRoleGrantReceiptFn = func(string, string, string) error {
		t.Fatal("pending journal cleanup should not delete receipt row")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !removed || !deletedJournal {
		t.Fatalf("expected owned pending journal receipt to remove role and delete journal receipt, removed=%t deletedJournal=%t", removed, deletedJournal)
	}
}

func TestReconcileTTSAccessRetriesPersistedUnconfirmedGrantWhenRoleMissing(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder"}, Roles: []string{"role-bot", "role-chat"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateUnconfirmed}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }

	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		listener.Roles = append(listener.Roles, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		grants[0] = &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		return nil
	}
	b.removeMemberRoleFn = func(string, string, string) error {
		t.Fatal("persisted unconfirmed desired user without role should not remove role")
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("persisted unconfirmed desired user without role should not delete grant")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected one retry add for persisted unconfirmed grant, got %d", addCalls)
	}
	if len(grants) != 1 || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected persisted unconfirmed grant to promote to tracked after role add, got %+v", grants)
	}
}

func TestReconcileTTSAccessRetriesPersistedIntentOnlyGrantWhenRoleMissing(t *testing.T) {
	b := newTestBot()
	listener := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil}
	botHolder := &discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-holder"}, Roles: []string{"role-bot", "role-chat"}}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{botHolder, listener},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"}, {GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateIntentOnly}}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return grants, nil }

	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		listener.Roles = append(listener.Roles, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		grants[0] = &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		return nil
	}
	b.removeMemberRoleFn = func(string, string, string) error {
		t.Fatal("persisted intent-only desired user without role should not remove role")
		return nil
	}
	b.deleteTTSRoleGrantFn = func(string, string, string) error {
		t.Fatal("persisted intent-only desired user without role should not delete grant")
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected one retry add for persisted intent-only grant, got %d", addCalls)
	}
	if len(grants) != 1 || grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected persisted intent-only grant to promote to tracked after active role add, got %+v", grants)
	}
}

func TestReconcileTTSAccessPromotesAppliedUnconfirmedGrantToTrackedWhenRoleIsConfirmed(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	externalBotUserID := "external-bot"
	channelID := "tts-channel"
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{chatRoleID}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	grants := []*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateAppliedUnconfirmed}}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return grants, nil
	}
	promoted := false
	phase := 1
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "listener" && grant.RoleID == chatRoleID && grant.State == models.TTSRoleGrantStateTracked {
			promoted = true
			grants[0] = &models.TTSRoleGrant{GuildID: grant.GuildID, UserID: grant.UserID, RoleID: grant.RoleID, State: grant.State}
		}
		return nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if phase == 1 {
			t.Fatalf("applied-unconfirmed promotion must not remove role: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		listener, err := session.State.Member(guildID, userID)
		if err != nil {
			return err
		}
		listener.Roles = nil
		return nil
	}
	deleted := false
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "listener" || roleID != chatRoleID {
			t.Fatalf("unexpected applied-unconfirmed delete args: %s/%s/%s", guildID, userID, roleID)
		}
		if phase == 1 {
			t.Fatal("applied-unconfirmed promotion must not delete ownership while user still desires TTS access")
		}
		deleted = true
		grants = nil
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("applied-unconfirmed user with confirmed role should not trigger add: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error during applied-unconfirmed promotion: %v", err)
	}
	if !promoted {
		t.Fatal("expected applied-unconfirmed grant to promote to tracked when a resolved member already has the role")
	}
	if grants[0].State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected applied-unconfirmed grant to promote to tracked, got %+v", grants)
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to load guild state for applied-unconfirmed cleanup test: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"}}
	phase = 2

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error during applied-unconfirmed cleanup: %v", err)
	}
	if !removed || !deleted {
		t.Fatalf("expected reclaimed tracked ownership to remove role and bookkeeping after listener leaves scope, removed=%t deleted=%t", removed, deleted)
	}
	listener, err := session.State.Member("guild-1", "listener")
	if err != nil {
		t.Fatalf("failed to reload listener after applied-unconfirmed cleanup: %v", err)
	}
	if memberHasRole(listener, chatRoleID) {
		t.Fatal("expected reclaimed tracked role to be removed after listener leaves scope")
	}
}

func TestReconcileTTSAccessPromotesIntentOnlyGrantToTrackedWhenRoleIsConfirmedAndCleansUp(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	externalBotUserID := "external-bot"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot", chatRoleID}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: []string{chatRoleID}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
		[]*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "listener", RoleID: chatRoleID, State: models.TTSRoleGrantStateIntentOnly}},
	)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("intent-only user with confirmed role should not trigger add: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error during intent-only promotion: %v", err)
	}
	grant := state.trackedGrants["listener"]
	if grant == nil || grant.State != models.TTSRoleGrantStateTracked {
		t.Fatalf("expected intent-only grant to promote to tracked, got %+v", grant)
	}

	state.setVoiceStates(t, &discordVoiceState{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"})
	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error during reclaimed intent-only cleanup: %v", err)
	}
	if _, exists := state.trackedGrants["listener"]; exists {
		t.Fatalf("expected reclaimed intent-only grant to be deleted after listener leaves scope, got %+v", state.trackedGrants["listener"])
	}
	listener, err := state.session.State.Member("guild-1", "listener")
	if err != nil {
		t.Fatalf("failed to reload listener after intent-only cleanup: %v", err)
	}
	if memberHasRole(listener, chatRoleID) {
		t.Fatal("expected reclaimed intent-only role to be removed after listener leaves scope")
	}
}

func TestReconcileTTSAccessHydratesSparseVoiceOccupantsViaGuildMemberFallback(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	fetchedMembers := make(map[string]int)
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected REST member lookup guild: %s", guildID)
		}
		fetchedMembers[userID]++
		switch userID {
		case "bot-holder":
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID, Bot: true}, Roles: []string{"role-bot"}}, nil
		case "listener":
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
		default:
			t.Fatalf("unexpected REST member lookup user: %s", userID)
			return nil, nil
		}
	}

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return nil, nil
	}

	addedRoles := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addedRoles[userID] = roleID
		return nil
	}
	trackedUpserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		trackedUpserts[grant.UserID] = grant.RoleID
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("sparse-cache reconcile should not remove roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("sparse-cache reconcile should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(fetchedMembers) != 1 || fetchedMembers["listener"] != 1 {
		t.Fatalf("expected cache-miss reconcile to hydrate the sparse listener, got %v", fetchedMembers)
	}
	if len(addedRoles) != 1 || addedRoles["listener"] != chatRoleID {
		t.Fatalf("expected cache-miss reconcile to grant the hydrated listener, got %v", addedRoles)
	}
	if len(trackedUpserts) != 1 || trackedUpserts["listener"] != chatRoleID {
		t.Fatalf("expected cache-miss reconcile to track the hydrated listener grant, got %v", trackedUpserts)
	}
}

func TestReconcileTTSAccessGrantsCachedZeroRoleListenerWithoutRESTFallback(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "bot-holder", Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "listener"}, Roles: nil},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "bot-holder", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	fetchedMembers := make(map[string]int)
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected REST member lookup guild: %s", guildID)
		}
		fetchedMembers[userID]++
		switch userID {
		case "bot-holder":
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{"role-bot"}}, nil
		case "listener":
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
		default:
			t.Fatalf("unexpected REST member lookup user: %s", userID)
			return nil, nil
		}
	}

	channelID := "tts-channel"
	botRoleID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
		return nil, nil
	}

	addedRoles := make(map[string]string)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addedRoles[userID] = roleID
		return nil
	}
	trackedUpserts := make(map[string]string)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		trackedUpserts[grant.UserID] = grant.RoleID
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("sparse cached-member reconcile should not remove roles: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("sparse cached-member reconcile should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	if len(fetchedMembers) != 1 || fetchedMembers["listener"] != 1 {
		t.Fatalf("expected sparse cached-member reconcile to verify listener authority with one REST lookup, got %v", fetchedMembers)
	}
	if len(addedRoles) != 1 || addedRoles["listener"] != chatRoleID {
		t.Fatalf("expected cached zero-role listener to receive the chat role, got %v", addedRoles)
	}
	if len(trackedUpserts) != 1 || trackedUpserts["listener"] != chatRoleID {
		t.Fatalf("expected cached zero-role listener to be tracked, got %v", trackedUpserts)
	}
}

func TestReconcileTTSAccessDoesNotRemoveTrackedGrantsWhenMemberResolutionIsIncomplete(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "tracked-user", ChannelID: "voice-1"}},
	)
	bindTestDiscordSession(b, session)
	restCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		restCalls++
		if guildID != "guild-1" || userID != "tracked-user" {
			t.Fatalf("unexpected incomplete-resolution REST lookup: %s/%s", guildID, userID)
		}
		return nil, nil
	}

	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected incomplete-resolution add args: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}
	upsertStates := make([]string, 0, 1)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID != "tracked-user" || grant.RoleID != chatRoleID {
			t.Fatalf("unexpected incomplete-resolution grant mutation: %+v", grant)
		}
		upsertStates = append(upsertStates, grant.State)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("incomplete member resolution should not remove tracked grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("incomplete member resolution should not delete tracked grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if restCalls != 1 {
		t.Fatalf("expected incomplete member resolution to try one guild-member fallback, got %d", restCalls)
	}
	if addCalls != 1 {
		t.Fatalf("expected incomplete desired member resolution to fail-open grant once, got %d", addCalls)
	}
	if len(upsertStates) != 0 {
		t.Fatalf("expected existing tracked grant to remain tracked without extra grant-state writes during unresolved fail-open add, got %v", upsertStates)
	}
}

func TestReconcileTTSAccessGrantsRolelessBotChannelMemberWhenCachedMemberIsAuthoritative(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	externalBotUserID := "bot-holder"
	channelID := "tts-channel"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	ttsState := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{User: &discordUser{ID: "roleless-listener"}, Roles: nil},
			{User: &discordUser{ID: "stale-user"}, Roles: []string{chatRoleID}},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1"},
		},
		[]*models.TTSRoleGrant{{GuildID: "guild-1", UserID: "stale-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}},
	)
	bindTestDiscordSession(b, ttsState.session)
	ttsState.bind(t, b)

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}

	ttsState.assertTrackedUsers(t, "roleless-listener")
	ttsState.assertUsersWithChatRole(t, chatRoleID, "roleless-listener")
}

func TestReconcileTTSAccessGrantsSparseRolelessVoiceStateMemberDuringReconcileWithoutClaimingOwnership(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{
			GuildID:   "guild-1",
			UserID:    "tracked-user",
			ChannelID: "voice-1",
			Member:    &discordMember{User: &discordUser{ID: "tracked-user"}},
		}},
	)
	bindTestDiscordSession(b, session)
	restCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		restCalls++
		if guildID != "guild-1" || userID != "tracked-user" {
			t.Fatalf("unexpected sparse-member REST lookup: %s/%s", guildID, userID)
		}
		return nil, &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusNotFound},
			Message:  &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"},
		}
	}

	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	added := false
	grantStates := make([]string, 0, 1)
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected sparse voice-state add args: %s/%s/%s", guildID, userID, roleID)
		}
		added = true
		return nil
	}
	tracked := false
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "tracked-user" && grant.RoleID == chatRoleID {
			grantStates = append(grantStates, grant.State)
		}
		if grant.UserID == "tracked-user" && grant.RoleID == chatRoleID && grant.State == models.TTSRoleGrantStateTracked {
			tracked = true
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("sparse voice-state member should not trigger cleanup: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("sparse voice-state member should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if restCalls != 1 {
		t.Fatalf("expected sparse voice-state reconcile to try one identity-only member hydration lookup before fail-open grant, got %d REST calls", restCalls)
	}
	if !added {
		t.Fatal("expected sparse roleless voice-state member to receive the chat role even while unresolved")
	}
	if tracked {
		t.Fatal("expected unresolved sparse roleless voice-state member to remain non-owning after fail-open grant")
	}
	if len(grantStates) == 0 || grantStates[len(grantStates)-1] != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected sparse roleless voice-state member to remain applied-unconfirmed after fail-open grant, got %v", grantStates)
	}
}

func TestReconcileTTSAccessGrantsSparseRolelessVoiceStateMemberWhenHydrationReturnsRetryableError(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{{
			GuildID:   "guild-1",
			UserID:    "tracked-user",
			ChannelID: "voice-1",
			Member:    &discordMember{User: &discordUser{ID: "tracked-user"}},
		}},
	)
	bindTestDiscordSession(b, session)
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		return nil, &discordRESTError{
			Response: &http.Response{StatusCode: http.StatusInternalServerError},
			Message:  &discordAPIErrorMessage{Code: 0, Message: "server error"},
		}
	}

	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected retryable-hydration add args: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}
	grantStates := make([]string, 0, 1)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "tracked-user" && grant.RoleID == chatRoleID {
			grantStates = append(grantStates, grant.State)
		}
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if addCalls != 1 {
		t.Fatalf("expected retryable hydration failure to still fail-open grant once, got %d", addCalls)
	}
	if len(grantStates) == 0 || grantStates[len(grantStates)-1] != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected retryable hydration failure to preserve applied-unconfirmed ownership state, got %v", grantStates)
	}
}

func TestReconcileTTSAccessHydratesSparseRolelessVoiceStateMemberDuringReconcile(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: "role-bot", ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "tracked-user", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "tracked-user"}}},
		},
	)
	bindTestDiscordSession(b, session)
	restCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		restCalls++
		if guildID != "guild-1" || userID != "tracked-user" {
			t.Fatalf("unexpected sparse-member hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
	}

	channelID := "tts-channel"
	botRoleID := "role-bot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botRoleID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) { return nil, nil }
	added := false
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected hydrated sparse voice-state add args: %s/%s/%s", guildID, userID, roleID)
		}
		added = true
		return setSessionMemberRole(session, guildID, userID, roleID, true)
	}
	tracked := false
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "tracked-user" && grant.RoleID == chatRoleID && grant.State == models.TTSRoleGrantStateTracked {
			tracked = true
		}
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("hydrated sparse voice-state member should not trigger cleanup: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("hydrated sparse voice-state member should not delete grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if restCalls != 1 {
		t.Fatalf("expected sparse voice-state reconcile to hydrate exactly once, got %d REST calls", restCalls)
	}
	if !added || !tracked {
		t.Fatalf("expected hydrated sparse roleless voice-state member to be granted and tracked, added=%t tracked=%t", added, tracked)
	}
	member, err := session.State.Member("guild-1", "tracked-user")
	if err != nil {
		t.Fatalf("failed to load hydrated sparse member from session state: %v", err)
	}
	if !memberHasRole(member, chatRoleID) {
		t.Fatal("expected hydrated sparse member to receive the chat role during reconcile")
	}
}

func TestReconcileTTSAccessKeepsTrackedGrantForSparseRolelessOffChannelMemberDeferred(t *testing.T) {
	b := newTestBot()
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	channelID := "tts-channel"
	session := newTTSReconcileSession(t, "guild-1", nil,
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "tracked-user", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "tracked-user"}}},
		},
	)
	bindTestDiscordSession(b, session)
	restCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		restCalls++
		t.Fatalf("sparse off-channel roleless member should not trigger REST fallback: %s/%s", guildID, userID)
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("sparse off-channel roleless member should not trigger grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("sparse off-channel roleless member should not mutate grants: %+v", grant)
		return nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected sparse off-channel cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		return nil
	}
	deleted := false
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected sparse off-channel tracked delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deleted = true
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if restCalls != 0 {
		t.Fatalf("expected sparse off-channel reconcile to avoid REST fallback, got %d calls", restCalls)
	}
	if removed || deleted {
		t.Fatalf("expected sparse off-channel roleless tracked grant to remain deferred, removed=%t deleted=%t", removed, deleted)
	}
}

func TestOnVoiceStateUpdateHydratesSparseRolelessJoinForImmediateGrant(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	externalBotUserID := "bot-holder"
	channelID := "tts-channel"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	state := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}}},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "roleless-listener"}}},
		},
		nil,
	)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || userID != "roleless-listener" {
			t.Fatalf("unexpected live hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
			t.Fatalf("live hydrated reconcile returned error: %v", err)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "roleless-listener"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: ""},
	})

	if hydrationCalls != 1 {
		t.Fatalf("expected one worker-local fresh lookup for roleless-listener, got %d", hydrationCalls)
	}
	state.assertTrackedUsers(t, "roleless-listener")
	state.assertUsersWithChatRole(t, chatRoleID, "roleless-listener")
}

func TestOnVoiceStateUpdateHydratesSparseManualGrantWithoutClaimingOwnership(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	externalBotUserID := "bot-holder"
	channelID := "tts-channel"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	state := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}}},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "manual-holder", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "manual-holder"}}},
		},
		nil,
	)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || userID != "manual-holder" {
			t.Fatalf("unexpected manual-holder live hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{chatRoleID}}, nil
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		return setSessionMemberRole(state.session, guildID, userID, roleID, true)
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
			t.Fatalf("live hydrated manual-grant reconcile returned error: %v", err)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "manual-holder", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "manual-holder"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "manual-holder", ChannelID: ""},
	})

	if hydrationCalls != 1 {
		t.Fatalf("expected one targeted live hydration lookup for manual-holder, got %d", hydrationCalls)
	}
	if addCalls != 0 {
		t.Fatalf("expected hydrated manual grant to avoid Discord add attempts, got %d", addCalls)
	}
	state.assertTrackedUsers(t)
}

func TestOnVoiceStateUpdateGrantsSparseRolelessJoinDespiteUnknownMemberAndRetriesResolution(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	externalBotUserID := "bot-holder"
	channelID := "tts-channel"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	state := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}}},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "roleless-listener"}}},
		},
		nil,
	)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || userID != "roleless-listener" {
			t.Fatalf("unexpected live hydration lookup: %s/%s", guildID, userID)
		}
		if hydrationCalls < 3 {
			return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{chatRoleID}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "roleless-listener" || roleID != chatRoleID {
			t.Fatalf("unexpected live unknown-member add args: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != computeTimerRetryDelay(waitCalls) {
			t.Fatalf("expected retry delay %v, got %v", computeTimerRetryDelay(waitCalls), delay)
		}
		waitCalls++
		return true
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
			t.Fatalf("live unknown-member reconcile returned error: %v", err)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "roleless-listener"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: ""},
	})

	if hydrationCalls != 3 {
		t.Fatalf("expected unresolved fresh lookup to be retried before tracking the grant, got %d member lookups", hydrationCalls)
	}
	if waitCalls != 2 {
		t.Fatalf("expected bounded retries for both unknown-member responses, got %d", waitCalls)
	}
	state.assertTrackedUsers(t, "roleless-listener")

	guild, err := state.session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to load guild state for cleanup verification: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"}}
	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("post-resolution cleanup reconcile returned error: %v", err)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, chatRoleID)
}

func TestOnVoiceStateUpdateHydratesSparseJoinWhileLiveReconcileIsInFlight(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	if !b.tryBeginGuildTTSAccessReconcile("guild-1", true) {
		t.Fatal("expected in-flight live reconcile state to begin")
	}

	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || userID != "roleless-listener" {
			t.Fatalf("unexpected in-flight hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
	}
	scheduleCalls := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		scheduleCalls++
		if guildID != "guild-1" {
			t.Fatalf("unexpected queued reconcile guild %s", guildID)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "roleless-listener"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: ""},
	})

	if hydrationCalls != 0 {
		t.Fatalf("gateway callback must not perform in-flight hydration lookup, got %d", hydrationCalls)
	}
	if scheduleCalls != 1 {
		t.Fatalf("expected one queued live reconcile schedule, got %d", scheduleCalls)
	}
	freshMembers := make(map[string]liveTTSAccessFreshMember)
	if err := b.refreshPendingLiveTTSAccessMembers("guild-1", freshMembers); err != nil {
		t.Fatalf("queued in-flight hydration returned error: %v", err)
	}
	if hydrationCalls != 1 {
		t.Fatalf("expected one in-flight worker hydration lookup, got %d", hydrationCalls)
	}
	if member := freshMembers["roleless-listener"].member; member == nil || member.User == nil {
		t.Fatalf("expected worker-local fresh member during in-flight reconcile, got %+v", member)
	}
}

func TestOnVoiceStateUpdateQueuesFreshRolesWithoutOverwritingCache(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	userID := "listener"
	session := newTTSReconcileSession(t, "guild-1", []*discordMember{
		{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
		{GuildID: "guild-1", User: &discordUser{ID: userID}, Roles: []string{chatRoleID}},
	}, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, actualUserID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || actualUserID != userID {
			t.Fatalf("unexpected fresh member lookup: %s/%s", guildID, actualUserID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: actualUserID}}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected reconcile schedule for guild %s", guildID)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: userID},
	})
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: userID, ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: userID}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: userID, ChannelID: "voice-1"},
	})

	if hydrationCalls != 0 {
		t.Fatalf("gateway callback must not perform fresh member lookup, got %d", hydrationCalls)
	}
	freshMembers := make(map[string]liveTTSAccessFreshMember)
	if err := b.refreshPendingLiveTTSAccessMembers("guild-1", freshMembers); err != nil {
		t.Fatalf("queued fresh member refresh returned error: %v", err)
	}
	if hydrationCalls != 1 {
		t.Fatalf("expected one coalesced fresh member lookup in reconcile worker, got %d", hydrationCalls)
	}
	member, err := session.State.Member("guild-1", userID)
	if err != nil || member == nil {
		t.Fatalf("expected refreshed cached member, got member=%+v err=%v", member, err)
	}
	if !memberHasRole(member, chatRoleID) || freshMembers[userID].member == nil || memberHasRole(freshMembers[userID].member, chatRoleID) {
		t.Fatalf("expected fresh roles to remain isolated from the gateway cache, cached=%+v fresh=%+v", member, freshMembers[userID].member)
	}
}

func TestOnVoiceStateUpdateQueuesSlowLiveMemberRefreshOutsideGatewayCallback(t *testing.T) {
	b := newTestBot()
	channelID := "tts-channel"
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	userID := "listener"
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var hydrationCalls atomic.Int32
	b.getGuildMemberFn = func(guildID, actualUserID string) (*discordMember, error) {
		hydrationCalls.Add(1)
		started <- struct{}{}
		<-release
		return &discordMember{GuildID: guildID, User: &discordUser{ID: actualUserID}}, nil
	}

	done := make(chan struct{})
	go func() {
		b.onVoiceStateUpdate(&discordVoiceStateUpdate{
			VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}}},
			BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: userID},
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("voice-state callback blocked on fresh member hydration")
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("expected reconcile worker to start fresh member hydration")
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: userID, ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: userID}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: userID, ChannelID: "voice-1"},
	})
	close(release)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, active := b.guildTTSAccessReconciles["guild-1"]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !active {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := hydrationCalls.Load(); got != 2 {
		t.Fatalf("expected replacement queued during hydration to receive a fresh lookup on the queued rerun, got %d", got)
	}
}

func TestLiveTTSAccessRefreshSupersededByManualRoleDoesNotClaimOwnership(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{
			{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}},
			{GuildID: guildID, User: &discordUser{ID: userID}},
		},
		[]*discordVoiceState{
			{GuildID: guildID, UserID: botID, ChannelID: "voice-1"},
			{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
		}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	var adds atomic.Int32
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		adds.Add(1)
		return nil
	}
	started := make(chan struct{})
	release := make(chan struct{})
	rolePresentBeforeSecondLookup := make(chan bool, 1)
	var lookups atomic.Int32
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if lookups.Add(1) == 1 {
			close(started)
			<-release
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
		}
		cached, err := state.session.State.Member(guildID, userID)
		rolePresentBeforeSecondLookup <- err == nil && memberHasRole(cached, roleID)
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
		BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID},
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("expected first REST refresh to start")
	}
	if err := state.session.State.MemberAdd(&discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}); err != nil {
		close(release)
		t.Fatalf("failed to cache newer member state: %v", err)
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-2"},
		BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
	})
	close(release)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, active := b.guildTTSAccessReconciles[guildID]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !active {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := lookups.Load(); got != 2 {
		t.Fatalf("expected both requests hydrated before reconcile, got %d", got)
	}
	select {
	case present := <-rolePresentBeforeSecondLookup:
		if !present {
			t.Fatal("superseded REST response overwrote the newer cached manual role")
		}
	default:
		t.Fatal("replacement refresh did not inspect the member cache")
	}
	if got := adds.Load(); got != 0 {
		t.Fatalf("manual role must not be claimed via an add, got %d", got)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID, userID)
}

func TestLiveTTSAccessMemberUpdateDuringRefreshKeepsManualRole(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var lookups atomic.Int32
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		if lookups.Add(1) == 1 {
			close(started)
			<-release
			return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
	}
	var adds atomic.Int32
	b.addMemberRoleFn = func(string, string, string) error { adds.Add(1); return nil }
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool { return true }
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID}})
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("fresh lookup did not start")
	}
	if err := state.session.State.MemberAdd(&discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}); err != nil {
		close(release)
		t.Fatalf("cache manual role: %v", err)
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.guildTTSAccessReconcilesMux.Lock()
		_, active := b.guildTTSAccessReconciles[guildID]
		b.guildTTSAccessReconcilesMux.Unlock()
		if !active {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := lookups.Load(); got != 2 {
		t.Fatalf("expected second fresh lookup after member update, got %d", got)
	}
	if got := adds.Load(); got != 0 {
		t.Fatalf("manual role must not be claimed by the bot, got %d adds", got)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID, userID)
}

func TestLiveTTSAccessUnknownMemberDoesNotTrustStaleRoleBit(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}, Roles: []string{roleID}}}}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		return nil, &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: &discordAPIErrorMessage{Code: discordErrCodeUnknownMember, Message: "Unknown Member"}}
	}
	adds := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error { adds++; return nil }
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool { return false }
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err == nil {
		t.Fatal("unresolved member should request another reconcile")
	}
	if adds != 1 {
		t.Fatalf("stale cached role must not suppress unresolved fail-open role attempt, got %d", adds)
	}
	if grant := state.trackedGrants[userID]; grant == nil || grant.State == models.TTSRoleGrantStateTracked {
		t.Fatalf("unknown-member role attempt must not claim ownership, got %+v", grant)
	}
}

func TestLiveTTSAccessReconcileUsesFreshMemberOverVoiceStateRoles(t *testing.T) {
	for _, tc := range []struct {
		name       string
		voiceRoles []string
		freshRoles []string
		wantAdd    bool
	}{
		{name: "stale voice state omits manual role", freshRoles: []string{"role-chat"}},
		{name: "stale voice state retains removed role", voiceRoles: []string{"role-chat"}, wantAdd: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBot()
			guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
			channelID := "tts-channel"
			state := newLiveTTSAccessState(t, guildID, botID, roleID,
				[]*discordMember{
					{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}},
					{GuildID: guildID, User: &discordUser{ID: userID}, Roles: tc.voiceRoles},
				},
				[]*discordVoiceState{
					{GuildID: guildID, UserID: botID, ChannelID: "voice-1"},
					{GuildID: guildID, UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}, Roles: tc.voiceRoles}},
				}, nil)
			bindTestDiscordSession(b, state.session)
			state.bind(t, b)
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
			}
			b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
				return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: tc.freshRoles}, nil
			}
			adds := 0
			b.addMemberRoleFn = func(guildID, userID, roleID string) error {
				adds++
				return setSessionMemberRole(state.session, guildID, userID, roleID, true)
			}
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
			if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
				t.Fatalf("live access reconcile failed: %v", err)
			}
			if tc.wantAdd && adds != 1 || !tc.wantAdd && adds != 0 {
				t.Fatalf("expected add=%t, got %d calls", tc.wantAdd, adds)
			}
			if tc.wantAdd {
				state.assertTrackedUsers(t, userID)
			} else {
				state.assertTrackedUsers(t)
			}
		})
	}
}

func TestLiveTTSAccessReconcileDrainsRefreshQueuedAfterInitialDrain(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}}, nil)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	configCalls := 0
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		configCalls++
		if configCalls == 1 {
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	lookups := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		lookups++
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
	}
	adds := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error { adds++; return nil }
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("reconcile after queued refresh failed: %v", err)
	}
	if configCalls < 2 || lookups == 0 || adds != 0 {
		t.Fatalf("expected restart and fresh manual role before mutation, config=%d lookups=%d adds=%d", configCalls, lookups, adds)
	}
	state.assertTrackedUsers(t)
}

func TestLiveTTSAccessPreflightFailureKeepsRefreshUntilConfigConfirmed(t *testing.T) {
	for _, active := range []bool{true, false} {
		name := "inactive config"
		if active {
			name = "active config"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
			channelID := "tts-channel"
			state := newLiveTTSAccessState(t, guildID, botID, roleID,
				[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
				[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: userID}, Roles: []string{roleID}}}}, nil)
			bindTestDiscordSession(b, state.session)
			state.bind(t, b)
			lookups := 0
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				lookups++
				if lookups == 1 {
					return nil, fmt.Errorf("transient config lookup failure")
				}
				if !active {
					return nil, nil
				}
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
			}
			refreshes := 0
			b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
				refreshes++
				return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
			}
			adds := 0
			b.addMemberRoleFn = func(guildID, userID, roleID string) error {
				adds++
				return setSessionMemberRole(state.session, guildID, userID, roleID, true)
			}
			b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
				if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
					t.Fatalf("reconcile after failed preflight: %v", err)
				}
			}
			b.onVoiceStateUpdate(&discordVoiceStateUpdate{
				VoiceState:   &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"},
				BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID},
			})
			if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
				t.Fatal("expected confirmed config to drain the pending refresh")
			}
			if active {
				if refreshes != 1 || adds != 1 {
					t.Fatalf("expected fresh role lookup and grant, refreshes=%d adds=%d", refreshes, adds)
				}
				state.assertTrackedUsers(t, userID)
			} else if refreshes != 0 || adds != 0 {
				t.Fatalf("inactive config must not fetch member or grant role, refreshes=%d adds=%d", refreshes, adds)
			}
		})
	}
}

func TestLiveTTSAccessConfigConfirmationExhaustionSchedulesDeferredRefresh(t *testing.T) {
	for _, allowCleanup := range []bool{true, false} {
		name := "startup-safe"
		if allowCleanup {
			name = "live cleanup"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			defer b.lifecycleCancel()
			const guildID = "guild-1"
			var lookups atomic.Int32
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				lookups.Add(1)
				return nil, fmt.Errorf("config temporarily unavailable")
			}
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "listener", currentChannelID: "voice-1"})
			var waits atomic.Int32
			delayed := make(chan time.Duration, 1)
			release := make(chan struct{})
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				if waits.Add(1) <= int32(maxLiveTTSAccessConfigLookupRetries) {
					return true
				}
				delayed <- delay
				select {
				case <-release:
					return true
				case <-ctx.Done():
					return false
				}
			}
			scheduled := make(chan string, 1)
			b.scheduleGuildTTSAccessReconcileFn = func(guildID string) { scheduled <- "live" }
			b.scheduleGuildTTSAccessStartupReconcileFn = func(guildID string) { scheduled <- "startup-safe" }
			if err := b.runGuildTTSAccessReconcile(b.backgroundContext(), guildID, allowCleanup); err != nil {
				t.Fatalf("expected exhausted config confirmation to schedule deferred retry, got %v", err)
			}
			if got := lookups.Load(); got != int32(maxLiveTTSAccessConfigLookupRetries+1) {
				t.Fatalf("expected bounded config confirmation attempts, got %d", got)
			}
			if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 1 {
				t.Fatal("pending member refresh must survive exhausted config confirmation")
			}
			select {
			case delay := <-delayed:
				if delay != computeTimerRetryDelay(maxLiveTTSAccessConfigLookupRetries) {
					t.Fatalf("unexpected deferred retry delay %v", delay)
				}
			case <-time.After(time.Second):
				t.Fatal("expected delayed reconcile to be scheduled")
			}
			close(release)
			want := "startup-safe"
			if allowCleanup {
				want = "live"
			}
			select {
			case mode := <-scheduled:
				if mode != want {
					t.Fatalf("expected %s deferred reconcile, got %s", want, mode)
				}
			case <-time.After(time.Second):
				t.Fatal("expected deferred reconcile dispatch")
			}
		})
	}
}

func TestLiveTTSAccessLeaveConfigFailureSchedulesDeferredCleanup(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return nil, fmt.Errorf("config lookup unavailable")
	}
	var waits atomic.Int32
	delayed := make(chan struct{}, 1)
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if waits.Add(1) > int32(maxLiveTTSAccessConfigLookupRetries) {
			delayed <- struct{}{}
			return false
		}
		return true
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener"},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener", ChannelID: "voice-1"},
	})
	select {
	case <-delayed:
	case <-time.After(time.Second):
		t.Fatal("expected deferred tracked-grant cleanup after exhausted config lookups")
	}
}

func TestLiveTTSAccessRefreshDoesNotBlockCleanupAfterConfigDeactivation(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}},
		[]*models.TTSRoleGrant{{GuildID: guildID, UserID: userID, RoleID: roleID, State: models.TTSRoleGrantStateTracked}})
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	lookups := 0
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		lookups++
		if lookups == 1 {
			return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
		}
		return nil, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	b.getGuildMemberFn = func(string, string) (*discordMember, error) {
		t.Fatal("inactive config must not fetch the formerly eligible member")
		return nil, nil
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID}})
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("inactive cleanup blocked by pending refresh: %v", err)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID)
	if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
		t.Fatal("inactive config must discard pending refresh")
	}
}

func TestLiveTTSAccessLeaveCancelsPendingJoinRefresh(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}},
		[]*models.TTSRoleGrant{{GuildID: guildID, UserID: userID, RoleID: roleID, State: models.TTSRoleGrantStateTracked}})
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}
	b.getGuildMemberFn = func(string, string) (*discordMember, error) {
		t.Fatal("departed member must not be refreshed")
		return nil, nil
	}
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID}})
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: guildID, UserID: userID}, BeforeUpdate: &discordVoiceState{GuildID: guildID, UserID: userID, ChannelID: "voice-1"}})
	state.setVoiceStates(t, &discordVoiceState{GuildID: guildID, UserID: botID, ChannelID: "voice-1"})
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("leave cleanup blocked by pending join: %v", err)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, roleID)
	if len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
		t.Fatal("departed user refresh must be discarded")
	}
}

func TestLiveTTSAccessDepartedMemberIsNotRequeuedAfterCacheChange(t *testing.T) {
	b := newTestBot()
	guildID, userID, botID, roleID := "guild-1", "listener", "bot-holder", "role-chat"
	channelID := "tts-channel"
	state := newLiveTTSAccessState(t, guildID, botID, roleID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}}, {GuildID: guildID, User: &discordUser{ID: userID}}},
		[]*discordVoiceState{{GuildID: guildID, UserID: botID, ChannelID: "voice-1"}, {GuildID: guildID, UserID: userID, ChannelID: "voice-1"}},
		[]*models.TTSRoleGrant{{GuildID: guildID, UserID: userID, RoleID: roleID, State: models.TTSRoleGrantStateTracked}})
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	lookups := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		lookups++
		if lookups > 1 {
			return nil, fmt.Errorf("departed member must not be refreshed")
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
	}
	freshMembers := make(map[string]liveTTSAccessFreshMember)
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: userID, currentChannelID: "voice-1"})
	if err := b.refreshPendingLiveTTSAccessMembers(guildID, freshMembers); err != nil {
		t.Fatalf("initial refresh: %v", err)
	}
	state.setVoiceStates(t, &discordVoiceState{GuildID: guildID, UserID: botID, ChannelID: "voice-1"})
	if err := state.session.State.MemberAdd(&discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}); err != nil {
		t.Fatalf("update departed member cache: %v", err)
	}
	ctx := context.WithValue(context.Background(), liveTTSAccessFreshMembersContextKey{}, freshMembers)
	if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
		t.Fatalf("departed member must not queue another refresh: %v", err)
	}
	if len(freshMembers) != 0 || len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
		t.Fatal("departed member snapshot and request must be discarded")
	}
	if err := b.runGuildTTSAccessReconcile(context.Background(), guildID, true); err != nil {
		t.Fatalf("tracked grant cleanup after departure: %v", err)
	}
	if lookups != 1 {
		t.Fatalf("expected no REST refresh after departure, got %d", lookups)
	}
	state.assertTrackedUsers(t)
}

func TestRunGuildTTSAccessReconcileIsolatesPersistentMemberRefreshFailure(t *testing.T) {
	for _, tracked := range []bool{false, true} {
		name := "failed member awaiting grant"
		if tracked {
			name = "failed member protected from cleanup"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestBot()
			defer b.lifecycleCancel()
			guildID, botID, roleID := "guild-1", "bot-holder", "role-chat"
			channelID := "tts-channel"
			failedRoles := []string{"role-member"}
			failedChannel := "voice-1"
			grants := []*models.TTSRoleGrant{{GuildID: guildID, UserID: "departed", RoleID: roleID, State: models.TTSRoleGrantStateTracked}}
			if tracked {
				failedRoles = append(failedRoles, roleID)
				failedChannel = "voice-2"
				grants = append(grants, &models.TTSRoleGrant{GuildID: guildID, UserID: "failed", RoleID: roleID, State: models.TTSRoleGrantStateTracked})
			}
			state := newLiveTTSAccessState(t, guildID, botID, roleID,
				[]*discordMember{
					{GuildID: guildID, User: &discordUser{ID: botID, Bot: true}},
					{GuildID: guildID, User: &discordUser{ID: "failed"}, Roles: failedRoles},
					{GuildID: guildID, User: &discordUser{ID: "healthy"}, Roles: []string{"role-member"}},
					{GuildID: guildID, User: &discordUser{ID: "departed"}, Roles: []string{roleID}},
				},
				[]*discordVoiceState{
					{GuildID: guildID, UserID: botID, ChannelID: "voice-1"},
					{GuildID: guildID, UserID: "failed", ChannelID: failedChannel},
					{GuildID: guildID, UserID: "healthy", ChannelID: "voice-1"},
				}, grants)
			bindTestDiscordSession(b, state.session)
			state.bind(t, b)
			b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
			}
			failedLookups, healthyLookups := 0, 0
			b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
				if userID == "failed" {
					failedLookups++
					return nil, fmt.Errorf("persistent member REST failure")
				}
				if userID != "healthy" {
					t.Fatalf("unexpected hydration for %s", userID)
				}
				healthyLookups++
				return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{"role-member"}}, nil
			}
			addRole := b.addMemberRoleFn
			b.addMemberRoleFn = func(guildID, userID, roleID string) error {
				if userID != "healthy" {
					t.Fatalf("failed refresh must not permit a role add for %s", userID)
				}
				return addRole(guildID, userID, roleID)
			}
			removeRole := b.removeMemberRoleFn
			b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
				if userID != "departed" {
					t.Fatalf("failed refresh must protect tracked role for %s", userID)
				}
				return removeRole(guildID, userID, roleID)
			}
			waits := 0
			deferred := make(chan time.Duration, 1)
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				waits++
				if waits > maxLiveTTSAccessConfigLookupRetries {
					deferred <- delay
					return false
				}
				// Unrelated grants and removals must finish before the first retry.
				if tracked {
					state.assertTrackedUsers(t, "failed", "healthy")
					state.assertUsersWithChatRole(t, roleID, "failed", "healthy")
				} else {
					state.assertTrackedUsers(t, "healthy")
					state.assertUsersWithChatRole(t, roleID, "healthy")
				}
				return true
			}
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "failed", currentChannelID: failedChannel})
			b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "healthy", currentChannelID: "voice-1"})
			logs := captureBotLogsAtLevel(t, "info", func() {
				if err := b.runGuildTTSAccessReconcile(b.backgroundContext(), guildID, true); err != nil {
					t.Fatalf("expected isolated failure and deferred recovery, got %v", err)
				}
			})
			for _, reason := range []string{ttsLogReasonCandidateSnapshot, ttsLogReasonRoleAddAttempt, ttsLogReasonRoleAddSuccess} {
				if !strings.Contains(logs, `reason="`+reason+`"`) {
					t.Fatalf("expected actual reconcile diagnostic %s in %s", reason, logs)
				}
			}
			if strings.Contains(logs, "desired_user_ids") {
				t.Fatal("reconciliation logs must not expose the eligible-member roster")
			}
			if failedLookups != maxLiveTTSAccessConfigLookupRetries+1 || healthyLookups != 1 {
				t.Fatalf("unexpected refresh attempts: failed=%d healthy=%d", failedLookups, healthyLookups)
			}
			pending := b.pendingLiveTTSAccessMemberRefreshes(guildID)
			if len(pending) != 1 || pending[0].userID != "failed" {
				t.Fatalf("only failed member should remain pending, got %+v", pending)
			}
			select {
			case delay := <-deferred:
				if delay != computeTimerRetryDelay(maxLiveTTSAccessConfigLookupRetries) {
					t.Fatalf("unexpected deferred delay: %v", delay)
				}
			case <-time.After(time.Second):
				t.Fatal("failed member must retain deferred recovery")
			}
		})
	}
}

func TestFailedLiveTTSAccessMemberRefreshStillFencesReplacement(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	guildID, channelID, botID, roleID := "guild-1", "tts-channel", "bot-holder", "role-chat"
	bindTestDiscordSession(b, newTTSReconcileSession(t, guildID, nil, nil))
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	b.getGuildMemberFn = func(string, string) (*discordMember, error) {
		return nil, fmt.Errorf("member lookup failed")
	}
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "failed", currentChannelID: "voice-1"})
	fresh := make(map[string]liveTTSAccessFreshMember)
	if err := b.refreshPendingLiveTTSAccessMembers(guildID, fresh); err == nil {
		t.Fatal("expected failed member lookup")
	}
	ctx := context.WithValue(context.Background(), liveTTSAccessFreshMembersContextKey{}, fresh)
	if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); err != nil {
		t.Fatalf("processed failure must not block unrelated mutations: %v", err)
	}
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "failed", currentChannelID: "voice-2"})
	if err := b.checkPendingLiveTTSAccessMemberRefreshes(ctx, guildID); !stdErrors.Is(err, errTTSAccessRefreshQueued) {
		t.Fatalf("replacement refresh must fence stale decisions, got %v", err)
	}
}

func TestRunGuildTTSAccessReconcilePreservesRefreshRecoveryAfterRepositoryFailure(t *testing.T) {
	for _, allowCleanup := range []bool{false, true} {
		for _, mode := range []string{"persistent", "transient", "interrupted"} {
			t.Run(fmt.Sprintf("cleanup=%t/%s", allowCleanup, mode), func(t *testing.T) {
				b := newTestBot()
				defer b.lifecycleCancel()
				guildID, channelID, botID, roleID := "guild-1", "tts-channel", "bot-holder", "role-chat"
				bindTestDiscordSession(b, newTTSReconcileSession(t, guildID,
					[]*discordMember{{GuildID: guildID, User: &discordUser{ID: "listener"}, Roles: []string{"role-member"}}},
					[]*discordVoiceState{{GuildID: guildID, UserID: "listener", ChannelID: "voice-1"}}))
				b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
					return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
				}
				refreshFailure := stdErrors.New("member REST failure during repository outage")
				repositoryFailure := stdErrors.New("tracked grant repository unavailable")
				hydrations, listings := 0, 0
				b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
					hydrations++
					if mode != "transient" || hydrations == 1 {
						return nil, refreshFailure
					}
					return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{roleID}}, nil
				}
				b.listTTSRoleGrantsFn = func(string) ([]*models.TTSRoleGrant, error) {
					listings++
					if mode != "transient" || listings == 1 {
						return nil, repositoryFailure
					}
					return nil, nil
				}
				var waits atomic.Int32
				deferred := make(chan time.Duration, 1)
				dispatched := make(chan bool, 1)
				b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
					if mode == "interrupted" {
						return false
					}
					if waits.Add(1) > int32(maxLiveTTSAccessConfigLookupRetries) {
						deferred <- delay
					}
					return true
				}
				b.scheduleGuildTTSAccessReconcileFn = func(string) { dispatched <- true }
				b.scheduleGuildTTSAccessStartupReconcileFn = func(string) { dispatched <- false }
				b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: guildID, userID: "listener", currentChannelID: "voice-1"})
				var runErr error
				logs := captureBotLogsAtLevel(t, "info", func() {
					runErr = b.runGuildTTSAccessReconcile(b.backgroundContext(), guildID, allowCleanup)
				})
				for _, failure := range []error{refreshFailure, repositoryFailure} {
					if !strings.Contains(logs, failure.Error()) {
						t.Fatalf("retry diagnostics lost %v: %s", failure, logs)
					}
				}
				if mode == "interrupted" {
					if !stdErrors.Is(runErr, refreshFailure) || !stdErrors.Is(runErr, repositoryFailure) {
						t.Fatalf("both failures must remain inspectable, got %v", runErr)
					}
					return
				}
				if runErr != nil {
					t.Fatalf("expected retry/deferred recovery, got %v", runErr)
				}
				if mode == "transient" {
					if hydrations != 2 || listings != 2 || waits.Load() != 1 || len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 0 {
						t.Fatalf("transient failures did not recover: hydrations=%d listings=%d waits=%d", hydrations, listings, waits.Load())
					}
					return
				}
				if hydrations != maxLiveTTSAccessConfigLookupRetries+1 || listings != hydrations || len(b.pendingLiveTTSAccessMemberRefreshes(guildID)) != 1 {
					t.Fatalf("expected bounded attempts and retained refresh: hydrations=%d listings=%d", hydrations, listings)
				}
				select {
				case delay := <-deferred:
					if delay != computeTimerRetryDelay(maxLiveTTSAccessConfigLookupRetries) {
						t.Fatalf("unexpected deferred delay %v", delay)
					}
				case <-time.After(time.Second):
					t.Fatal("combined failures must schedule deferred recovery")
				}
				select {
				case cleanup := <-dispatched:
					if cleanup != allowCleanup {
						t.Fatalf("deferred retry changed cleanup mode: %t", cleanup)
					}
				case <-time.After(time.Second):
					t.Fatal("deferred recovery was not dispatched")
				}
			})
		}
	}
}

func TestRunGuildTTSAccessReconcileRetriesFailedMemberRefreshBeforeGrant(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	channelID, botID, roleID := "tts-channel", "bot-holder", "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &botID, ChatRoleID: &roleID, Enabled: true}, nil
	}
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if hydrationCalls == 1 {
			return nil, fmt.Errorf("transient member lookup failure")
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		return true
	}
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "listener", currentChannelID: "voice-1"})
	if err := b.runGuildTTSAccessReconcile(context.Background(), "guild-1", true); err != nil {
		t.Fatalf("expected transient refresh to recover, got %v", err)
	}
	if hydrationCalls != 2 || waitCalls != 1 || len(b.pendingLiveTTSAccessMemberRefreshes("guild-1")) != 0 {
		t.Fatalf("expected one retry and drained refresh queue, hydration=%d waits=%d pending=%d", hydrationCalls, waitCalls, len(b.pendingLiveTTSAccessMemberRefreshes("guild-1")))
	}
	if len(b.pendingLiveTTSAccessMemberRefreshes("guild-1")) != 0 {
		t.Fatal("expected worker to consume fresh member after retry")
	}
}

func TestQueuedLiveTTSAccessMemberRefreshCoalescesRepeatedVoiceEvents(t *testing.T) {
	b := newTestBot()
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "listener", currentChannelID: "voice-1"})
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "listener", previousChannelID: "voice-1", currentChannelID: "voice-2"})
	b.queueLiveTTSAccessMemberRefresh(liveVoiceStateHandle{guildID: "guild-1", userID: "other-listener", currentChannelID: "voice-1"})

	requests := b.pendingLiveTTSAccessMemberRefreshes("guild-1")
	if len(requests) != 2 {
		t.Fatalf("expected one queued refresh per user, got %d requests", len(requests))
	}
	for _, request := range requests {
		if request.userID == "listener" && request.currentChannelID != "voice-2" {
			t.Fatalf("expected latest listener event to replace queued refresh, got %+v", request)
		}
	}
}

func TestOnVoiceStateUpdateHydratesSparseJoinWhileStartupSafeReconcileIsInFlight(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	channelID := "tts-channel"
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	if !b.tryBeginGuildTTSAccessReconcile("guild-1", false) {
		t.Fatal("expected in-flight startup-safe reconcile state to begin")
	}

	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || userID != "roleless-listener" {
			t.Fatalf("unexpected startup-safe in-flight hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
	}
	scheduleCalls := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		scheduleCalls++
		if guildID != "guild-1" {
			t.Fatalf("unexpected queued reconcile guild %s", guildID)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "roleless-listener"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: ""},
	})

	if hydrationCalls != 0 {
		t.Fatalf("gateway callback must not perform startup-safe in-flight hydration lookup, got %d", hydrationCalls)
	}
	if scheduleCalls != 1 {
		t.Fatalf("expected one queued live reconcile schedule from startup-safe in-flight state, got %d", scheduleCalls)
	}
	freshMembers := make(map[string]liveTTSAccessFreshMember)
	if err := b.refreshPendingLiveTTSAccessMembers("guild-1", freshMembers); err != nil {
		t.Fatalf("queued startup-safe hydration returned error: %v", err)
	}
	if hydrationCalls != 1 {
		t.Fatalf("expected one startup-safe worker hydration lookup, got %d", hydrationCalls)
	}
	if member := freshMembers["roleless-listener"].member; member == nil || member.User == nil {
		t.Fatalf("expected worker-local fresh member during startup-safe reconcile, got %+v", member)
	}
}

func TestOnVoiceStateUpdateSkipsHydrationWhileTrackedGrantCleanupReconcileIsInFlight(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	b.ttsAccessInterestedGuildsMux.Lock()
	if b.ttsAccessInterestedGuilds == nil {
		b.ttsAccessInterestedGuilds = make(map[string]ttsAccessInterestedGuildState)
	}
	state := b.ttsAccessInterestedGuilds["guild-1"]
	state.hasTrackedGrant = true
	state.grantInterestTouched = true
	b.ttsAccessInterestedGuilds["guild-1"] = state
	b.ttsAccessInterestedGuildsMux.Unlock()
	b.ttsAccessInterestedGuildsReady = true
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return nil, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS role grant lookup guild %s", guildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: "role-chat", State: models.TTSRoleGrantStateTracked}}, nil
	}
	if !b.tryBeginGuildTTSAccessReconcile("guild-1", true) {
		t.Fatal("expected in-flight tracked-grant cleanup reconcile state to begin")
	}

	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}, nil
	}
	scheduleCalls := 0
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		scheduleCalls++
		if guildID != "guild-1" {
			t.Fatalf("unexpected queued reconcile guild %s", guildID)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "roleless-listener"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "roleless-listener", ChannelID: ""},
	})

	if hydrationCalls != 0 {
		t.Fatalf("expected tracked-grant-only in-flight cleanup to skip hydration, got %d lookups", hydrationCalls)
	}
	if scheduleCalls != 1 {
		t.Fatalf("expected one queued tracked-grant cleanup reconcile, got %d", scheduleCalls)
	}
	if _, err := session.State.Member("guild-1", "roleless-listener"); err == nil {
		t.Fatal("expected tracked-grant-only in-flight cleanup to avoid caching hydrated member state")
	}
}

func TestOnVoiceStateUpdateHydratesSparseCachedManualGrantHolderBeforeReconcile(t *testing.T) {
	b := newTestBot()
	chatRoleID := "role-chat"
	externalBotUserID := "bot-holder"
	channelID := "tts-channel"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected TTS config lookup guild %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}

	state := newLiveTTSAccessState(t, "guild-1", externalBotUserID, chatRoleID,
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: "guild-1", User: &discordUser{ID: "manual-holder"}, Roles: nil},
		},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "manual-holder", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "manual-holder"}}},
		},
		nil,
	)
	bindTestDiscordSession(b, state.session)
	state.bind(t, b)
	hydrationCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		hydrationCalls++
		if guildID != "guild-1" || userID != "manual-holder" {
			t.Fatalf("unexpected sparse cached hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{chatRoleID}}, nil
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		return setSessionMemberRole(state.session, guildID, userID, roleID, true)
	}
	b.scheduleGuildTTSAccessReconcileFn = func(guildID string) {
		if err := b.reconcileGuildTTSAccess(guildID); err != nil {
			t.Fatalf("live sparse-cached manual-grant reconcile returned error: %v", err)
		}
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "manual-holder", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "manual-holder"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "manual-holder", ChannelID: ""},
	})

	if hydrationCalls != 1 {
		t.Fatalf("expected one hydration lookup for sparse cached manual-holder, got %d", hydrationCalls)
	}
	if addCalls != 0 {
		t.Fatalf("expected sparse cached manual grant to avoid Discord add attempts, got %d", addCalls)
	}
	state.assertTrackedUsers(t)
	state.assertUsersWithChatRole(t, chatRoleID, "manual-holder")
}

func TestReconcileTTSAccessKeepsUnresolvedBotChannelUsersOutOfCleanupDecisions(t *testing.T) {
	b := newTestBot()
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	channelID := "tts-channel"
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}}},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "tracked-user", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)
	restCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		restCalls++
		if guildID != "guild-1" || userID != "tracked-user" {
			t.Fatalf("unexpected bot-channel fallback lookup: %s/%s", guildID, userID)
		}
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	addCalls := 0
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		addCalls++
		if guildID != "guild-1" || userID != "tracked-user" || roleID != chatRoleID {
			t.Fatalf("unexpected unresolved bot-channel add args: %s/%s/%s", guildID, userID, roleID)
		}
		return nil
	}
	upsertStates := make([]string, 0, 1)
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID != "tracked-user" || grant.RoleID != chatRoleID {
			t.Fatalf("unexpected unresolved bot-channel grant mutation: %+v", grant)
		}
		upsertStates = append(upsertStates, grant.State)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("unresolved bot-channel user should not trigger cleanup: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("unresolved bot-channel user should not delete tracked grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if restCalls != 1 {
		t.Fatalf("expected bot-channel unresolved user to try one guild-member fallback, got %d", restCalls)
	}
	if addCalls != 1 {
		t.Fatalf("expected unresolved desired bot-channel user to fail-open grant once, got %d", addCalls)
	}
	if len(upsertStates) != 0 {
		t.Fatalf("expected existing tracked bot-channel grant to remain tracked without extra grant-state writes during unresolved fail-open add, got %v", upsertStates)
	}
}

func TestComputeDesiredTTSAccessMembersIncludesOffChannelUnresolvedUsersInCleanupDeferral(t *testing.T) {
	b := newTestBot()
	const guildID = "guild-1"
	const externalBotUserID = "bot-holder"
	session := newTTSReconcileSession(t, guildID,
		[]*discordMember{{GuildID: guildID, User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}}},
		[]*discordVoiceState{
			{GuildID: guildID, UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: guildID, UserID: "unresolved-other-channel-user", ChannelID: "voice-2"},
		},
	)
	bindTestDiscordSession(b, session)

	desiredMembers, unresolvedDesiredUsers, memberResolutionIncomplete, _, err := b.computeDesiredTTSAccessMembers(context.Background(), guildID, externalBotUserID)
	if err != nil {
		t.Fatalf("computeDesiredTTSAccessMembers returned error: %v", err)
	}
	if !memberResolutionIncomplete {
		t.Fatal("expected off-channel unresolved voice occupant to mark member resolution incomplete")
	}
	if len(desiredMembers) != 0 {
		t.Fatalf("expected no desired human members when only the external bot is resolved in its channel, got %v", desiredMembers)
	}
	if _, unresolved := unresolvedDesiredUsers["unresolved-other-channel-user"]; !unresolved {
		t.Fatalf("expected off-channel unresolved voice occupant to be kept out of cleanup decisions, got %v", unresolvedDesiredUsers)
	}
}

func TestReconcileTTSAccessKeepsUnresolvedOffChannelUsersOutOfCleanupDecisions(t *testing.T) {
	b := newTestBot()
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	channelID := "tts-channel"
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}}},
		[]*discordVoiceState{
			{GuildID: "guild-1", UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: "guild-1", UserID: "tracked-user", ChannelID: "voice-2"},
		},
	)
	bindTestDiscordSession(b, session)
	restCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		restCalls++
		if guildID != "guild-1" || userID != "tracked-user" {
			t.Fatalf("unexpected off-channel fallback lookup: %s/%s", guildID, userID)
		}
		return nil, nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "tracked-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("off-channel unresolved user should not trigger grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		t.Fatalf("off-channel unresolved user should not mutate grants: %+v", grant)
		return nil
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		t.Fatalf("off-channel unresolved user should not trigger cleanup: %s/%s/%s", guildID, userID, roleID)
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		t.Fatalf("off-channel unresolved user should not delete tracked grants: %s/%s/%s", guildID, userID, roleID)
		return nil
	}

	if err := b.reconcileGuildTTSAccess("guild-1"); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if restCalls != 0 {
		t.Fatalf("expected off-channel unresolved user to avoid guild-member fallback outside the desired grant scope, got %d", restCalls)
	}
}

func TestComputeDesiredTTSAccessMembersKeepsRolelessBotChannelMemberEligible(t *testing.T) {
	b := newTestBot()
	const guildID = "guild-1"
	const externalBotUserID = "bot-holder"
	session := newTTSReconcileSession(t, guildID,
		[]*discordMember{
			{GuildID: guildID, User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: guildID, User: &discordUser{ID: "roleless-listener"}, Roles: nil},
		},
		[]*discordVoiceState{
			{GuildID: guildID, UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: guildID, UserID: "roleless-listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)

	desiredMembers, unresolvedDesiredUsers, memberResolutionIncomplete, _, err := b.computeDesiredTTSAccessMembers(context.Background(), guildID, externalBotUserID)
	if err != nil {
		t.Fatalf("computeDesiredTTSAccessMembers returned error: %v", err)
	}
	if memberResolutionIncomplete {
		t.Fatal("expected cached zero-role member to remain fully eligible")
	}
	if _, ok := desiredMembers["roleless-listener"]; !ok {
		t.Fatalf("expected roleless bot-channel listener to remain in desired members, got %v", desiredMembers)
	}
	if _, unresolved := unresolvedDesiredUsers["roleless-listener"]; unresolved {
		t.Fatalf("expected cached zero-role bot-channel listener to remain eligible, got %v", unresolvedDesiredUsers)
	}
}

func TestReconcileTTSAccessCleansStaleTrackedGrantForZeroRoleBotChannelMember(t *testing.T) {
	b := newTestBot()
	const guildID = "guild-1"
	externalBotUserID := "bot-holder"
	chatRoleID := "role-chat"
	channelID := "tts-channel"
	session := newTTSReconcileSession(t, guildID,
		[]*discordMember{
			{GuildID: guildID, User: &discordUser{ID: externalBotUserID, Bot: true}, Roles: []string{"role-bot"}},
			{GuildID: guildID, User: &discordUser{ID: "roleless-listener"}, Roles: nil},
			{GuildID: guildID, User: &discordUser{ID: "stale-user"}, Roles: []string{chatRoleID}},
		},
		[]*discordVoiceState{
			{GuildID: guildID, UserID: externalBotUserID, ChannelID: "voice-1"},
			{GuildID: guildID, UserID: "roleless-listener", ChannelID: "voice-1"},
		},
	)
	bindTestDiscordSession(b, session)
	b.getTTSChannelConfigFn = func(requestGuildID string) (*models.TTSChannel, error) {
		if requestGuildID != guildID {
			t.Fatalf("unexpected TTS config lookup guild %s", requestGuildID)
		}
		return &models.TTSChannel{GuildID: requestGuildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}, nil
	}
	b.listTTSRoleGrantsFn = func(requestGuildID string) ([]*models.TTSRoleGrant, error) {
		if requestGuildID != guildID {
			t.Fatalf("unexpected tracked-grant lookup guild %s", requestGuildID)
		}
		return []*models.TTSRoleGrant{{GuildID: guildID, UserID: "stale-user", RoleID: chatRoleID, State: models.TTSRoleGrantStateTracked}}, nil
	}
	added := false
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "roleless-listener" || roleID != chatRoleID {
			t.Fatalf("unexpected zero-role add args: %s/%s/%s", guildID, userID, roleID)
		}
		added = true
		return setSessionMemberRole(session, guildID, userID, roleID, true)
	}
	tracked := false
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant.UserID == "roleless-listener" && grant.RoleID == chatRoleID && grant.State == models.TTSRoleGrantStateTracked {
			tracked = true
		}
		return nil
	}
	removed := false
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "stale-user" || roleID != chatRoleID {
			t.Fatalf("unexpected stale tracked cleanup args: %s/%s/%s", guildID, userID, roleID)
		}
		removed = true
		return setSessionMemberRole(session, guildID, userID, roleID, false)
	}
	deleted := false
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != "guild-1" || userID != "stale-user" || roleID != chatRoleID {
			t.Fatalf("unexpected stale tracked delete args: %s/%s/%s", guildID, userID, roleID)
		}
		deleted = true
		return nil
	}

	if err := b.reconcileGuildTTSAccess(guildID); err != nil {
		t.Fatalf("reconcileGuildTTSAccess returned error: %v", err)
	}
	if !added || !tracked {
		t.Fatalf("expected zero-role listener to be granted and tracked, added=%t tracked=%t", added, tracked)
	}
	if !removed || !deleted {
		t.Fatalf("expected stale tracked grant cleanup, removed=%t deleted=%t", removed, deleted)
	}

	member, err := session.State.Member(guildID, "roleless-listener")
	if err != nil {
		t.Fatalf("failed to load roleless listener from session state: %v", err)
	}
	if !memberHasRole(member, chatRoleID) {
		t.Fatal("expected zero-role cached member to receive the chat role during reconcile")
	}
}

func TestCachedGuildMemberRejectsSparseVoiceStateMemberWhenSessionUnavailable(t *testing.T) {
	b := newTestBot()
	member, _, err := b.cachedGuildMember("guild-1", &discordVoiceState{
		GuildID:   "guild-1",
		UserID:    "user-1",
		ChannelID: "voice-1",
		Member:    &discordMember{User: &discordUser{ID: "user-1"}},
	})
	if err == nil {
		t.Fatal("expected sparse member without session to fail closed")
	}
	if member != nil {
		t.Fatalf("expected no member when sparse voice-state member lacks roles, got %+v", member)
	}
}

func TestCachedGuildMemberTreatsIdentityOnlyVoiceStateMemberAsUnresolvedWhenSessionIsAvailable(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)

	member, unresolved, err := b.cachedGuildMember("guild-1", &discordVoiceState{
		GuildID:   "guild-1",
		UserID:    "user-1",
		ChannelID: "voice-1",
		Member:    &discordMember{User: &discordUser{ID: "user-1"}},
	})
	if err != nil {
		t.Fatalf("cachedGuildMember returned error: %v", err)
	}
	if member == nil {
		t.Fatal("expected roleless voice-state member to be preserved when session is available")
	}
	if !unresolved {
		t.Fatal("expected identity-only roleless voice-state member to remain unresolved")
	}
	if member.User == nil || member.User.ID != "user-1" {
		t.Fatalf("expected roleless voice-state member for user-1, got %+v", member)
	}
}

func TestCachedGuildMemberHydratesIdentityOnlyVoiceStateMemberWhenRESTFallbackAvailable(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1", nil, nil)
	bindTestDiscordSession(b, session)
	restCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		restCalls++
		if guildID != "guild-1" || userID != "user-1" {
			t.Fatalf("unexpected cachedGuildMember hydration lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: nil}, nil
	}

	member, unresolved, err := b.cachedGuildMember("guild-1", &discordVoiceState{
		GuildID:   "guild-1",
		UserID:    "user-1",
		ChannelID: "voice-1",
		Member:    &discordMember{User: &discordUser{ID: "user-1"}},
	})
	if err != nil {
		t.Fatalf("cachedGuildMember returned error: %v", err)
	}
	if restCalls != 1 {
		t.Fatalf("expected one hydration lookup for identity-only voice-state member, got %d", restCalls)
	}
	if unresolved {
		t.Fatal("expected hydrated identity-only voice-state member to become resolved")
	}
	if member == nil || member.User == nil || member.User.ID != "user-1" {
		t.Fatalf("expected hydrated member for user-1, got %+v", member)
	}
	cachedMember, err := session.State.Member("guild-1", "user-1")
	if err != nil || cachedMember == nil {
		t.Fatalf("expected hydrated identity-only member to be cached in session state, got member=%+v err=%v", cachedMember, err)
	}
}

func TestCachedGuildMemberPreservesSparseCachedMemberWithoutRESTFallback(t *testing.T) {
	b := newTestBot()
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: "user-1"}}},
		nil,
	)
	bindTestDiscordSession(b, session)

	member, _, err := b.cachedGuildMember("guild-1", &discordVoiceState{
		GuildID:   "guild-1",
		UserID:    "user-1",
		ChannelID: "voice-1",
	})
	if err != nil {
		t.Fatalf("cachedGuildMember returned error: %v", err)
	}
	if member == nil {
		t.Fatal("expected sparse cached member when no REST fallback is available")
	}
	if member.User == nil || member.User.ID != "user-1" {
		t.Fatalf("expected sparse cached member for user-1, got %+v", member)
	}
	if len(member.Roles) != 0 {
		t.Fatalf("expected preserved sparse cached member to remain role-less, got %+v", member)
	}
}

func TestCachedGuildMemberDoesNotMutateVoiceStateMember(t *testing.T) {
	b := newTestBot()
	voiceStateMember := &discordMember{User: &discordUser{ID: "user-1"}, Roles: []string{"role-1"}}
	voiceState := &discordVoiceState{
		GuildID:   "guild-1",
		UserID:    "user-1",
		ChannelID: "voice-1",
		Member:    voiceStateMember,
	}

	member, _, err := b.cachedGuildMember("guild-1", voiceState)
	if err != nil {
		t.Fatalf("cachedGuildMember returned error: %v", err)
	}
	if member == nil {
		t.Fatal("expected member copy for sparse voice-state member with roles")
	}
	if member == voiceStateMember {
		t.Fatal("expected cachedGuildMember to avoid returning the cached voice-state member directly")
	}
	if member.GuildID != "guild-1" {
		t.Fatalf("expected returned member guild ID guild-1, got %q", member.GuildID)
	}
	if voiceStateMember.GuildID != "" {
		t.Fatalf("expected cached voice-state member to remain unmodified, got guild ID %q", voiceStateMember.GuildID)
	}
}

func TestCanAssignRoleFallsBackWithoutCachedGuildState(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/guilds/guild-1":
			if r.Method != http.MethodGet {
				t.Fatalf("expected GET for guild fallback, got %s", r.Method)
			}
			if err := json.NewEncoder(w).Encode(&discordGuild{ID: "guild-1", OwnerID: "owner-1"}); err != nil {
				t.Fatalf("failed to encode guild response: %v", err)
			}
		case "/guilds/guild-1/members/bot-user":
			if r.Method != http.MethodGet {
				t.Fatalf("expected GET for member fallback, got %s", r.Method)
			}
			if err := json.NewEncoder(w).Encode(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{"role-bot-high"}}); err != nil {
				t.Fatalf("failed to encode member response: %v", err)
			}
		case "/guilds/guild-1/roles":
			if r.Method != http.MethodGet {
				t.Fatalf("expected GET for roles fallback, got %s", r.Method)
			}
			roles := []*discordRole{
				{ID: "guild-1", Permissions: 0},
				{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles},
				{ID: "role-chat", Position: 9},
			}
			if err := json.NewEncoder(w).Encode(roles); err != nil {
				t.Fatalf("failed to encode roles response: %v", err)
			}
		default:
			t.Fatalf("unexpected fallback request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	originalGuildsEndpoint := discordEndpointGuilds
	defer func() { discordEndpointGuilds = originalGuildsEndpoint }()
	discordEndpointGuilds = server.URL + "/guilds/"

	session, err := newDiscordSession("Bot token")
	if err != nil {
		t.Fatalf("discord.New returned error: %v", err)
	}
	session.Client = server.Client()
	session.State = newDiscordState()
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}

	b := newTestBot()
	bindTestDiscordSession(b, session)

	hasManageRoles, assignable, err := b.canAssignRole("guild-1", &discordRole{ID: "role-chat", Position: 9})
	if err != nil {
		t.Fatalf("canAssignRole returned error: %v", err)
	}
	if !hasManageRoles {
		t.Fatal("expected fallback validation to resolve Manage Roles permission without cached guild state")
	}
	if !assignable {
		t.Fatal("expected fallback validation to allow role below bot hierarchy without cached guild state")
	}
}

func TestCanAssignRoleFallsBackWhenCachedBotMemberHasNoRoles(t *testing.T) {
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{
		{ID: "guild-1", Permissions: 0},
		{ID: "role-bot-high", Position: 10, Permissions: discordPermissionManageRoles},
		{ID: "role-chat", Position: 9},
	}}); err != nil {
		t.Fatalf("GuildAdd returned error: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}}); err != nil {
		t.Fatalf("MemberAdd returned error: %v", err)
	}

	b := newTestBot()
	bindTestDiscordSession(b, session)
	fallbackCalls := 0
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		fallbackCalls++
		if guildID != "guild-1" || userID != "bot-user" {
			return nil, fmt.Errorf("unexpected fallback lookup: %s/%s", guildID, userID)
		}
		return &discordMember{GuildID: guildID, User: &discordUser{ID: userID}, Roles: []string{"role-bot-high"}}, nil
	}

	hasManageRoles, assignable, err := b.canAssignRole("guild-1", &discordRole{ID: "role-chat", Position: 9})
	if err != nil {
		t.Fatalf("canAssignRole returned error: %v", err)
	}
	if !hasManageRoles {
		t.Fatal("expected sparse cached bot member to fall back to hydrated member for Manage Roles validation")
	}
	if !assignable {
		t.Fatal("expected hydrated fallback member to allow assigning a lower role")
	}
	if fallbackCalls != 1 {
		t.Fatalf("expected exactly one fallback guild member lookup, got %d", fallbackCalls)
	}
}

func TestCanAssignRoleTreatsEveryoneRoleAsHierarchyFloor(t *testing.T) {
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user", Username: "poolbot"}
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", Roles: []*discordRole{
		{ID: "guild-1", Position: 0, Permissions: discordPermissionManageRoles},
		{ID: "role-chat", Position: 1},
	}}); err != nil {
		t.Fatalf("GuildAdd returned error: %v", err)
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "bot-user"}, Roles: []string{}}); err != nil {
		t.Fatalf("MemberAdd returned error: %v", err)
	}

	b := newTestBot()
	bindTestDiscordSession(b, session)

	hasManageRoles, assignable, err := b.canAssignRole("guild-1", &discordRole{ID: "role-chat", Position: 1})
	if err != nil {
		t.Fatalf("canAssignRole returned error: %v", err)
	}
	if !hasManageRoles {
		t.Fatal("expected @everyone permissions to satisfy Manage Roles validation")
	}
	if assignable {
		t.Fatal("expected role above @everyone position to remain unassignable")
	}
}

func TestLoadPersistentDataRestoresInactiveRuntimeWithoutPersistenceWrite(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      channel.GuildID,
			ChannelID:    channel.ID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("startup restore should not use the persistence-writing inactive worker path")
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer worker should not start for inactive mode")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected inactive startup restore to register a runtime")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected inactive task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected inactive task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &lastActivity) {
		t.Fatalf("expected armed timestamp %v, got %v", lastActivity, task.armedAt)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestLoadPersistentDataDefersSuspendedInactiveRuntimeToMissedActivityRestore(t *testing.T) {
	b := newTestBot()
	deferredRestores := 0
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, lastActivity *time.Time) {
		deferredRestores++
		if guildID != "guild-1" || channelID != "channel-1" || interval != 300 || lastActivity != nil {
			t.Fatalf("unexpected deferred restore %s/%s interval=%d lastActivity=%v", guildID, channelID, interval, lastActivity)
		}
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("suspended inactive startup should not re-read config")
		return nil, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive startup should not look up the channel")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive startup should not fall back to API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("suspended inactive startup should not schedule restore retries")
		return false
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("suspended inactive startup should not use inactive worker path")
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("suspended inactive startup should not use timer worker path")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected suspended inactive startup not to register a runtime")
	}
	if deferredRestores != 1 {
		t.Fatalf("expected suspended inactive startup to defer one missed activity restore, got %d", deferredRestores)
	}
}

func TestLoadPersistentDataSkipsTTSAccessReconcileWhenDisabled(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return nil, nil
	}
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		t.Fatal("loadPersistentData should not load persistent TTS access data when startup reconcile is disabled")
		return nil, nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
}

func TestOnResumedSkipsTTSAccessReloadWhenDisabled(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
	b.listAllTTSChannelConfigsFn = func() ([]*models.TTSChannel, error) {
		t.Fatal("onResumed should not reload persistent TTS access data when startup reconcile is disabled")
		return nil, nil
	}

	b.onResumed(&discordResumed{Trace: []string{"resume"}})
	waitForBackgroundWork(t, b)
}

func TestScheduleGuildTTSAccessStartupReconcileSkipsWhenDisabled(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(string) {
		t.Fatal("startup reconcile should not be scheduled when disabled")
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("startup reconcile disable should not fall through to live reconcile")
	}

	b.scheduleGuildTTSAccessStartupReconcile("guild-1")
}

func TestOnGuildCreateSkipsTTSAccessReconcileWhenReconcileDisabled(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("guild-create should not schedule live reconcile when startup reconcile is disabled")
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(string) {
		t.Fatal("guild-create should not schedule startup reconcile when startup reconcile is disabled")
	}

	b.onGuildCreate(&discordGuildCreate{Guild: &discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{{ChannelID: "voice-1", UserID: "user-1"}}}})
}

func TestOnVoiceStateUpdateSkipsTTSAccessReconcileWhenReconcileDisabled(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{DisableTTSAccessStartupReconcile: true}
	b.getTTSChannelConfigFn = func(string) (*models.TTSChannel, error) {
		t.Fatal("voice-state update should not load TTS access config when automatic reconcile is disabled")
		return nil, nil
	}
	b.getGuildMemberFn = func(guildID, userID string) (*discordMember, error) {
		t.Fatalf("voice-state update should not hydrate members when automatic reconcile is disabled for %s/%s", guildID, userID)
		return nil, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {
		t.Fatal("voice-state update should not schedule live reconcile when automatic reconcile is disabled")
	}
	b.scheduleGuildTTSAccessStartupReconcileFn = func(string) {
		t.Fatal("voice-state update should not schedule startup reconcile when automatic reconcile is disabled")
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", ChannelID: "voice-1", UserID: "user-1", Member: &discordMember{User: &discordUser{ID: "user-1"}}},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", ChannelID: "", UserID: "user-1"},
	})
}

func TestLoadPersistentDataTimerUsesExpiryWorkerOnly(t *testing.T) {
	channel := &discordChannel{ID: "channel-2", GuildID: "guild-1", Name: "timer-room"}

	timerStarts := 0
	inactiveStarts := 0
	lookupCalls := 0
	recoveryCalls := 0

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   channel.GuildID,
			ChannelID: channel.ID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer channel lookup: %s", channelID)
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer API lookup: %s", channelID)
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		inactiveStarts++
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		timerStarts++
		return nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if timerStarts != 0 {
		t.Fatalf("expected timer startup to skip discord sweep worker, got %d starts", timerStarts)
	}
	if inactiveStarts != 0 {
		t.Fatalf("expected no inactive worker starts, got %d", inactiveStarts)
	}
	if lookupCalls != 0 {
		t.Fatalf("expected timer startup to avoid channel lookup, got %d lookups", lookupCalls)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected timer startup to schedule 1 queue recovery, got %d", recoveryCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesInsertsVisibleMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	recentUserTime := now.Add(-2 * time.Minute)
	recentBotTime := now.Add(-3 * time.Minute)
	oldUserTime := now.Add(-11 * time.Minute)
	recentUserID := snowflakeID(recentUserTime)
	recentBotID := snowflakeID(recentBotTime)
	oldUserID := snowflakeID(oldUserTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1", Username: "poolbot"}}}})
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		if beforeID != "" {
			return nil, fmt.Errorf("expected backfill to stop before pagination continues, got beforeID=%s", beforeID)
		}
		return []*discordMessage{
			{ID: recentUserID, ChannelID: channelID, Author: &discordUser{ID: "user-1"}},
			{ID: recentBotID, ChannelID: channelID, Author: &discordUser{ID: "bot-1", Bot: true}},
			{ID: oldUserID, ChannelID: channelID, Author: &discordUser{ID: "user-2"}},
		}, nil
	}
	insertedMessageIDs := make([]string, 0, 2)
	deletedMessageIDs := make([]string, 0, 1)
	b.insertMissingMessageExpiryFn = func(*models.MessageExpiry) (bool, error) {
		t.Fatal("startup backfill should use the guarded timer-config insert path")
		return false, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expectedInterval != 600 {
			t.Fatalf("expected guarded insert interval 600, got %d", expectedInterval)
		}
		if expectedConfigGeneration != configGeneration {
			t.Fatalf("expected guarded insert generation %d, got %d", configGeneration, expectedConfigGeneration)
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" {
			t.Fatalf("unexpected backfill expiry identity: %+v", expiry)
		}
		var expectedSource string
		var expectedCreatedAt time.Time
		switch expiry.MessageID {
		case recentUserID:
			expectedSource = models.MessageExpirySourceUserMessage
			expectedCreatedAt = normalizeTimestamp(recentUserTime)
		case recentBotID:
			expectedSource = models.MessageExpirySourceBotFollowup
			expectedCreatedAt = normalizeTimestamp(recentBotTime)
		case oldUserID:
			expectedSource = models.MessageExpirySourceUserMessage
			expectedCreatedAt = normalizeTimestamp(oldUserTime)
		default:
			t.Fatalf("unexpected backfill message ID %s", expiry.MessageID)
		}
		if expiry.Source != expectedSource {
			t.Fatalf("expected backfill source %q for message %s, got %+v", expectedSource, expiry.MessageID, expiry)
		}
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		expectedExpiresAt := expectedCreatedAt.Add(10 * time.Minute)
		if !expiry.ExpiresAt.Equal(expectedExpiresAt) || !expiry.AvailableAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected expiry/availability at %v, got %+v", expectedExpiresAt, expiry)
		}
		if expiry.ConfigGeneration != configGeneration {
			t.Fatalf("expected config generation %d, got %d", configGeneration, expiry.ConfigGeneration)
		}
		insertedMessageIDs = append(insertedMessageIDs, expiry.MessageID)
		return true, nil
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer startup backfill must not revive discord timer sweep execution")
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("backfill should stop at the first expired page entry without sleeping")
		return false
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 startup backfill page fetch, got %d", fetchCalls)
	}
	if len(insertedMessageIDs) != 2 {
		t.Fatalf("expected 2 missing-row inserts for non-expired visible messages, got %d", len(insertedMessageIDs))
	}
	if insertedMessageIDs[0] != recentUserID || insertedMessageIDs[1] != recentBotID {
		t.Fatalf("expected backfill inserts [%s %s], got %v", recentUserID, recentBotID, insertedMessageIDs)
	}
	if len(deletedMessageIDs) != 1 || deletedMessageIDs[0] != oldUserID {
		t.Fatalf("expected overdue backfill delete [%s], got %v", oldUserID, deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesKeepsOtherBotsAsUserMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	otherBotTime := now.Add(-2 * time.Minute)
	otherBotID := snowflakeID(otherBotTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1", Username: "poolbot"}}}})
	b.cleanupNowFn = func() time.Time { return now }
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return []*discordMessage{{ID: otherBotID, ChannelID: channelID, Author: &discordUser{ID: "other-bot", Bot: true}}}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expiry.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected non-self bot message to remain user_message, got %+v", expiry)
		}
		if expectedInterval != 600 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert args: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("single-page backfill should not sleep")
		return false
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
}

func TestBackfilledMessageExpirySourceTreatsBotMessageAsUserWhenSessionUnavailable(t *testing.T) {
	b := newTestBot()

	message := &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.March, 28, 11, 58, 0, 0, time.UTC)),
		ChannelID: "channel-1",
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}
	source := models.MessageExpirySourceUserMessage
	if hasMessageAuthor(message) && messageAuthorIsBot(message) {
		if selfUserID := b.ownedBotUserID(); selfUserID != "" && messageAuthorID(message) == selfUserID {
			source = models.MessageExpirySourceBotFollowup
		}
	}

	if source != models.MessageExpirySourceUserMessage {
		t.Fatalf("expected bot-authored backfill message to fall back to user_message when session is unavailable, got %q", source)
	}
}

func TestBackfillMissingTimerMessageExpiriesDeletesAlreadyExpiredMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	expiredMessageTime := now.Add(-11 * time.Minute)
	expiredMessageID := snowflakeID(expiredMessageTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		if beforeID != "" {
			return nil, fmt.Errorf("expected expired recovery to stay on first page, got beforeID=%s", beforeID)
		}
		return []*discordMessage{{ID: expiredMessageID, ChannelID: channelID, Author: &discordUser{ID: "user-1"}}}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("expired recovery should delete overdue messages instead of enqueueing them")
		return false, nil
	}
	deletedMessageIDs := make([]string, 0, 1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer startup backfill must not revive discord timer sweep execution")
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("expired recovery should not sleep")
		return false
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 startup backfill page fetch, got %d", fetchCalls)
	}
	if len(deletedMessageIDs) != 1 || deletedMessageIDs[0] != expiredMessageID {
		t.Fatalf("expected 1 overdue delete for already-expired message, got %v", deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesUsesGenericFetchErrorContext(t *testing.T) {
	lookupErr := stdErrors.New("temporary discord fetch error")
	b := newTestBot()
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return nil, lookupErr
	}

	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: 7,
	}
	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if !stdErrors.Is(err, lookupErr) {
		t.Fatalf("expected wrapped fetch error %v, got %v", lookupErr, err)
	}
	if !strings.Contains(err.Error(), "failed to fetch timer channel messages while scanning existing timer messages") {
		t.Fatalf("expected generic scan fetch context, got %v", err)
	}
	if strings.Contains(err.Error(), "timer enable reconciliation") {
		t.Fatalf("expected fetch error context not to claim timer enable reconciliation, got %v", err)
	}
}

func TestBackfillMissingTimerMessageExpiriesAbortsOverdueDeletesWhenConfigRecheckFails(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	lookupErr := stdErrors.New("temporary db error")
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	overdueMessages := []*discordMessage{
		{ID: snowflakeID(now.Add(-11 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-1"}},
		{ID: snowflakeID(now.Add(-12 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-2"}},
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-3"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return overdueMessages, nil
	}
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return nil, lookupErr
	}
	deletedMessageIDs := make([]string, 0, len(overdueMessages))
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("overdue delete guard failure should abort before any wait")
		return false
	}

	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if !stdErrors.Is(err, lookupErr) {
		t.Fatalf("expected lookup error %v, got %v", lookupErr, err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected 1 config recheck attempt before overdue deletes, got %d", lookupCalls)
	}
	if len(deletedMessageIDs) != 0 {
		t.Fatalf("expected no overdue deletes after config recheck failure, got %v", deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesRechecksConfigBeforeAndAfterOverduePage(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	overdueMessages := []*discordMessage{
		{ID: snowflakeID(now.Add(-11 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-1"}},
		{ID: snowflakeID(now.Add(-12 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-2"}},
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-3"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return overdueMessages, nil
	}
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	deletedMessageIDs := make([]string, 0, len(overdueMessages))
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("single-page overdue delete should not wait")
		return false
	}

	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if lookupCalls < 2 {
		t.Fatalf("expected at least 2 config rechecks for the overdue delete page, got %d", lookupCalls)
	}
	if len(deletedMessageIDs) != len(overdueMessages) {
		t.Fatalf("expected %d overdue deletes, got %v", len(overdueMessages), deletedMessageIDs)
	}
	for i, message := range overdueMessages {
		if deletedMessageIDs[i] != message.ID {
			t.Fatalf("expected overdue delete %s at index %d, got %v", message.ID, i, deletedMessageIDs)
		}
	}
}

func TestDeleteOverdueTimerMessagesForConfigUsesDetailedBatchDeleteForOverdueTail(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	recentID := snowflakeID(now.Add(-2 * time.Minute))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: recentID, ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}},
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	detailedCalls := 0
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		detailedCalls++
		if channelID != "channel-1" {
			t.Fatalf("unexpected batch delete channel %s", channelID)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			t.Fatalf("expected overdue tail [%s %s], got %v", overdueID1, overdueID2, messageIDs)
		}
		return []messageDeleteResult{{messageID: overdueID1, outcome: messageDeleteOutcomeDeleted}, {messageID: overdueID2, outcome: messageDeleteOutcomeDeleted}}
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		t.Fatalf("expected overdue deletes to go through detailed batch helper, got single delete for %s/%s", channelID, messageID)
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if detailedCalls != 1 {
		t.Fatalf("expected exactly one detailed batch delete call, got %d", detailedCalls)
	}
}

func TestDeleteOverdueTimerMessagesForConfigPrefersTargetAwareDetailedBatchDelete(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	targetDetailedCalls := 0
	b.deleteChannelMessagesDetailedTargetFn = func(channel cleanupChannelTarget, messageIDs []string) []messageDeleteResult {
		targetDetailedCalls++
		if channel.GuildID != "guild-1" || channel.ID != "channel-1" {
			t.Fatalf("unexpected target-aware batch delete channel %+v", channel)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			t.Fatalf("expected overdue tail [%s %s], got %v", overdueID1, overdueID2, messageIDs)
		}
		return []messageDeleteResult{{messageID: overdueID1, outcome: messageDeleteOutcomeDeleted}, {messageID: overdueID2, outcome: messageDeleteOutcomeDeleted}}
	}
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		t.Fatalf("expected overdue deletes to prefer target-aware detailed helper, got discord helper for %s/%v", channelID, messageIDs)
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if targetDetailedCalls != 1 {
		t.Fatalf("expected exactly one target-aware detailed batch delete call, got %d", targetDetailedCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesPrefersTargetAwareFetchHook(t *testing.T) {
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: 7,
	}

	b := newTestBot()
	targetFetchCalls := 0
	b.fetchChannelMessagesPageTargetFn = func(channel cleanupChannelTarget, beforeID string) ([]*discordMessage, error) {
		targetFetchCalls++
		if channel.GuildID != "guild-1" || channel.ID != "channel-1" {
			t.Fatalf("unexpected target-aware fetch channel %+v", channel)
		}
		if beforeID != "" {
			t.Fatalf("expected first-page fetch only, got beforeID %q", beforeID)
		}
		return nil, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		t.Fatalf("expected backfill to prefer target-aware fetch hook, got discord fetch for %s before %q", channelID, beforeID)
		return nil, nil
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if targetFetchCalls != 1 {
		t.Fatalf("expected exactly one target-aware fetch call, got %d", targetFetchCalls)
	}
}

func TestDeleteOverdueTimerMessagesForConfigStopsFallbackSingleDeletesWhenConfigChangesMidBatch(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{})
	b.cleanupNowFn = func() time.Time { return now }
	configChanged := false
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		if configChanged {
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          false,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: configGeneration + 1,
			}, nil
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	bulkCalls := 0
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		bulkCalls++
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			return fmt.Errorf("unexpected bulk delete ids %v", messageIDs)
		}
		return disgoRESTError(http.StatusBadRequest, 50034, "You can only bulk delete messages that are under 14 days old.")
	}
	deletedMessageIDs := make([]string, 0, 2)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected single delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		if messageID == overdueID1 {
			configChanged = true
		}
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if bulkCalls != 1 {
		t.Fatalf("expected one bulk delete attempt before fallback, got %d", bulkCalls)
	}
	if len(deletedMessageIDs) != 1 || deletedMessageIDs[0] != overdueID1 {
		t.Fatalf("expected config drift to stop fallback after first single delete, got %v", deletedMessageIDs)
	}
	if lookupCalls < 2 {
		t.Fatalf("expected config revalidation before fallback single deletes, got %d lookups", lookupCalls)
	}
}

func TestDeleteOverdueTimerMessagesForConfigCompletesFallbackSingleDeletesWhenConfigStaysStable(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{})
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	bulkCalls := 0
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		bulkCalls++
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			return fmt.Errorf("unexpected bulk delete ids %v", messageIDs)
		}
		return disgoRESTError(http.StatusBadRequest, 50034, "You can only bulk delete messages that are under 14 days old.")
	}
	deletedMessageIDs := make([]string, 0, len(messages))
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected single delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if bulkCalls != 1 {
		t.Fatalf("expected one bulk delete attempt before fallback, got %d", bulkCalls)
	}
	if len(deletedMessageIDs) != 2 || deletedMessageIDs[0] != overdueID1 || deletedMessageIDs[1] != overdueID2 {
		t.Fatalf("expected stable fallback single deletes [%s %s], got %v", overdueID1, overdueID2, deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesContinuesDeletingOlderPagesAfterOverdueTail(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}
	recentSecondPageTime := now.Add(-2 * time.Minute)
	secondPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	secondPage = append(secondPage, &discordMessage{ID: snowflakeID(recentSecondPageTime), ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}})
	for i := 0; i < MessageFetchBatchSize-1; i++ {
		messageTime := now.Add(-(11*time.Minute + time.Duration(i)*time.Second))
		secondPage = append(secondPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-old-%d", i+1)},
		})
	}
	thirdPage := []*discordMessage{
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-c"}},
		{ID: snowflakeID(now.Add(-14 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-d"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		switch fetchCalls {
		case 1:
			if beforeID != "" {
				return nil, fmt.Errorf("expected first fetch without cursor, got beforeID=%s", beforeID)
			}
			return firstPage, nil
		case 2:
			expectedBeforeID := firstPage[len(firstPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected second fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return secondPage, nil
		case 3:
			expectedBeforeID := secondPage[len(secondPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected third fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return thirdPage, nil
		default:
			return nil, fmt.Errorf("backfill should stop after deleting all overdue pages, but fetched page %d", fetchCalls)
		}
	}
	inserted := 0
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expectedInterval != 600 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert args: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		inserted++
		return true, nil
	}
	deletedMessageIDs := make([]string, 0, MessageFetchBatchSize+1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		if waitCalls > 2 {
			t.Fatalf("expected delete-only continuation to wait only between fetched pages, got %d waits", waitCalls)
		}
		return true
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 3 {
		t.Fatalf("expected 3 startup backfill page fetches to drain overdue backlog, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize+1 {
		t.Fatalf("expected %d non-expired inserts before delete-only mode, got %d", MessageFetchBatchSize+1, inserted)
	}
	expectedDeleted := make([]string, 0, MessageFetchBatchSize+1)
	for _, msg := range secondPage[1:] {
		expectedDeleted = append(expectedDeleted, msg.ID)
	}
	expectedDeleted = append(expectedDeleted, thirdPage[0].ID, thirdPage[1].ID)
	if len(deletedMessageIDs) != len(expectedDeleted) {
		t.Fatalf("expected %d overdue deletes, got %v", len(expectedDeleted), deletedMessageIDs)
	}
	for i, expectedID := range expectedDeleted {
		if deletedMessageIDs[i] != expectedID {
			t.Fatalf("expected overdue delete %s at index %d, got %v", expectedID, i, deletedMessageIDs)
		}
	}
	if waitCalls != 2 {
		t.Fatalf("expected exactly 2 inter-page waits while draining overdue backlog, got %d", waitCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesStopsDeleteOnlyContinuationWhenConfigChanges(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}
	secondPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	secondPage = append(secondPage, &discordMessage{ID: snowflakeID(now.Add(-2 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}})
	for i := 0; i < MessageFetchBatchSize-1; i++ {
		messageTime := now.Add(-(11*time.Minute + time.Duration(i)*time.Second))
		secondPage = append(secondPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-old-%d", i+1)},
		})
	}
	thirdPage := []*discordMessage{
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-c"}},
		{ID: snowflakeID(now.Add(-14 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-d"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	configChanged := false
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		switch fetchCalls {
		case 1:
			if beforeID != "" {
				return nil, fmt.Errorf("expected first fetch without cursor, got beforeID=%s", beforeID)
			}
			return firstPage, nil
		case 2:
			expectedBeforeID := firstPage[len(firstPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected second fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return secondPage, nil
		case 3:
			expectedBeforeID := secondPage[len(secondPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected third fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			configChanged = true
			return thirdPage, nil
		default:
			return nil, fmt.Errorf("expected config drift to stop delete-only continuation before fetch %d", fetchCalls)
		}
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		if configChanged {
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeInactive,
				Interval:         300,
				ConfigGeneration: configGeneration + 1,
			}, nil
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	inserted := 0
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		inserted++
		return true, nil
	}
	deletedMessageIDs := make([]string, 0, MessageFetchBatchSize-1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		if waitCalls > 2 {
			t.Fatalf("expected at most 2 waits before config drift stops delete-only continuation, got %d", waitCalls)
		}
		return true
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 3 {
		t.Fatalf("expected 3 page fetches before config drift halted delete-only continuation, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize+1 {
		t.Fatalf("expected %d non-expired inserts before config drift, got %d", MessageFetchBatchSize+1, inserted)
	}
	if len(deletedMessageIDs) != len(secondPage)-1 {
		t.Fatalf("expected only second-page overdue deletes before config drift, got %v", deletedMessageIDs)
	}
	for i, msg := range secondPage[1:] {
		if deletedMessageIDs[i] != msg.ID {
			t.Fatalf("expected delete-only continuation to stop before third-page delete; got %v", deletedMessageIDs)
		}
	}
	if waitCalls != 2 {
		t.Fatalf("expected exactly 2 inter-page waits before config drift stop, got %d", waitCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesStopsDeleteOnlyContinuationOnFullPageConfigDrift(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}

	secondPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	secondPage = append(secondPage, &discordMessage{ID: snowflakeID(now.Add(-2 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}})
	for i := 0; i < MessageFetchBatchSize-1; i++ {
		messageTime := now.Add(-(11*time.Minute + time.Duration(i)*time.Second))
		secondPage = append(secondPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-old-%d", i+1)},
		})
	}

	thirdPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-(13*time.Minute + time.Duration(i)*time.Second))
		thirdPage = append(thirdPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-older-%d", i+1)},
		})
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	configChanged := false
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		switch fetchCalls {
		case 1:
			if beforeID != "" {
				return nil, fmt.Errorf("expected first fetch without cursor, got beforeID=%s", beforeID)
			}
			return firstPage, nil
		case 2:
			expectedBeforeID := firstPage[len(firstPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected second fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return secondPage, nil
		case 3:
			expectedBeforeID := secondPage[len(secondPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected third fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			configChanged = true
			return thirdPage, nil
		default:
			return nil, fmt.Errorf("expected config drift to stop full delete-only continuation before fetch %d", fetchCalls)
		}
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		if configChanged {
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeInactive,
				Interval:         300,
				ConfigGeneration: configGeneration + 1,
			}, nil
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	inserted := 0
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		inserted++
		return true, nil
	}
	deletedMessageIDs := make([]string, 0, MessageFetchBatchSize-1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		if waitCalls > 2 {
			t.Fatalf("expected full-page config drift to stop before another inter-page wait, got %d waits", waitCalls)
		}
		return true
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 3 {
		t.Fatalf("expected 3 page fetches before full-page config drift halted delete-only continuation, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize+1 {
		t.Fatalf("expected %d non-expired inserts before full-page config drift, got %d", MessageFetchBatchSize+1, inserted)
	}
	if len(deletedMessageIDs) != len(secondPage)-1 {
		t.Fatalf("expected only second-page overdue deletes before full-page config drift, got %v", deletedMessageIDs)
	}
	for i, msg := range secondPage[1:] {
		if deletedMessageIDs[i] != msg.ID {
			t.Fatalf("expected full-page config drift to stop before third-page deletes; got %v", deletedMessageIDs)
		}
	}
	if waitCalls != 2 {
		t.Fatalf("expected exactly 2 inter-page waits before full-page config drift stop, got %d", waitCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesSkipsInsertWhenGuardedConfigNoLongerMatches(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	recentMessageTime := now.Add(-2 * time.Minute)
	recentMessageID := snowflakeID(recentMessageTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	for _, tc := range []struct {
		name          string
		guardedInsert func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error)
	}{
		{
			name: "generation advanced",
			guardedInsert: func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				if expiry.MessageID != recentMessageID || expectedInterval != 600 || expectedConfigGeneration != configGeneration {
					return false, fmt.Errorf("unexpected guarded insert args: %+v interval=%d generation=%d", expiry, expectedInterval, expectedConfigGeneration)
				}
				return false, nil
			},
		},
		{
			name: "disabled",
			guardedInsert: func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				if expiry.MessageID != recentMessageID || expectedInterval != 600 || expectedConfigGeneration != configGeneration {
					return false, fmt.Errorf("unexpected guarded insert args: %+v interval=%d generation=%d", expiry, expectedInterval, expectedConfigGeneration)
				}
				return false, nil
			},
		},
		{
			name: "interval changed",
			guardedInsert: func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				if expiry.MessageID != recentMessageID || expectedInterval != 600 || expectedConfigGeneration != configGeneration {
					return false, fmt.Errorf("unexpected guarded insert args: %+v interval=%d generation=%d", expiry, expectedInterval, expectedConfigGeneration)
				}
				return false, nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
				if channelID != "channel-1" || beforeID != "" {
					return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
				}
				return []*discordMessage{{ID: recentMessageID, ChannelID: channelID, Author: &discordUser{ID: "user-1"}}}, nil
			}
			unguardedCalls := 0
			b.insertMissingMessageExpiryFn = func(*models.MessageExpiry) (bool, error) {
				unguardedCalls++
				return false, nil
			}
			guardedCalls := 0
			b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				guardedCalls++
				return tc.guardedInsert(expiry, expectedInterval, expectedConfigGeneration)
			}

			if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
				t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
			}
			if unguardedCalls != 0 {
				t.Fatalf("expected startup backfill to avoid unguarded inserts, got %d calls", unguardedCalls)
			}
			if guardedCalls != 1 {
				t.Fatalf("expected exactly 1 guarded insert attempt, got %d", guardedCalls)
			}
		})
	}
}

func TestBackfillMissingTimerMessageExpiriesStopsBeforeNextPageWhenConfigChanges(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	fetchCalls := 0
	inserted := 0
	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			ConfigGeneration: configGeneration + 1,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		if fetchCalls > 1 {
			return nil, fmt.Errorf("expected backfill to stop before fetching page %d (beforeID=%s)", fetchCalls, beforeID)
		}
		if beforeID != "" {
			return nil, fmt.Errorf("expected first backfill fetch without cursor, got beforeID=%s", beforeID)
		}
		return firstPage, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expectedInterval != 600 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert args: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		inserted++
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("backfill should stop before the next page delay when config changes")
		return false
	}

	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 backfill fetch before config drift stopped pagination, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize {
		t.Fatalf("expected %d guarded inserts from the first page, got %d", MessageFetchBatchSize, inserted)
	}
}

func TestLoadPersistentDataTimerSchedulesQueueRecovery(t *testing.T) {
	recoveryCalls := 0
	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 7,
		}}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		t.Fatal("startup should schedule timer queue recovery instead of fetching history inline")
		return nil, nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer queue recovery must not revive discord timer sweep execution")
		return nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected timer recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected 1 timer queue recovery launch, got %d", recoveryCalls)
	}
}

func TestPersistentDataRecoveryRetriesEnumerationAndSchedulesTimerQueueRecoveryAfterSuccess(t *testing.T) {
	b := newTestBot()
	var loadCalls int32
	var recoveryCalls int32
	waitStarted := make(chan struct{}, 1)
	releaseWait := make(chan struct{})
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		call := atomic.AddInt32(&loadCalls, 1)
		switch call {
		case 1:
			return nil, fmt.Errorf("temporary enabled-channel enumeration failure")
		default:
			return []*models.Channel{{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				Enabled:          true,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: 11,
			}}, nil
		}
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("persistent data recovery must not revive discord timer sweep execution")
		return nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected timer recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer recovery launch, got %v", firstSweepDelay)
		}
		atomic.AddInt32(&recoveryCalls, 1)
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		select {
		case <-releaseWait:
			return true
		case <-ctx.Done():
			return false
		}
	}

	b.launchPersistentDataRecovery()

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected initial enabled-channel lookup failure to trigger a retry")
	}

	b.launchPersistentDataRecovery()
	close(releaseWait)

	deadline := time.Now().Add(time.Second)
	for atomic.LoadInt32(&recoveryCalls) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&recoveryCalls) != 1 {
		t.Fatalf("expected exactly one timer queue recovery launch after retry, got %d", atomic.LoadInt32(&recoveryCalls))
	}
	time.Sleep(50 * time.Millisecond)
	if got := atomic.LoadInt32(&loadCalls); got != 2 {
		t.Fatalf("expected one failed enumeration attempt and one retry, got %d", got)
	}
}

func TestLoadPersistentDataSkipsInactiveRestoreWhenLiveConfigDivergesFromSnapshot(t *testing.T) {
	snapshotLastActivity := normalizeTimestamp(time.Now().Add(-5 * time.Minute))
	updatedLastActivity := normalizeTimestamp(snapshotLastActivity.Add(30 * time.Second))
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)

	tests := []struct {
		name       string
		liveConfig *models.Channel
	}{
		{name: "disabled", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: false, Option: CleanupModeInactive, Interval: 300, LastActivity: &snapshotLastActivity}},
		{name: "interval changed", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &snapshotLastActivity}},
		{name: "mode changed", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeTimer, Interval: 600}},
		{name: "last activity changed", liveConfig: &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &updatedLastActivity}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:      channel.GuildID,
					ChannelID:    channel.ID,
					Enabled:      true,
					Option:       CleanupModeInactive,
					Interval:     300,
					LastActivity: &snapshotLastActivity,
				}}, nil
			}
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				return test.liveConfig, nil
			}
			b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
				if channelID != channel.ID {
					return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
				}
				return channel, nil
			}
			b.getChannelFn = func(channelID string) (*discordChannel, error) {
				return nil, fmt.Errorf("unexpected API fetch for %s", channelID)
			}
			b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
				t.Fatal("stale inactive startup snapshot should not use inactive worker path")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks[taskKey]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected divergent live config to prevent inactive startup restore")
			}
		})
	}
}

func TestLoadPersistentDataRestoresInactiveRuntimeAfterTransientLookupFailure(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "inactive-restore", GuildID: "guild-1", Name: "inactive-restore"}
	lookupCalls := 0
	restoreScheduled := make(chan struct {
		guildID      string
		channelID    string
		interval     int
		lastActivity *time.Time
	}, 1)

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      channel.GuildID,
			ChannelID:    channel.ID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return nil, fmt.Errorf("temporary api failure")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		t.Fatal("loadPersistentData should only schedule inactive startup restore on recoverable lookup failure")
		return false
	}
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		select {
		case restoreScheduled <- struct {
			guildID      string
			channelID    string
			interval     int
			lastActivity *time.Time
		}{guildID: guildID, channelID: channelID, interval: interval, lastActivity: snapshotLastActivity}:
		default:
		}
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("inactive startup restore retry should not use inactive worker path")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one immediate inactive lookup attempt before deferring restore, got %d", lookupCalls)
	}

	select {
	case scheduled := <-restoreScheduled:
		if scheduled.guildID != channel.GuildID || scheduled.channelID != channel.ID {
			t.Fatalf("unexpected inactive restore schedule target: %s/%s", scheduled.guildID, scheduled.channelID)
		}
		if scheduled.interval != 300 {
			t.Fatalf("expected inactive restore interval 300, got %d", scheduled.interval)
		}
		if !timestampsEqual(scheduled.lastActivity, &lastActivity) {
			t.Fatalf("expected inactive restore snapshot %v, got %v", lastActivity, scheduled.lastActivity)
		}
	case <-time.After(time.Second):
		t.Fatal("expected loadPersistentData to defer inactive startup restore")
	}
}

func TestLoadPersistentDataRetiresTerminalInactiveLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lastActivity := normalizeTimestamp(time.Now())
			lookupCalls := 0
			removed := 0
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:      "guild-1",
					ChannelID:    "channel-1",
					Enabled:      true,
					Option:       CleanupModeInactive,
					Interval:     300,
					LastActivity: &lastActivity,
				}}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeInactive || expectedInterval != 300 {
					return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if !timestampsEqual(expectedLastActivity, &lastActivity) {
					return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
				}
				return true, nil
			}
			b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
				t.Fatal("terminal inactive lookup failure should not schedule deferred restore")
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal inactive lookup failure should not schedule startup restore retries")
				return false
			}
			b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
				t.Fatal("inactive worker should not start when terminal lookup fails")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if lookupCalls != 1 {
				t.Fatalf("expected one API lookup attempt, got %d", lookupCalls)
			}
			if removed != 1 {
				t.Fatalf("expected terminal inactive lookup failure to retire config once, got %d", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal inactive lookup failure not to register a cleanup runtime")
			}
		})
	}
}

func TestLoadPersistentDataSkipsTerminalInactiveRetirementWhenGenerationAdvanced(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	const snapshotGeneration int64 = 3
	const advancedGeneration int64 = 4
	lookupCalls := 0
	configChecks := 0
	removeCalls := 0

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &lastActivity,
			ConfigGeneration: snapshotGeneration,
		}}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configChecks++
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &lastActivity,
			ConfigGeneration: advancedGeneration,
		}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		removeCalls++
		return true, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		t.Fatal("terminal inactive lookup failure should not schedule deferred restore")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive lookup failure should not schedule startup restore retries")
		return false
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("inactive worker should not start when terminal lookup fails")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one API lookup attempt, got %d", lookupCalls)
	}
	if configChecks != 1 {
		t.Fatalf("expected generation-aware inactive retirement to re-check live config once, got %d", configChecks)
	}
	if removeCalls != 0 {
		t.Fatalf("expected advanced inactive generation not to be retired, got %d removal attempts", removeCalls)
	}
}

func TestLoadPersistentDataDoesNotRetryInactiveTerminalRetirementErrorsInline(t *testing.T) {
	b := newTestBot()
	failedLastActivity := normalizeTimestamp(time.Now())
	restoredLastActivity := normalizeTimestamp(failedLastActivity.Add(5 * time.Minute))
	restoredChannel := &discordChannel{ID: "channel-2", GuildID: "guild-1", Name: "inactive-restore"}
	removeCalls := 0

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &failedLastActivity},
			{GuildID: restoredChannel.GuildID, ChannelID: restoredChannel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &restoredLastActivity},
		}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		switch {
		case guildID == "guild-1" && channelID == "channel-1":
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &failedLastActivity}, nil
		case guildID == restoredChannel.GuildID && channelID == restoredChannel.ID:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &restoredLastActivity}, nil
		default:
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID == restoredChannel.ID {
			return restoredChannel, nil
		}
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &failedLastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", failedLastActivity, expectedLastActivity)
		}
		return false, fmt.Errorf("db unavailable")
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		t.Fatal("terminal retirement DB errors during initial inactive scan should not defer restore")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal retirement DB errors during initial inactive scan should not retry inline")
		return false
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("inactive startup restore should not use persistence-writing worker path")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one conditional retirement attempt, got %d", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[fmt.Sprintf("%s:%s", restoredChannel.GuildID, restoredChannel.ID)]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected later inactive channel to still restore after terminal retirement DB error")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected restored task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &restoredLastActivity) {
		t.Fatalf("expected restored task to arm at %v, got %v", restoredLastActivity, task.armedAt)
	}

	b.cancelCleanupTaskRuntime(restoredChannel.GuildID, restoredChannel.ID)
}

func TestLoadPersistentDataStopsOnInactiveTerminalRetirementMiss(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	removeCalls := 0
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      "guild-1",
			ChannelID:    "channel-1",
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		return false, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		t.Fatal("terminal inactive retirement miss should not schedule deferred restore")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive retirement miss should not schedule startup restore retries")
		return false
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("inactive worker should not start when terminal lookup retirement misses")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("expected terminal inactive lookup miss to attempt one retirement, got %d", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected terminal inactive retirement miss not to register a cleanup runtime")
	}
}

func TestLoadPersistentDataDoesNotClobberExistingRuntimeDuringInactiveRestore(t *testing.T) {
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks[taskKey] = existingTask
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:      channel.GuildID,
			ChannelID:    channel.ID,
			Enabled:      true,
			Option:       CleanupModeInactive,
			Interval:     300,
			LastActivity: &lastActivity,
		}}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("inactive startup restore should not use inactive worker path")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected existing runtime not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != existingTask {
		t.Fatalf("expected existing runtime %p to remain registered, got %p", existingTask, task)
	}
}

func TestLoadPersistentDataSkipsUnknownMode(t *testing.T) {
	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   "guild-1",
			ChannelID: "channel-unknown",
			Enabled:   true,
			Option:    "mystery",
			Interval:  300,
		}}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("channel lookup should not happen for invalid mode %s", channelID)
		return nil, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("API fetch should not happen for invalid mode %s", channelID)
		return nil, nil
	}
	b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
		t.Fatal("inactive worker should not start for invalid mode")
		return nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer worker should not start for invalid mode")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
}

func TestLoadPersistentDataSkipsInvalidIntervalBeforeChannelFetch(t *testing.T) {
	tests := []struct {
		name     string
		option   string
		interval int
	}{
		{name: "inactive interval must be positive", option: CleanupModeInactive, interval: 0},
		{name: "timer interval must be at least one minute", option: CleanupModeTimer, interval: models.TimerCleanupMinimumIntervalSeconds - 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-invalid",
					Enabled:   true,
					Option:    test.option,
					Interval:  test.interval,
				}}, nil
			}
			b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
				t.Fatalf("cached channel lookup should not happen for %s", channelID)
				return nil, nil
			}
			b.getChannelFn = func(channelID string) (*discordChannel, error) {
				t.Fatalf("API fetch should not happen for %s", channelID)
				return nil, nil
			}
			b.startInactiveCleanupWorkerFn = func(*discordChannel, int, *time.Time) error {
				t.Fatal("inactive worker should not start for invalid interval")
				return nil
			}
			b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
				t.Fatal("timer worker should not start for invalid interval")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
		})
	}
}

func TestLoadPersistentDataTimerSchedulesQueueRecoveryWithoutInlineLookup(t *testing.T) {
	channel := &discordChannel{ID: "timer-restore", GuildID: "guild-1", Name: "timer-restore"}
	scheduled := false

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   channel.GuildID,
			ChannelID: channel.ID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		t.Fatal("timer startup should not wait on discord restore retries")
		return false
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate queue recovery launch, got %v", firstSweepDelay)
		}
		scheduled = true
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if !scheduled {
		t.Fatal("expected timer startup to schedule asynchronous queue recovery")
	}
}

func TestLoadPersistentDataMultipleTimerConfigsUseExpiryWorkerOnly(t *testing.T) {
	channels := []*models.Channel{
		{GuildID: "guild-1", ChannelID: "timer-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-3", Enabled: true, Option: CleanupModeTimer, Interval: 600},
	}

	timerStarts := 0
	lookupCalls := 0
	deferredRestores := 0

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return channels, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer channel lookup: %s", channelID)
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer API lookup: %s", channelID)
	}
	b.startTimerCleanupWorkerFn = func(channel *discordChannel, interval int, firstSweepDelay time.Duration) error {
		timerStarts++
		return nil
	}
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		t.Fatal("timer startup should not run discord retry waits")
		return false
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		deferredRestores++
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if timerStarts != 0 {
		t.Fatalf("expected no discord timer starts for multiple configs, got %d", timerStarts)
	}
	if lookupCalls != 0 {
		t.Fatalf("expected no timer channel lookups for multiple configs, got %d", lookupCalls)
	}
	if deferredRestores != len(channels) {
		t.Fatalf("expected %d deferred timer queue recoveries, got %d", len(channels), deferredRestores)
	}
}

func TestLoadPersistentDataBoundsConcurrentTimerQueueRecoveryLaunches(t *testing.T) {
	channelCount := timerQueueRecoveryMaxConcurrentLaunches + 2
	channels := make([]*models.Channel, 0, channelCount)
	for i := 0; i < channelCount; i++ {
		channels = append(channels, &models.Channel{
			GuildID:   "guild-1",
			ChannelID: fmt.Sprintf("timer-%d", i+1),
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		})
	}

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return channels, nil
	}

	var current int32
	var maxObserved int32
	started := make(chan struct{}, channelCount)
	blocked := make(chan struct{})
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		active := atomic.AddInt32(&current, 1)
		for {
			observed := atomic.LoadInt32(&maxObserved)
			if active <= observed || atomic.CompareAndSwapInt32(&maxObserved, observed, active) {
				break
			}
		}
		started <- struct{}{}
		<-blocked
		atomic.AddInt32(&current, -1)
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer queue recovery must not revive discord timer sweep execution")
		return nil
	}

	loadDone := make(chan error, 1)
	go func() {
		loadDone <- b.loadPersistentData()
	}()

	for i := 0; i < timerQueueRecoveryMaxConcurrentLaunches; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatalf("expected timer queue recovery %d to start", i+1)
		}
	}
	select {
	case <-started:
		t.Fatalf("expected timer queue recovery launches to cap at %d concurrent runs", timerQueueRecoveryMaxConcurrentLaunches)
	case <-time.After(50 * time.Millisecond):
	}

	close(blocked)

	select {
	case err := <-loadDone:
		if err != nil {
			t.Fatalf("loadPersistentData returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected bounded timer queue recoveries to finish")
	}

	if got := atomic.LoadInt32(&maxObserved); got != timerQueueRecoveryMaxConcurrentLaunches {
		t.Fatalf("expected max %d concurrent timer queue recoveries, got %d", timerQueueRecoveryMaxConcurrentLaunches, got)
	}
}

func TestLoadPersistentDataRetiresTerminalTimerLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lookupCalls := 0
			removed := 0
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-1",
					Enabled:   true,
					Option:    CleanupModeTimer,
					Interval:  600,
				}}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeTimer || expectedInterval != 600 {
					return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if expectedLastActivity != nil {
					return false, fmt.Errorf("expected timer retirement not to match last activity, got %v", expectedLastActivity)
				}
				return true, nil
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal timer lookup failure should not schedule startup restore retries")
				return false
			}
			b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
				t.Fatal("timer worker should not start when terminal lookup fails")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if lookupCalls != 0 {
				t.Fatalf("expected timer startup to skip channel lookup entirely, got %d lookups", lookupCalls)
			}
			if removed != 0 {
				t.Fatalf("expected timer startup to avoid discord retirement path, got %d removals", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal timer lookup failure not to register a cleanup runtime")
			}
		})
	}
}

func TestLoadPersistentDataContinuesAfterTerminalTimerRetirementFailure(t *testing.T) {
	b := newTestBot()
	started := 0
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
			{GuildID: "guild-1", ChannelID: "channel-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		if channelID == "channel-1" {
			return false, fmt.Errorf("db unavailable")
		}
		return true, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID == "channel-1" {
			return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
		}
		if channelID == "channel-2" {
			return &discordChannel{ID: "channel-2", GuildID: "guild-1", Name: "general"}, nil
		}
		return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
	}
	b.startTimerCleanupWorkerFn = func(channel *discordChannel, interval int, firstSweepDelay time.Duration) error {
		started++
		if channel.ID != "channel-2" {
			return fmt.Errorf("unexpected started channel: %s", channel.ID)
		}
		if interval != 600 || firstSweepDelay != 0 {
			return fmt.Errorf("unexpected timer worker args: interval=%d delay=%v", interval, firstSweepDelay)
		}
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal retirement failure should not schedule startup restore retries during initial scan")
		return false
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if started != 0 {
		t.Fatalf("expected timer configs to avoid discord starts entirely, got %d starts", started)
	}
}

func TestLoadPersistentDataRetriesRecoverableTimerLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: terminalChannelLookupError(http.StatusForbidden, 50001, "Missing Access")},
		{name: "forbidden without Discord code", err: &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			var lookupCalls atomic.Int32
			waitObserved := make(chan time.Duration, 1)
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-1",
					Enabled:   true,
					Option:    CleanupModeTimer,
					Interval:  600,
				}}, nil
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls.Add(1)
				return nil, test.err
			}
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				select {
				case waitObserved <- delay:
				default:
				}
				return false
			}
			b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
				t.Fatal("timer worker should not start while lookup remains inaccessible")
				return nil
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if got := lookupCalls.Load(); got != 0 {
				t.Fatalf("expected timer startup to skip API lookup entirely, got %d", got)
			}

			select {
			case delay := <-waitObserved:
				t.Fatalf("expected timer startup not to schedule retry waits, got %v", delay)
			default:
			}
		})
	}
}

func TestNormalizePersistedCleanupConfigRejectsSubMinuteTimerTTL(t *testing.T) {
	_, err := normalizePersistedCleanupConfig(CleanupModeTimer, models.TimerCleanupMinimumIntervalSeconds-1)
	if err == nil {
		t.Fatal("expected normalizePersistedCleanupConfig to reject sub-minute timer interval")
	}

	want := fmt.Sprintf("timer cleanup interval must be at least %d seconds: %d", models.TimerCleanupMinimumIntervalSeconds, models.TimerCleanupMinimumIntervalSeconds-1)
	if err.Error() != want {
		t.Fatalf("expected error %q, got %q", want, err.Error())
	}
}

func TestNormalizePersistedCleanupConfigRejectsOverMaxTimerTTL(t *testing.T) {
	_, err := normalizePersistedCleanupConfig(CleanupModeTimer, models.TimerCleanupMaximumIntervalSeconds+1)
	if err == nil {
		t.Fatal("expected normalizePersistedCleanupConfig to reject over-max timer interval")
	}

	want := fmt.Sprintf("timer cleanup interval must be at most %d seconds: %d", models.TimerCleanupMaximumIntervalSeconds, models.TimerCleanupMaximumIntervalSeconds+1)
	if err.Error() != want {
		t.Fatalf("expected error %q, got %q", want, err.Error())
	}
}

func TestLoadPersistentDataDisablesDiscordTimerAboveTenMinutes(t *testing.T) {
	b := newTestBot()
	var retired bool
	var retiredGuildID, retiredChannelID string
	var retiredInterval int

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:          "guild-1",
			ChannelID:        "timer-discord",
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         models.TimerCleanupMaximumIntervalSeconds + 1,
			ConfigGeneration: 7,
		}}, nil
	}
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		retired = true
		retiredGuildID = guildID
		retiredChannelID = channelID
		retiredInterval = expectedInterval
		if expectedConfigGeneration != 7 {
			t.Fatalf("expected timer retirement generation 7, got %d", expectedConfigGeneration)
		}
		return true, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("discord timer cleanup should retire before channel lookup")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("discord timer cleanup should retire before channel lookup")
		return nil, nil
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("discord timer cleanup should not start a worker")
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if !retired {
		t.Fatal("expected discord timer config to be retired during startup")
	}
	if retiredGuildID != "guild-1" || retiredChannelID != "timer-discord" {
		t.Fatalf("unexpected retired config target: %s/%s", retiredGuildID, retiredChannelID)
	}
	if retiredInterval != models.TimerCleanupMaximumIntervalSeconds+1 {
		t.Fatalf("expected discord timer interval %d, got %d", models.TimerCleanupMaximumIntervalSeconds+1, retiredInterval)
	}
}

func TestOnMessageCreateUpdatesInactiveLastActivity(t *testing.T) {
	updates := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("channel fetch should not be needed when GuildID is present for %s", channelID)
		return nil, nil
	}
	b.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
		updates++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected last activity update: %s/%s", guildID, channelID)
		}
		if lastActivity == nil {
			t.Fatal("expected last activity timestamp")
		}
		if lastActivity.Location() != time.UTC {
			t.Fatalf("expected UTC timestamp, got %s", lastActivity.Location())
		}
		if lastActivity.Nanosecond()%1000 != 0 {
			t.Fatalf("expected microsecond precision timestamp, got %d", lastActivity.Nanosecond())
		}
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Author:    &discordUser{ID: "user-1"},
	}})

	if updates != 1 {
		t.Fatalf("expected 1 last activity update, got %d", updates)
	}
}

func TestOnMessageCreateEnqueueTimerExpiry(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 789000000, time.UTC)
	messageID := snowflakeID(messageTime)
	configGeneration := int64(9)
	inserts := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         300,
			ConfigGeneration: configGeneration,
		}, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity")
		return nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("timer live enqueue should use guarded insert instead of unguarded upsert")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected message expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expiry.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected user message source, got %+v", expiry)
		}
		if expectedInterval != 300 {
			t.Fatalf("expected guarded insert interval 300, got %d", expectedInterval)
		}
		if expectedConfigGeneration != configGeneration {
			t.Fatalf("expected guarded insert generation %d, got %d", configGeneration, expectedConfigGeneration)
		}
		expectedCreatedAt := normalizeTimestamp(messageTime)
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		expectedExpiresAt := expectedCreatedAt.Add(300 * time.Second)
		if !expiry.ExpiresAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected expires_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if !expiry.AvailableAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected available_at to match expires_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if expiry.ConfigGeneration != configGeneration {
			t.Fatalf("expected config generation %d, got %+v", configGeneration, expiry)
		}
		return true, nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	if inserts != 1 {
		t.Fatalf("expected exactly one guarded expiry insert, got %d", inserts)
	}
}

func TestOnMessageCreateSkipsRecoveryWhenGuildIDRemainsEmpty(t *testing.T) {
	b := newTestBot()
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "channel-1" {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return &discordChannel{ID: channelID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("message create should skip config lookup when guild ID remains empty after channel lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("message create should not launch recovery when guild ID remains empty")
		return false
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)),
		Author:    &discordUser{ID: "user-1"},
	}})

	b.messageCreateRecoveriesMux.Lock()
	defer b.messageCreateRecoveriesMux.Unlock()
	if len(b.messageCreateRecoveries) != 0 {
		t.Fatalf("expected no message create recovery state, got %+v", b.messageCreateRecoveries)
	}
}

func TestOnMessageCreateEnqueueFailureLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	launches := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  300,
		}, nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("timer live enqueue should use guarded insert instead of unguarded upsert")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		return false, fmt.Errorf("database unavailable")
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected queue recovery launch to ignore discord sweep delay, got %v", firstSweepDelay)
		}
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	if launches != 1 {
		t.Fatalf("expected failed live enqueue to launch one timer queue recovery, got %d", launches)
	}
}

func TestOnMessageCreateConfigLookupFailureRecoversAffectedTimerChannelOnly(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 15, 12, 40, 0, 0, time.UTC))
	var loadCalls atomic.Int32
	var configLookups atomic.Int32
	recoveryStarted := make(chan struct{}, 1)

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if configLookups.Add(1) == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		loadCalls.Add(1)
		return nil, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer recovery should not update inactive last activity")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("message-create config lookup recovery should reconcile via channel recovery, not guarded enqueue")
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
		select {
		case recoveryStarted <- struct{}{}:
		default:
		}
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	select {
	case <-recoveryStarted:
	case <-time.After(time.Second):
		t.Fatal("expected config lookup failure to launch scoped timer recovery")
	}
	if got := loadCalls.Load(); got != 0 {
		t.Fatalf("expected no startup-wide persistent-data recovery load, got %d", got)
	}
	if got := configLookups.Load(); got != 2 {
		t.Fatalf("expected one failed lookup and one scoped recovery lookup, got %d", got)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.messageCreateRecoveriesMux.Lock()
		_, exists := b.messageCreateRecoveries["guild-1:channel-1"]
		b.messageCreateRecoveriesMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.messageCreateRecoveriesMux.Lock()
	defer b.messageCreateRecoveriesMux.Unlock()
	if recoveryState := b.messageCreateRecoveries["guild-1:channel-1"]; recoveryState != nil {
		t.Fatal("expected message-create recovery state to clear after timer recovery launch")
	}
}

func TestOnMessageCreateConfigLookupFailureRecoversInactiveLastActivity(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 40, 0, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	var loadCalls atomic.Int32
	var configLookups atomic.Int32
	updated := make(chan *time.Time, 1)

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if configLookups.Add(1) == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		loadCalls.Add(1)
		return nil, nil
	}
	b.launchTimerStartupRestoreFn = func(string, string, time.Duration) {
		t.Fatal("inactive recovery should not launch timer queue recovery")
	}
	b.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
		if guildID != "guild-1" || channelID != "channel-1" {
			return fmt.Errorf("unexpected inactive recovery target: %s/%s", guildID, channelID)
		}
		if lastActivity == nil {
			t.Fatal("expected recovered last activity timestamp")
		}
		select {
		case updated <- normalizeTimePtr(lastActivity):
		default:
		}
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	select {
	case lastActivity := <-updated:
		if lastActivity == nil || !lastActivity.Equal(normalizeTimestamp(messageTime)) {
			t.Fatalf("expected recovered last activity %v, got %v", normalizeTimestamp(messageTime), lastActivity)
		}
	case <-time.After(time.Second):
		t.Fatal("expected config lookup failure to recover inactive last activity")
	}
	if got := loadCalls.Load(); got != 0 {
		t.Fatalf("expected no startup-wide persistent-data recovery load, got %d", got)
	}
	if got := configLookups.Load(); got != 2 {
		t.Fatalf("expected one failed lookup and one scoped recovery lookup, got %d", got)
	}
}

func TestOnMessageCreateConfigLookupFailureCoalescesTimerRecoveryPerChannel(t *testing.T) {
	firstMessageID := snowflakeID(time.Date(2026, time.March, 15, 12, 40, 0, 0, time.UTC))
	secondMessageID := snowflakeID(time.Date(2026, time.March, 15, 12, 41, 0, 0, time.UTC))
	var configLookups atomic.Int32
	var launches atomic.Int32
	waitStarted := make(chan struct{}, 1)
	releaseWait := make(chan struct{})

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		switch configLookups.Add(1) {
		case 1, 2, 3:
			return nil, fmt.Errorf("temporary db error")
		default:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
		}
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay <= 0 {
			t.Fatalf("expected positive retry delay, got %v", delay)
		}
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		select {
		case <-releaseWait:
			return true
		case <-ctx.Done():
			return false
		}
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
		launches.Add(1)
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        firstMessageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first scoped recovery to enter retry wait")
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        secondMessageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	close(releaseWait)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if launches.Load() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := launches.Load(); got != 1 {
		t.Fatalf("expected one coalesced timer recovery launch, got %d", got)
	}
	if got := configLookups.Load(); got != 4 {
		t.Fatalf("expected two message lookups, one recovery retry lookup, and one successful scoped recovery lookup, got %d", got)
	}
}

func TestOnMessageCreateConfigChangeBeforeGuardedInsertLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	lookupCalls := 0
	inserts := 0
	launches := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 9}, nil
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 10}, nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("timer live enqueue should not fall back to unguarded upsert on config drift")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil || expiry.MessageID != messageID {
			t.Fatalf("unexpected guarded insert payload: %+v", expiry)
		}
		if expectedInterval != 300 || expectedConfigGeneration != 9 {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	if inserts != 1 {
		t.Fatalf("expected one guarded insert attempt before config drift recovery, got %d", inserts)
	}
	if launches != 1 {
		t.Fatalf("expected one timer queue recovery launch after config drift, got %d", launches)
	}
	if lookupCalls != 2 {
		t.Fatalf("expected one snapshot lookup and one drift revalidation, got %d", lookupCalls)
	}
}

func TestEnqueueGuardedTimerExpiryInsertedRowStillLaunchesRecoveryWhenConfigChanged(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	lookupCalls := 0
	launches := 0

	b := newTestBot()
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil || expiry.MessageID != messageID {
			t.Fatalf("unexpected guarded insert payload: %+v", expiry)
		}
		if expectedInterval != 300 || expectedConfigGeneration != 9 {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 10}, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	b.enqueueGuardedTimerExpiry("guild-1", "channel-1", messageID, models.MessageExpirySourceUserMessage, 300, 9)

	if launches != 1 {
		t.Fatalf("expected inserted stale row to trigger one timer queue recovery launch, got %d", launches)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one live config revalidation after guarded insert, got %d", lookupCalls)
	}
}

func TestOnMessageCreateUsesSnowflakeTimestamp(t *testing.T) {
	messageTime := time.Date(2025, time.December, 1, 8, 0, 0, 123000000, time.UTC)
	messageID := snowflakeID(messageTime)
	localReceiptTime := normalizeTimestamp(messageTime.Add(2 * time.Hour))

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  120,
		}, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity")
		return nil
	}
	b.upsertMessageExpiryFn = func(expiry *models.MessageExpiry) error {
		expectedCreatedAt := normalizeTimestamp(messageTime)
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected snowflake timestamp %v, got %+v", expectedCreatedAt, expiry)
		}
		if expiry.CreatedAt.Equal(localReceiptTime) {
			t.Fatalf("created_at should come from snowflake time, not local receipt time %v", localReceiptTime)
		}
		if !expiry.ExpiresAt.Equal(expectedCreatedAt.Add(120 * time.Second)) {
			t.Fatalf("expected expires_at derived from snowflake time, got %+v", expiry)
		}
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})
}

func TestOnMessageCreateSkipsInactive(t *testing.T) {
	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}, nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("inactive mode should not enqueue timer expiry rows")
		return nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)),
		Author:    &discordUser{ID: "user-1"},
	}})
}

func TestOnMessageCreateEnqueuesThirdPartyBotTimerExpiry(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 123000000, time.UTC)
	messageID := snowflakeID(messageTime)
	configGeneration := int64(13)
	inserts := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         300,
			ConfigGeneration: configGeneration,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected message expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expiry.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected gateway message source, got %+v", expiry)
		}
		if expectedInterval != 300 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		expectedCreatedAt := normalizeTimestamp(messageTime)
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		return true, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity for bot-authored messages")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if inserts != 1 {
		t.Fatalf("expected bot-authored timer message to enqueue one guarded expiry insert, got %d", inserts)
	}
}

func TestOnMessageCreateSkipsSelfAuthoredBotTimerExpiry(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1"}}}})
	configLookups := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		t.Fatalf("self-authored bot gateway messages should not enqueue timer expiry rows: %+v", expiry)
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity for self-authored bot messages")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 123000000, time.UTC)),
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if configLookups != 0 {
		t.Fatalf("expected self-authored bot timer message to skip config lookup, got %d", configLookups)
	}
}

func TestOnMessageCreateSkipsSelfAuthoredBotTimerExpiryUsingHandlerSession(t *testing.T) {
	b := newTestBot()
	configLookups := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		t.Fatalf("self-authored bot gateway messages should not enqueue timer expiry rows when handler session identifies the bot: %+v", expiry)
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity for self-authored bot messages")
		return nil
	}

	session := &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1"}}}}
	bindTestDiscordSession(b, session)
	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 123000000, time.UTC)),
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if configLookups != 0 {
		t.Fatalf("expected self-authored bot timer message to skip config lookup when handler session identifies the bot, got %d", configLookups)
	}
}

func TestOnMessageCreateBotInactiveMessageSkipsLastActivityUpdate(t *testing.T) {
	b := newTestBot()
	configLookups := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("bot-authored inactive messages should not enqueue timer expiry rows")
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("bot-authored inactive messages should not update last activity")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)),
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if configLookups != 1 {
		t.Fatalf("expected one config lookup for bot-authored inactive message, got %d", configLookups)
	}
}

func TestOnMessageCreateSelfBotTimerMessageWithoutGuildIDResolvesChannelThenSkipsTimerExpiry(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1"}}}})
	messageTime := time.Date(2026, time.March, 15, 12, 35, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	channelLookups := 0
	configLookups := 0
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		channelLookups++
		if channelID != "channel-1" {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return &discordChannel{ID: channelID, GuildID: "guild-1"}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  300,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		t.Fatalf("self-authored bot gateway messages should not enqueue timer expiry rows after guild resolution: %+v", expiry)
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("self-authored bot timer messages should not update last activity")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if channelLookups != 1 {
		t.Fatalf("expected one guild-resolution channel lookup, got %d", channelLookups)
	}
	if configLookups != 0 {
		t.Fatalf("expected self-authored bot timer message to skip config lookup after guild resolution, got %d", configLookups)
	}
}

func TestCreateFollowupMessageEnqueueTimerExpiry(t *testing.T) {
	messageTime := time.Date(2026, time.March, 16, 9, 45, 12, 456000000, time.UTC)
	messageID := snowflakeID(messageTime)
	configGeneration := int64(11)
	inserts := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		if !wait {
			t.Fatal("expected followup send to request wait=true")
		}
		if params == nil || params.Flags != 0 {
			t.Fatalf("expected non-ephemeral followup params, got %+v", params)
		}
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         180,
			ConfigGeneration: configGeneration,
		}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("channel fetch should not be needed when interaction guild ID is present for %s", channelID)
		return nil, nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("followup enqueue should use guarded insert instead of unguarded upsert")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected followup expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expiry.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected bot followup source, got %+v", expiry)
		}
		if expectedInterval != 180 {
			t.Fatalf("expected guarded insert interval 180, got %d", expectedInterval)
		}
		if expectedConfigGeneration != configGeneration {
			t.Fatalf("expected guarded insert generation %d, got %d", configGeneration, expectedConfigGeneration)
		}
		expectedCreatedAt := normalizeTimestamp(messageTime)
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		expectedExpiresAt := expectedCreatedAt.Add(180 * time.Second)
		if !expiry.ExpiresAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected expires_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if !expiry.AvailableAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected available_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if expiry.ConfigGeneration != configGeneration {
			t.Fatalf("expected config generation %d, got %+v", configGeneration, expiry)
		}
		return true, nil
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if inserts != 1 {
		t.Fatalf("expected exactly one guarded followup expiry insert, got %d", inserts)
	}
}

func TestCreateFollowupMessageEnqueuesTimerExpiryForNativeHandle(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 15, 0, 0, time.UTC))
	inserts := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         90,
			ConfigGeneration: 7,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected followup expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expectedInterval != 90 || expectedConfigGeneration != 7 {
			t.Fatalf("unexpected guarded insert config: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		followupSpecFn: func(spec commandMessageSpec) (*discordMessage, error) {
			if spec.Ephemeral {
				t.Fatalf("expected non-ephemeral native followup spec, got %+v", spec)
			}
			return &discordMessage{ID: messageID}, nil
		},
	}

	message, err := b.createFollowupMessageHandle(handle, true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessageHandle returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if inserts != 1 {
		t.Fatalf("expected native followup expiry insert, got %d", inserts)
	}
}

func TestRespondToInteractionUsesConfiguredHandler(t *testing.T) {
	b := newTestBot()

	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response == nil || response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("unexpected interaction response: %+v", response)
		}
		return nil
	}

	err := b.respondToInteractionHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{}}, ""), commandMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage)
	if err != nil {
		t.Fatalf("respondToInteraction returned error: %v", err)
	}
}

func TestRespondToInteractionReturnsErrorWithoutHandler(t *testing.T) {
	b := newTestBot()

	err := b.respondToInteractionHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{}}, ""), commandMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage)
	if err == nil || !strings.Contains(err.Error(), "interaction response handler is unavailable") {
		t.Fatalf("expected interaction handler unavailable error, got %v", err)
	}
}

func TestCreateFollowupMessageUsesConfiguredHandler(t *testing.T) {
	b := newTestBot()
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 20, 0, 0, time.UTC))

	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		if !wait {
			t.Fatal("expected wait=true")
		}
		if params == nil || params.Flags != discordMessageFlagEphemeral {
			t.Fatalf("expected ephemeral params, got %+v", params)
		}
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("ephemeral followups should skip config lookup")
		return nil, nil
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
}

func TestCreateFollowupMessageReturnsErrorWithoutHandler(t *testing.T) {
	b := newTestBot()

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{Ephemeral: true})
	if err == nil || !strings.Contains(err.Error(), "followup message handler is unavailable") {
		t.Fatalf("expected followup handler unavailable error, got message=%+v err=%v", message, err)
	}
}

func TestCreateFollowupMessageEnqueueFailureLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 16, 9, 45, 12, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	launches := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  180,
		}, nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("followup enqueue should use guarded insert instead of unguarded upsert")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		return false, fmt.Errorf("database unavailable")
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected queue recovery launch to ignore discord sweep delay, got %v", firstSweepDelay)
		}
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if launches != 1 {
		t.Fatalf("expected failed followup enqueue to launch one timer queue recovery, got %d", launches)
	}
}

func TestCreateFollowupMessageConfigChangeBeforeGuardedInsertLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 16, 9, 45, 12, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	lookupCalls := 0
	inserts := 0
	launches := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 180, ConfigGeneration: 11}, nil
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 12}, nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("followup enqueue should not fall back to unguarded upsert on config drift")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil || expiry.MessageID != messageID {
			t.Fatalf("unexpected guarded insert payload: %+v", expiry)
		}
		if expectedInterval != 180 || expectedConfigGeneration != 11 {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if inserts != 1 {
		t.Fatalf("expected one guarded followup insert attempt before config drift recovery, got %d", inserts)
	}
	if launches != 1 {
		t.Fatalf("expected one timer queue recovery launch after followup config drift, got %d", launches)
	}
	if lookupCalls != 2 {
		t.Fatalf("expected one snapshot lookup and one drift revalidation, got %d", lookupCalls)
	}
}

func TestCreateFollowupMessageConfigLookupFailureLaunchesTimerQueueRecovery(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 5, 0, 0, time.UTC))
	launches := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return nil, fmt.Errorf("temporary db error")
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("config lookup failure should trigger queue recovery before guarded followup enqueue")
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if launches != 1 {
		t.Fatalf("expected config lookup failure to launch one timer queue recovery, got %d", launches)
	}
}

func TestCreateFollowupMessageSkipsRecoveryWhenGuildIDRemainsEmpty(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 5, 0, 0, time.UTC))

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "channel-1" {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return &discordChannel{ID: channelID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("followup enqueue should skip config lookup when guild ID remains empty after channel lookup")
		return nil, nil
	}
	b.launchTimerStartupRestoreFn = func(string, string, time.Duration) {
		t.Fatal("followup enqueue should not launch timer recovery when guild ID remains empty")
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
}

func TestCreateFollowupMessageSkipsEphemeral(t *testing.T) {
	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		if params == nil || params.Flags != discordMessageFlagEphemeral {
			t.Fatalf("expected ephemeral followup params, got %+v", params)
		}
		return &discordMessage{ID: snowflakeID(time.Date(2026, time.March, 16, 10, 0, 0, 0, time.UTC))}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("ephemeral followups should skip config lookup")
		return nil, nil
	}
	b.upsertMessageExpiryFn = func(*models.MessageExpiry) error {
		t.Fatal("ephemeral followups should not enqueue timer expiry rows")
		return nil
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil {
		t.Fatal("expected ephemeral followup message to be returned")
	}
}

func TestUpdateLastActivitySkipsRestartWhenConditionalUpdateFails(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
		if guildID != "guild-1" || channelID != "channel-1" || lastActivity == nil {
			t.Fatalf("unexpected conditional update call: %s/%s %v", guildID, channelID, lastActivity)
		}
		return nil, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("config lookup should not happen when conditional update fails")
		return nil, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("channel lookup should not happen when conditional update fails")
		return nil, nil
	}

	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer task to remain untouched, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing timer task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivitySchedulesRecoveryWhenCurrentRuntimeIsTimer(t *testing.T) {
	cancelled := 0
	releaseWait := make(chan struct{})
	waitStarted := make(chan struct{}, 1)
	rearmGeneration := int64(7)
	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		<-releaseWait
		return false
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("channel lookup should not happen when a timer task is already running")
		return nil, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer task not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing timer task to remain registered, got %p", task)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive recovery to be scheduled")
	}

	b.inactiveStartupRestoresMux.Lock()
	restoreState := b.inactiveStartupRestores["guild-1:channel-1"]
	b.inactiveStartupRestoresMux.Unlock()
	if restoreState == nil {
		t.Fatal("expected inactive recovery state to be registered")
	}
	if restoreState.active.interval != 300 {
		t.Fatalf("expected recovery interval 300, got %d", restoreState.active.interval)
	}
	if !timestampsEqual(restoreState.active.lastActivity, &now) {
		t.Fatalf("expected recovery snapshot %v, got %v", now, restoreState.active.lastActivity)
	}
	if restoreState.active.generation != rearmGeneration {
		t.Fatalf("expected recovery generation %d, got %d", rearmGeneration, restoreState.active.generation)
	}

	close(releaseWait)
}

func TestUpdateLastActivitySchedulesRecoveryWhenLiveConfigRevalidationFails(t *testing.T) {
	cancelled := 0
	releaseWait := make(chan struct{})
	waitStarted := make(chan struct{}, 1)
	previousGeneration := int64(4)
	rearmGeneration := int64(9)
	previousLastActivity := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	now := normalizeTimestamp(time.Now().UTC().Add(5 * time.Minute))
	existingTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&previousLastActivity),
		generation: previousGeneration,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return nil, fmt.Errorf("temporary db error")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		<-releaseWait
		return false
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected existing inactive task not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing inactive task to remain registered, got %p", task)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive recovery to be scheduled after revalidation failure")
	}

	b.inactiveStartupRestoresMux.Lock()
	restoreState := b.inactiveStartupRestores["guild-1:channel-1"]
	b.inactiveStartupRestoresMux.Unlock()
	if restoreState == nil {
		t.Fatal("expected inactive recovery state to be registered")
	}
	if restoreState.active.interval != 300 {
		t.Fatalf("expected recovery interval 300, got %d", restoreState.active.interval)
	}
	if !timestampsEqual(restoreState.active.lastActivity, &now) {
		t.Fatalf("expected recovery snapshot %v, got %v", now, restoreState.active.lastActivity)
	}
	if restoreState.active.generation != rearmGeneration {
		t.Fatalf("expected recovery generation %d, got %d", rearmGeneration, restoreState.active.generation)
	}

	close(releaseWait)
}

func TestUpdateLastActivitySchedulesRecoveryWhenRuntimeOwnershipChangesBeforeRestart(t *testing.T) {
	const rearmGeneration int64 = 11
	now := normalizeTimestamp(time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC))
	taskKey := "guild-1:channel-1"
	observedCancelled := 0
	timerCancelled := 0
	releaseWait := make(chan struct{})
	waitStarted := make(chan struct{}, 1)
	var configLookups int32

	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: rearmGeneration - 1,
		cancel: func() {
			observedCancelled++
		},
	}
	timerTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			timerCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks[taskKey] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if atomic.AddInt32(&configLookups, 1) == 2 {
			b.cleanupTasksMux.Lock()
			b.cleanupTasks[taskKey] = timerTask
			b.cleanupTasksMux.Unlock()
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		<-releaseWait
		return false
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if observedCancelled != 0 {
		t.Fatalf("expected observed inactive task not to be cancelled, got %d cancellations", observedCancelled)
	}
	if timerCancelled != 0 {
		t.Fatalf("expected timer task not to be cancelled, got %d cancellations", timerCancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after restart miss, got %p", task)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive recovery to be scheduled after runtime ownership changed before restart")
	}

	b.inactiveStartupRestoresMux.Lock()
	restoreState := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if restoreState == nil {
		t.Fatal("expected inactive recovery state to be registered after restart miss")
	}
	if restoreState.active.generation != rearmGeneration {
		t.Fatalf("expected recovery generation %d, got %d", rearmGeneration, restoreState.active.generation)
	}
	if !timestampsEqual(restoreState.active.lastActivity, &now) {
		t.Fatalf("expected recovery snapshot %v, got %v", now, restoreState.active.lastActivity)
	}

	close(releaseWait)
}

func TestUpdateLastActivitySkipsRecoveryWhenEqualInactiveRuntimeWinsBeforeRestart(t *testing.T) {
	const rearmGeneration int64 = 11
	now := normalizeTimestamp(time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC))
	taskKey := "guild-1:channel-1"
	observedCancelled := 0
	launchCalls := 0
	var configLookups int32

	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: rearmGeneration - 1,
		cancel: func() {
			observedCancelled++
		},
	}
	replacementTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: rearmGeneration,
		cancel:     func() {},
	}

	b := newTestBot()
	b.cleanupTasks[taskKey] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		launchCalls++
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if atomic.AddInt32(&configLookups, 1) == 2 {
			b.cleanupTasksMux.Lock()
			b.cleanupTasks[taskKey] = replacementTask
			b.cleanupTasksMux.Unlock()
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if observedCancelled != 0 {
		t.Fatalf("expected observed inactive task not to be cancelled, got %d cancellations", observedCancelled)
	}
	if launchCalls != 0 {
		t.Fatalf("expected no recovery launch when an equal inactive runtime already satisfies the snapshot, got %d launches", launchCalls)
	}
	if task := b.cleanupTasks[taskKey]; task != replacementTask {
		t.Fatalf("expected equal inactive replacement task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivitySkipsRecoveryWhenSnapshotChangesBeforeRecoveryScheduling(t *testing.T) {
	const snapshotGeneration int64 = 11
	const advancedGeneration int64 = 12
	now := normalizeTimestamp(time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC))
	taskKey := "guild-1:channel-1"
	launchCalls := 0
	var configLookups int32

	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: snapshotGeneration - 1,
		cancel:     func() {},
	}
	timerTask := &CleanupTask{ChannelID: "channel-1", Interval: 600, Mode: CleanupModeTimer}

	b := newTestBot()
	b.cleanupTasks[taskKey] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: snapshotGeneration}, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		launchCalls++
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		switch atomic.AddInt32(&configLookups, 1) {
		case 2:
			b.cleanupTasksMux.Lock()
			b.cleanupTasks[taskKey] = timerTask
			b.cleanupTasksMux.Unlock()
			fallthrough
		case 1:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: snapshotGeneration}, nil
		default:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: advancedGeneration}, nil
		}
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if launchCalls != 0 {
		t.Fatalf("expected no recovery launch after snapshot changed, got %d launches", launchCalls)
	}
	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after snapshot changed, got %p", task)
	}
	if restoreState := b.inactiveStartupRestores[taskKey]; restoreState != nil {
		t.Fatal("expected no inactive recovery state to be registered after snapshot changed")
	}
}

func TestUpdateLastActivityUsesDecisionGenerationForRestartedInactiveTask(t *testing.T) {
	cancelled := 0
	rearmGeneration := int64(9)
	previousGeneration := int64(4)
	previousLastActivity := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	now := normalizeTimestamp(time.Now().UTC().Add(5 * time.Minute))
	existingTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&previousLastActivity),
		generation: previousGeneration,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected existing inactive task to be cancelled once, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected restarted inactive task to remain registered")
	}
	if task == existingTask {
		t.Fatal("expected restarted inactive task to replace the previous runtime")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected restarted task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected restarted task to arm at %v, got %v", now, task.armedAt)
	}
	if got := inactiveCleanupTaskGeneration(task); got != rearmGeneration {
		t.Fatalf("expected restarted task generation %d, got %d", rearmGeneration, got)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivitySkipsRestartWhenRearmDecisionInvalid(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 0}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("channel lookup should not happen for invalid rearm decision")
		return nil, nil
	}

	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected invalid rearm decision not to cancel runtime, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing inactive task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivityRearmsDiscordPeriodicDecision(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: "periodic", Interval: 300}, nil
	}
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "discord-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected discord periodic decision to restart inactive runtime once, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected restarted inactive task to remain registered")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected restarted task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected restarted task to arm at %v, got %v", normalizeTimestamp(now), task.armedAt)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsInactiveTaskWhenChannelLookupFails(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("api unavailable")
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected existing inactive task to be cancelled once, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == existingTask {
		t.Fatal("expected existing inactive task to be replaced")
	}
	if task.ChannelID != "channel-1" {
		t.Fatalf("expected replacement task channel ID channel-1, got %s", task.ChannelID)
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsStaleTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	staleArmedAt := now.Add(-15 * time.Minute)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&staleArmedAt),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 1 {
		t.Fatalf("expected stale inserted task to be cancelled once, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == insertedTask {
		t.Fatal("expected stale inserted task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsMatchingTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Add(123456 * time.Microsecond).Truncate(time.Microsecond)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected matching inserted task not to be cancelled, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != insertedTask {
		t.Fatalf("expected matching inserted task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivityKeepsNewerTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	newerArmedAt := now.Add(15 * time.Minute)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&newerArmedAt),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected newer inserted task not to be cancelled, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != insertedTask {
		t.Fatalf("expected newer inserted task to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsWhenObservedTaskDisappearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	delete(b.cleanupTasks, "guild-1:channel-1")
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected disappeared task not to be cancelled again, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == existingTask {
		t.Fatal("expected disappeared task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsNewerReplacementTaskDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	observedCancelled := 0
	replacementCancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	currentArmedAt := now.Add(15 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			observedCancelled++
		},
	}
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&currentArmedAt),
		cancel: func() {
			replacementCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if observedCancelled != 0 {
		t.Fatalf("expected originally observed task not to be cancelled by older caller, got %d cancellations", observedCancelled)
	}
	if replacementCancelled != 0 {
		t.Fatalf("expected newer replacement task not to be cancelled, got %d cancellations", replacementCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != replacementTask {
		t.Fatalf("expected newer replacement task to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsNewerIntervalMismatchedInactiveTaskWhenConfigChangesDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	replacedCancelled := 0
	observedGeneration := int64(2)
	advancedGeneration := int64(3)
	t4 := time.Now().UTC().Add(10 * time.Minute).Truncate(time.Microsecond)
	t3 := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	t2 := t3.Add(-5 * time.Minute)
	t1 := t2.Add(-5 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&t1),
		generation: observedGeneration,
	}
	intervalMismatchedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   600,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&t4),
		generation: advancedGeneration,
		cancel: func() {
			replacedCancelled++
		},
	}
	liveConfig := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &t3, ConfigGeneration: observedGeneration}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: observedGeneration}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &t3)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = intervalMismatchedTask
	b.cleanupTasksMux.Unlock()
	liveConfig = &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &t4, ConfigGeneration: advancedGeneration}
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if replacedCancelled != 0 {
		t.Fatalf("expected newer interval-mismatched task not to be cancelled, got %d cancellations", replacedCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected newer inactive task to remain registered")
	}
	if task != intervalMismatchedTask {
		t.Fatalf("expected newer interval-mismatched task to remain registered, got %p", task)
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected newer task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 600 {
		t.Fatalf("expected newer task interval 600, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &t4) {
		t.Fatalf("expected newer task to remain armed at %v, got %v", t4, task.armedAt)
	}
	if got := inactiveCleanupTaskGeneration(task); got != advancedGeneration {
		t.Fatalf("expected newer task generation %d to remain registered, got %d", advancedGeneration, got)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityReplacesOlderInactiveTaskWhenIntervalMatchesDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	staleCancelled := 0
	t1 := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	t2 := t1.Add(5 * time.Minute)
	t3 := t2.Add(5 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t1),
	}
	staleTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t2),
		cancel: func() {
			staleCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &t3}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &t3)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = staleTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if staleCancelled != 1 {
		t.Fatalf("expected stale same-interval task to be cancelled once, got %d cancellations", staleCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == staleTask {
		t.Fatal("expected stale same-interval task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &t3) {
		t.Fatalf("expected replacement task to arm at %v, got %v", t3, task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsStaleReplacementTaskDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	replacementCancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	observedArmedAt := now.Add(-30 * time.Minute)
	replacementArmedAt := now.Add(-15 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&observedArmedAt),
	}
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&replacementArmedAt),
		cancel: func() {
			replacementCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if replacementCancelled != 1 {
		t.Fatalf("expected stale replacement task to be cancelled once, got %d cancellations", replacementCancelled)
	}
	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		task := b.cleanupTasks["guild-1:channel-1"]
		b.cleanupTasksMux.RUnlock()
		if task != nil && task != replacementTask {
			if task.Mode != CleanupModeInactive {
				t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
			}
			if !timestampsEqual(task.armedAt, &now) {
				t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
			}
			break
		}
		select {
		case <-deadline:
			if task == nil {
				t.Fatal("expected replacement inactive task to be registered")
			}
			t.Fatal("expected stale replacement task to be replaced")
		case <-time.After(10 * time.Millisecond):
		}
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestTimerStartupUsesExpiryWorkerInsteadOfDiscordStagger(t *testing.T) {
	inactiveLastActivity := normalizeTimestamp(time.Now())
	channels := []*models.Channel{
		{GuildID: "guild-1", ChannelID: "timer-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "inactive-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &inactiveLastActivity},
		{GuildID: "guild-1", ChannelID: "timer-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-3", Enabled: true, Option: CleanupModeTimer, Interval: 600},
	}

	lookup := map[string]*discordChannel{
		"timer-1":    {ID: "timer-1", GuildID: "guild-1", Name: "timer-1"},
		"inactive-1": {ID: "inactive-1", GuildID: "guild-1", Name: "inactive-1"},
		"timer-2":    {ID: "timer-2", GuildID: "guild-1", Name: "timer-2"},
		"timer-3":    {ID: "timer-3", GuildID: "guild-1", Name: "timer-3"},
	}

	discordTimerStarts := 0

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return channels, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		channel, ok := lookup[channelID]
		if !ok {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if channelID == "inactive-1" {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &inactiveLastActivity}, nil
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.startTimerCleanupWorkerFn = func(channel *discordChannel, interval int, firstSweepDelay time.Duration) error {
		discordTimerStarts++
		return nil
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	if discordTimerStarts != 0 {
		t.Fatalf("expected timer configs to skip discord staggered starts, got %d starts", discordTimerStarts)
	}

	stagger := time.Duration(30) * timerStartupStep
	if stagger > maxTimerStartupDelay {
		stagger = maxTimerStartupDelay
	}
	if stagger != 5*time.Second {
		t.Fatalf("expected startup stagger to cap at 5s, got %v", stagger)
	}

	b.cancelCleanupTaskRuntime("guild-1", "inactive-1")
}

func TestRunTimerStartupRestoreStopsForTerminalConfigStates(t *testing.T) {
	tests := []struct {
		name   string
		config *models.Channel
	}{
		{name: "missing config", config: nil},
		{name: "disabled config", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: false, Option: CleanupModeTimer, Interval: 600}},
		{name: "wrong mode", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300}},
		{name: "invalid interval", config: &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: models.TimerCleanupMinimumIntervalSeconds - 1}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				return test.config, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				t.Fatal("channel lookup should not happen for terminal timer restore states")
				return nil, nil
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				t.Fatal("API lookup should not happen for terminal timer restore states")
				return nil, nil
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("timer startup restore should not retry terminal config states")
				return false
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected timer startup restore to stop for terminal state")
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal timer restore state not to install a runtime")
			}
		})
	}
}

func TestRunTimerStartupRestoreStopsForTerminalLookupErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lookupCalls := 0
			removed := 0
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeTimer || expectedInterval != 600 {
					return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if expectedLastActivity != nil {
					return false, fmt.Errorf("expected timer retirement not to match last activity, got %v", expectedLastActivity)
				}
				return true, nil
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal lookup errors should not back off and retry")
				return false
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected timer startup restore to stop for terminal lookup error")
			}
			if lookupCalls != 1 {
				t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
			}
			if removed != 1 {
				t.Fatalf("expected terminal lookup error to retire config once, got %d", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal lookup error not to install a timer runtime")
			}
		})
	}
}

func TestRunTimerStartupRestoreRetiresTerminalLookupFailureWithCurrentGeneration(t *testing.T) {
	b := newTestBot()
	lookupCalls := 0
	removeCalls := 0
	mismatchPathUsed := 0

	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 2,
		}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if expectedLastActivity != nil {
			mismatchPathUsed++
			return false, nil
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal lookup errors should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop for terminal lookup error")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt, got %d", removeCalls)
	}
	if mismatchPathUsed != 0 {
		t.Fatal("expected timer startup retirement to use the current persisted generation")
	}
}

func TestRunTimerStartupRestoreRetriesRecoverableLookupErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: terminalChannelLookupError(http.StatusForbidden, 50001, "Missing Access")},
		{name: "forbidden without Discord code", err: &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}}},
		{name: "server error", err: &discordRESTError{Response: &http.Response{StatusCode: http.StatusInternalServerError}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			var lookupCalls atomic.Int32
			waitObserved := make(chan time.Duration, 1)
			b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
				return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls.Add(1)
				return nil, test.err
			}
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				select {
				case waitObserved <- delay:
				default:
				}
				return false
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
			}()

			select {
			case delay := <-waitObserved:
				if delay != timerRetryBaseDelay {
					t.Fatalf("expected retry delay %v, got %v", timerRetryBaseDelay, delay)
				}
			case <-time.After(time.Second):
				t.Fatal("expected recoverable lookup error to enter retry wait")
			}

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected timer startup restore to exit after cleanupWaitFn returned false")
			}
			if got := lookupCalls.Load(); got != 1 {
				t.Fatalf("expected one lookup attempt before retry wait, got %d", got)
			}
		})
	}
}

func TestIsTerminalChannelLookupErrorFallsBackToHTTPStatus(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "not found without Discord code",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}},
			want: true,
		},
		{
			name: "forbidden without Discord code",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}},
			want: false,
		},
		{
			name: "server error remains retryable",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusInternalServerError}},
			want: false,
		},
		{
			name: "non-rest error remains retryable",
			err:  fmt.Errorf("temporary api failure"),
			want: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isTerminalChannelLookupError(test.err); got != test.want {
				t.Fatalf("expected %v, got %v", test.want, got)
			}
		})
	}
}

func TestRunTimerStartupRestoreStopsOnCancellation(t *testing.T) {
	b := newTestBot()
	waitObserved := make(chan time.Duration, 1)
	getConfigCalls := 0
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		getConfigCalls++
		return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("temporary cache failure")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("temporary api failure")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitObserved <- delay:
		default:
		}
		<-ctx.Done()
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
	}()

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected timer startup restore to back off by %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to enter retry wait")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop after cancellation")
	}

	if getConfigCalls == 0 {
		t.Fatal("expected timer startup restore to read config before cancellation")
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected cancelled timer startup restore not to install a runtime")
	}
}

func TestRunTimerStartupRestoreKeepsOccupiedDifferentModeRuntime(t *testing.T) {
	b := newTestBot()
	taskKey := "guild-1:channel-1"
	occupiedCancelled := 0
	occupiedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			occupiedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = occupiedTask
	waitObserved := make(chan time.Duration, 1)
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("occupied timer startup restore should not look up the channel before retrying")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("occupied timer startup restore should not fall back to API lookup before retrying")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitObserved <- delay:
		default:
		}
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", 0)
	}()

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected occupied-slot retry delay %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected occupied timer startup restore to enter retry wait")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop after cleanupWaitFn returned false")
	}
	if occupiedCancelled != 0 {
		t.Fatalf("expected occupied different-mode runtime not to be cancelled, got %d cancellations", occupiedCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != occupiedTask {
		t.Fatalf("expected occupied different-mode runtime to remain registered, got %p", task)
	}
}

func TestRunInactiveStartupRestoreRetriesUntilDifferentModeOwnerClears(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	occupiedCancelled := 0
	waitCalls := 0
	occupiedTask := &CleanupTask{
		ChannelID: channel.ID,
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			occupiedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = occupiedTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, nil
	}
	b.deleteChannelMessagesFn = func(string, []string) int {
		return 0
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls != 1 {
			t.Fatalf("expected exactly one retry wait before inactive restore, got %d", waitCalls)
		}
		b.cleanupTasksMux.Lock()
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		return true
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to finish after occupied timer owner clears")
	}
	if occupiedCancelled != 0 {
		t.Fatalf("expected occupied timer owner not to be cancelled directly, got %d cancellations", occupiedCancelled)
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait, got %d", waitCalls)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected inactive runtime to install after occupied timer owner clears")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected installed task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected installed task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &lastActivity) {
		t.Fatalf("expected installed task snapshot %v, got %v", lastActivity, task.armedAt)
	}
	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestRunInactiveStartupRestoreStopsWhenSnapshotChangesWhileWaitingForDifferentModeOwner(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	liveConfig := &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}
	waitCalls := 0
	b.cleanupTasks[taskKey] = &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("snapshot mismatch should stop restore before channel lookup")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("snapshot mismatch should stop restore before API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls != 1 {
			t.Fatalf("expected exactly one retry wait before snapshot mismatch stop, got %d", waitCalls)
		}
		newerActivity := lastActivity.Add(time.Minute)
		liveConfig = &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &newerActivity}
		b.cleanupTasksMux.Lock()
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		return true
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after snapshot mismatch")
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait before snapshot mismatch stop, got %d", waitCalls)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected snapshot mismatch not to install an inactive runtime")
	}
}

func TestRunInactiveStartupRestoreStopsWhenGenerationChangesWhileWaitingForDifferentModeOwner(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	const snapshotGeneration int64 = 1
	const advancedGeneration int64 = 2
	liveConfig := &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}
	waitCalls := 0
	b.cleanupTasks[taskKey] = &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("generation mismatch should stop restore before channel lookup")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("generation mismatch should stop restore before API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		waitCalls++
		if waitCalls != 1 {
			t.Fatalf("expected exactly one retry wait before generation mismatch stop, got %d", waitCalls)
		}
		liveConfig = &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}
		b.cleanupTasksMux.Lock()
		delete(b.cleanupTasks, taskKey)
		b.cleanupTasksMux.Unlock()
		return true
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after generation mismatch")
	}
	if waitCalls != 1 {
		t.Fatalf("expected one retry wait before generation mismatch stop, got %d", waitCalls)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected generation mismatch not to install an inactive runtime")
	}
}

func TestRunTimerStartupRestoreDoesNotInstallAfterStopDuringLookup(t *testing.T) {
	b := newTestBot()
	lookupStarted := make(chan struct{})
	releaseLookup := make(chan struct{})
	done := make(chan struct{})

	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-releaseLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "timer-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}

	go func() {
		defer close(done)
		b.runTimerStartupRestore(b.backgroundContext(), "guild-1", "channel-1", 0)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to begin channel lookup")
	}

	b.Stop()
	close(releaseLookup)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to stop after shutdown")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected shutdown during restore lookup not to install a timer runtime")
	}
}

func TestRunTimerStartupRestorePreservesGenerationWhenValidationReadFailsAfterLookup(t *testing.T) {
	b := newTestBot()
	lookupCalls := 0
	waitObserved := make(chan struct{}, 1)

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		switch lookupCalls {
		case 1:
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: 2,
			}, nil
		case 2:
			return nil, fmt.Errorf("temporary db error")
		default:
			return nil, fmt.Errorf("unexpected config lookup %d", lookupCalls)
		}
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "timer-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != time.Hour {
			t.Fatalf("expected restored timer runtime to preserve first sweep delay %v, got %v", time.Hour, delay)
		}
		select {
		case waitObserved <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runTimerStartupRestore(ctx, "guild-1", "channel-1", time.Hour)
	}()

	select {
	case <-waitObserved:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore to launch a replacement runtime")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected timer startup restore to install a runtime after transient validation failure")
	}
	if got := timerCleanupTaskGeneration(task); got != 2 {
		t.Fatalf("expected restored timer runtime generation 2, got %d", got)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected timer startup restore goroutine to return")
	}
}

func TestLaunchTimerStartupRestoreCoalescesQueueRecoveryPerChannel(t *testing.T) {
	b := newTestBot()
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{}, 1)
	fetchCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 3,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		switch fetchCalls {
		case 1:
			close(firstStarted)
			<-releaseFirst
			return nil, nil
		case 2:
			select {
			case secondStarted <- struct{}{}:
			default:
			}
			return nil, nil
		default:
			return nil, fmt.Errorf("unexpected extra recovery run %d", fetchCalls)
		}
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer queue recovery must not revive discord timer sweep execution")
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("successful coalesced recovery should not back off")
		return false
	}

	b.launchTimerStartupRestore("guild-1", "channel-1", time.Hour)

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first timer queue recovery run to start")
	}

	b.launchTimerStartupRestore("guild-1", "channel-1", 0)

	select {
	case <-secondStarted:
		t.Fatal("expected duplicate recovery launch to coalesce while first run is active")
	default:
	}

	close(releaseFirst)

	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("expected coalesced recovery launch to re-drive once after the active run completes")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		_, exists := b.timerQueueRecoveries["guild-1:channel-1"]
		b.timerQueueRecoveriesMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.timerQueueRecoveriesMux.Lock()
	_, exists := b.timerQueueRecoveries["guild-1:channel-1"]
	b.timerQueueRecoveriesMux.Unlock()
	if exists {
		t.Fatal("expected timer queue recovery state to clear after the coalesced rerun finishes")
	}
	if fetchCalls != 2 {
		t.Fatalf("expected exactly two coalesced recovery runs, got %d", fetchCalls)
	}
}

func TestTimerQueueRecoveryScopedRerunYieldsToAlreadyQueuedChannel(t *testing.T) {
	b := newTestBot()
	const guildID, hotChannel, otherChannel = "guild-1", "hot", "other"
	scans := make(chan string, 3)
	releaseFirst := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseFirst) })
	firstHot := true
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 3,
			PolicyRevision:   7,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, _ string) ([]*discordMessage, error) {
		scans <- channelID
		if channelID == hotChannel && firstHot {
			firstHot = false
			<-releaseFirst
		}
		return nil, nil
	}

	// Drive the real scheduler with a single worker so scan order reflects queue order.
	b.timerQueueRecoveryLaunchOnce.Do(func() {})
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		b.runTimerQueueRecoveryLaunchWorker()
	}()
	t.Cleanup(func() {
		b.lifecycleCancel()
		release()
		requireSignal(t, workerDone, "timer recovery worker shutdown")
	})

	b.launchTimerStartupRestore(guildID, hotChannel, 0)
	if got := requireReceive(t, scans, "first timer recovery scan"); got != hotChannel {
		t.Fatalf("first scan = %q, want %q", got, hotChannel)
	}
	b.launchTimerStartupRestore(guildID, otherChannel, 0)
	b.launchReactivatedTimerRestore(cleanupChannelTarget{GuildID: guildID, ID: hotChannel}, &models.Channel{
		PolicyRevision: 7, ConfigGeneration: 3,
	})
	release()

	for i, want := range []string{otherChannel, hotChannel} {
		if got := requireReceive(t, scans, "queued timer recovery scan"); got != want {
			t.Fatalf("scan %d = %q, want %q", i+2, got, want)
		}
	}
}

func TestLaunchTimerStartupRestoreBoundsBlockedLaunchGoroutines(t *testing.T) {
	const launchCount = 64

	b := newTestBot()
	var active atomic.Int32
	started := make(chan struct{}, timerQueueRecoveryMaxConcurrentLaunches)
	release := make(chan struct{})
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 3,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		current := active.Add(1)
		if current > timerQueueRecoveryMaxConcurrentLaunches {
			t.Fatalf("expected at most %d active timer recoveries, got %d", timerQueueRecoveryMaxConcurrentLaunches, current)
		}
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		active.Add(-1)
		return nil, nil
	}

	baselineGoroutines := runtime.NumGoroutine()
	for i := 0; i < launchCount; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("channel-%d", i), 0)
	}

	for i := 0; i < timerQueueRecoveryMaxConcurrentLaunches; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected bounded timer recoveries to start promptly")
		}
	}

	time.Sleep(50 * time.Millisecond)
	growth := runtime.NumGoroutine() - baselineGoroutines
	if growth > timerQueueRecoveryMaxConcurrentLaunches+8 {
		t.Fatalf("expected blocked launch goroutines to stay bounded, got goroutine growth %d", growth)
	}

	close(release)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		remaining := len(b.timerQueueRecoveries)
		b.timerQueueRecoveriesMux.Unlock()
		if remaining == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	remaining := len(b.timerQueueRecoveries)
	b.timerQueueRecoveriesMux.Unlock()
	t.Fatalf("expected timer queue recoveries to drain, %d remaining", remaining)
}

func TestLaunchTimerStartupRestoreRerunsPendingRecoveryWhenQueueIsSaturated(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})

	b := newTestBot()
	var countsMux sync.Mutex
	counts := make(map[string]int)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		countsMux.Lock()
		counts[channelID]++
		call := counts[channelID]
		countsMux.Unlock()

		for _, primary := range primaryChannels {
			if channelID == primary && call == 1 {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}
	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	close(release)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		countsMux.Lock()
		rerunsComplete := true
		for _, channelID := range primaryChannels {
			if counts[channelID] < 2 {
				rerunsComplete = false
				break
			}
		}
		countsMux.Unlock()
		if rerunsComplete {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	countsMux.Lock()
	for _, channelID := range primaryChannels {
		if counts[channelID] < 2 {
			countsMux.Unlock()
			t.Fatalf("expected saturated queue rerun for %s, got %d runs", channelID, counts[channelID])
		}
	}
	countsMux.Unlock()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		remaining := len(b.timerQueueRecoveries)
		b.timerQueueRecoveriesMux.Unlock()
		if remaining == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	remaining := len(b.timerQueueRecoveries)
	b.timerQueueRecoveriesMux.Unlock()
	t.Fatalf("expected timer queue recoveries to drain after saturated reruns, %d remaining", remaining)
}

func TestLaunchTimerStartupRestoreReturnsPromptlyWhenRecoveryQueueIsFull(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseWorkers)

	b := newTestBot()
	var countsMux sync.Mutex
	counts := make(map[string]int)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		countsMux.Lock()
		counts[channelID]++
		call := counts[channelID]
		countsMux.Unlock()

		for _, primary := range primaryChannels {
			if channelID == primary && call == 1 {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}

	overflowDone := make(chan struct{})
	go func() {
		b.launchTimerStartupRestore("guild-1", "overflow", 0)
		close(overflowDone)
	}()

	select {
	case <-overflowDone:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("expected overflow timer recovery launch not to block when recovery queue is full")
	}

	releaseWorkers()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		countsMux.Lock()
		overflowRuns := counts["overflow"]
		countsMux.Unlock()
		if overflowRuns > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	countsMux.Lock()
	overflowRuns := counts["overflow"]
	countsMux.Unlock()
	t.Fatalf("expected overflow timer recovery to run after queue saturation cleared, got %d runs", overflowRuns)
}

func TestLaunchTimerStartupRestoreRerunsPendingOverflowRecoveryAfterQueueSaturation(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseWorkers)

	b := newTestBot()
	var countsMux sync.Mutex
	counts := make(map[string]int)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		countsMux.Lock()
		counts[channelID]++
		call := counts[channelID]
		countsMux.Unlock()

		for _, primary := range primaryChannels {
			if channelID == primary && call == 1 {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}

	b.launchTimerStartupRestore("guild-1", "overflow", 0)
	b.launchTimerStartupRestore("guild-1", "overflow", 0)

	releaseWorkers()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		countsMux.Lock()
		overflowRuns := counts["overflow"]
		countsMux.Unlock()
		if overflowRuns >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	countsMux.Lock()
	overflowRuns := counts["overflow"]
	countsMux.Unlock()
	if overflowRuns != 2 {
		t.Fatalf("expected exactly two overflow recovery runs after pending rerun, got %d", overflowRuns)
	}

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		_, exists := b.timerQueueRecoveries["guild-1:overflow"]
		b.timerQueueRecoveriesMux.Unlock()
		if !exists {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	_, exists := b.timerQueueRecoveries["guild-1:overflow"]
	b.timerQueueRecoveriesMux.Unlock()
	if exists {
		t.Fatal("expected overflow recovery state to clear after pending rerun finishes")
	}
}

func TestStopClearsOverflowTimerQueueRecoveryState(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseWorkers)

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		for _, primary := range primaryChannels {
			if channelID == primary {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}
	b.launchTimerStartupRestore("guild-1", "overflow", 0)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		_, exists := b.timerQueueRecoveries["guild-1:overflow"]
		b.timerQueueRecoveriesMux.Unlock()
		if exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	_, exists := b.timerQueueRecoveries["guild-1:overflow"]
	b.timerQueueRecoveriesMux.Unlock()
	if !exists {
		t.Fatal("expected overflow timer recovery state to be registered before stop")
	}

	b.Stop()
	releaseWorkers()

	b.timerQueueRecoveriesMux.Lock()
	remaining := len(b.timerQueueRecoveries)
	b.timerQueueRecoveriesMux.Unlock()
	if remaining != 0 {
		t.Fatalf("expected stop to clear timer queue recovery state, got %d entries", remaining)
	}
}

type observedCancelContext struct {
	done                      chan struct{}
	releaseFirstPostCancelErr chan struct{}
	postCancelErrCalls        chan int
	cancelOnce                sync.Once
	cancelled                 atomic.Bool
	errCalls                  atomic.Int32
}

func newObservedCancelContext() *observedCancelContext {
	return &observedCancelContext{
		done:                      make(chan struct{}),
		releaseFirstPostCancelErr: make(chan struct{}),
		postCancelErrCalls:        make(chan int, 8),
	}
}

func (c *observedCancelContext) Deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (c *observedCancelContext) Done() <-chan struct{} {
	return c.done
}

func (c *observedCancelContext) Err() error {
	if !c.cancelled.Load() {
		return nil
	}

	call := int(c.errCalls.Add(1))
	if call == 1 {
		c.postCancelErrCalls <- call
		<-c.releaseFirstPostCancelErr
		return context.Canceled
	}
	c.postCancelErrCalls <- call
	return context.Canceled
}

func (c *observedCancelContext) Value(any) any {
	return nil
}

func (c *observedCancelContext) cancel() {
	c.cancelOnce.Do(func() {
		c.cancelled.Store(true)
		close(c.done)
	})
}

func assertTimerQueueRecoveryLaunchWorkerExitsOnShutdown(t *testing.T, shutdown func(*Bot)) {
	t.Helper()

	b := newTestBot()
	observedCtx := newObservedCancelContext()
	b.lifecycleCtx = observedCtx
	b.lifecycleCancel = observedCtx.cancel
	b.timerQueueRecoveryLaunchQueue = make(chan timerQueueRecoveryLaunchRequest)

	const guildID = "guild-1"
	const channelID = "channel-1"
	const taskKey = guildID + ":" + channelID

	if !b.tryBeginTimerQueueRecovery(taskKey, guildID, channelID) {
		t.Fatal("expected initial timer queue recovery state to be created")
	}

	recoveryEntered := make(chan struct{})
	releaseRecovery := make(chan struct{})
	var recoveryEntryOnce sync.Once
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		recoveryEntryOnce.Do(func() {
			close(recoveryEntered)
		})
		<-releaseRecovery
		return nil, nil
	}

	workerDone := make(chan struct{})
	go func() {
		b.runTimerQueueRecoveryLaunchWorker()
		close(workerDone)
	}()

	request := timerQueueRecoveryLaunchRequest{taskKey: taskKey, guildID: guildID, channelID: channelID}
	requestSent := make(chan struct{})
	go func() {
		b.timerQueueRecoveryLaunchQueue <- request
		close(requestSent)
	}()

	select {
	case <-requestSent:
	case <-time.After(time.Second):
		t.Fatal("expected timer queue recovery launch worker to receive request")
	}

	select {
	case <-recoveryEntered:
	case <-time.After(time.Second):
		t.Fatal("expected timer queue recovery to start before shutdown")
	}

	b.tryBeginTimerQueueRecovery(taskKey, guildID, channelID)

	shutdown(b)
	b.tryBeginTimerQueueRecovery(taskKey, guildID, channelID)
	b.tryBeginTimerQueueRecovery(taskKey, guildID, channelID)

	close(releaseRecovery)

	select {
	case call := <-observedCtx.postCancelErrCalls:
		if call != 1 {
			t.Fatalf("expected first post-cancel timer queue recovery attempt, got call %d", call)
		}
	case <-time.After(time.Second):
		t.Fatal("expected cancelled timer queue recovery attempt after pending rerun")
	}

	b.tryBeginTimerQueueRecovery(taskKey, guildID, channelID)
	b.tryBeginTimerQueueRecovery(taskKey, guildID, channelID)
	close(observedCtx.releaseFirstPostCancelErr)

	select {
	case call := <-observedCtx.postCancelErrCalls:
		t.Fatalf("expected launch worker to stop after first post-cancel recovery attempt, got extra call %d", call)
	case <-time.After(50 * time.Millisecond):
	}

	select {
	case <-workerDone:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected timer queue recovery launch worker to exit promptly after shutdown")
	}
}

func TestRunTimerQueueRecoveryLaunchWorkerExitsAfterLifecycleCancelWhilePendingIsRearmed(t *testing.T) {
	assertTimerQueueRecoveryLaunchWorkerExitsOnShutdown(t, func(b *Bot) {
		b.lifecycleCancel()
	})
}

func TestRunTimerQueueRecoveryLaunchWorkerExitsAfterStopWhilePendingIsRearmed(t *testing.T) {
	assertTimerQueueRecoveryLaunchWorkerExitsOnShutdown(t, func(b *Bot) {
		b.Stop()
	})
}

func TestRunTimerQueueRecoveryRetiresTerminalBackfillFailure(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 4,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		retireCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected retire target: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 || expectedLastActivity != nil {
			return false, fmt.Errorf("unexpected retire args: mode=%s interval=%d lastActivity=%v", expectedMode, expectedInterval, expectedLastActivity)
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}
	b.startTimerCleanupWorkerFn = func(*discordChannel, int, time.Duration) error {
		t.Fatal("timer queue recovery must not revive discord timer sweep execution")
		return nil
	}

	b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 retirement attempt for terminal backfill failure, got %d", retireCalls)
	}
	if waitCalls != 0 {
		t.Fatalf("expected terminal backfill retirement success to stop without retry waits, got %d waits", waitCalls)
	}
}

func TestRunTimerQueueRecoveryRetiresDiscordIntervalWithAtomicQueueTeardown(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         models.TimerCleanupMaximumIntervalSeconds + 1,
			ConfigGeneration: 4,
		}, nil
	}
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		retireCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected retire target: %s/%s", guildID, channelID)
		}
		if expectedInterval != models.TimerCleanupMaximumIntervalSeconds+1 || expectedConfigGeneration != 4 {
			return false, fmt.Errorf("unexpected retire snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Fatal("discord interval retirement should stop before backfill fetch")
		return nil, nil
	}

	b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 atomic retirement attempt for discord interval recovery, got %d", retireCalls)
	}
	if waitCalls != 0 {
		t.Fatalf("expected discord interval retirement success to stop without retry waits, got %d waits", waitCalls)
	}
}

func TestRunTimerQueueRecoveryRetriesWhenTerminalBackfillRetirementFails(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0
	configCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configCalls++
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 4,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		retireCalls++
		return false, fmt.Errorf("db unavailable")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}

	outcome := b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 retirement attempt before retry wait, got %d", retireCalls)
	}
	if outcome != timerQueueRecoveryRetryAfterBackoff {
		t.Fatalf("expected retirement failure to request a retry after backoff, got outcome %d", outcome)
	}
	if waitCalls != 0 {
		t.Fatalf("expected the retry wait to happen outside the recovery slot, got %d in-slot waits", waitCalls)
	}
	if configCalls != 2 {
		t.Fatalf("expected config lookup plus retirement guard lookup before wait interruption, got %d", configCalls)
	}
}

func TestRunTimerQueueRecoveryStopsWhenTerminalBackfillRetirementNoOps(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0
	configCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configCalls++
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 4,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		retireCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected retire target: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 || expectedLastActivity != nil {
			return false, fmt.Errorf("unexpected retire args: mode=%s interval=%d lastActivity=%v", expectedMode, expectedInterval, expectedLastActivity)
		}
		return false, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}

	b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 retirement no-op attempt for terminal backfill failure, got %d", retireCalls)
	}
	if waitCalls != 0 {
		t.Fatalf("expected terminal backfill retirement no-op to stop without retry waits, got %d waits", waitCalls)
	}
	if configCalls != 2 {
		t.Fatalf("expected config lookup plus retirement guard lookup before no-op stop, got %d", configCalls)
	}
}

func TestRunTimerQueueRecoverySkipsWorkWhenContextCancelled(t *testing.T) {
	b := newTestBot()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("cancelled timer queue recovery should not read channel config")
		return nil, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Fatal("cancelled timer queue recovery should not fetch channel history")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("cancelled timer queue recovery should not enter retry waits")
		return false
	}

	b.runTimerQueueRecovery(ctx, "guild-1", "channel-1")
}

func TestRestoreTimerCleanupRuntimeIfMissingSkipsCancelledParentContext(t *testing.T) {
	b := newTestBot()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	started := b.restoreTimerCleanupRuntimeIfMissingTarget(ctx, cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "timer-room"}, 600, 0, defaultTimerGeneration)
	if started {
		t.Fatal("expected restore helper to reject cancelled parent context")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected cancelled parent context not to leave a timer runtime registered")
	}
}

func TestRunInactiveStartupRestoreRetriesConfigLookupErrors(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	waitObserved := make(chan time.Duration, 1)
	configCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configCalls++
		if configCalls == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitObserved <- delay:
		default:
		}
		return true
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.runInactiveStartupRestore(ctx, channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected config retry delay %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to back off after config lookup failure")
	}

	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		task := b.cleanupTasks[taskKey]
		b.cleanupTasksMux.RUnlock()
		if task != nil {
			if task.Mode != CleanupModeInactive {
				t.Fatalf("expected inactive task mode %q, got %q", CleanupModeInactive, task.Mode)
			}
			b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
			return
		}
		select {
		case <-deadline:
			t.Fatal("expected inactive runtime to restore after config lookup retry")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestRunInactiveStartupRestoreLeavesSuspendedInactiveSnapshotUnarmedWithoutMissedActivity(t *testing.T) {
	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive snapshot should not look up the channel")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("suspended inactive snapshot should not fall back to API lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("suspended inactive snapshot should not wait and retry")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), "guild-1", "channel-1", 300, nil, defaultTimerGeneration)

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected suspended inactive startup restore not to register a runtime")
	}
}

func TestRunInactiveStartupRestoreRetiresTerminalLookupFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lastActivity := normalizeTimestamp(time.Now())
			lookupCalls := 0
			removed := 0
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeInactive || expectedInterval != 300 {
					return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if !timestampsEqual(expectedLastActivity, &lastActivity) {
					return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
				}
				return true, nil
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal inactive lookup retirement should not back off and retry")
				return false
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("expected inactive startup restore to stop for terminal lookup error")
			}
			if lookupCalls != 1 {
				t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
			}
			if removed != 1 {
				t.Fatalf("expected terminal inactive lookup error to retire config once, got %d", removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal inactive lookup error not to install a runtime")
			}
		})
	}
}

func TestRunInactiveStartupRestoreSkipsTerminalRetirementWhenGenerationAdvancesBeforeRetire(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	const snapshotGeneration int64 = 5
	const advancedGeneration int64 = 6
	lookupCalls := 0
	configChecks := 0
	removeCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configChecks++
		generation := snapshotGeneration
		if configChecks >= 3 {
			generation = advancedGeneration
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			LastActivity:     &lastActivity,
			ConfigGeneration: generation,
		}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		removeCalls++
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("generation-aware inactive retirement miss should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, snapshotGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after generation advanced before terminal retirement")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if configChecks != 3 {
		t.Fatalf("expected generation-aware retirement to revalidate config before removal, got %d config checks", configChecks)
	}
	if removeCalls != 0 {
		t.Fatalf("expected advanced inactive generation not to be retired, got %d removal attempts", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected generation-advanced terminal retirement path not to install a runtime")
	}
}

func TestRunInactiveStartupRestoreRetriesWhenTerminalLookupRetirementFails(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	lookupCalls := 0
	removeCalls := 0
	waitObserved := make(chan time.Duration, 1)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		return false, fmt.Errorf("db unavailable")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitObserved <- delay:
		default:
		}
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case delay := <-waitObserved:
		if delay != timerRetryBaseDelay {
			t.Fatalf("expected retry delay %v, got %v", timerRetryBaseDelay, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup retirement failure to back off and retry")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after wait cancellation")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt before retry wait, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt before retry wait, got %d", removeCalls)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected terminal inactive retirement failure not to install a runtime")
	}
}

func TestRunInactiveStartupRestoreStopsOnInactiveTerminalRetirementMiss(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	taskKey := "guild-1:channel-1"
	removedCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			removedCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask
	lookupCalls := 0
	removeCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		return false, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive retirement miss should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop after retirement miss")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt for miss, got %d", removeCalls)
	}
	if removedCancelled != 1 {
		t.Fatalf("expected observed inactive task to be cancelled once, got %d", removedCancelled)
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected terminal inactive retirement miss to clear the observed stale runtime")
	}
}

func TestRunInactiveStartupRestoreDoesNotDiscardNewerInactiveOwnerAfterTerminalLookupFailure(t *testing.T) {
	b := newTestBot()
	lastActivity := normalizeTimestamp(time.Now())
	taskKey := "guild-1:channel-1"
	observedCancelled := 0
	newerCancelled := 0
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			observedCancelled++
		},
	}
	newerTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			newerCancelled++
		},
	}
	b.cleanupTasks[taskKey] = observedTask

	lookupCalls := 0
	removeCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		lookupCalls++
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		removeCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeInactive || expectedInterval != 300 {
			return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
		}
		if !timestampsEqual(expectedLastActivity, &lastActivity) {
			return false, fmt.Errorf("expected inactive retirement to match last activity %v, got %v", lastActivity, expectedLastActivity)
		}
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = newerTask
		b.cleanupTasksMux.Unlock()
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("terminal inactive retirement should not back off and retry")
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runInactiveStartupRestore(ctx, "guild-1", "channel-1", 300, &lastActivity, defaultTimerGeneration)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to stop for terminal lookup error")
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one lookup attempt for terminal error, got %d", lookupCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("expected one retirement attempt after terminal error, got %d", removeCalls)
	}
	if observedCancelled != 0 {
		t.Fatalf("expected observed task not to be cancelled after ownership changed, got %d cancellations", observedCancelled)
	}
	if newerCancelled != 0 {
		t.Fatalf("expected newer task not to be cancelled, got %d cancellations", newerCancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != newerTask {
		t.Fatalf("expected newer inactive owner to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestRestoreInactiveCleanupRuntimeIfMissingSkipsCancelledParentContext(t *testing.T) {
	b := newTestBot()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	lastActivity := normalizeTimestamp(time.Now())

	started := b.restoreInactiveCleanupRuntimeIfMissingTarget(ctx, cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1", Name: "inactive-room"}, 300, &lastActivity, defaultTimerGeneration)
	if started {
		t.Fatal("expected inactive restore helper to reject cancelled parent context")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected cancelled parent context not to leave an inactive runtime registered")
	}
}

func TestRestoreInactiveCleanupRuntimeIfMissingRejectsStaleGenerationAfterConfigAdvances(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	lastActivity := normalizeTimestamp(time.Date(2026, time.March, 13, 11, 0, 0, 0, time.UTC))
	const staleGeneration int64 = 5
	const advancedGeneration int64 = 6

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}, nil
	}

	started := b.restoreInactiveCleanupRuntimeIfMissingTarget(context.Background(), newCleanupChannelTarget(channel), 300, &lastActivity, staleGeneration)
	if started {
		t.Fatal("expected stale-generation inactive restore to stop when live config generation advanced")
	}

	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected stale-generation inactive restore not to install a runtime")
	}
}

func TestRestoreInactiveCleanupRuntimeIfMissingTreatsEqualGenerationDuplicateAsNoOp(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Date(2026, time.March, 13, 11, 0, 0, 0, time.UTC))
	const generation int64 = 7
	existingTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&lastActivity),
		generation: generation,
		cancel:     func() {},
	}
	b.cleanupTasks[taskKey] = existingTask
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: generation}, nil
	}

	started := b.restoreInactiveCleanupRuntimeIfMissingTarget(context.Background(), newCleanupChannelTarget(channel), 300, &lastActivity, generation)
	if started {
		t.Fatal("expected equal-generation duplicate inactive restore to be a no-op")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task != existingTask {
		t.Fatalf("expected equal-generation inactive runtime %p to remain registered, got %p", existingTask, task)
	}
	if got := inactiveCleanupTaskGeneration(task); got != generation {
		t.Fatalf("expected equal-generation inactive restore to preserve generation %d, got %d", generation, got)
	}
}

func TestRunInactiveStartupRestoreStopsWhenGenerationAdvancesAfterLookupBeforeInstall(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	const snapshotGeneration int64 = 1
	const advancedGeneration int64 = 2
	lastActivity := normalizeTimestamp(time.Now())
	liveConfig := &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}
	lookupCalls := 0
	hookCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(guildID, channelID string, lookedUpChannel *discordChannel) {
		hookCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected post-lookup hook target: %s/%s", guildID, channelID)
		}
		if lookedUpChannel != channel {
			t.Fatalf("expected post-lookup hook channel %p, got %p", channel, lookedUpChannel)
		}
		liveConfig = &models.Channel{GuildID: channel.GuildID, ChannelID: channel.ID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("generation advance after lookup should stop restore instead of retrying")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if lookupCalls != 1 {
		t.Fatalf("expected one cached channel lookup before generation advanced, got %d", lookupCalls)
	}
	if hookCalls != 1 {
		t.Fatalf("expected one post-lookup hook call before generation advanced, got %d", hookCalls)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("expected generation advance after lookup before install not to register an inactive runtime")
	}
}

func TestRunInactiveStartupRestoreRetriesWhenRuntimeOwnershipChangesDuringFinalInstall(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const snapshotGeneration int64 = 5
	lastActivity := normalizeTimestamp(time.Now())
	timerTask := &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	waitStarted := make(chan struct{}, 1)
	hookCalled := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(guildID, channelID string, lookedUpChannel *discordChannel) {
		hookCalled++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected post-lookup hook target: %s/%s", guildID, channelID)
		}
		if lookedUpChannel != channel {
			t.Fatalf("expected post-lookup hook channel %p, got %p", channel, lookedUpChannel)
		}
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = timerTask
		b.cleanupTasksMux.Unlock()
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if hookCalled != 1 {
		t.Fatalf("expected one post-lookup hook call before ownership changed, got %d", hookCalled)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected startup restore to retry after runtime ownership changed during final install")
	}
	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after retry handoff, got %p", task)
	}
}

func TestRunInactiveStartupRestoreStopsWhenEqualInactiveRuntimeWinsFinalInstallRace(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const snapshotGeneration int64 = 5
	lastActivity := normalizeTimestamp(time.Now())
	replacementTask := &CleanupTask{
		ChannelID:  channel.ID,
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&lastActivity),
		generation: snapshotGeneration,
		cancel:     func() {},
	}
	hookCalled := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(guildID, channelID string, lookedUpChannel *discordChannel) {
		hookCalled++
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = replacementTask
		b.cleanupTasksMux.Unlock()
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("equal inactive runtime winning the final install race should stop restore without retrying")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if hookCalled != 1 {
		t.Fatalf("expected one post-lookup hook call before equal runtime won, got %d", hookCalled)
	}
	if task := b.cleanupTasks[taskKey]; task != replacementTask {
		t.Fatalf("expected equal inactive runtime to remain registered, got %p", task)
	}
}

func TestRunInactiveStartupRestoreStopsWhenSnapshotChangesAfterFinalInstallMiss(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	const snapshotGeneration int64 = 5
	const advancedGeneration int64 = 6
	lastActivity := normalizeTimestamp(time.Now())
	timerTask := &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	var configLookups int32

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		switch atomic.AddInt32(&configLookups, 1) {
		case 4:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: advancedGeneration}, nil
		default:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity, ConfigGeneration: snapshotGeneration}, nil
		}
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterInactiveStartupLookupFn = func(string, string, *discordChannel) {
		b.cleanupTasksMux.Lock()
		b.cleanupTasks[taskKey] = timerTask
		b.cleanupTasksMux.Unlock()
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("snapshot change after final install miss should stop restore without retrying")
		return false
	}

	b.runInactiveStartupRestore(context.Background(), channel.GuildID, channel.ID, 300, &lastActivity, snapshotGeneration)

	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after snapshot changed, got %p", task)
	}
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannel(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	lastActivity := normalizeTimestamp(time.Now())
	waitStarted := make(chan struct{}, 3)
	waitCompleted := make(chan struct{}, 1)
	var configLookups int32
	releaseWait := make(chan struct{})

	b := newTestBot()
	b.cleanupTasks[taskKey] = &CleanupTask{ChannelID: channel.ID, Interval: 600, Mode: CleanupModeTimer}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		atomic.AddInt32(&configLookups, 1)
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &lastActivity}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		<-releaseWait
		select {
		case waitCompleted <- struct{}{}:
		default:
		}
		return false
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("occupied startup restore should not look up the channel before retrying")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("occupied startup restore should not fall back to API lookup before retrying")
		return nil, nil
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore to enter retry wait")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case <-waitStarted:
		t.Fatal("expected duplicate inactive startup restore launch to be coalesced")
	case <-time.After(100 * time.Millisecond):
	}

	if got := atomic.LoadInt32(&configLookups); got != 1 {
		t.Fatalf("expected one config lookup for coalesced launch, got %d", got)
	}

	close(releaseWait)
	select {
	case <-waitCompleted:
	case <-time.After(time.Second):
		t.Fatal("expected wait to complete after release")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.inactiveStartupRestoresMux.Lock()
		_, exists := b.inactiveStartupRestores[taskKey]
		b.inactiveStartupRestoresMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore bookkeeping to clear after the first attempt fully completes")
	}

	releaseWait = make(chan struct{})
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &lastActivity, defaultTimerGeneration)

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive startup restore to launch again after prior attempt finished")
	}

	if got := atomic.LoadInt32(&configLookups); got != 2 {
		t.Fatalf("expected second launch after completion to perform another config lookup, got %d", got)
	}

	close(releaseWait)
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannelPromotesNewerSnapshot(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	firstSnapshot := normalizeTimestamp(time.Now())
	secondSnapshot := normalizeTimestamp(firstSnapshot.Add(time.Minute))
	restoreCalls := make(chan struct {
		interval     int
		lastActivity *time.Time
	}, 3)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		restoreCalls <- struct {
			interval     int
			lastActivity *time.Time
		}{interval: interval, lastActivity: snapshotLastActivity}
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &firstSnapshot, defaultTimerGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &firstSnapshot, defaultTimerGeneration)
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &secondSnapshot, defaultTimerGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil {
		t.Fatal("expected active inactive startup restore state while first launch is still running")
	}
	if !state.active.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &firstSnapshot, defaultTimerGeneration)) {
		t.Fatalf("expected active snapshot %v, got %+v", firstSnapshot, state.active)
	}
	if state.pending == nil {
		t.Fatal("expected newer snapshot to be queued while older launch is in flight")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &secondSnapshot, defaultTimerGeneration)) {
		t.Fatalf("expected pending snapshot %v, got %+v", secondSnapshot, *state.pending)
	}

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunch := <-restoreCalls
	secondLaunch := <-restoreCalls
	if !timestampsEqual(firstLaunch.lastActivity, &firstSnapshot) {
		t.Fatalf("expected first launch snapshot %v, got %v", firstSnapshot, firstLaunch.lastActivity)
	}
	if !timestampsEqual(secondLaunch.lastActivity, &secondSnapshot) {
		t.Fatalf("expected queued relaunch snapshot %v, got %v", secondSnapshot, secondLaunch.lastActivity)
	}
	select {
	case extraLaunch := <-restoreCalls:
		t.Fatalf("expected only active launch plus one promoted relaunch, got extra launch %+v", extraLaunch)
	default:
	}

	if got := atomic.LoadInt32(&launchCalls); got != 2 {
		t.Fatalf("expected newer snapshot promotion to relaunch once after completion, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after promoted relaunch finishes")
	}
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannelPromotesNewerSnapshotGeneration(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	const firstGeneration int64 = 1
	const secondGeneration int64 = 2
	launchGenerations := make(chan int64, 3)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		b.inactiveStartupRestoresMux.Lock()
		state := b.inactiveStartupRestores[taskKey]
		activeGeneration := int64(0)
		if state != nil {
			activeGeneration = state.active.generation
		}
		b.inactiveStartupRestoresMux.Unlock()
		launchGenerations <- activeGeneration
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, secondGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil {
		t.Fatal("expected active inactive startup restore state while first launch is still running")
	}
	if !state.active.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, firstGeneration)) {
		t.Fatalf("expected active snapshot generation %d, got %+v", firstGeneration, state.active)
	}
	if state.pending == nil {
		t.Fatal("expected newer generation snapshot to be queued while older launch is in flight")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, secondGeneration)) {
		t.Fatalf("expected pending snapshot generation %d, got %+v", secondGeneration, *state.pending)
	}

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunchGeneration := <-launchGenerations
	secondLaunchGeneration := <-launchGenerations
	if firstLaunchGeneration != firstGeneration {
		t.Fatalf("expected first launch generation %d, got %d", firstGeneration, firstLaunchGeneration)
	}
	if secondLaunchGeneration != secondGeneration {
		t.Fatalf("expected promoted relaunch generation %d, got %d", secondGeneration, secondLaunchGeneration)
	}
	select {
	case extraLaunchGeneration := <-launchGenerations:
		t.Fatalf("expected only active launch plus one promoted relaunch, got extra generation %d", extraLaunchGeneration)
	default:
	}

	if got := atomic.LoadInt32(&launchCalls); got != 2 {
		t.Fatalf("expected newer generation promotion to relaunch once after completion, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after promoted relaunch finishes")
	}
}

func TestLaunchInactiveStartupRestoreSkipsPendingGenerationAfterFresherGenerationAlreadyRan(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	const firstGeneration int64 = 1
	const pendingGeneration int64 = 2
	const fresherGeneration int64 = 3
	launchGenerations := make(chan int64, 2)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		b.inactiveStartupRestoresMux.Lock()
		state := b.inactiveStartupRestores[taskKey]
		activeGeneration := int64(0)
		if state != nil {
			activeGeneration = state.active.generation
		}
		b.inactiveStartupRestoresMux.Unlock()
		launchGenerations <- activeGeneration
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, pendingGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil || state.pending == nil {
		t.Fatal("expected pending generation snapshot while first launch is still running")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, pendingGeneration)) {
		t.Fatalf("expected pending snapshot generation %d, got %+v", pendingGeneration, *state.pending)
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks[taskKey] = newInactiveCleanupTask(channel.ID, 300, &snapshot, fresherGeneration, func() {})
	b.cleanupTasksMux.Unlock()

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunchGeneration := <-launchGenerations
	if firstLaunchGeneration != firstGeneration {
		t.Fatalf("expected first launch generation %d, got %d", firstGeneration, firstLaunchGeneration)
	}
	select {
	case extraLaunchGeneration := <-launchGenerations:
		t.Fatalf("expected fresher inactive runtime to suppress pending relaunch, got generation %d", extraLaunchGeneration)
	case <-time.After(100 * time.Millisecond):
	}

	if got := atomic.LoadInt32(&launchCalls); got != 1 {
		t.Fatalf("expected fresher inactive runtime to prevent stale pending relaunch, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after skipping stale pending relaunch")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if got := inactiveCleanupTaskGeneration(task); got != fresherGeneration {
		t.Fatalf("expected fresher inactive runtime generation %d, got %d", fresherGeneration, got)
	}
	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestLaunchInactiveStartupRestorePromotedPendingSnapshotReplacesStaleInactiveRuntime(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "inactive-room"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	const firstGeneration int64 = 1
	const secondGeneration int64 = 2
	firstInstalled := make(chan struct{}, 1)
	secondInstalled := make(chan struct{}, 1)
	releaseFirstInstall := make(chan struct{})
	var releaseOnce sync.Once
	var configMu sync.Mutex
	var installCalls int32
	liveConfig := &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeInactive,
		Interval:         300,
		LastActivity:     &snapshot,
		ConfigGeneration: firstGeneration,
	}

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configMu.Lock()
		defer configMu.Unlock()
		if guildID != channel.GuildID || channelID != channel.ID {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		configCopy := *liveConfig
		return &configCopy, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != channel.ID {
			return nil, fmt.Errorf("unexpected channel lookup: %s", channelID)
		}
		return channel, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cached channel lookup succeeds")
		return nil, nil
	}
	b.afterConditionalCleanupTaskSetFn = func(installedTaskKey string, task *CleanupTask) {
		if installedTaskKey != taskKey {
			t.Errorf("unexpected installed task key: %s", installedTaskKey)
			return
		}
		switch atomic.AddInt32(&installCalls, 1) {
		case 1:
			if got := inactiveCleanupTaskGeneration(task); got != firstGeneration {
				t.Errorf("expected first installed runtime generation %d, got %d", firstGeneration, got)
			}
			select {
			case firstInstalled <- struct{}{}:
			default:
			}
			<-releaseFirstInstall
		case 2:
			if got := inactiveCleanupTaskGeneration(task); got != secondGeneration {
				t.Errorf("expected replacement runtime generation %d, got %d", secondGeneration, got)
			}
			select {
			case secondInstalled <- struct{}{}:
			default:
			}
		}
	}
	defer releaseOnce.Do(func() { close(releaseFirstInstall) })

	go b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, firstGeneration)

	select {
	case <-firstInstalled:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore to install the initial runtime")
	}

	configMu.Lock()
	liveConfig = &models.Channel{
		GuildID:          channel.GuildID,
		ChannelID:        channel.ID,
		Enabled:          true,
		Option:           CleanupModeInactive,
		Interval:         300,
		LastActivity:     &snapshot,
		ConfigGeneration: secondGeneration,
	}
	configMu.Unlock()

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, secondGeneration)
	releaseOnce.Do(func() { close(releaseFirstInstall) })

	select {
	case <-secondInstalled:
	case <-time.After(time.Second):
		t.Fatal("expected promoted pending startup restore to replace the stale inactive runtime")
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks[taskKey]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive runtime to remain registered")
	}
	if got := inactiveCleanupTaskGeneration(task); got != secondGeneration {
		t.Fatalf("expected replacement inactive runtime generation %d, got %d", secondGeneration, got)
	}

	b.cancelCleanupTaskRuntime(channel.GuildID, channel.ID)
}

func TestLaunchInactiveStartupRestoreCoalescesPendingPerChannelPromotesIntervalOnlySnapshotChange(t *testing.T) {
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1"}
	taskKey := fmt.Sprintf("%s:%s", channel.GuildID, channel.ID)
	snapshot := normalizeTimestamp(time.Now())
	restoreCalls := make(chan struct {
		interval     int
		lastActivity *time.Time
	}, 3)
	launchStarted := make(chan struct{}, 1)
	releaseLaunch := make(chan struct{})
	launchDone := make(chan struct{})
	var launchCalls int32

	b := newTestBot()
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, interval int, snapshotLastActivity *time.Time) {
		restoreCalls <- struct {
			interval     int
			lastActivity *time.Time
		}{interval: interval, lastActivity: snapshotLastActivity}
		if atomic.AddInt32(&launchCalls, 1) != 1 {
			return
		}
		select {
		case launchStarted <- struct{}{}:
		default:
		}
		<-releaseLaunch
	}

	go func() {
		b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, defaultTimerGeneration)
		close(launchDone)
	}()

	select {
	case <-launchStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first inactive startup restore launch to start")
	}

	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 300, &snapshot, defaultTimerGeneration)
	b.launchInactiveStartupRestoreWithGeneration(channel.GuildID, channel.ID, 600, &snapshot, defaultTimerGeneration)

	b.inactiveStartupRestoresMux.Lock()
	state := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if state == nil {
		t.Fatal("expected active inactive startup restore state while first launch is still running")
	}
	if !state.active.equal(newInactiveStartupRestoreSnapshotWithGeneration(300, &snapshot, defaultTimerGeneration)) {
		t.Fatalf("expected active snapshot interval 300 at %v, got %+v", snapshot, state.active)
	}
	if state.pending == nil {
		t.Fatal("expected interval-only snapshot change to be queued while first launch is in flight")
	}
	if !state.pending.equal(newInactiveStartupRestoreSnapshotWithGeneration(600, &snapshot, defaultTimerGeneration)) {
		t.Fatalf("expected pending interval-only snapshot %+v, got %+v", newInactiveStartupRestoreSnapshotWithGeneration(600, &snapshot, defaultTimerGeneration), *state.pending)
	}

	close(releaseLaunch)
	select {
	case <-launchDone:
	case <-time.After(time.Second):
		t.Fatal("expected blocked inactive startup restore sequence to finish")
	}

	firstLaunch := <-restoreCalls
	secondLaunch := <-restoreCalls
	if firstLaunch.interval != 300 {
		t.Fatalf("expected first launch interval 300, got %d", firstLaunch.interval)
	}
	if secondLaunch.interval != 600 {
		t.Fatalf("expected queued interval-only relaunch interval 600, got %d", secondLaunch.interval)
	}
	if !timestampsEqual(firstLaunch.lastActivity, &snapshot) {
		t.Fatalf("expected first launch snapshot %v, got %v", snapshot, firstLaunch.lastActivity)
	}
	if !timestampsEqual(secondLaunch.lastActivity, &snapshot) {
		t.Fatalf("expected interval-only relaunch snapshot %v, got %v", snapshot, secondLaunch.lastActivity)
	}
	select {
	case extraLaunch := <-restoreCalls:
		t.Fatalf("expected only active launch plus one interval-only relaunch, got extra launch %+v", extraLaunch)
	default:
	}

	if got := atomic.LoadInt32(&launchCalls); got != 2 {
		t.Fatalf("expected interval-only snapshot promotion to relaunch once after completion, got %d launch calls", got)
	}

	b.inactiveStartupRestoresMux.Lock()
	_, exists := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if exists {
		t.Fatal("expected inactive startup restore state to clear after interval-only relaunch finishes")
	}
}

func inactiveRearmDecision(interval int) *models.InactiveRearmDecision {
	return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: interval, ConfigGeneration: defaultTimerGeneration}
}

type liveTTSAccessState struct {
	session           *discordSession
	guildID           string
	externalBotUserID string
	chatRoleID        string
	trackedGrants     map[string]*models.TTSRoleGrant
}

func newLiveTTSAccessState(t *testing.T, guildID, externalBotUserID, chatRoleID string, members []*discordMember, voiceStates []*discordVoiceState, trackedGrants []*models.TTSRoleGrant) *liveTTSAccessState {
	t.Helper()

	state := &liveTTSAccessState{
		session:           newTTSReconcileSession(t, guildID, members, voiceStates),
		guildID:           guildID,
		externalBotUserID: externalBotUserID,
		chatRoleID:        chatRoleID,
		trackedGrants:     make(map[string]*models.TTSRoleGrant, len(trackedGrants)),
	}
	for _, grant := range trackedGrants {
		if grant == nil {
			continue
		}
		grantCopy := *grant
		state.trackedGrants[strings.TrimSpace(grant.UserID)] = &grantCopy
	}

	return state
}

func (s *liveTTSAccessState) bind(t *testing.T, b *Bot) {
	t.Helper()

	b.listTTSRoleGrantsFn = func(guildID string) ([]*models.TTSRoleGrant, error) {
		if guildID != s.guildID {
			t.Fatalf("unexpected tracked-grant lookup guild %s", guildID)
		}
		grants := make([]*models.TTSRoleGrant, 0, len(s.trackedGrants))
		for _, grant := range s.trackedGrants {
			grantCopy := *grant
			grants = append(grants, &grantCopy)
		}
		return grants, nil
	}
	b.upsertTTSRoleGrantFn = func(grant *models.TTSRoleGrant) error {
		if grant == nil {
			return fmt.Errorf("tracked grant is nil")
		}
		grantCopy := *grant
		s.trackedGrants[strings.TrimSpace(grant.UserID)] = &grantCopy
		return nil
	}
	b.deleteTTSRoleGrantFn = func(guildID, userID, roleID string) error {
		if guildID != s.guildID {
			t.Fatalf("unexpected tracked-grant delete guild %s", guildID)
		}
		delete(s.trackedGrants, strings.TrimSpace(userID))
		return nil
	}
	b.addMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != s.guildID || strings.TrimSpace(roleID) != s.chatRoleID {
			t.Fatalf("unexpected addMemberRole args: %s/%s/%s", guildID, userID, roleID)
		}
		return setSessionMemberRole(s.session, guildID, userID, roleID, true)
	}
	b.removeMemberRoleFn = func(guildID, userID, roleID string) error {
		if guildID != s.guildID || strings.TrimSpace(roleID) != s.chatRoleID {
			t.Fatalf("unexpected removeMemberRole args: %s/%s/%s", guildID, userID, roleID)
		}
		return setSessionMemberRole(s.session, guildID, userID, roleID, false)
	}
}

func (s *liveTTSAccessState) setVoiceStates(t *testing.T, voiceStates ...*discordVoiceState) {
	t.Helper()
	setSessionGuildVoiceStates(t, s.session, s.guildID, voiceStates...)
}

func (s *liveTTSAccessState) assertTrackedUsers(t *testing.T, expectedUserIDs ...string) {
	t.Helper()

	actualUserIDs := make([]string, 0, len(s.trackedGrants))
	for userID := range s.trackedGrants {
		actualUserIDs = append(actualUserIDs, userID)
	}
	slices.Sort(actualUserIDs)

	expected := append([]string(nil), expectedUserIDs...)
	slices.Sort(expected)
	if !slices.Equal(actualUserIDs, expected) {
		t.Fatalf("expected tracked users %v, got %v", expected, actualUserIDs)
	}
	if slices.Contains(actualUserIDs, s.externalBotUserID) {
		t.Fatalf("external bot %s must never be tracked, got %v", s.externalBotUserID, actualUserIDs)
	}
}

func (s *liveTTSAccessState) assertUsersWithChatRole(t *testing.T, roleID string, expectedUserIDs ...string) {
	t.Helper()

	roleID = strings.TrimSpace(roleID)
	actualUserIDs := make([]string, 0, len(expectedUserIDs)+1)
	for _, member := range sessionGuildMembers(t, s.session, s.guildID) {
		if member == nil || member.User == nil || strings.TrimSpace(member.User.ID) == "" || member.User.Bot {
			continue
		}
		if memberHasRole(member, roleID) {
			actualUserIDs = append(actualUserIDs, strings.TrimSpace(member.User.ID))
		}
	}
	slices.Sort(actualUserIDs)

	expected := append([]string(nil), expectedUserIDs...)
	slices.Sort(expected)
	if !slices.Equal(actualUserIDs, expected) {
		t.Fatalf("expected users with role %s to be %v, got %v", roleID, expected, actualUserIDs)
	}
}

func setSessionGuildVoiceStates(t *testing.T, session *discordSession, guildID string, voiceStates ...*discordVoiceState) {
	t.Helper()

	guild, err := session.State.Guild(guildID)
	if err != nil {
		t.Fatalf("failed to load guild %s from session state: %v", guildID, err)
	}
	cloned := make([]*discordVoiceState, 0, len(voiceStates))
	for _, voiceState := range voiceStates {
		if voiceState == nil {
			continue
		}
		voiceStateCopy := *voiceState
		cloned = append(cloned, &voiceStateCopy)
	}
	updatedGuild := *guild
	updatedGuild.VoiceStates = cloned
	if err := session.State.GuildAdd(&updatedGuild); err != nil {
		t.Fatalf("failed to update guild %s voice states in session state: %v", guildID, err)
	}
}

func setSessionMemberRole(session *discordSession, guildID, userID, roleID string, present bool) error {
	member, err := session.State.Member(guildID, userID)
	if err != nil {
		member = &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}
		if err := session.State.MemberAdd(member); err != nil {
			return err
		}
	}
	roleID = strings.TrimSpace(roleID)
	roles := make([]string, 0, len(member.Roles)+1)
	seen := false
	for _, memberRoleID := range member.Roles {
		trimmedRoleID := strings.TrimSpace(memberRoleID)
		if trimmedRoleID == roleID {
			seen = true
			if !present {
				continue
			}
		}
		roles = append(roles, memberRoleID)
	}
	if present && !seen {
		roles = append(roles, roleID)
	}
	member.Roles = roles
	return nil
}

func sessionGuildMembers(t *testing.T, session *discordSession, guildID string) []*discordMember {
	t.Helper()

	guild, err := session.State.Guild(guildID)
	if err != nil {
		t.Fatalf("failed to load guild %s from session state: %v", guildID, err)
	}
	return guild.Members
}

func newTTSReconcileSession(t *testing.T, guildID string, members []*discordMember, voiceStates []*discordVoiceState) *discordSession {
	t.Helper()

	session := &discordSession{State: newDiscordState()}
	if err := session.State.GuildAdd(&discordGuild{ID: guildID, VoiceStates: voiceStates}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}
	for _, member := range members {
		if member == nil {
			continue
		}
		if member.GuildID == "" {
			member.GuildID = guildID
		}
		if err := session.State.MemberAdd(member); err != nil {
			t.Fatalf("failed to seed member state for %s: %v", member.User.ID, err)
		}
	}

	return session
}

func newTestBot() *Bot {
	ctx, cancel := context.WithCancel(context.Background())
	journalReceipts := []*models.TTSRoleGrantReceipt{}
	var journalMux sync.Mutex
	return &Bot{
		cleanupTasks:                  make(map[string]*CleanupTask),
		cleanupTaskStops:              make(map[string]int),
		guildTTSAccessReconciles:      make(map[string]*guildTTSAccessReconcileState),
		messageCreateRecoveries:       make(map[string]*messageCreateRecoveryState),
		musicPanelRefreshes:           make(map[string]*musicPanelRefreshState),
		musicPanelEphemerals:          make(map[musicPanelEphemeralKey]*musicPanelEphemeralRecord),
		musicPlaybackFailureNotifiers: make(map[musicPlaybackFailureNotifierKey][]musicPlaybackFailureNotifier),
		timerQueueRecoveries:          make(map[string]*timerQueueRecoveryState),
		ttsChannelConfigCache:         newTTSChannelConfigCache(),
		ttsReadinessCache:             newTTSReadinessCache(),
		ttsUserVoiceCache:             newTTSUserVoiceCache(),
		timerQueueRecoveryLaunchQueue: make(chan timerQueueRecoveryLaunchRequest, timerQueueRecoveryMaxQueuedLaunches),
		timerQueueRecoveryDispatchSig: make(chan struct{}, 1),
		lifecycleCtx:                  ctx,
		lifecycleCancel:               cancel,
		fetchChannelMessagesPageFn: func(string, string) ([]*discordMessage, error) {
			return nil, nil
		},
		insertMissingMessageExpiryFn: func(*models.MessageExpiry) (bool, error) {
			return false, nil
		},
		ensureMessageExpiryIfTimerConfigMatchesFn: func(*models.MessageExpiry, int, int64) (bool, error) {
			return false, nil
		},
		invalidateMessageExpiriesForChannelFn: func(string, string) (int64, error) {
			return 0, nil
		},
		recomputePendingMessageExpiriesForChannelFn: func(string, string, time.Duration, int64) (int64, error) {
			return 0, nil
		},
		requeueMessageExpiriesForChannelFn: func(string, string, time.Duration, int64) (int64, error) {
			return 0, nil
		},
		listTTSRoleGrantJournalReceiptsFn: func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
			journalMux.Lock()
			defer journalMux.Unlock()
			filtered := make([]*models.TTSRoleGrantReceipt, 0)
			for _, receipt := range journalReceipts {
				if receipt != nil && receipt.GuildID == guildID {
					copied := *receipt
					filtered = append(filtered, &copied)
				}
			}
			return filtered, nil
		},
		listAllTTSRoleGrantJournalGuildIDsFn: func() ([]string, error) {
			journalMux.Lock()
			defer journalMux.Unlock()
			seen := make(map[string]struct{})
			guildIDs := make([]string, 0)
			for _, receipt := range journalReceipts {
				if receipt == nil {
					continue
				}
				if _, exists := seen[receipt.GuildID]; exists {
					continue
				}
				seen[receipt.GuildID] = struct{}{}
				guildIDs = append(guildIDs, receipt.GuildID)
			}
			return guildIDs, nil
		},
		upsertTTSRoleGrantJournalReceiptFn: func(receipt *models.TTSRoleGrantReceipt) error {
			journalMux.Lock()
			defer journalMux.Unlock()
			copied := *receipt
			for idx, existing := range journalReceipts {
				if existing != nil && existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
					journalReceipts[idx] = &copied
					return nil
				}
			}
			journalReceipts = append(journalReceipts, &copied)
			return nil
		},
		deleteTTSRoleGrantJournalReceiptFn: func(guildID, userID, roleID string) error {
			journalMux.Lock()
			defer journalMux.Unlock()
			filtered := make([]*models.TTSRoleGrantReceipt, 0, len(journalReceipts))
			for _, receipt := range journalReceipts {
				if receipt != nil && receipt.GuildID == guildID && receipt.UserID == userID && receipt.RoleID == roleID {
					continue
				}
				filtered = append(filtered, receipt)
			}
			journalReceipts = filtered
			return nil
		},
		authorizeClaimedMessageExpiriesForDeleteFn: func(ctx context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
			return claimed, nil
		},
	}
}

func TestNewMessageCreateHandleCapturesCore(t *testing.T) {
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user"}
	message := &discordMessageCreate{Message: &discordMessage{
		ID:        "message-1",
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Author:    &discordUser{ID: "user-1", Bot: true},
	}}

	handle := newMessageCreateHandleWithIdentity(message, session.State.User.ID)
	if handle.source != message {
		t.Fatal("expected message handle to preserve source message")
	}
	if handle.guildID != "guild-1" || handle.channelID != "channel-1" || handle.messageID != "message-1" {
		t.Fatalf("unexpected core ids in handle: %+v", handle)
	}
	if handle.authorID != "user-1" || !handle.authorIsBot {
		t.Fatalf("unexpected author fields in handle: %+v", handle)
	}
	if handle.selfUserID != "bot-user" {
		t.Fatalf("expected self user id to be captured from session state, got %q", handle.selfUserID)
	}
}

func TestNewLiveVoiceStateHandleCapturesTransition(t *testing.T) {
	voiceState := &discordVoiceStateUpdate{
		VoiceState: &discordVoiceState{
			GuildID:   "guild-1",
			UserID:    "user-1",
			ChannelID: "channel-2",
			Member:    &discordMember{User: &discordUser{ID: "user-1"}},
		},
		BeforeUpdate: &discordVoiceState{
			GuildID:   "guild-1",
			UserID:    "user-1",
			ChannelID: "channel-1",
		},
	}

	handle := newLiveVoiceStateHandle(voiceState)
	if handle.source != voiceState {
		t.Fatal("expected handle to preserve source voice state")
	}
	if handle.guildID != "guild-1" || handle.userID != "user-1" {
		t.Fatalf("unexpected guild/user ids: %+v", handle)
	}
	if handle.previousChannelID != "channel-1" || handle.currentChannelID != "channel-2" {
		t.Fatalf("unexpected channel transition: %+v", handle)
	}
	if !handle.membershipChanged {
		t.Fatal("expected membershipChanged=true for channel move")
	}
	if handle.member == nil || handle.member.User == nil || handle.member.User.ID != "user-1" {
		t.Fatalf("expected member snapshot to be preserved, got %+v", handle.member)
	}
}

func bindTestDiscordSession(b *Bot, session *discordSession) {
	if b == nil {
		return
	}
	if session == nil {
		b.runtime = nil
		b.stateCache = nil
		return
	}
	b.runtime = newDiscordRuntime(session)
	b.stateCache = newDiscordStateCache(session)
}

func newTestSessionWithUser(userID, username string, bot bool) *discordSession {
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: userID, Username: username, Bot: bot}
	return session
}

func TestRespondToInteractionHandleUsesHandleHook(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{ID: "interaction-1"}}, "")

	b.interactionRespondHandleFn = func(got commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		if got.inner == nil || got.inner.ID != "interaction-1" {
			t.Fatalf("expected handle inner interaction to be preserved, got %+v", got)
		}
		if responseType != commandInteractionResponseDeferredMessage {
			t.Fatalf("unexpected interaction response type: %v", responseType)
		}
		if !spec.Ephemeral {
			t.Fatalf("expected deferred interaction response to preserve ephemeral spec, got %+v", spec)
		}
		return nil
	}

	if err := b.respondToInteractionHandle(handle, commandMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage); err != nil {
		t.Fatalf("respondToInteractionHandle returned error: %v", err)
	}
}

func TestCreateFollowupMessageHandleUsesHandleHook(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{GuildID: "guild-1", ChannelID: "channel-1"}}, "")
	messageID := snowflakeID(time.Date(2026, time.March, 16, 11, 0, 0, 0, time.UTC))

	b.createFollowupMessageHandleFn = func(got commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		if got.inner == nil || got.channelID != "channel-1" {
			t.Fatalf("expected followup handle to preserve interaction metadata, got %+v", got)
		}
		if !wait {
			t.Fatal("expected wait=true")
		}
		if !spec.Ephemeral {
			t.Fatalf("expected ephemeral followup spec, got %+v", spec)
		}
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("ephemeral followups should skip config lookup")
		return nil, nil
	}

	message, err := b.createFollowupMessageHandle(handle, true, commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("createFollowupMessageHandle returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
}
