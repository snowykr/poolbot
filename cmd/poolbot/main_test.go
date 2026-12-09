package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/config"
)

type hookedDatabase struct {
	migrate func() error
	onClose func()
	closed  chan struct{}
}

func (d *hookedDatabase) Migrate() error {
	if d.migrate != nil {
		return d.migrate()
	}
	return nil
}

func (d *hookedDatabase) Close() error {
	if d.onClose != nil {
		d.onClose()
	}
	close(d.closed)
	return nil
}

type hookedBot struct {
	start      func(context.Context) error
	stop       func()
	stopErr    error
	fatal      chan error
	stopped    chan struct{}
	supervised chan struct{}
	superOnce  sync.Once
}

func (b *hookedBot) Start(ctx context.Context) error {
	if b.start != nil {
		return b.start(ctx)
	}
	return nil
}

func (b *hookedBot) Stop() {
	close(b.stopped)
	if b.stop != nil {
		b.stop()
	}
}

func (b *hookedBot) ShutdownError() error {
	return b.stopErr
}

func (b *hookedBot) FatalErrors() <-chan error {
	b.superOnce.Do(func() { close(b.supervised) })
	return b.fatal
}

type appHarness struct {
	cfg             *config.Config
	configErr       error
	databaseErr     error
	botErr          error
	startupTimeout  time.Duration
	shutdownTimeout time.Duration
	db              *hookedDatabase
	bot             *hookedBot
	botBuilt        chan struct{}
	signals         chan os.Signal
	exitCodes       chan int
	events          []string
}

func newAppHarness() *appHarness {
	return &appHarness{
		cfg:       &config.Config{LogLevel: "debug"},
		db:        &hookedDatabase{closed: make(chan struct{})},
		bot:       &hookedBot{fatal: make(chan error, 1), stopped: make(chan struct{}), supervised: make(chan struct{})},
		botBuilt:  make(chan struct{}),
		signals:   make(chan os.Signal, 2),
		exitCodes: make(chan int, 1),
	}
}

func (h *appHarness) deps() runtimeDeps {
	return runtimeDeps{
		loadConfig: func() (*config.Config, error) {
			if h.configErr != nil {
				return nil, h.configErr
			}
			return h.cfg, nil
		},
		initLogger:  func(level string) { h.events = append(h.events, "logger init "+level) },
		closeLogger: func() error { h.events = append(h.events, "logger closed"); return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerWarn: func(format string, args ...interface{}) {
			h.events = append(h.events, "warn "+fmt.Sprintf(format, args...))
		},
		loggerError: func(string, ...interface{}) {},
		newDatabase: func(string) (databaseRunner, error) {
			if h.databaseErr != nil {
				return nil, h.databaseErr
			}
			return h.db, nil
		},
		newBot: func(*config.Config, databaseRunner) (botRunner, error) {
			close(h.botBuilt)
			if h.botErr != nil {
				return nil, h.botErr
			}
			return h.bot, nil
		},
		startupTimeout:  h.startupTimeout,
		shutdownTimeout: h.shutdownTimeout,
		forceExit:       func(code int) { h.exitCodes <- code },
	}
}

func (h *appHarness) start() <-chan error {
	deps := h.deps()
	result := make(chan error, 1)
	go func() { result <- runApp(deps, h.signals) }()
	return result
}

func (h *appHarness) loggerClosed() bool {
	return len(h.events) > 0 && h.events[len(h.events)-1] == "logger closed"
}

func awaitWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestRunAppReportsIncompleteBotShutdown(t *testing.T) {
	h := newAppHarness()
	h.bot.stop = func() { h.bot.stopErr = context.DeadlineExceeded }
	result := h.start()
	awaitWithin(t, h.bot.supervised, "running bot")
	h.signals <- os.Interrupt
	if err := awaitWithin(t, result, "shutdown result"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("runApp exit error = %v, want failed durable shutdown", err)
	}
	if !isClosed(h.db.closed) || !h.loggerClosed() {
		t.Fatal("database and logger must still close after a failed durable shutdown")
	}
}

func TestRunAppReleasesWhatStartupAcquiredWhenAStepFails(t *testing.T) {
	errStep := errors.New("startup step failed")
	tests := []struct {
		name             string
		fail             func(*appHarness)
		wantLoggerInit   bool
		wantDBClosed     bool
		wantBotRequested bool
		wantBotStopped   bool
	}{
		{
			name: "config",
			fail: func(h *appHarness) { h.configErr = errStep },
		},
		{
			name:           "database",
			fail:           func(h *appHarness) { h.databaseErr = errStep },
			wantLoggerInit: true,
		},
		{
			name:           "migration",
			fail:           func(h *appHarness) { h.db.migrate = func() error { return errStep } },
			wantLoggerInit: true,
			wantDBClosed:   true,
		},
		{
			name:             "bot creation",
			fail:             func(h *appHarness) { h.botErr = errStep },
			wantLoggerInit:   true,
			wantDBClosed:     true,
			wantBotRequested: true,
		},
		{
			name:             "bot start",
			fail:             func(h *appHarness) { h.bot.start = func(context.Context) error { return errStep } },
			wantLoggerInit:   true,
			wantDBClosed:     true,
			wantBotRequested: true,
			wantBotStopped:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newAppHarness()
			tt.fail(h)

			err := runApp(h.deps(), h.signals)

			if !errors.Is(err, errStep) {
				t.Fatalf("runApp error = %v, want the %s failure", err, tt.name)
			}
			loggerInit := len(h.events) > 0 && h.events[0] == "logger init debug"
			if loggerInit != tt.wantLoggerInit || h.loggerClosed() != tt.wantLoggerInit {
				t.Fatalf("logger events = %q, want init and close %t", h.events, tt.wantLoggerInit)
			}
			if got := isClosed(h.db.closed); got != tt.wantDBClosed {
				t.Fatalf("database closed = %t, want %t", got, tt.wantDBClosed)
			}
			if got := isClosed(h.botBuilt); got != tt.wantBotRequested {
				t.Fatalf("bot creation requested = %t, want %t", got, tt.wantBotRequested)
			}
			if got := isClosed(h.bot.stopped); got != tt.wantBotStopped {
				t.Fatalf("bot stopped = %t, want %t", got, tt.wantBotStopped)
			}
		})
	}
}

func TestRunAppLogsConfigLoadWarningsAfterLoggerInit(t *testing.T) {
	h := newAppHarness()
	h.cfg.LoadWarnings = []string{"first warning", "second warning"}
	h.databaseErr = errors.New("db unavailable")

	if err := runApp(h.deps(), h.signals); err == nil {
		t.Fatal("expected the database error to end the run")
	}

	want := []string{"logger init debug", "warn first warning", "warn second warning", "logger closed"}
	if !reflect.DeepEqual(h.events, want) {
		t.Fatalf("events = %q, want %q", h.events, want)
	}
}

func TestRunAppStopsTheRunningBotWhenItEnds(t *testing.T) {
	errFatal := errors.New("gateway READY storm detected")
	tests := []struct {
		name    string
		end     func(*appHarness)
		wantErr error
	}{
		{name: "shutdown signal", end: func(h *appHarness) { h.signals <- os.Interrupt }},
		{name: "fatal bot error", end: func(h *appHarness) { h.bot.fatal <- errFatal }, wantErr: errFatal},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newAppHarness()
			result := h.start()
			awaitWithin(t, h.bot.supervised, "the bot to be running")

			tt.end(h)

			err := awaitWithin(t, result, "runApp to return")
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("runApp error = %v, want %v", err, tt.wantErr)
			}
			if !isClosed(h.bot.stopped) || !isClosed(h.db.closed) || !h.loggerClosed() {
				t.Fatalf("stopped=%t dbClosed=%t events=%q, want bot stopped, database and logger closed", isClosed(h.bot.stopped), isClosed(h.db.closed), h.events)
			}
			select {
			case code := <-h.exitCodes:
				t.Fatalf("unexpected forced exit with code %d", code)
			default:
			}
		})
	}
}

func TestRunAppForcesExitWhenShutdownHangs(t *testing.T) {
	tests := []struct {
		name             string
		fatalShutdown    bool
		signalDuringStop bool
		wantExitCode     int
		wantExitAfter    time.Duration
		wantRunAppErr    bool
	}{
		{
			name:          "signal shutdown outlives the watchdog",
			wantExitCode:  exitCodeShutdownTimedOut,
			wantExitAfter: shutdownTimeout,
		},
		{
			name:          "fatal shutdown outlives the watchdog",
			fatalShutdown: true,
			wantExitCode:  exitCodeShutdownTimedOut,
			wantExitAfter: shutdownTimeout,
			wantRunAppErr: true,
		},
		{
			name:             "second signal during signal shutdown",
			signalDuringStop: true,
			wantExitCode:     exitCodeInterruptedShutdown,
		},
		{
			name:             "signal during fatal shutdown",
			fatalShutdown:    true,
			signalDuringStop: true,
			wantExitCode:     exitCodeInterruptedShutdown,
			wantRunAppErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newAppHarness()
				h.shutdownTimeout = shutdownTimeout
				stopEntered := make(chan struct{})
				releaseStop := make(chan struct{})
				h.bot.stop = func() {
					close(stopEntered)
					<-releaseStop
				}
				result := h.start()
				<-h.bot.supervised

				shutdownBegan := time.Now()
				if tt.fatalShutdown {
					h.bot.fatal <- errors.New("gateway READY storm detected")
				} else {
					h.signals <- os.Interrupt
				}
				<-stopEntered
				if tt.signalDuringStop {
					h.signals <- os.Interrupt
				}

				if got := <-h.exitCodes; got != tt.wantExitCode {
					t.Fatalf("forced exit code = %d, want %d", got, tt.wantExitCode)
				}
				if elapsed := time.Since(shutdownBegan); elapsed != tt.wantExitAfter {
					t.Fatalf("forced exit after %v, want %v", elapsed, tt.wantExitAfter)
				}
				if isClosed(h.db.closed) {
					t.Fatal("database closed while Stop was still blocked")
				}

				close(releaseStop)
				if err := <-result; (err != nil) != tt.wantRunAppErr {
					t.Fatalf("runApp error = %v, want error %t", err, tt.wantRunAppErr)
				}
			})
		})
	}
}

func TestShutdownSupervisorTreatsSignalRacingFatalShutdownAsInterrupt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for attempt := range 32 {
			signals := make(chan os.Signal, 1)
			signals <- os.Interrupt
			exitCodes := make(chan int, 1)
			requested, markRequested := context.WithCancel(context.Background())
			supervisor := &shutdownSupervisor{
				signalCh:      signals,
				timeout:       shutdownTimeout,
				forceExit:     func(code int) { exitCodes <- code },
				requested:     requested,
				markRequested: markRequested,
				fatalShutdown: make(chan struct{}),
				released:      make(chan struct{}),
			}
			supervisor.beginFatalShutdown()

			supervisor.run()

			if got := <-exitCodes; got != exitCodeInterruptedShutdown {
				t.Fatalf("attempt %d: forced exit code = %d, want %d", attempt, got, exitCodeInterruptedShutdown)
			}
			markRequested()
		}
	})
}

func TestRunAppForcesExitWhenSignalledDuringBlockedMigration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHarness()
		h.shutdownTimeout = shutdownTimeout
		migrateEntered := make(chan struct{})
		releaseMigrate := make(chan struct{})
		h.db.migrate = func() error {
			close(migrateEntered)
			<-releaseMigrate
			return nil
		}
		result := h.start()
		<-migrateEntered

		signalledAt := time.Now()
		h.signals <- os.Interrupt

		if got := <-h.exitCodes; got != exitCodeShutdownTimedOut {
			t.Fatalf("forced exit code = %d, want %d", got, exitCodeShutdownTimedOut)
		}
		if elapsed := time.Since(signalledAt); elapsed != shutdownTimeout {
			t.Fatalf("forced exit after %v, want %v", elapsed, shutdownTimeout)
		}
		close(releaseMigrate)
		if err := <-result; err != nil {
			t.Fatalf("runApp error = %v, want nil for a signal-initiated shutdown", err)
		}
		if isClosed(h.botBuilt) {
			t.Fatal("startup continued past the migration after shutdown was requested")
		}
		if !isClosed(h.db.closed) {
			t.Fatal("expected the database to be closed")
		}
	})
}

func TestRunAppJoinsInterruptedStartBeforeStoppingAndClosingDatabase(t *testing.T) {
	for _, signal := range []bool{true, false} {
		t.Run(fmt.Sprintf("signal=%t", signal), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newAppHarness()
				h.shutdownTimeout = shutdownTimeout
				h.startupTimeout = startupTimeout
				entered, canceled, joined := make(chan struct{}), make(chan error, 1), make(chan struct{})
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				h.bot.start = func(ctx context.Context) error {
					defer close(joined)
					close(entered)
					<-ctx.Done()
					canceled <- ctx.Err()
					<-release
					return nil
				}
				h.bot.stop = func() {
					if !isClosed(joined) || isClosed(h.db.closed) {
						t.Error("Stop must run after startup joins and before the database closes")
					}
				}
				startedAt := time.Now()
				result := h.start()
				<-entered
				wantCancel := context.DeadlineExceeded
				if signal {
					h.signals <- os.Interrupt
					wantCancel = context.Canceled
				}
				if got := <-canceled; !errors.Is(got, wantCancel) {
					t.Fatalf("startup context error = %v, want %v", got, wantCancel)
				}
				synctest.Wait()
				if isClosed(h.bot.stopped) || isClosed(h.db.closed) {
					t.Fatal("startup still running when resources were closed")
				}
				if !signal {
					if code := <-h.exitCodes; code != exitCodeShutdownTimedOut || time.Since(startedAt) != startupTimeout+shutdownTimeout {
						t.Fatalf("startup deadline watchdog: code=%d elapsed=%v", code, time.Since(startedAt))
					}
				}
				unblock()
				err := <-result
				if signal && err != nil || !signal && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("runApp error = %v (signal=%t)", err, signal)
				}
				if !isClosed(h.bot.stopped) || !isClosed(h.db.closed) {
					t.Fatal("startup joined without closing bot and database")
				}
			})
		})
	}
}

func TestRunAppWatchesPartialTeardownWithoutSignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHarness()
		h.shutdownTimeout = shutdownTimeout
		failure := errors.New("music gateway open failed")
		h.bot.start = func(context.Context) error { return failure }
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		h.bot.stop = func() { <-release }
		startedAt := time.Now()
		done := h.start()
		if code := <-h.exitCodes; code != exitCodeShutdownTimedOut || time.Since(startedAt) != shutdownTimeout {
			t.Fatalf("partial teardown forced exit = %d after %v", code, time.Since(startedAt))
		}
		if !isClosed(h.bot.stopped) || isClosed(h.db.closed) {
			t.Fatal("watchdog must cover partial Stop before database close")
		}
		unblock()
		if err := <-done; !errors.Is(err, failure) || !isClosed(h.db.closed) {
			t.Fatalf("partial teardown result = %v, database closed=%t", err, isClosed(h.db.closed))
		}
	})
}

func TestRunAppWatchesDatabaseCloseAfterMigrationFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHarness()
		h.shutdownTimeout = shutdownTimeout
		failure := errors.New("migration failed")
		h.db.migrate = func() error { return failure }
		entered, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		h.db.onClose = func() { close(entered); <-release }
		start := time.Now()
		done := h.start()
		<-entered
		if code := <-h.exitCodes; code != exitCodeShutdownTimedOut || time.Since(start) != shutdownTimeout {
			t.Fatalf("migration failure forced exit = %d after %v", code, time.Since(start))
		}
		unblock()
		if err := <-done; !errors.Is(err, failure) || !isClosed(h.db.closed) {
			t.Fatalf("migration failure result = %v, database closed=%t", err, isClosed(h.db.closed))
		}
	})
}

func TestRunAppSupervisesBlockedConfigInitAndLoggerClose(t *testing.T) {
	for _, phase := range []string{"config", "logger init", "logger close"} {
		for _, secondSignal := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/second signal=%t", phase, secondSignal), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newAppHarness()
					h.shutdownTimeout = shutdownTimeout
					deps := h.deps()
					entered, release := make(chan struct{}), make(chan struct{})
					unblock := sync.OnceFunc(func() { close(release) })
					defer unblock()
					block := func() { close(entered); <-release }
					switch phase {
					case "config":
						deps.loadConfig = func() (*config.Config, error) { block(); return h.cfg, nil }
					case "logger init":
						deps.initLogger = func(string) { block() }
					case "logger close":
						deps.closeLogger = func() error { block(); return nil }
					}
					done := make(chan error, 1)
					go func() { done <- runApp(deps, h.signals) }()
					if phase == "logger close" {
						<-h.bot.supervised
					} else {
						<-entered
					}
					start := time.Now()
					h.signals <- os.Interrupt
					synctest.Wait()
					if !isClosed(entered) {
						t.Fatal("shutdown did not reach the blocked phase")
					}
					want, elapsed := exitCodeShutdownTimedOut, shutdownTimeout
					if secondSignal {
						h.signals <- os.Interrupt
						want, elapsed = exitCodeInterruptedShutdown, 0
					}
					if code := <-h.exitCodes; code != want || time.Since(start) != elapsed {
						t.Fatalf("forced exit = %d after %v, want %d after %v", code, time.Since(start), want, elapsed)
					}
					unblock()
					if err := <-done; err != nil {
						t.Fatalf("runApp: %v", err)
					}
				})
			})
		}
	}
}
