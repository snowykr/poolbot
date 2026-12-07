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
	closed  chan struct{}
}

func (d *hookedDatabase) Migrate() error {
	if d.migrate != nil {
		return d.migrate()
	}
	return nil
}

func (d *hookedDatabase) Close() error {
	close(d.closed)
	return nil
}

type hookedBot struct {
	start      func() error
	stop       func()
	fatal      chan error
	stopped    chan struct{}
	supervised chan struct{}
	superOnce  sync.Once
}

func (b *hookedBot) Start() error {
	if b.start != nil {
		return b.start()
	}
	return nil
}

func (b *hookedBot) Stop() {
	close(b.stopped)
	if b.stop != nil {
		b.stop()
	}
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

func TestRunAppReleasesWhatStartupAcquiredWhenAStepFails(t *testing.T) {
	errStep := errors.New("startup step failed")
	tests := []struct {
		name             string
		fail             func(*appHarness)
		wantLoggerInit   bool
		wantDBClosed     bool
		wantBotRequested bool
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
			fail:             func(h *appHarness) { h.bot.start = func() error { return errStep } },
			wantLoggerInit:   true,
			wantDBClosed:     true,
			wantBotRequested: true,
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
			if isClosed(h.bot.stopped) {
				t.Fatal("Stop ran for a bot that never started")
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

func TestRunAppReturnsWhenSignalledDuringBlockedStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHarness()
		h.shutdownTimeout = shutdownTimeout
		startEntered := make(chan struct{})
		releaseStart := make(chan struct{})
		defer close(releaseStart)
		h.bot.start = func() error {
			close(startEntered)
			<-releaseStart
			return nil
		}
		result := h.start()
		<-startEntered

		signalledAt := time.Now()
		h.signals <- os.Interrupt

		if err := <-result; err != nil {
			t.Fatalf("runApp error = %v, want nil for a signal-initiated shutdown", err)
		}
		if elapsed := time.Since(signalledAt); elapsed != 0 {
			t.Fatalf("runApp returned %v after the signal, want immediately", elapsed)
		}
		if !isClosed(h.db.closed) {
			t.Fatal("expected the database to be closed")
		}
		if isClosed(h.bot.stopped) {
			t.Fatal("Stop ran for a bot that never finished starting")
		}
		select {
		case code := <-h.exitCodes:
			t.Fatalf("unexpected forced exit with code %d", code)
		default:
		}
	})
}

func TestRunAppFailsWhenStartOutlivesStartupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAppHarness()
		h.startupTimeout = startupTimeout
		releaseStart := make(chan struct{})
		defer close(releaseStart)
		h.bot.start = func() error {
			<-releaseStart
			return nil
		}
		startedAt := time.Now()

		err := <-h.start()

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("runApp error = %v, want context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(startedAt); elapsed != startupTimeout {
			t.Fatalf("runApp gave up after %v, want %v", elapsed, startupTimeout)
		}
		if !isClosed(h.db.closed) {
			t.Fatal("expected the database to be closed")
		}
		if isClosed(h.bot.stopped) {
			t.Fatal("Stop ran for a bot that never finished starting")
		}
	})
}
