package main

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"poolbot/internal/config"
)

type hookedDatabase struct {
	migrate func() error
	closed  chan struct{}
}

func newHookedDatabase() *hookedDatabase {
	return &hookedDatabase{closed: make(chan struct{})}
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
	supervised chan struct{}
	superOnce  sync.Once
}

func newHookedBot() *hookedBot {
	return &hookedBot{fatal: make(chan error, 1), supervised: make(chan struct{})}
}

func (b *hookedBot) Start() error {
	if b.start != nil {
		return b.start()
	}
	return nil
}

func (b *hookedBot) Stop() {
	if b.stop != nil {
		b.stop()
	}
}

func (b *hookedBot) FatalErrors() <-chan error {
	b.superOnce.Do(func() { close(b.supervised) })
	return b.fatal
}

type supervisedRun struct {
	signalCh  chan os.Signal
	exitCodes chan int
	botBuilt  chan struct{}
	result    chan error
}

func startSupervisedRun(db *hookedDatabase, bot *hookedBot, startupTimeout, shutdownTimeout time.Duration) *supervisedRun {
	run := &supervisedRun{
		signalCh:  make(chan os.Signal, 2),
		exitCodes: make(chan int, 1),
		botBuilt:  make(chan struct{}),
		result:    make(chan error, 1),
	}
	deps := runtimeDeps{
		loadConfig:  func() (*config.Config, error) { return testConfig(), nil },
		initLogger:  func(string) {},
		closeLogger: func() error { return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerError: func(string, ...interface{}) {},
		newDatabase: func(string) (databaseRunner, error) { return db, nil },
		newBot: func(*config.Config, databaseRunner) (botRunner, error) {
			close(run.botBuilt)
			return bot, nil
		},
		startupTimeout:  startupTimeout,
		shutdownTimeout: shutdownTimeout,
		forceExit:       func(code int) { run.exitCodes <- code },
	}
	go func() { run.result <- runApp(deps, run.signalCh) }()
	return run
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

func TestRunAppForcesExitWhenShutdownHangs(t *testing.T) {
	tests := []struct {
		name               string
		fatalShutdown      bool
		shutdownTimeout    time.Duration
		signalDuringStop   bool
		wantExitCode       int
		wantRunAppFatalErr bool
	}{
		{
			name:            "signal shutdown outlives the watchdog timeout",
			shutdownTimeout: time.Millisecond,
			wantExitCode:    exitCodeShutdownTimedOut,
		},
		{
			name:             "second signal during signal shutdown",
			signalDuringStop: true,
			wantExitCode:     exitCodeInterruptedShutdown,
		},
		{
			name:               "signal during fatal shutdown",
			fatalShutdown:      true,
			signalDuringStop:   true,
			wantExitCode:       exitCodeInterruptedShutdown,
			wantRunAppFatalErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stopEntered := make(chan struct{})
			releaseStop := make(chan struct{})
			bot := newHookedBot()
			bot.stop = func() {
				close(stopEntered)
				<-releaseStop
			}
			db := newHookedDatabase()
			run := startSupervisedRun(db, bot, 0, tt.shutdownTimeout)

			awaitWithin(t, bot.supervised, "the bot to be running")
			if tt.fatalShutdown {
				bot.fatal <- errors.New("gateway READY storm detected")
			} else {
				run.signalCh <- os.Interrupt
			}
			awaitWithin(t, stopEntered, "Stop to be entered")
			if tt.signalDuringStop {
				run.signalCh <- os.Interrupt
			}

			if got := awaitWithin(t, run.exitCodes, "the forced exit"); got != tt.wantExitCode {
				t.Fatalf("forced exit code = %d, want %d", got, tt.wantExitCode)
			}
			if isClosed(db.closed) {
				t.Fatal("database closed while Stop was still blocked")
			}

			close(releaseStop)
			err := awaitWithin(t, run.result, "runApp to return")
			if (err != nil) != tt.wantRunAppFatalErr {
				t.Fatalf("runApp error = %v, want fatal error %t", err, tt.wantRunAppFatalErr)
			}
		})
	}
}

func TestRunAppReturnsWhenSignalledDuringBlockedStart(t *testing.T) {
	startEntered := make(chan struct{})
	releaseStart := make(chan struct{})
	t.Cleanup(func() { close(releaseStart) })
	stopped := make(chan struct{})
	bot := newHookedBot()
	bot.start = func() error {
		close(startEntered)
		<-releaseStart
		return nil
	}
	bot.stop = func() { close(stopped) }
	db := newHookedDatabase()
	run := startSupervisedRun(db, bot, 0, 0)

	awaitWithin(t, startEntered, "Start to be entered")
	run.signalCh <- os.Interrupt

	if err := awaitWithin(t, run.result, "runApp to return"); err != nil {
		t.Fatalf("runApp error = %v, want nil for a signal-initiated shutdown", err)
	}
	if !isClosed(db.closed) {
		t.Fatal("expected the database to be closed")
	}
	if isClosed(stopped) {
		t.Fatal("Stop must not run for a bot that never finished starting")
	}
	select {
	case code := <-run.exitCodes:
		t.Fatalf("unexpected forced exit with code %d", code)
	default:
	}
}

func TestRunAppForcesExitWhenSignalledDuringBlockedMigration(t *testing.T) {
	migrateEntered := make(chan struct{})
	releaseMigrate := make(chan struct{})
	db := newHookedDatabase()
	db.migrate = func() error {
		close(migrateEntered)
		<-releaseMigrate
		return nil
	}
	run := startSupervisedRun(db, newHookedBot(), 0, time.Millisecond)

	awaitWithin(t, migrateEntered, "Migrate to be entered")
	run.signalCh <- os.Interrupt

	if got := awaitWithin(t, run.exitCodes, "the forced exit"); got != exitCodeShutdownTimedOut {
		t.Fatalf("forced exit code = %d, want %d", got, exitCodeShutdownTimedOut)
	}

	close(releaseMigrate)
	if err := awaitWithin(t, run.result, "runApp to return"); err != nil {
		t.Fatalf("runApp error = %v, want nil for a signal-initiated shutdown", err)
	}
	if isClosed(run.botBuilt) {
		t.Fatal("startup must not continue past the migration once shutdown was requested")
	}
	if !isClosed(db.closed) {
		t.Fatal("expected the database to be closed")
	}
}

func TestRunAppFailsWhenStartOutlivesStartupTimeout(t *testing.T) {
	releaseStart := make(chan struct{})
	t.Cleanup(func() { close(releaseStart) })
	stopped := make(chan struct{})
	bot := newHookedBot()
	bot.start = func() error {
		<-releaseStart
		return nil
	}
	bot.stop = func() { close(stopped) }
	db := newHookedDatabase()
	run := startSupervisedRun(db, bot, time.Millisecond, 0)

	err := awaitWithin(t, run.result, "runApp to return")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("runApp error = %v, want context.DeadlineExceeded", err)
	}
	if !isClosed(db.closed) {
		t.Fatal("expected the database to be closed")
	}
	if isClosed(stopped) {
		t.Fatal("Stop must not run for a bot that never finished starting")
	}
}
