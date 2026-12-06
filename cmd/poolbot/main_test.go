package main

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"poolbot/internal/config"
)

type fakeDatabase struct {
	migrateCalls int
	closeCalls   int
	migrateErr   error
	closeErr     error
}

func (f *fakeDatabase) Migrate() error {
	f.migrateCalls++
	return f.migrateErr
}

func (f *fakeDatabase) Close() error {
	f.closeCalls++
	return f.closeErr
}

type fakeBot struct {
	startCalls int
	stopCalls  int
	startErr   error
	fatalCh    chan error
	stopHook   func()
}

func (f *fakeBot) Start() error {
	f.startCalls++
	return f.startErr
}

func (f *fakeBot) Stop() {
	f.stopCalls++
	if f.stopHook != nil {
		f.stopHook()
	}
}

func (f *fakeBot) FatalErrors() <-chan error {
	return f.fatalCh
}

func testConfig() *config.Config {
	return &config.Config{
		DiscordToken:     "token",
		DatabaseHost:     "localhost",
		DatabasePort:     "5432",
		DatabaseUser:     "poolbot",
		DatabasePassword: "secret",
		DatabaseName:     "poolbot",
		DatabaseSSLMode:  "disable",
		LogLevel:         "info",
		Timezone:         "Asia/Seoul",
	}
}

func TestRunAppReturnsConfigErrorBeforeLoggerInit(t *testing.T) {
	initCalls := 0
	deps := runtimeDeps{
		loadConfig: func() (*config.Config, error) {
			return nil, fmt.Errorf("missing token")
		},
		initLogger: func(string) { initCalls++ },
	}

	err := runApp(deps, make(chan os.Signal))
	if err == nil {
		t.Fatal("expected config error")
	}
	if !strings.Contains(err.Error(), "failed to load config") {
		t.Fatalf("unexpected config error: %v", err)
	}
	if initCalls != 0 {
		t.Fatalf("expected logger init not to run, got %d calls", initCalls)
	}
}

func TestRunAppClosesLoggerWhenDatabaseInitFails(t *testing.T) {
	closeCalls := 0
	var errorLogs []string
	deps := runtimeDeps{
		loadConfig:  func() (*config.Config, error) { return testConfig(), nil },
		initLogger:  func(string) {},
		closeLogger: func() error { closeCalls++; return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerError: func(format string, args ...interface{}) { errorLogs = append(errorLogs, fmt.Sprintf(format, args...)) },
		newDatabase: func(string) (databaseRunner, error) {
			return nil, fmt.Errorf("db unavailable")
		},
	}

	err := runApp(deps, make(chan os.Signal))
	if err == nil {
		t.Fatal("expected database init error")
	}
	if !strings.Contains(err.Error(), "failed to initialize database") {
		t.Fatalf("unexpected database init error: %v", err)
	}
	if closeCalls != 1 {
		t.Fatalf("expected logger close to run once, got %d", closeCalls)
	}
	if len(errorLogs) != 1 || errorLogs[0] != "Failed to initialize database: db unavailable" {
		t.Fatalf("unexpected database init error logs: %v", errorLogs)
	}
}

func TestRunAppClosesDatabaseWhenMigrationFails(t *testing.T) {
	db := &fakeDatabase{migrateErr: fmt.Errorf("bad migration")}
	closeLoggerCalls := 0
	newBotCalls := 0
	var errorLogs []string
	deps := runtimeDeps{
		loadConfig:  func() (*config.Config, error) { return testConfig(), nil },
		initLogger:  func(string) {},
		closeLogger: func() error { closeLoggerCalls++; return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerError: func(format string, args ...interface{}) { errorLogs = append(errorLogs, fmt.Sprintf(format, args...)) },
		newDatabase: func(string) (databaseRunner, error) { return db, nil },
		newBot: func(*config.Config, databaseRunner) (botRunner, error) {
			newBotCalls++
			return nil, nil
		},
	}

	err := runApp(deps, make(chan os.Signal))
	if err == nil {
		t.Fatal("expected migration error")
	}
	if !strings.Contains(err.Error(), "failed to run migrations") {
		t.Fatalf("unexpected migration error: %v", err)
	}
	if db.migrateCalls != 1 {
		t.Fatalf("expected 1 migration call, got %d", db.migrateCalls)
	}
	if db.closeCalls != 1 {
		t.Fatalf("expected database close to run once, got %d", db.closeCalls)
	}
	if closeLoggerCalls != 1 {
		t.Fatalf("expected logger close to run once, got %d", closeLoggerCalls)
	}
	if newBotCalls != 0 {
		t.Fatalf("expected bot creation to be skipped, got %d calls", newBotCalls)
	}
	if len(errorLogs) != 1 || errorLogs[0] != "Failed to run migrations: bad migration" {
		t.Fatalf("unexpected migration error logs: %v", errorLogs)
	}
}

func TestRunAppReturnsBotCreationErrorAndLogsIt(t *testing.T) {
	db := &fakeDatabase{}
	closeLoggerCalls := 0
	var errorLogs []string
	deps := runtimeDeps{
		loadConfig:  func() (*config.Config, error) { return testConfig(), nil },
		initLogger:  func(string) {},
		closeLogger: func() error { closeLoggerCalls++; return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerError: func(format string, args ...interface{}) { errorLogs = append(errorLogs, fmt.Sprintf(format, args...)) },
		newDatabase: func(string) (databaseRunner, error) { return db, nil },
		newBot: func(*config.Config, databaseRunner) (botRunner, error) {
			return nil, fmt.Errorf("bad bot config")
		},
	}

	err := runApp(deps, make(chan os.Signal))
	if err == nil {
		t.Fatal("expected bot creation error")
	}
	if !strings.Contains(err.Error(), "failed to create bot") {
		t.Fatalf("unexpected bot creation error: %v", err)
	}
	if db.closeCalls != 1 {
		t.Fatalf("expected database close to run once, got %d", db.closeCalls)
	}
	if closeLoggerCalls != 1 {
		t.Fatalf("expected logger close to run once, got %d", closeLoggerCalls)
	}
	if len(errorLogs) != 1 || errorLogs[0] != "Failed to create bot: bad bot config" {
		t.Fatalf("unexpected bot creation error logs: %v", errorLogs)
	}
}

func TestRunAppReturnsStartErrorWithoutStoppingBot(t *testing.T) {
	db := &fakeDatabase{}
	bot := &fakeBot{startErr: fmt.Errorf("gateway offline")}
	var errorLogs []string
	deps := runtimeDeps{
		loadConfig:  func() (*config.Config, error) { return testConfig(), nil },
		initLogger:  func(string) {},
		closeLogger: func() error { return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerError: func(format string, args ...interface{}) { errorLogs = append(errorLogs, fmt.Sprintf(format, args...)) },
		newDatabase: func(string) (databaseRunner, error) { return db, nil },
		newBot: func(*config.Config, databaseRunner) (botRunner, error) {
			return bot, nil
		},
	}

	err := runApp(deps, make(chan os.Signal))
	if err == nil {
		t.Fatal("expected bot start error")
	}
	if !strings.Contains(err.Error(), "failed to start bot") {
		t.Fatalf("unexpected bot start error: %v", err)
	}
	if bot.startCalls != 1 {
		t.Fatalf("expected 1 bot start call, got %d", bot.startCalls)
	}
	if bot.stopCalls != 0 {
		t.Fatalf("expected bot stop not to run after failed start, got %d", bot.stopCalls)
	}
	if db.closeCalls != 1 {
		t.Fatalf("expected database close to run once, got %d", db.closeCalls)
	}
	if len(errorLogs) != 1 || errorLogs[0] != "Failed to start bot: gateway offline" {
		t.Fatalf("unexpected start error logs: %v", errorLogs)
	}
}

func TestRunAppStartsAndStopsOnSignal(t *testing.T) {
	db := &fakeDatabase{}
	bot := &fakeBot{}
	closeLoggerCalls := 0
	var infoLogs []string
	signalCh := make(chan os.Signal, 1)
	deps := runtimeDeps{
		loadConfig:  func() (*config.Config, error) { return testConfig(), nil },
		initLogger:  func(string) {},
		closeLogger: func() error { closeLoggerCalls++; return nil },
		loggerInfo: func(format string, args ...interface{}) {
			infoLogs = append(infoLogs, fmt.Sprintf(format, args...))
			if strings.HasPrefix(format, "Bot is now running") {
				signalCh <- os.Interrupt
			}
		},
		loggerError: func(string, ...interface{}) {},
		newDatabase: func(string) (databaseRunner, error) { return db, nil },
		newBot: func(*config.Config, databaseRunner) (botRunner, error) {
			return bot, nil
		},
	}

	err := runApp(deps, signalCh)
	if err != nil {
		t.Fatalf("runApp returned error: %v", err)
	}
	if db.migrateCalls != 1 {
		t.Fatalf("expected 1 migration call, got %d", db.migrateCalls)
	}
	if db.closeCalls != 1 {
		t.Fatalf("expected database close to run once, got %d", db.closeCalls)
	}
	if bot.startCalls != 1 || bot.stopCalls != 1 {
		t.Fatalf("expected bot start/stop to run once, got start=%d stop=%d", bot.startCalls, bot.stopCalls)
	}
	if closeLoggerCalls != 1 {
		t.Fatalf("expected logger close to run once, got %d", closeLoggerCalls)
	}
	if len(infoLogs) != 3 {
		t.Fatalf("expected 3 info logs, got %d (%v)", len(infoLogs), infoLogs)
	}
}

func TestRunAppFatalPathArmsForcedExitWatchdog(t *testing.T) {
	db := &fakeDatabase{}
	exitCh := make(chan struct{})
	bot := &fakeBot{fatalCh: make(chan error, 1), stopHook: func() {
		select {
		case <-exitCh:
		case <-time.After(time.Second):
			t.Error("expected forced exit watchdog to fire")
		}
	}}
	bot.fatalCh <- fmt.Errorf("gateway READY storm detected")
	deps := runtimeDeps{
		loadConfig:      func() (*config.Config, error) { return testConfig(), nil },
		initLogger:      func(string) {},
		closeLogger:     func() error { return nil },
		loggerInfo:      func(string, ...interface{}) {},
		loggerError:     func(string, ...interface{}) {},
		newDatabase:     func(string) (databaseRunner, error) { return db, nil },
		newBot:          func(*config.Config, databaseRunner) (botRunner, error) { return bot, nil },
		shutdownTimeout: time.Millisecond,
		forceExit:       func(int) { close(exitCh) },
	}

	err := runApp(deps, make(chan os.Signal))
	if err == nil || !strings.Contains(err.Error(), "gateway READY storm detected") {
		t.Fatalf("runApp error = %v, want gateway READY storm", err)
	}
}

func TestRunAppReturnsFatalBotError(t *testing.T) {
	db := &fakeDatabase{}
	bot := &fakeBot{fatalCh: make(chan error, 1)}
	bot.fatalCh <- fmt.Errorf("gateway READY storm detected")
	closeLoggerCalls := 0
	deps := runtimeDeps{
		loadConfig:  func() (*config.Config, error) { return testConfig(), nil },
		initLogger:  func(string) {},
		closeLogger: func() error { closeLoggerCalls++; return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerError: func(string, ...interface{}) {},
		newDatabase: func(string) (databaseRunner, error) { return db, nil },
		newBot: func(*config.Config, databaseRunner) (botRunner, error) {
			return bot, nil
		},
	}

	err := runApp(deps, make(chan os.Signal))
	if err == nil || !strings.Contains(err.Error(), "gateway READY storm detected") {
		t.Fatalf("runApp error = %v, want gateway READY storm", err)
	}
	if bot.stopCalls != 1 {
		t.Fatalf("expected bot stop to run once, got %d", bot.stopCalls)
	}
	if db.closeCalls != 1 {
		t.Fatalf("expected database close to run once, got %d", db.closeCalls)
	}
	if closeLoggerCalls != 1 {
		t.Fatalf("expected logger close to run once, got %d", closeLoggerCalls)
	}
}
