package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"poolbot/internal/bot"
	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/logger"
)

type databaseRunner interface {
	Migrate() error
	Close() error
}

type botRunner interface {
	Start(context.Context) error
	Stop()
	ShutdownError() error
	FatalErrors() <-chan error
}

type runtimeDeps struct {
	loadConfig      func() (*config.Config, error)
	initLogger      func(level string)
	closeLogger     func() error
	loggerInfo      func(format string, args ...interface{})
	loggerWarn      func(format string, args ...interface{})
	loggerError     func(format string, args ...interface{})
	newDatabase     func(dsn string) (databaseRunner, error)
	newBot          func(cfg *config.Config, db databaseRunner) (botRunner, error)
	notifySignal    func(c chan<- os.Signal, sig ...os.Signal)
	startupTimeout  time.Duration
	shutdownTimeout time.Duration
	forceExit       func(code int)
}

func defaultRuntimeDeps() runtimeDeps {
	return runtimeDeps{
		loadConfig: config.Load,
		initLogger: func(level string) {
			logger.Init(level, logger.DefaultLogDirectory)
		},
		closeLogger: logger.Close,
		loggerInfo:  logger.Info,
		loggerWarn:  logger.Warn,
		loggerError: logger.Error,
		newDatabase: func(dsn string) (databaseRunner, error) {
			return database.New(dsn)
		},
		newBot: func(cfg *config.Config, db databaseRunner) (botRunner, error) {
			realDB, ok := db.(*database.Database)
			if !ok {
				return nil, fmt.Errorf("unexpected database type %T", db)
			}
			return bot.New(cfg, realDB)
		},
		notifySignal:    signal.Notify,
		startupTimeout:  startupTimeout,
		shutdownTimeout: shutdownTimeout,
		forceExit:       os.Exit,
	}
}

func runApp(deps runtimeDeps, signalCh <-chan os.Signal) (result error) {
	shutdown := superviseShutdown(signalCh, deps.shutdownTimeout, deps.forceExit)
	defer shutdown.release()

	cfg, err := deps.loadConfig()
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	if shutdown.requested.Err() != nil {
		return nil
	}
	deps.initLogger(cfg.LogLevel)
	defer func() {
		if err := deps.closeLogger(); err != nil {
			log.Printf("Failed to close logger: %v", err)
		}
	}()
	for _, warning := range cfg.LoadWarnings {
		deps.loggerWarn("%s", warning)
	}
	deps.loggerInfo("Starting PoolBot...")

	startupInterrupted := func() bool {
		if shutdown.requested.Err() == nil {
			return false
		}
		deps.loggerInfo("Shutdown requested during startup, exiting...")
		return true
	}

	if startupInterrupted() {
		return nil
	}

	db, err := deps.newDatabase(cfg.DatabaseDSN())
	if err != nil {
		shutdown.beginFatalShutdown()
		deps.loggerError("Failed to initialize database: %v", err)
		return fmt.Errorf("failed to initialize database: %w", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			deps.loggerError("Failed to close database: %v", err)
		}
	}()
	if startupInterrupted() {
		return nil
	}

	if err := db.Migrate(); err != nil {
		shutdown.beginFatalShutdown()
		deps.loggerError("Failed to run migrations: %v", err)
		return fmt.Errorf("failed to run migrations: %w", err)
	}
	if startupInterrupted() {
		return nil
	}

	poolBot, err := deps.newBot(cfg, db)
	if err != nil {
		shutdown.beginFatalShutdown()
		deps.loggerError("Failed to create bot: %v", err)
		return fmt.Errorf("failed to create bot: %w", err)
	}
	defer func() {
		poolBot.Stop()
		if err := poolBot.ShutdownError(); err != nil {
			result = errors.Join(result, fmt.Errorf("failed to shut down bot: %w", err))
		}
	}()
	if startupInterrupted() {
		return nil
	}

	if err := startBot(shutdown, deps.startupTimeout, poolBot); err != nil {
		if startupInterrupted() {
			return nil
		}
		deps.loggerError("Failed to start bot: %v", err)
		return fmt.Errorf("failed to start bot: %w", err)
	}

	deps.loggerInfo("Bot is now running. Press CTRL+C to exit.")
	select {
	case <-shutdown.requested.Done():
		deps.loggerInfo("Shutting down gracefully...")
		return nil
	case err := <-poolBot.FatalErrors():
		shutdown.beginFatalShutdown()
		return fmt.Errorf("fatal bot error: %w", err)
	}
}

func startBot(shutdown *shutdownSupervisor, timeout time.Duration, poolBot botRunner) error {
	ctx := shutdown.requested
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	started := make(chan error, 1)
	go func() { started <- poolBot.Start(ctx) }()

	var startErr error
	select {
	case startErr = <-started:
		if ctx.Err() == nil {
			if startErr != nil {
				shutdown.beginFatalShutdown()
			}
			return startErr
		}
		if shutdown.requested.Err() == nil {
			shutdown.beginFatalShutdown()
		}
	case <-ctx.Done():
		if shutdown.requested.Err() == nil {
			shutdown.beginFatalShutdown()
		}
		startErr = <-started
	}
	return fmt.Errorf("startup interrupted while opening Discord session: %w", errors.Join(ctx.Err(), startErr))
}

const (
	startupTimeout  = 2 * time.Minute
	shutdownTimeout = 10 * time.Second

	exitCodeShutdownTimedOut    = 1
	exitCodeInterruptedShutdown = 130
)

type shutdownSupervisor struct {
	signalCh      <-chan os.Signal
	timeout       time.Duration
	forceExit     func(code int)
	requested     context.Context
	markRequested context.CancelFunc
	fatalShutdown chan struct{}
	released      chan struct{}
}

func superviseShutdown(signalCh <-chan os.Signal, timeout time.Duration, forceExit func(code int)) *shutdownSupervisor {
	requested, markRequested := context.WithCancel(context.Background())
	s := &shutdownSupervisor{
		signalCh:      signalCh,
		timeout:       timeout,
		forceExit:     forceExit,
		requested:     requested,
		markRequested: markRequested,
		fatalShutdown: make(chan struct{}),
		released:      make(chan struct{}),
	}
	go s.run()
	return s
}

func (s *shutdownSupervisor) beginFatalShutdown() {
	close(s.fatalShutdown)
}

func (s *shutdownSupervisor) fatalShutdownBegun() bool {
	select {
	case <-s.fatalShutdown:
		return true
	default:
		return false
	}
}

func (s *shutdownSupervisor) release() {
	close(s.released)
}

func (s *shutdownSupervisor) run() {
	select {
	case <-s.signalCh:
		if s.fatalShutdownBegun() {
			s.exitInterruptedShutdown()
			return
		}
		s.markRequested()
	case <-s.fatalShutdown:
	case <-s.released:
		return
	}

	var timedOut <-chan time.Time
	if s.timeout > 0 {
		timer := time.NewTimer(s.timeout)
		defer timer.Stop()
		timedOut = timer.C
	}
	select {
	case <-timedOut:
		if s.forceExit != nil {
			log.Printf("Forcing exit: shutdown did not complete within %s", s.timeout)
			s.forceExit(exitCodeShutdownTimedOut)
		}
	case <-s.signalCh:
		s.exitInterruptedShutdown()
	case <-s.released:
	}
}

func (s *shutdownSupervisor) exitInterruptedShutdown() {
	if s.forceExit == nil {
		return
	}
	log.Printf("Forcing exit: received a shutdown signal while already shutting down")
	s.forceExit(exitCodeInterruptedShutdown)
}

func main() {
	sc := make(chan os.Signal, 2)
	deps := defaultRuntimeDeps()
	deps.notifySignal(sc, syscall.SIGINT, syscall.SIGTERM, os.Interrupt)

	if err := runApp(deps, sc); err != nil {
		log.Fatalf("%v", err)
	}
}
