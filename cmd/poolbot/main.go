package main

import (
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
	Start() error
	Stop()
	FatalErrors() <-chan error
}

type runtimeDeps struct {
	loadConfig           func() (*config.Config, error)
	initLogger           func(level string)
	closeLogger          func() error
	loggerInfo           func(format string, args ...interface{})
	loggerError          func(format string, args ...interface{})
	newDatabase          func(dsn string) (databaseRunner, error)
	newBot               func(cfg *config.Config, db databaseRunner) (botRunner, error)
	notifySignal         func(c chan<- os.Signal, sig ...os.Signal)
	fatalShutdownTimeout time.Duration
	forceExit            func()
}

func defaultRuntimeDeps() runtimeDeps {
	return runtimeDeps{
		loadConfig:  config.Load,
		initLogger:  logger.Init,
		closeLogger: logger.Close,
		loggerInfo:  logger.Info,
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
		notifySignal:         signal.Notify,
		fatalShutdownTimeout: fatalShutdownTimeout,
		forceExit: func() {
			forceExitAfterFatalShutdown(fatalShutdownTimeout)
		},
	}
}

func runApp(deps runtimeDeps, signalCh <-chan os.Signal) error {
	cfg, err := deps.loadConfig()
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	deps.initLogger(cfg.LogLevel)
	defer func() {
		if err := deps.closeLogger(); err != nil {
			log.Printf("Failed to close logger: %v", err)
		}
	}()
	deps.loggerInfo("Starting PoolBot...")

	db, err := deps.newDatabase(cfg.DatabaseDSN())
	if err != nil {
		deps.loggerError("Failed to initialize database: %v", err)
		return fmt.Errorf("failed to initialize database: %w", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			deps.loggerError("Failed to close database: %v", err)
		}
	}()

	if err := db.Migrate(); err != nil {
		deps.loggerError("Failed to run migrations: %v", err)
		return fmt.Errorf("failed to run migrations: %w", err)
	}

	poolBot, err := deps.newBot(cfg, db)
	if err != nil {
		deps.loggerError("Failed to create bot: %v", err)
		return fmt.Errorf("failed to create bot: %w", err)
	}

	if err := poolBot.Start(); err != nil {
		deps.loggerError("Failed to start bot: %v", err)
		return fmt.Errorf("failed to start bot: %w", err)
	}
	defer poolBot.Stop()

	deps.loggerInfo("Bot is now running. Press CTRL+C to exit.")
	select {
	case <-signalCh:
		deps.loggerInfo("Shutting down gracefully...")
		return nil
	case err := <-poolBot.FatalErrors():
		if deps.fatalShutdownTimeout > 0 && deps.forceExit != nil {
			timeout := deps.fatalShutdownTimeout
			forceExit := deps.forceExit
			go func() {
				time.Sleep(timeout)
				forceExit()
			}()
		}
		return fmt.Errorf("fatal bot error: %w", err)
	}
}

const fatalShutdownTimeout = 10 * time.Second

func forceExitAfterFatalShutdown(timeout time.Duration) {
	log.Printf("Forcing exit after fatal bot error shutdown timeout (%s)", timeout)
	os.Exit(1)
}

func main() {
	sc := make(chan os.Signal, 1)
	deps := defaultRuntimeDeps()
	deps.notifySignal(sc, syscall.SIGINT, syscall.SIGTERM, os.Interrupt)

	if err := runApp(deps, sc); err != nil {
		log.Fatalf("%v", err)
	}
}
