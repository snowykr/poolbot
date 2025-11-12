package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"poolbot/internal/bot"
	"poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/logger"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	logger.Init(cfg.LogLevel)
	defer func() {
		if err := logger.Close(); err != nil {
			log.Printf("Failed to close logger: %v", err)
		}
	}()
	logger.Info("Starting PoolBot...")

	db, err := database.New(cfg.DatabaseDSN())
	if err != nil {
		logger.Fatal("Failed to initialize database: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			logger.Error("Failed to close database: %v", err)
		}
	}()

	if err := db.Migrate(); err != nil {
		logger.Fatal("Failed to run migrations: %v", err)
	}

	poolBot, err := bot.New(cfg, db)
	if err != nil {
		logger.Fatal("Failed to create bot: %v", err)
	}

	if err := poolBot.Start(); err != nil {
		logger.Fatal("Failed to start bot: %v", err)
	}
	defer poolBot.Stop()

	logger.Info("Bot is now running. Press CTRL+C to exit.")

	sc := make(chan os.Signal, 1)
	signal.Notify(sc, syscall.SIGINT, syscall.SIGTERM, os.Interrupt)
	<-sc

	logger.Info("Shutting down gracefully...")
}
