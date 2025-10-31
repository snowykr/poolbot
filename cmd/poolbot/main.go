package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/snowykr/poolbot/internal/bot"
	"github.com/snowykr/poolbot/internal/config"
	"github.com/snowykr/poolbot/internal/database"
	"github.com/snowykr/poolbot/internal/logger"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	logger.Init(cfg.LogLevel)
	logger.Info("Starting PoolBot...")

	db, err := database.New(cfg.DatabasePath)
	if err != nil {
		logger.Fatal("Failed to initialize database: %v", err)
	}
	defer db.Close()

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
