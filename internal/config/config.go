package config

import (
	"fmt"
	"os"

	"github.com/joho/godotenv"
)

type Config struct {
	DiscordToken string
	DatabasePath string
	LogLevel     string
	Timezone     string
}

func Load() (*Config, error) {
	if err := godotenv.Load(); err != nil {
		fmt.Println("Warning: .env file not found, using environment variables")
	}

	token := os.Getenv("DISCORD_TOKEN")
	if token == "" {
		return nil, fmt.Errorf("DISCORD_TOKEN environment variable is required")
	}

	dbPath := os.Getenv("DATABASE_PATH")
	if dbPath == "" {
		dbPath = "./data/poolbot.db"
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = "info"
	}

	timezone := os.Getenv("TZ")
	if timezone == "" {
		timezone = "Asia/Seoul"
	}

	return &Config{
		DiscordToken: token,
		DatabasePath: dbPath,
		LogLevel:     logLevel,
		Timezone:     timezone,
	}, nil
}
