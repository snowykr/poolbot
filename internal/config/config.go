// Package config handles application configuration loading from environment variables.
package config

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/joho/godotenv"
)

// Config holds all application configuration values loaded from environment variables.
type Config struct {
	DiscordToken string
	DatabasePath string
	LogLevel     string
	Timezone     string
}

// Load reads configuration from .env files and environment variables.
// It searches for .env files in multiple locations (working directory, executable directory).
// Returns an error if required configuration (DISCORD_TOKEN) is missing.
func Load() (*Config, error) {
	envPaths := []string{}

	if wd, err := os.Getwd(); err == nil {
		envPaths = append(envPaths, filepath.Join(wd, ".env"))
	}

	envPaths = append(envPaths, ".env")

	if execPath, err := os.Executable(); err == nil {
		execDir := filepath.Dir(execPath)
		envPaths = append(envPaths, filepath.Join(execDir, ".env"))
	}

	loaded := false
	var lastErr error
	for _, envPath := range envPaths {
		if err := godotenv.Load(envPath); err == nil {
			fmt.Printf("Loaded .env from: %s\n", envPath)
			loaded = true
			break
		} else {
			lastErr = err
		}
	}

	if !loaded {
		fmt.Printf("Warning: .env file not found in any of the following paths: %v\n", envPaths)
		if lastErr != nil {
			fmt.Printf("Last error: %v\n", lastErr)
		}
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
