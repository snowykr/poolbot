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
	DiscordToken     string
	DatabaseHost     string
	DatabasePort     string
	DatabaseUser     string
	DatabasePassword string
	DatabaseName     string
	DatabaseSSLMode  string
	LogLevel         string
	Timezone         string
	ElevenLabsAPIKey string
}

// DatabaseDSN returns the PostgreSQL connection string.
func (c *Config) DatabaseDSN() string {
	return fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		c.DatabaseHost, c.DatabasePort, c.DatabaseUser, c.DatabasePassword, c.DatabaseName, c.DatabaseSSLMode)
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

	dbHost := os.Getenv("DATABASE_HOST")
	if dbHost == "" {
		dbHost = "localhost"
	}

	dbPort := os.Getenv("DATABASE_PORT")
	if dbPort == "" {
		dbPort = "5432"
	}

	dbUser := os.Getenv("DATABASE_USER")
	if dbUser == "" {
		dbUser = "poolbot"
	}

	dbPassword := os.Getenv("DATABASE_PASSWORD")
	if dbPassword == "" {
		return nil, fmt.Errorf("DATABASE_PASSWORD environment variable is required")
	}

	dbName := os.Getenv("DATABASE_NAME")
	if dbName == "" {
		dbName = "poolbot"
	}

	dbSSLMode := os.Getenv("DATABASE_SSLMODE")
	if dbSSLMode == "" {
		dbSSLMode = "disable"
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = "info"
	}

	timezone := os.Getenv("TZ")
	if timezone == "" {
		timezone = "Asia/Seoul"
	}

	elevenLabsAPIKey := os.Getenv("ELEVENLABS_API_KEY")

	return &Config{
		DiscordToken:     token,
		DatabaseHost:     dbHost,
		DatabasePort:     dbPort,
		DatabaseUser:     dbUser,
		DatabasePassword: dbPassword,
		DatabaseName:     dbName,
		DatabaseSSLMode:  dbSSLMode,
		LogLevel:         logLevel,
		Timezone:         timezone,
		ElevenLabsAPIKey: elevenLabsAPIKey,
	}, nil
}
