package config

import (
	"os"
	"path/filepath"
	"testing"
)

func withWorkingDir(t *testing.T, dir string) {
	t.Helper()
	prev, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("failed to change working directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(prev); err != nil {
			t.Fatalf("failed to restore working directory: %v", err)
		}
	})
}

func unsetEnvForLoad(t *testing.T, key string) {
	t.Helper()
	prev, hadPrev := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("failed to unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		var err error
		if hadPrev {
			err = os.Setenv(key, prev)
		} else {
			err = os.Unsetenv(key)
		}
		if err != nil {
			t.Fatalf("failed to restore %s: %v", key, err)
		}
	})
}

func TestLoadRequiresDiscordToken(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "")
	t.Setenv("DATABASE_PASSWORD", "secret")

	_, err := Load()
	if err == nil {
		t.Fatal("expected missing DISCORD_TOKEN error")
	}
	if err.Error() != "DISCORD_TOKEN environment variable is required" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadAppliesDefaultsForOptionalValues(t *testing.T) {
	withWorkingDir(t, t.TempDir())
	t.Setenv("DISCORD_TOKEN", "token")
	t.Setenv("DATABASE_PASSWORD", "secret")
	t.Setenv("DATABASE_HOST", "")
	t.Setenv("DATABASE_PORT", "")
	t.Setenv("DATABASE_USER", "")
	t.Setenv("DATABASE_NAME", "")
	t.Setenv("DATABASE_SSLMODE", "")
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("TZ", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.DatabaseHost != "localhost" || cfg.DatabasePort != "5432" || cfg.DatabaseUser != "poolbot" {
		t.Fatalf("unexpected database defaults: %+v", cfg)
	}
	if cfg.DatabaseName != "poolbot" || cfg.DatabaseSSLMode != "disable" {
		t.Fatalf("unexpected database name/sslmode defaults: %+v", cfg)
	}
	if cfg.LogLevel != "info" || cfg.Timezone != "Asia/Seoul" {
		t.Fatalf("unexpected log/timezone defaults: %+v", cfg)
	}
	if got := cfg.DatabaseDSN(); got != "host=localhost port=5432 user=poolbot password=secret dbname=poolbot sslmode=disable" {
		t.Fatalf("unexpected DSN %q", got)
	}
}

func TestLoadReadsEnvFileFromWorkingDirectory(t *testing.T) {
	dir := t.TempDir()
	withWorkingDir(t, dir)
	unsetEnvForLoad(t, "DISCORD_TOKEN")
	unsetEnvForLoad(t, "DATABASE_PASSWORD")
	unsetEnvForLoad(t, "LOG_LEVEL")

	envPath := filepath.Join(dir, ".env")
	if err := os.WriteFile(envPath, []byte("DISCORD_TOKEN=from-env\nDATABASE_PASSWORD=from-file\nLOG_LEVEL=debug\n"), 0644); err != nil {
		t.Fatalf("failed to write temp env file: %v", err)
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.DiscordToken != "from-env" || cfg.DatabasePassword != "from-file" || cfg.LogLevel != "debug" {
		t.Fatalf("unexpected config loaded from env file: %+v", cfg)
	}
}
