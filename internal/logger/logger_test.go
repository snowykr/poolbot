package logger

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
)

func withLoggerWorkingDir(t *testing.T, dir string) {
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
		log = nil
		logRotator = nil
	})
}

func TestInitFallsBackToInfoLevelForInvalidLevel(t *testing.T) {
	withLoggerWorkingDir(t, t.TempDir())

	Init("not-a-level")

	if log == nil {
		t.Fatal("expected logger to be initialized")
	}
	if log.GetLevel() != logrus.InfoLevel {
		t.Fatalf("expected info level fallback, got %v", log.GetLevel())
	}
	if logRotator == nil {
		t.Fatal("expected log rotator to be configured")
	}
	if _, err := os.Stat(filepath.Join("logs", "poolbot.log")); err != nil && !os.IsNotExist(err) {
		t.Fatalf("expected log path to be creatable, got %v", err)
	}
	if err := Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
}

func TestInitFallsBackToStdoutWhenLogDirCannotBeCreated(t *testing.T) {
	dir := t.TempDir()
	withLoggerWorkingDir(t, dir)

	if err := os.WriteFile(filepath.Join(dir, "logs"), []byte("blocker"), 0644); err != nil {
		t.Fatalf("failed to create blocking file: %v", err)
	}

	Init("debug")

	if log == nil {
		t.Fatal("expected logger to be initialized")
	}
	if logRotator != nil {
		t.Fatal("expected log rotator to remain nil when log dir creation fails")
	}
	if log.Out != os.Stdout {
		t.Fatalf("expected stdout fallback output, got %T", log.Out)
	}
}

func TestCloseHandlesNilRotator(t *testing.T) {
	logRotator = nil
	if err := Close(); err != nil {
		t.Fatalf("expected nil rotator close to succeed, got %v", err)
	}
}
