package main

import (
	"fmt"
	"os"
	"reflect"
	"testing"

	"poolbot/internal/config"
)

func TestRunAppLogsConfigLoadWarningsAfterLoggerInit(t *testing.T) {
	loadWarnings := []string{
		"TTS_READY_TIMEOUT=0s is not a positive duration; using default 1m0s",
		`TTS_DEFAULT_VOICE_KEY="kr-custom" is not a known voice key; using default edge-female`,
	}
	var events []string
	deps := runtimeDeps{
		loadConfig: func() (*config.Config, error) {
			cfg := testConfig()
			cfg.LoadWarnings = loadWarnings
			return cfg, nil
		},
		initLogger:  func(string) { events = append(events, "logger initialised") },
		closeLogger: func() error { return nil },
		loggerInfo:  func(string, ...interface{}) {},
		loggerWarn: func(format string, args ...interface{}) {
			events = append(events, fmt.Sprintf(format, args...))
		},
		loggerError: func(string, ...interface{}) {},
		newDatabase: func(string) (databaseRunner, error) {
			return nil, fmt.Errorf("db unavailable")
		},
	}

	if err := runApp(deps, make(chan os.Signal)); err == nil {
		t.Fatal("expected the database error to end the run")
	}

	want := append([]string{"logger initialised"}, loadWarnings...)
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %q, want %q", events, want)
	}
}
