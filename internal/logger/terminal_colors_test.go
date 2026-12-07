package logger

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const ansiEscapeIntroducer = "\x1b["

func captureConsoleAndFileOutput(t *testing.T, stdoutIsATerminal bool, level string, emit func()) (console, file string) {
	t.Helper()
	tmpDir := t.TempDir()
	withLoggerWorkingDir(t, tmpDir)

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe returned error: %v", err)
	}
	realStdout, realTerminalCheck := os.Stdout, stdoutIsTerminal
	os.Stdout = writer
	stdoutIsTerminal = func() bool { return stdoutIsATerminal }
	t.Cleanup(func() {
		os.Stdout = realStdout
		stdoutIsTerminal = realTerminalCheck
		_ = reader.Close()
	})

	consoleBytes := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(reader)
		consoleBytes <- data
	}()

	Init(level)
	emit()
	if err := Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("closing stdout pipe returned error: %v", err)
	}

	fileBytes, err := os.ReadFile(filepath.Join(tmpDir, "logs", "poolbot.log"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	return string(<-consoleBytes), string(fileBytes)
}

func TestColorsReachOnlyATerminalAndNeverTheLogFile(t *testing.T) {
	tests := []struct {
		name              string
		stdoutIsATerminal bool
	}{
		{name: "stdout is a terminal", stdoutIsATerminal: true},
		{name: "stdout is redirected", stdoutIsATerminal: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			console, file := captureConsoleAndFileOutput(t, tt.stdoutIsATerminal, "debug", func() {
				Debug("debug line")
				Info("info line")
				Warn("warn line")
				Error("error line")
				LogUnfiltered("warn", "unfiltered line")
			})

			if strings.Contains(file, ansiEscapeIntroducer) {
				t.Fatalf("log file contains ANSI escapes: %q", file)
			}
			if got := strings.Contains(console, ansiEscapeIntroducer); got != tt.stdoutIsATerminal {
				t.Fatalf("console contains ANSI escapes = %t, want %t: %q", got, tt.stdoutIsATerminal, console)
			}
			for _, output := range []string{console, file} {
				for _, line := range []string{"debug line", "info line", "warn line", "error line", "unfiltered line"} {
					if !strings.Contains(output, line) {
						t.Fatalf("expected output to contain %q, got %q", line, output)
					}
				}
			}
			if !strings.HasPrefix(file, "DEBU[") {
				t.Fatalf("expected the log file to keep the level-prefixed layout, got %q", file)
			}
		})
	}
}

func TestInitWarnsOnceAboutRejectedLogLevel(t *testing.T) {
	tests := []struct {
		name         string
		level        string
		wantWarnings int
	}{
		{name: "unknown level", level: "verbose", wantWarnings: 1},
		{name: "valid level", level: "debug", wantWarnings: 0},
		{name: "unset level", level: "", wantWarnings: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, file := captureConsoleAndFileOutput(t, false, tt.level, func() {})

			if got := strings.Count(file, "LOG_LEVEL"); got != tt.wantWarnings {
				t.Fatalf("LOG_LEVEL warnings = %d, want %d: %q", got, tt.wantWarnings, file)
			}
			if tt.wantWarnings > 0 && !strings.Contains(file, `using "info"`) {
				t.Fatalf("expected the warning to name the fallback level, got %q", file)
			}
		})
	}
}
