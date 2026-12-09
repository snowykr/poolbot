package logger

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

const ansiEscapeIntroducer = "\x1b["

func resetLoggerAfter(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if err := Close(); err != nil {
			t.Errorf("Close returned error during cleanup: %v", err)
		}
	})
}

func captureConsoleAndFileOutput(t *testing.T, stdoutIsATerminal bool, level string, emit func()) (console, file string) {
	t.Helper()
	logDir := filepath.Join(t.TempDir(), "logs")
	resetLoggerAfter(t)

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

	Init(level, logDir)
	emit()
	if err := Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("closing stdout pipe returned error: %v", err)
	}

	fileBytes, err := os.ReadFile(filepath.Join(logDir, "poolbot.log"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	return string(<-consoleBytes), string(fileBytes)
}

func TestInitAppliesLogLevelAndLogUnfilteredBypassesIt(t *testing.T) {
	tests := []struct {
		name         string
		level        string
		wantWarnings int
		wantDebug    bool
		wantInfo     bool
	}{
		{name: "debug", level: "debug", wantDebug: true, wantInfo: true},
		{name: "warn", level: "warn"},
		{name: "unset falls back to info", level: "", wantInfo: true},
		{name: "unknown falls back to info with one warning", level: "verbose", wantWarnings: 1, wantInfo: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, file := captureConsoleAndFileOutput(t, false, tt.level, func() {
				Debug("debug line")
				Info("info line")
				LogUnfiltered("debug", "unfiltered %s", "line")
			})

			if got := strings.Count(file, "LOG_LEVEL"); got != tt.wantWarnings {
				t.Fatalf("LOG_LEVEL warnings = %d, want %d: %q", got, tt.wantWarnings, file)
			}
			if got := strings.Contains(file, "debug line"); got != tt.wantDebug {
				t.Fatalf("debug line logged = %t, want %t: %q", got, tt.wantDebug, file)
			}
			if got := strings.Contains(file, "info line"); got != tt.wantInfo {
				t.Fatalf("info line logged = %t, want %t: %q", got, tt.wantInfo, file)
			}
			if !strings.Contains(file, "unfiltered line") {
				t.Fatalf("LogUnfiltered output was filtered by the global level: %q", file)
			}
		})
	}
}

func TestColorsReachOnlyATerminalAndNeverTheLogFile(t *testing.T) {
	for _, stdoutIsATerminal := range []bool{true, false} {
		t.Run(map[bool]string{true: "terminal", false: "redirected"}[stdoutIsATerminal], func(t *testing.T) {
			console, file := captureConsoleAndFileOutput(t, stdoutIsATerminal, "debug", func() {
				Debug("debug line")
				Info("info line")
				Warn("warn line")
				Error("error line")
				LogUnfiltered("warn", "unfiltered line")
			})

			if strings.Contains(file, ansiEscapeIntroducer) {
				t.Fatalf("log file contains ANSI escapes: %q", file)
			}
			if got := strings.Contains(console, ansiEscapeIntroducer); got != stdoutIsATerminal {
				t.Fatalf("console contains ANSI escapes = %t, want %t: %q", got, stdoutIsATerminal, console)
			}
			for _, output := range []string{console, file} {
				for _, line := range []string{"debug line", "info line", "warn line", "error line", "unfiltered line"} {
					if !strings.Contains(output, line) {
						t.Fatalf("expected output to contain %q, got %q", line, output)
					}
				}
			}
		})
	}
}

func TestStdoutTerminalCheckRejectsNonTTYCharacterDevice(t *testing.T) {
	device, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = device.Close() })
	info, err := device.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode()&os.ModeCharDevice == 0 {
		t.Skip("null device is not a character device on this platform")
	}
	stdOut := os.Stdout
	os.Stdout = device
	t.Cleanup(func() { os.Stdout = stdOut })
	if stdoutIsTerminal() {
		t.Fatal("non-TTY character device enabled terminal colors")
	}
}

func TestInitFallsBackToStdoutWhenLogDirCannotBeCreated(t *testing.T) {
	logDir := filepath.Join(t.TempDir(), "logs")
	resetLoggerAfter(t)
	if err := os.WriteFile(logDir, []byte("blocker"), 0o644); err != nil {
		t.Fatalf("failed to create blocking file: %v", err)
	}

	Init("debug", logDir)

	if logRotator != nil || log.Out != os.Stdout {
		t.Fatalf("rotator = %v, output = %T; want no rotator and stdout output", logRotator, log.Out)
	}
	if err := Close(); err != nil {
		t.Fatalf("Close without a rotator returned error: %v", err)
	}
}

func countOpenFileDescriptorsForPath(t *testing.T, targetPath string) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("/proc/self/fd is unavailable: %v", err)
	}
	count := 0
	for _, entry := range entries {
		linkTarget, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err == nil && linkTarget == targetPath {
			count++
		}
	}
	return count
}

func TestInitClosesPreviousRotatorOnReinit(t *testing.T) {
	tests := []struct {
		name              string
		blockSecondLogDir bool
		wantSecondRotator bool
	}{
		{name: "successful reinit", wantSecondRotator: true},
		{name: "stdout fallback reinit", blockSecondLogDir: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			firstLogDir := filepath.Join(t.TempDir(), "logs")
			secondLogDir := filepath.Join(t.TempDir(), "logs")
			resetLoggerAfter(t)
			Init("debug", firstLogDir)
			Info("open first rotator")
			firstLogPath := filepath.Join(firstLogDir, "poolbot.log")
			if countOpenFileDescriptorsForPath(t, firstLogPath) == 0 {
				t.Fatalf("expected the first rotator to hold %s open", firstLogPath)
			}

			if tt.blockSecondLogDir {
				if err := os.WriteFile(secondLogDir, []byte("blocker"), 0o644); err != nil {
					t.Fatalf("failed to create blocking file: %v", err)
				}
			}
			Init("debug", secondLogDir)
			Info("open second rotator")

			if refs := countOpenFileDescriptorsForPath(t, firstLogPath); refs != 0 {
				t.Fatalf("previous rotator still holds %d descriptors for %s", refs, firstLogPath)
			}
			secondLogPath := filepath.Join(secondLogDir, "poolbot.log")
			if got := countOpenFileDescriptorsForPath(t, secondLogPath) > 0; got != tt.wantSecondRotator {
				t.Fatalf("second rotator holds %s open = %t, want %t", secondLogPath, got, tt.wantSecondRotator)
			}
		})
	}
}

func TestInitAndCloseAreSafeDuringConcurrentLogging(t *testing.T) {
	logDir := filepath.Join(t.TempDir(), "logs")
	resetLoggerAfter(t)
	Init("debug", logDir)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var started sync.WaitGroup
	for range 4 {
		started.Add(1)
		wg.Go(func() {
			started.Done()
			for {
				select {
				case <-stop:
					return
				default:
					Debug("concurrent debug log")
				}
			}
		})
	}
	started.Wait()

	for i := range 50 {
		if err := Close(); err != nil {
			t.Fatalf("Close returned error during iteration %d: %v", i, err)
		}
		Init("debug", logDir)
	}
	close(stop)
	wg.Wait()
}

type closeOnWriteWriter struct{}

func (closeOnWriteWriter) Write(p []byte) (int, error) {
	_ = Close()
	return len(p), nil
}

func TestDebugDoesNotHoldLoggerLockDuringWrite(t *testing.T) {
	logMu.Lock()
	log = logrus.New()
	log.SetLevel(logrus.DebugLevel)
	log.SetOutput(closeOnWriteWriter{})
	logRotator = nil
	logMu.Unlock()

	done := make(chan struct{})
	go func() {
		Debug("reentrant close")
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Debug deadlocked when its writer called Close")
	}
}
