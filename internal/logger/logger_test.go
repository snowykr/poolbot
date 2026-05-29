package logger

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

type reentrantCloseWriter struct {
	t      *testing.T
	closed chan struct{}
	once   sync.Once
}

func (w *reentrantCloseWriter) Write(p []byte) (int, error) {
	defer w.once.Do(func() {
		close(w.closed)
	})
	if err := Close(); err != nil {
		w.t.Errorf("Close returned error from reentrant writer: %v", err)
	}
	return len(p), nil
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
		if err != nil {
			continue
		}
		if linkTarget == targetPath {
			count++
		}
	}

	return count
}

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

func TestInitClosesPreviousRotatorBeforeFallbackReinit(t *testing.T) {
	prevDir, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(prevDir); err != nil {
			t.Fatalf("failed to restore working directory: %v", err)
		}
		if err := Close(); err != nil {
			t.Fatalf("failed to close logger during cleanup: %v", err)
		}
	})

	firstDir := t.TempDir()
	if err := os.Chdir(firstDir); err != nil {
		t.Fatalf("failed to change working directory to first temp dir: %v", err)
	}
	Init("debug")
	Info("open first rotator")

	firstLogPath := filepath.Join(firstDir, "logs", "poolbot.log")
	if refs := countOpenFileDescriptorsForPath(t, firstLogPath); refs == 0 {
		t.Fatalf("expected first rotator to hold an open descriptor for %s", firstLogPath)
	}

	secondDir := t.TempDir()
	blockingPath := filepath.Join(secondDir, "logs")
	if err := os.WriteFile(blockingPath, []byte("blocker"), 0644); err != nil {
		t.Fatalf("failed to create blocking path: %v", err)
	}
	if err := os.Chdir(secondDir); err != nil {
		t.Fatalf("failed to change working directory to second temp dir: %v", err)
	}
	Init("debug")

	if refs := countOpenFileDescriptorsForPath(t, firstLogPath); refs != 0 {
		t.Fatalf("expected previous rotator fd to be closed on fallback re-init, got %d open refs for %s", refs, firstLogPath)
	}
	if logRotator != nil {
		t.Fatal("expected fallback re-init to leave logRotator nil")
	}
	if log.Out != os.Stdout {
		t.Fatalf("expected stdout fallback output after re-init, got %T", log.Out)
	}
}

func TestInitClosesPreviousRotatorBeforeSuccessfulReinit(t *testing.T) {
	prevDir, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(prevDir); err != nil {
			t.Fatalf("failed to restore working directory: %v", err)
		}
		if err := Close(); err != nil {
			t.Fatalf("failed to close logger during cleanup: %v", err)
		}
	})

	firstDir := t.TempDir()
	if err := os.Chdir(firstDir); err != nil {
		t.Fatalf("failed to change working directory to first temp dir: %v", err)
	}
	Init("debug")
	Info("open first rotator")

	firstLogPath := filepath.Join(firstDir, "logs", "poolbot.log")
	if refs := countOpenFileDescriptorsForPath(t, firstLogPath); refs == 0 {
		t.Fatalf("expected first rotator to hold an open descriptor for %s", firstLogPath)
	}

	secondDir := t.TempDir()
	if err := os.Chdir(secondDir); err != nil {
		t.Fatalf("failed to change working directory to second temp dir: %v", err)
	}
	Init("debug")
	Info("open second rotator")

	if refs := countOpenFileDescriptorsForPath(t, firstLogPath); refs != 0 {
		t.Fatalf("expected previous rotator fd to be closed on successful re-init, got %d open refs for %s", refs, firstLogPath)
	}
	secondLogPath := filepath.Join(secondDir, "logs", "poolbot.log")
	if refs := countOpenFileDescriptorsForPath(t, secondLogPath); refs == 0 {
		t.Fatalf("expected second rotator to hold an open descriptor for %s", secondLogPath)
	}
	if logRotator == nil {
		t.Fatal("expected successful re-init to keep logRotator configured")
	}
}

func TestCloseHandlesNilRotator(t *testing.T) {
	logRotator = nil
	if err := Close(); err != nil {
		t.Fatalf("expected nil rotator close to succeed, got %v", err)
	}
}

func TestInitAndCloseAreSafeDuringConcurrentLogging(t *testing.T) {
	withLoggerWorkingDir(t, t.TempDir())

	Init("debug")

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				Debug("concurrent debug log")
			}
		}
	}()

	for i := 0; i < 50; i++ {
		if err := Close(); err != nil {
			t.Fatalf("Close returned error during iteration %d: %v", i, err)
		}
		Init("debug")
	}

	close(stop)
	wg.Wait()

	if err := Close(); err != nil {
		t.Fatalf("final Close returned error: %v", err)
	}
}

func TestDebugDoesNotHoldLoggerLockDuringWrite(t *testing.T) {
	log = logrus.New()
	logRotator = nil
	log.SetLevel(logrus.DebugLevel)
	closed := make(chan struct{})
	log.SetOutput(&reentrantCloseWriter{t: t, closed: closed})
	t.Cleanup(func() {
		log = nil
		logRotator = nil
	})

	done := make(chan struct{})
	go func() {
		Debug("reentrant close")
		close(done)
	}()

	select {
	case <-closed:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected logger write to complete without deadlocking on Close")
	}

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected Debug to return without deadlocking")
	}
}

func TestLogUnfilteredBypassesGlobalLevel(t *testing.T) {
	tmpDir := t.TempDir()
	withLoggerWorkingDir(t, tmpDir)

	Init("warn")
	LogUnfiltered("debug", "dependency detail %s", "visible")

	logData, err := os.ReadFile(filepath.Join(tmpDir, "logs", "poolbot.log"))
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	if !strings.Contains(string(logData), "dependency detail visible") {
		t.Fatalf("expected unfiltered debug log to bypass global warn level, got %q", string(logData))
	}
	if err := Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
}

func TestReentrantCloseWriterAllowsMultipleWrites(t *testing.T) {
	closed := make(chan struct{})
	writer := &reentrantCloseWriter{t: t, closed: closed}

	assertNoPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recovered := recover(); recovered != nil {
				t.Fatalf("%s panicked: %v", name, recovered)
			}
		}()
		fn()
	}

	assertNoPanic("first write", func() {
		if _, err := writer.Write([]byte("first")); err != nil {
			t.Fatalf("first write returned error: %v", err)
		}
	})

	select {
	case <-closed:
	default:
		t.Fatal("expected first write to signal closed channel")
	}

	assertNoPanic("second write", func() {
		if _, err := writer.Write([]byte("second")); err != nil {
			t.Fatalf("second write returned error: %v", err)
		}
	})
}
