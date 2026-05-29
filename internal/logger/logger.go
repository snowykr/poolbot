package logger

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/natefinch/lumberjack"
	"github.com/sirupsen/logrus"
)

var (
	logMu      sync.RWMutex
	log        *logrus.Logger
	logRotator *lumberjack.Logger
)

// Init initializes the logger with the specified log level and configures log rotation.
// Logs are written to both stdout and a rotating file using lumberjack.
func Init(level string) {
	newLog := logrus.New()

	logLevel, err := logrus.ParseLevel(level)
	if err != nil {
		logLevel = logrus.InfoLevel
	}
	newLog.SetLevel(logLevel)

	newLog.SetFormatter(&logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: "2006-01-02 15:04:05",
		ForceColors:     true,
	})

	logDir := "./logs"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		newLog.SetOutput(os.Stdout)
		newLog.Warnf("Failed to create log directory: %v", err)
		logMu.Lock()
		previousRotator := logRotator
		log = newLog
		logRotator = nil
		if previousRotator != nil {
			_ = previousRotator.Close()
		}
		logMu.Unlock()
		return
	}

	// Use lumberjack for log rotation
	newLogRotator := &lumberjack.Logger{
		Filename:   filepath.Join(logDir, "poolbot.log"),
		MaxSize:    100, // megabytes
		MaxBackups: 3,
		MaxAge:     7, // days
		Compress:   true,
	}

	multiWriter := io.MultiWriter(os.Stdout, newLogRotator)
	newLog.SetOutput(multiWriter)

	logMu.Lock()
	previousRotator := logRotator
	log = newLog
	logRotator = newLogRotator
	if previousRotator != nil {
		_ = previousRotator.Close()
	}
	logMu.Unlock()
}

func currentLogger() *logrus.Logger {
	logMu.RLock()
	current := log
	logMu.RUnlock()
	return current
}

// Close closes the log file and releases resources
func Close() error {
	logMu.Lock()
	defer logMu.Unlock()

	log = nil
	if logRotator != nil {
		err := logRotator.Close()
		logRotator = nil
		return err
	}
	return nil
}

// Debug logs a formatted debug-level message.
func Debug(format string, args ...interface{}) {
	if current := currentLogger(); current != nil {
		current.Debugf(format, args...)
	}
}

// Info logs a formatted info-level message.
func Info(format string, args ...interface{}) {
	if current := currentLogger(); current != nil {
		current.Infof(format, args...)
	}
}

// Warn logs a formatted warning-level message.
func Warn(format string, args ...interface{}) {
	if current := currentLogger(); current != nil {
		current.Warnf(format, args...)
	}
}

// Error logs a formatted error-level message.
func Error(format string, args ...interface{}) {
	if current := currentLogger(); current != nil {
		current.Errorf(format, args...)
	}
}

// LogUnfiltered writes a message at the requested severity without applying the
// global logger level. Use this for dependency-specific loggers that own their
// own verbosity setting.
func LogUnfiltered(level string, format string, args ...interface{}) {
	current := currentLogger()
	if current == nil {
		return
	}

	logLevel, err := logrus.ParseLevel(level)
	if err != nil {
		logLevel = logrus.InfoLevel
	}

	entry := logrus.NewEntry(current)
	entry.Time = time.Now()
	entry.Level = logLevel
	entry.Message = fmt.Sprintf(format, args...)
	formatted, err := current.Formatter.Format(entry)
	if err != nil {
		return
	}
	_, _ = current.Out.Write(formatted)
}

// Fatal logs a formatted fatal-level message and exits.
func Fatal(format string, args ...interface{}) {
	if current := currentLogger(); current != nil {
		current.Fatalf(format, args...)
	}
}
