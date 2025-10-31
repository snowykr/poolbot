package logger

import (
	"io"
	"os"
	"path/filepath"

	"github.com/natefinch/lumberjack"
	"github.com/sirupsen/logrus"
)

var (
	log        *logrus.Logger
	logRotator *lumberjack.Logger
)

// Init initializes the logger with the specified log level and configures log rotation.
// Logs are written to both stdout and a rotating file using lumberjack.
func Init(level string) {
	log = logrus.New()

	logLevel, err := logrus.ParseLevel(level)
	if err != nil {
		logLevel = logrus.InfoLevel
	}
	log.SetLevel(logLevel)

	log.SetFormatter(&logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: "2006-01-02 15:04:05",
		ForceColors:     true,
	})

	logDir := "./logs"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		log.Warnf("Failed to create log directory: %v", err)
		log.SetOutput(os.Stdout)
		return
	}

	// Use lumberjack for log rotation
	logRotator = &lumberjack.Logger{
		Filename:   filepath.Join(logDir, "poolbot.log"),
		MaxSize:    100, // megabytes
		MaxBackups: 3,
		MaxAge:     7, // days
		Compress:   true,
	}

	multiWriter := io.MultiWriter(os.Stdout, logRotator)
	log.SetOutput(multiWriter)
}

// Close closes the log file and releases resources
func Close() error {
	if logRotator != nil {
		return logRotator.Close()
	}
	return nil
}

func Debug(format string, args ...interface{}) {
	if log != nil {
		log.Debugf(format, args...)
	}
}

func Info(format string, args ...interface{}) {
	if log != nil {
		log.Infof(format, args...)
	}
}

func Warn(format string, args ...interface{}) {
	if log != nil {
		log.Warnf(format, args...)
	}
}

func Error(format string, args ...interface{}) {
	if log != nil {
		log.Errorf(format, args...)
	}
}

func Fatal(format string, args ...interface{}) {
	if log != nil {
		log.Fatalf(format, args...)
	}
}
