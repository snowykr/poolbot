package logger

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/sirupsen/logrus"
)

var log *logrus.Logger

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

	logFileName := filepath.Join(logDir, fmt.Sprintf("%s_log.txt", time.Now().Format("20060102")))
	logFile, err := os.OpenFile(logFileName, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Warnf("Failed to open log file: %v", err)
		log.SetOutput(os.Stdout)
		return
	}

	multiWriter := io.MultiWriter(os.Stdout, logFile)
	log.SetOutput(multiWriter)

	go cleanupOldLogs(logDir)
}

func cleanupOldLogs(logDir string) {
	ticker := time.NewTicker(24 * time.Hour)
	defer ticker.Stop()

	for range ticker.C {
		files, err := os.ReadDir(logDir)
		if err != nil {
			log.Warnf("Failed to read log directory: %v", err)
			continue
		}

		cutoff := time.Now().AddDate(0, 0, -7)
		for _, file := range files {
			if file.IsDir() {
				continue
			}

			info, err := file.Info()
			if err != nil {
				continue
			}

			if info.ModTime().Before(cutoff) {
				filePath := filepath.Join(logDir, file.Name())
				if err := os.Remove(filePath); err != nil {
					log.Warnf("Failed to remove old log file %s: %v", filePath, err)
				} else {
					log.Infof("Removed old log file: %s", file.Name())
				}
			}
		}
	}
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
