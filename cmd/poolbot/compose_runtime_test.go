package main

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"
)

const (
	composeStopGraceMargin        = 5 * time.Second
	composeMinHealthStartPeriod   = 30 * time.Second
	composeServiceIndent          = "  "
	composeServiceAttributeIndent = "    "
)

func TestComposeGivesBotLongerToStopThanShutdownWatchdog(t *testing.T) {
	bot := composeService(t, "poolbot")

	match := regexp.MustCompile(`(?m)^    stop_grace_period: (\S+)$`).FindStringSubmatch(bot)
	if match == nil {
		t.Fatal("poolbot service must set stop_grace_period")
	}
	grace, err := time.ParseDuration(match[1])
	if err != nil {
		t.Fatalf("parse stop_grace_period %q: %v", match[1], err)
	}
	if minimum := shutdownTimeout + composeStopGraceMargin; grace < minimum {
		t.Fatalf("stop_grace_period %s must be at least %s so the %s shutdown watchdog fires before Docker sends SIGKILL", grace, minimum, shutdownTimeout)
	}
}

func TestComposeRunsBotUnderInitWithoutTerminal(t *testing.T) {
	bot := composeService(t, "poolbot")

	if !strings.Contains(bot, composeServiceAttributeIndent+"init: true\n") {
		t.Fatal("poolbot service must run under an init process that reaps yt-dlp and ffmpeg children")
	}
	for _, unwanted := range []string{"tty:", "stdin_open:"} {
		if strings.Contains(bot, composeServiceAttributeIndent+unwanted) {
			t.Fatalf("poolbot service must not allocate a terminal with %q", unwanted)
		}
	}
}

func TestComposeHealthchecksTolerateSlowStartup(t *testing.T) {
	compose := readComposeFile(t)

	periods := regexp.MustCompile(`(?m)^      start_period: (\S+)$`).FindAllStringSubmatch(compose, -1)
	if healthchecks := strings.Count(compose, composeServiceAttributeIndent+"healthcheck:\n"); healthchecks == 0 || len(periods) != healthchecks {
		t.Fatalf("every healthcheck must set a start_period, got %d healthchecks and %d start periods", healthchecks, len(periods))
	}
	for _, period := range periods {
		startPeriod, err := time.ParseDuration(period[1])
		if err != nil {
			t.Fatalf("parse start_period %q: %v", period[1], err)
		}
		if startPeriod < composeMinHealthStartPeriod {
			t.Fatalf("start_period %s must be at least %s so docker compose up --wait does not sample an early unhealthy status", startPeriod, composeMinHealthStartPeriod)
		}
	}
}

func composeService(t *testing.T, name string) string {
	t.Helper()
	sections := strings.SplitN(readComposeFile(t), "\n"+composeServiceIndent+name+":\n", 2)
	if len(sections) != 2 {
		t.Fatalf("docker compose file is missing the %s service", name)
	}
	nextSection := regexp.MustCompile(`(?m)^ {0,2}\S`).FindStringIndex(sections[1])
	if nextSection == nil {
		return sections[1]
	}
	return sections[1][:nextSection[0]]
}

func readComposeFile(t *testing.T) string {
	t.Helper()
	_, sourcePath, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to locate compose runtime test source")
	}
	data, err := os.ReadFile(filepath.Join(filepath.Dir(sourcePath), "..", "..", "docker-compose.yml"))
	if err != nil {
		t.Fatalf("read docker compose file: %v", err)
	}
	return string(data)
}
