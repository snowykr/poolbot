package bot

import (
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestShowStatusForInactiveMode(t *testing.T) {
	lastActivity := time.Date(2026, time.March, 11, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, time.March, 11, 12, 5, 0, 0, time.UTC)

	config := &models.Channel{
		Enabled:      true,
		Option:       CleanupModeInactive,
		Interval:     600,
		LastActivity: &lastActivity,
	}

	got := buildCleanupStatusDescription(config, time.UTC, now)
	want := "**• 비활성 기준 시간**: 10분\n**• 마지막 활동 시간**: 2026-03-11 12:00:00\n**• 마지막 활동으로부터 경과**: 5분\n\n**• 다음 청소까지 남은 시간**: 5분"
	if got != want {
		t.Fatalf("expected inactive status %q, got %q", want, got)
	}
}

func TestTimerStatusTextNoSweepCadence(t *testing.T) {
	config := &models.Channel{
		Enabled:  true,
		Option:   CleanupModeTimer,
		Interval: 600,
	}

	got := buildCleanupStatusDescription(config, time.UTC, time.Now())
	want := "**• 메시지 보관 시간**: 10분\n\n각 메시지는 저장된 만료 시각에 맞춰 가능한 한 가깝게 삭제됩니다."
	if got != want {
		t.Fatalf("expected timer status %q, got %q", want, got)
	}
	if strings.Contains(got, "마지막 활동") {
		t.Fatalf("expected timer status to omit last activity details, got %q", got)
	}
	if strings.Contains(got, "주기") || strings.Contains(got, "스윕") {
		t.Fatalf("expected timer status to avoid sweep cadence copy, got %q", got)
	}

	enableText := buildTimerEnableDescription("10분")
	if strings.Contains(enableText, "주기") || strings.Contains(enableText, "스윕") {
		t.Fatalf("expected timer enable copy to avoid sweep cadence text, got %q", enableText)
	}
}

func TestDisableAutoCleanupCopy(t *testing.T) {
	want := "✅ 자동 삭제가 비활성화되었습니다."
	if autoCleanupDisabledMessage != want {
		t.Fatalf("expected disable message %q, got %q", want, autoCleanupDisabledMessage)
	}
}

func TestShowStatusForInvalidCleanupConfig(t *testing.T) {
	config := &models.Channel{
		Enabled:  true,
		Option:   "mystery",
		Interval: 600,
	}

	got := buildCleanupStatusDescription(config, time.UTC, time.Now())
	if got != autoCleanupInvalidConfigStatus {
		t.Fatalf("expected invalid config status %q, got %q", autoCleanupInvalidConfigStatus, got)
	}
}
