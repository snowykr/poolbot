package bot

import (
	"fmt"
	"testing"

	"github.com/bwmarrin/discordgo"
)

func TestParseAutoCleanupTimeRejectsSubMinuteTimerTTL(t *testing.T) {
	inputs := []string{"59s", "30초", "1초"}

	for _, input := range inputs {
		t.Run(input, func(t *testing.T) {
			interval, disable, message := parseAutoCleanupTime(CleanupModeTimer, input)
			if interval != 0 {
				t.Fatalf("expected no interval for %q, got %d", input, interval)
			}
			if disable {
				t.Fatalf("expected %q not to disable timer cleanup", input)
			}
			if message != timerCleanupMinimumTTLMessage {
				t.Fatalf("expected message %q, got %q", timerCleanupMinimumTTLMessage, message)
			}
		})
	}
}

func TestParseAutoCleanupTimeTimerRange(t *testing.T) {
	tests := []struct {
		name         string
		input        string
		wantInterval int
		wantMessage  string
	}{
		{name: "accepts minimum timer", input: "60s", wantInterval: 60},
		{name: "accepts maximum timer", input: "10m", wantInterval: 600},
		{name: "rejects below minimum", input: "59s", wantMessage: timerCleanupMinimumTTLMessage},
		{name: "rejects above maximum", input: "11m", wantMessage: timerCleanupMaximumTTLMessage},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			interval, disable, message := parseAutoCleanupTime(CleanupModeTimer, test.input)
			if interval != test.wantInterval {
				t.Fatalf("expected interval %d, got %d", test.wantInterval, interval)
			}
			if disable {
				t.Fatalf("expected %q not to disable timer cleanup", test.input)
			}
			if message != test.wantMessage {
				t.Fatalf("expected message %q, got %q", test.wantMessage, message)
			}
		})
	}
}

func TestTimerCleanupValidation(t *testing.T) {
	tests := []struct {
		name         string
		input        string
		wantInterval int
		wantDisable  bool
		wantMessage  string
	}{
		{name: "accepts one minute", input: "60s", wantInterval: 60},
		{name: "accepts unitless minutes", input: "10", wantInterval: 600},
		{name: "accepts disable token", input: "끄기", wantDisable: true},
		{name: "rejects off alias", input: "off", wantMessage: autoCleanupTimeRequiredMessage},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			interval, disable, message := parseAutoCleanupTime(CleanupModeTimer, test.input)
			if interval != test.wantInterval {
				t.Fatalf("expected interval %d, got %d", test.wantInterval, interval)
			}
			if disable != test.wantDisable {
				t.Fatalf("expected disable=%t, got %t", test.wantDisable, disable)
			}
			if message != test.wantMessage {
				t.Fatalf("expected message %q, got %q", test.wantMessage, message)
			}
		})
	}
}

func TestAutoCleanupRejectsAllToken(t *testing.T) {
	modes := []string{CleanupModeInactive, CleanupModeTimer}
	inputs := []string{"전체", "all"}

	for _, mode := range modes {
		for _, input := range inputs {
			t.Run(mode+"_"+input, func(t *testing.T) {
				interval, disable, message := parseAutoCleanupTime(mode, input)
				if interval != 0 {
					t.Fatalf("expected no interval for %q mode %q, got %d", input, mode, interval)
				}
				if disable {
					t.Fatalf("expected %q not to disable mode %q", input, mode)
				}
				if message != autoCleanupTimeRequiredMessage {
					t.Fatalf("expected message %q, got %q", autoCleanupTimeRequiredMessage, message)
				}
			})
		}
	}
}

func TestAutoCleanupRequiresTimeForEmptyOrWhitespace(t *testing.T) {
	modes := []string{CleanupModeInactive, CleanupModeTimer}
	inputs := []string{"", "   "}

	for _, mode := range modes {
		for _, input := range inputs {
			t.Run(mode+"_"+fmt.Sprintf("%q", input), func(t *testing.T) {
				interval, disable, message := parseAutoCleanupTime(mode, input)
				if interval != 0 {
					t.Fatalf("expected no interval for %q mode %q, got %d", input, mode, interval)
				}
				if disable {
					t.Fatalf("expected %q not to disable mode %q", input, mode)
				}
				if message != autoCleanupTimeRequiredMessage {
					t.Fatalf("expected message %q, got %q", autoCleanupTimeRequiredMessage, message)
				}
			})
		}
	}
}

func TestInactiveCleanupValidationRejectsOffAlias(t *testing.T) {
	interval, disable, message := parseAutoCleanupTime(CleanupModeInactive, "off")
	if interval != 0 {
		t.Fatalf("expected no interval for off alias, got %d", interval)
	}
	if disable {
		t.Fatal("expected off alias not to disable inactive cleanup")
	}
	if message != autoCleanupTimeRequiredMessage {
		t.Fatalf("expected message %q, got %q", autoCleanupTimeRequiredMessage, message)
	}
}

func TestHandleInactiveCleanupDisableReportsFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.removeChannelConfigFn = func(string, string) error {
		return fmt.Errorf("db unavailable")
	}
	b.followUpWithEmbedFn = func(_ *discordgo.Session, _ *discordgo.InteractionCreate, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleInactiveCleanup(nil, nil, channel, "끄기")

	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if description != "비활성시 삭제 비활성화에 실패했습니다." {
		t.Fatalf("expected inactive disable failure message, got %q", description)
	}
}

func TestHandleTimerCleanupDisableReportsFailure(t *testing.T) {
	b := newTestBot()
	channel := &discordgo.Channel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var title, description string
	b.removeChannelConfigFn = func(string, string) error {
		return fmt.Errorf("db unavailable")
	}
	b.followUpWithEmbedFn = func(_ *discordgo.Session, _ *discordgo.InteractionCreate, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleTimerCleanup(nil, nil, channel, "끄기")

	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if description != "타이머 삭제 비활성화에 실패했습니다." {
		t.Fatalf("expected timer disable failure message, got %q", description)
	}
}
