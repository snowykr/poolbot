package bot

import (
	"fmt"
	"testing"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/tts"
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

func TestRegisterCommandsUsesCanonicalTTSVoiceChoices(t *testing.T) {
	if len(commands) == 0 {
		t.Fatal("expected at least one registered command")
	}

	var ttsGroup *discordgo.ApplicationCommandOption
	for _, option := range commands[0].Options {
		if option.Name == "tts" {
			ttsGroup = option
			break
		}
	}
	if ttsGroup == nil {
		t.Fatal("expected tts command group to exist")
	}

	var voiceCommand *discordgo.ApplicationCommandOption
	for _, option := range ttsGroup.Options {
		if option.Name == "목소리" {
			voiceCommand = option
			break
		}
	}
	if voiceCommand == nil {
		t.Fatal("expected 목소리 subcommand to exist")
	}
	if voiceCommand.Type != discordgo.ApplicationCommandOptionSubCommand || len(voiceCommand.Options) != 1 {
		t.Fatalf("unexpected 목소리 command shape: %+v", voiceCommand)
	}

	want := []struct {
		name  string
		value string
	}{
		{name: "Edge TTS 여성", value: tts.VoiceKeyEdgeFemale},
		{name: "Edge TTS 남성", value: tts.VoiceKeyEdgeMale},
		{name: "MeloTTS 여성(느림, 비추천)", value: tts.VoiceKeyMeloFemale},
	}
	if got := voiceCommand.Options[0].Choices; len(got) != len(want) {
		t.Fatalf("expected %d voice choices, got %d: %+v", len(want), len(got), got)
	} else {
		for i, choice := range got {
			if choice.Name != want[i].name || choice.Value != want[i].value {
				t.Fatalf("choice %d mismatch: got %q/%v want %q/%q", i, choice.Name, choice.Value, want[i].name, want[i].value)
			}
		}
	}
}

func TestTTSVoiceChoicesAreCanonicalAndOrdered(t *testing.T) {
	want := []struct {
		name  string
		value string
	}{
		{name: "Edge TTS 여성", value: tts.VoiceKeyEdgeFemale},
		{name: "Edge TTS 남성", value: tts.VoiceKeyEdgeMale},
		{name: "MeloTTS 여성(느림, 비추천)", value: tts.VoiceKeyMeloFemale},
	}

	if len(ttsVoiceChoices) != len(want) {
		t.Fatalf("expected %d canonical voice choices, got %d", len(want), len(ttsVoiceChoices))
	}
	for i, choice := range ttsVoiceChoices {
		if choice.Name != want[i].name || choice.Value != want[i].value {
			t.Fatalf("choice %d mismatch: got %q/%v want %q/%q", i, choice.Name, choice.Value, want[i].name, want[i].value)
		}
	}
}

func TestRegisterCommandsDescriptionLengthsFitDiscordLimits(t *testing.T) {
	if len(commands) == 0 {
		t.Fatal("expected at least one registered command")
	}

	var walk func(path string, options []*discordgo.ApplicationCommandOption)
	walk = func(path string, options []*discordgo.ApplicationCommandOption) {
		for _, option := range options {
			optionPath := path + " -> " + option.Name
			if len(option.Description) == 0 || len(option.Description) > 100 {
				t.Fatalf("option description length out of range at %s: %d (%q)", optionPath, len(option.Description), option.Description)
			}
			walk(optionPath, option.Options)
		}
	}

	for _, command := range commands {
		if len(command.Description) == 0 || len(command.Description) > 100 {
			t.Fatalf("command description length out of range for %s: %d (%q)", command.Name, len(command.Description), command.Description)
		}
		walk(command.Name, command.Options)
	}
}
