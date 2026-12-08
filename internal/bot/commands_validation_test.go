package bot

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestNormalizeImmediateCleanupInputDurations(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		wantSeconds int
		wantDisplay string
	}{
		{name: "Korean seconds", input: "15초", wantSeconds: 15, wantDisplay: "15초"},
		{name: "normalized English seconds", input: "\t15S\n", wantSeconds: 15, wantDisplay: "15s"},
		{name: "Korean minutes", input: "3분", wantSeconds: 180, wantDisplay: "3분"},
		{name: "English minutes", input: "3m", wantSeconds: 180, wantDisplay: "3m"},
		{name: "Korean hours", input: "2시간", wantSeconds: 7200, wantDisplay: "2시간"},
		{name: "English hours", input: "2h", wantSeconds: 7200, wantDisplay: "2h"},
		{name: "Korean days", input: "2일", wantSeconds: 172800, wantDisplay: "2일"},
		{name: "English days", input: "2d", wantSeconds: 172800, wantDisplay: "2d"},
		{name: "trimmed unitless minutes", input: " 3 ", wantSeconds: 180, wantDisplay: "3분"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			duration, display, ok := normalizeImmediateCleanupInput(test.input)
			if !ok || duration == nil {
				t.Fatalf("expected %q to produce a duration, got duration=%v display=%q ok=%t", test.input, duration, display, ok)
			}
			if want := time.Duration(test.wantSeconds) * time.Second; *duration != want {
				t.Errorf("duration for %q = %v, want %v", test.input, *duration, want)
			}
			if display != test.wantDisplay {
				t.Errorf("display for %q = %q, want %q", test.input, display, test.wantDisplay)
			}
		})
	}
}

func TestParseAutoCleanupTimeRejectsInvalidDurations(t *testing.T) {
	const wantMessage = "잘못된 시간 형식입니다.\n예: 30초, 10분, 1시간, 1일"
	for _, input := range []string{"0초", "-1M", "1.5h", "1h30m", "5w", "1 분", "9223372036854775808s"} {
		t.Run(input, func(t *testing.T) {
			interval, disable, message := parseAutoCleanupTime(CleanupModeInactive, input)
			if interval != 0 || disable || message != wantMessage {
				t.Fatalf("validation for %q = (%d, %t, %q), want (0, false, %q)", input, interval, disable, message, wantMessage)
			}
		})
	}
}

func TestCleanupStatusFormatsIntervals(t *testing.T) {
	tests := []struct {
		seconds int
		want    string
	}{
		{seconds: 59, want: "59초"},
		{seconds: 60, want: "1분"},
		{seconds: 61, want: "1분 1초"},
		{seconds: 3599, want: "59분 59초"},
		{seconds: 3600, want: "1시간"},
		{seconds: 3601, want: "1시간 1초"},
		{seconds: 3660, want: "1시간 1분"},
		{seconds: 86399, want: "23시간 59분 59초"},
		{seconds: 86400, want: "1일"},
		{seconds: 86461, want: "1일 1분 1초"},
		{seconds: 90061, want: "1일 1시간 1분 1초"},
	}

	for _, test := range tests {
		t.Run(fmt.Sprint(test.seconds), func(t *testing.T) {
			config := &models.Channel{Enabled: true, Option: CleanupModeInactive, Interval: test.seconds}
			description := buildCleanupStatusDescription(config, time.UTC, time.Time{})
			line, _, _ := strings.Cut(description, "\n")
			if want := "**• 비활성 기준 시간**: " + test.want; line != want {
				t.Fatalf("interval display for %d seconds = %q, want %q", test.seconds, line, want)
			}
		})
	}
}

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
		{name: "rejects below minimum", input: "59s", wantMessage: "타이머 삭제는 최소 1분부터 설정할 수 있습니다."},
		{name: "rejects above maximum", input: "601s", wantMessage: "타이머 삭제는 최대 10분까지 설정할 수 있습니다."},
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
func TestParseAutoCleanupTimeRejectsDisableToken(t *testing.T) {
	for _, mode := range []string{CleanupModeInactive, CleanupModeTimer} {
		t.Run(mode, func(t *testing.T) {
			interval, disable, message := parseAutoCleanupTime(mode, "끄기")
			if interval != 0 {
				t.Fatalf("expected no interval for disable token, got %d", interval)
			}
			if disable {
				t.Fatal("expected disable token not to disable cleanup")
			}
			if message != autoCleanupInvalidTimeMessage {
				t.Fatalf("expected message %q, got %q", autoCleanupInvalidTimeMessage, message)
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

func TestHandleInactiveCleanupRejectsDisableTokenWithoutStoppingCleanup(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var removed bool
	var title, description string
	b.removeChannelConfigFn = func(string, string) error {
		removed = true
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleInactiveCleanupTargetHandle(t.Context(), commandInteractionHandle{}, newCleanupChannelTarget(channel), "끄기")

	if removed {
		t.Fatal("expected inactive cleanup setup not to remove config for disable token")
	}
	if title != "❌ 오류" || description != autoCleanupInvalidTimeMessage {
		t.Fatalf("unexpected inactive disable-token response: %q / %q", title, description)
	}
}

func TestHandleTimerCleanupRejectsDisableTokenWithoutStoppingCleanup(t *testing.T) {
	b := newTestBot()
	channel := &discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"}

	var removed bool
	var title, description string
	b.removeChannelConfigFn = func(string, string) error {
		removed = true
		return nil
	}
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, gotTitle, gotDescription string, _ int) {
		title = gotTitle
		description = gotDescription
	}

	b.handleTimerCleanupTargetHandle(t.Context(), commandInteractionHandle{}, newCleanupChannelTarget(channel), "끄기")

	if removed {
		t.Fatal("expected timer cleanup setup not to remove config for disable token")
	}
	if title != "❌ 오류" || description != autoCleanupInvalidTimeMessage {
		t.Fatalf("unexpected timer disable-token response: %q / %q", title, description)
	}
}

func TestRegisterCommandsUsesCanonicalTTSVoiceChoices(t *testing.T) {
	if len(commands) == 0 {
		t.Fatal("expected at least one registered command")
	}

	var ttsGroup *discordApplicationCommandOption
	for _, option := range commands[0].Options {
		if option.Name == "tts" {
			ttsGroup = option
			break
		}
	}
	if ttsGroup == nil {
		t.Fatal("expected tts command group to exist")
	}

	var voiceCommand *discordApplicationCommandOption
	for _, option := range ttsGroup.Options {
		if option.Name == "목소리" {
			voiceCommand = option
			break
		}
	}
	if voiceCommand == nil {
		t.Fatal("expected 목소리 subcommand to exist")
	}
	if voiceCommand.Type != discordApplicationCommandOptionSubCommand || len(voiceCommand.Options) != 1 {
		t.Fatalf("unexpected 목소리 command shape: %+v", voiceCommand)
	}

	want := []struct {
		name  string
		value string
	}{
		{name: "Edge TTS 여성", value: tts.VoiceKeyEdgeFemale},
		{name: "Edge TTS 남성", value: tts.VoiceKeyEdgeMale},
		{name: "gTTS 한국어(보조)", value: tts.VoiceKeyGTTSKo},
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
func TestRegisterCommandsDefinesDeleteGroup(t *testing.T) {
	if len(commands) == 0 {
		t.Fatal("expected at least one registered command")
	}

	deleteGroup := findDiscordCommandOption(commands[0].Options, "삭제")
	if deleteGroup == nil {
		t.Fatal("expected 삭제 command group to exist")
	}
	if deleteGroup.Type != discordApplicationCommandOptionSubCommandGroup {
		t.Fatalf("expected 삭제 to be a subcommand group, got %v", deleteGroup.Type)
	}

	setupCommand := findDiscordCommandOption(deleteGroup.Options, "설정")
	disableCommand := findDiscordCommandOption(deleteGroup.Options, "끄기")
	statusCommand := findDiscordCommandOption(deleteGroup.Options, "상태")
	if setupCommand == nil || disableCommand == nil || statusCommand == nil {
		t.Fatalf("expected 설정, 끄기, and 상태 leaves, got %+v", deleteGroup.Options)
	}
	if setupCommand.Type != discordApplicationCommandOptionSubCommand {
		t.Fatalf("expected 설정 to be a subcommand, got %v", setupCommand.Type)
	}
	if disableCommand.Type != discordApplicationCommandOptionSubCommand {
		t.Fatalf("expected 끄기 to be a subcommand, got %v", disableCommand.Type)
	}
	if statusCommand.Type != discordApplicationCommandOptionSubCommand {
		t.Fatalf("expected 상태 to be a subcommand, got %v", statusCommand.Type)
	}

	setupOption := findDiscordCommandOption(setupCommand.Options, "옵션")
	if setupOption == nil {
		t.Fatal("expected 설정 옵션 option to exist")
	}
	for _, choice := range setupOption.Choices {
		if choice.Value == "상태" {
			t.Fatalf("expected 설정 choices to omit 상태, got %+v", setupOption.Choices)
		}
	}

	timeOption := findDiscordCommandOption(setupCommand.Options, "시간")
	if timeOption == nil {
		t.Fatal("expected 설정 시간 option to exist")
	}
	if strings.Contains(timeOption.Description, "끄기") {
		t.Fatalf("expected 시간 description to omit 끄기, got %q", timeOption.Description)
	}

	channelOption := findDiscordCommandOption(disableCommand.Options, "채널")
	if channelOption == nil || !channelOption.Required {
		t.Fatalf("expected 끄기 channel option to be required, got %+v", channelOption)
	}
	if findDiscordCommandOption(disableCommand.Options, "시간") != nil {
		t.Fatal("did not expect 끄기 to accept a 시간 option")
	}

	statusChannelOption := findDiscordCommandOption(statusCommand.Options, "채널")
	if statusChannelOption == nil {
		t.Fatal("expected 상태 channel option to exist")
	}
	if statusChannelOption.Required {
		t.Fatalf("expected 상태 channel option to be optional, got %+v", statusChannelOption)
	}
	if len(statusChannelOption.ChannelTypes) != 1 || statusChannelOption.ChannelTypes[0] != discordChannelTypeGuildText {
		t.Fatalf("expected 상태 channel option to be guild-text only, got %+v", statusChannelOption.ChannelTypes)
	}

}
func findDiscordCommandOption(options []*discordApplicationCommandOption, name string) *discordApplicationCommandOption {
	for _, option := range options {
		if option.Name == name {
			return option
		}
	}
	return nil
}

func TestTTSVoiceChoicesAreCanonicalAndOrdered(t *testing.T) {
	want := []struct {
		name  string
		value string
	}{
		{name: "Edge TTS 여성", value: tts.VoiceKeyEdgeFemale},
		{name: "Edge TTS 남성", value: tts.VoiceKeyEdgeMale},
		{name: "gTTS 한국어(보조)", value: tts.VoiceKeyGTTSKo},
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

func TestDisgoApplicationCommandsUseCanonicalTTSVoiceChoices(t *testing.T) {
	disgoCommands := buildDisgoApplicationCommands(commandDefinitions)
	if len(disgoCommands) == 0 {
		t.Fatal("expected at least one disgo command")
	}

	root, ok := disgoCommands[0].(disgodiscord.SlashCommandCreate)
	if !ok {
		t.Fatalf("expected slash command create, got %T", disgoCommands[0])
	}
	if len(root.Options) < 2 {
		t.Fatalf("expected root command options, got %+v", root.Options)
	}

	var ttsGroup disgodiscord.ApplicationCommandOptionSubCommandGroup
	foundTTS := false
	for _, option := range root.Options {
		group, ok := option.(disgodiscord.ApplicationCommandOptionSubCommandGroup)
		if !ok || group.Name != "tts" {
			continue
		}
		ttsGroup = group
		foundTTS = true
		break
	}
	if !foundTTS {
		t.Fatal("expected tts disgo command group to exist")
	}

	var voiceCommand disgodiscord.ApplicationCommandOptionSubCommand
	foundVoice := false
	for _, option := range ttsGroup.Options {
		if option.Name != "목소리" {
			continue
		}
		voiceCommand = option
		foundVoice = true
		break
	}
	if !foundVoice {
		t.Fatal("expected 목소리 disgo subcommand to exist")
	}
	if len(voiceCommand.Options) != 1 {
		t.Fatalf("expected one disgo voice option, got %+v", voiceCommand.Options)
	}

	choiceOption, ok := voiceCommand.Options[0].(disgodiscord.ApplicationCommandOptionString)
	if !ok {
		t.Fatalf("expected disgo voice option string, got %T", voiceCommand.Options[0])
	}

	want := []struct {
		name  string
		value string
	}{
		{name: "Edge TTS 여성", value: tts.VoiceKeyEdgeFemale},
		{name: "Edge TTS 남성", value: tts.VoiceKeyEdgeMale},
		{name: "gTTS 한국어(보조)", value: tts.VoiceKeyGTTSKo},
	}
	if got := choiceOption.Choices; len(got) != len(want) {
		t.Fatalf("expected %d disgo voice choices, got %d: %+v", len(want), len(got), got)
	} else {
		for i, choice := range got {
			if choice.Name != want[i].name || choice.Value != want[i].value {
				t.Fatalf("disgo choice %d mismatch: got %q/%v want %q/%q", i, choice.Name, choice.Value, want[i].name, want[i].value)
			}
		}
	}
}
func TestDisgoApplicationCommandsDefineDeleteGroup(t *testing.T) {
	disgoCommands := buildDisgoApplicationCommands(commandDefinitions)
	if len(disgoCommands) == 0 {
		t.Fatal("expected at least one disgo command")
	}

	root, ok := disgoCommands[0].(disgodiscord.SlashCommandCreate)
	if !ok {
		t.Fatalf("expected slash command create, got %T", disgoCommands[0])
	}

	var deleteGroup disgodiscord.ApplicationCommandOptionSubCommandGroup
	foundDelete := false
	for _, option := range root.Options {
		group, ok := option.(disgodiscord.ApplicationCommandOptionSubCommandGroup)
		if !ok || group.Name != "삭제" {
			continue
		}
		deleteGroup = group
		foundDelete = true
		break
	}
	if !foundDelete {
		t.Fatal("expected 삭제 disgo command group to exist")
	}

	var setupCommand, disableCommand, statusCommand disgodiscord.ApplicationCommandOptionSubCommand
	for _, option := range deleteGroup.Options {
		switch option.Name {
		case "설정":
			setupCommand = option
		case "끄기":
			disableCommand = option
		case "상태":
			statusCommand = option
		}
	}
	if setupCommand.Name == "" || disableCommand.Name == "" || statusCommand.Name == "" {
		t.Fatalf("expected 설정, 끄기, and 상태 disgo leaves, got %+v", deleteGroup.Options)
	}
	if len(setupCommand.Options) != 3 {
		t.Fatalf("expected 설정 to keep 3 options, got %+v", setupCommand.Options)
	}
	setupOption, ok := setupCommand.Options[1].(disgodiscord.ApplicationCommandOptionString)
	if !ok {
		t.Fatalf("expected 설정 옵션 option to be string, got %T", setupCommand.Options[1])
	}
	for _, choice := range setupOption.Choices {
		if choice.Value == "상태" {
			t.Fatalf("expected disgo 설정 choices to omit 상태, got %+v", setupOption.Choices)
		}
	}
	if len(disableCommand.Options) != 1 {
		t.Fatalf("expected 끄기 to have channel option only, got %+v", disableCommand.Options)
	}
	if len(statusCommand.Options) != 1 {
		t.Fatalf("expected 상태 to have optional channel option only, got %+v", statusCommand.Options)
	}
	statusChannelOption, ok := statusCommand.Options[0].(disgodiscord.ApplicationCommandOptionChannel)
	if !ok {
		t.Fatalf("expected 상태 channel option, got %T", statusCommand.Options[0])
	}
	if statusChannelOption.Required {
		t.Fatalf("expected 상태 channel option to be optional, got %+v", statusChannelOption)
	}
	if len(statusChannelOption.ChannelTypes) != 1 || statusChannelOption.ChannelTypes[0] != disgodiscord.ChannelTypeGuildText {
		t.Fatalf("expected 상태 channel option to be guild-text only, got %+v", statusChannelOption.ChannelTypes)
	}

	timeOption, ok := setupCommand.Options[2].(disgodiscord.ApplicationCommandOptionString)
	if !ok {
		t.Fatalf("expected 설정 시간 option to be string, got %T", setupCommand.Options[2])
	}
	if strings.Contains(timeOption.Description, "끄기") {
		t.Fatalf("expected disgo 시간 description to omit 끄기, got %q", timeOption.Description)
	}
}

func TestParsePoolBotCommandInvocationParsesDeleteSetupLeaf(t *testing.T) {
	i := &discordInteractionCreate{Interaction: &discordInteraction{
		Type: discordInteractionApplicationCommand,
		Data: discordApplicationCommandData{
			Name: "풀봇",
			Options: []*discordApplicationCommandDataOption{
				{
					Name: "삭제",
					Type: discordApplicationCommandOptionSubCommandGroup,
					Options: []*discordApplicationCommandDataOption{
						{
							Name: "설정",
							Type: discordApplicationCommandOptionSubCommand,
							Options: []*discordApplicationCommandDataOption{
								{Name: "채널", Type: discordApplicationCommandOptionChannel, Value: "channel-1"},
								{Name: "옵션", Type: discordApplicationCommandOptionString, Value: "타이머 삭제"},
							},
						},
					},
				},
			},
		},
	}}

	invocation, err := parsePoolBotCommandInvocationHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotCommandInvocationHandle returned error: %v", err)
	}
	if invocation.CommandName != "풀봇" || invocation.PrimaryName != "삭제" || invocation.LeafName != "설정" {
		t.Fatalf("unexpected invocation routing: %+v", invocation)
	}
	if len(invocation.Options) != 2 {
		t.Fatalf("expected 2 leaf options, got %+v", invocation.Options)
	}
}

func TestParsePoolBotCommandInvocationHandleParsesDisgoTTSLeafSubcommand(t *testing.T) {
	subCommandGroup := "tts"
	subCommand := "목소리"
	handle := newDisgoCommandInteractionHandle(&disgoevents.ApplicationCommandInteractionCreate{
		ApplicationCommandInteraction: disgodiscord.ApplicationCommandInteraction{
			Data: disgodiscord.SlashCommandInteractionData{
				SubCommandGroupName: &subCommandGroup,
				SubCommandName:      &subCommand,
				Options: map[string]disgodiscord.SlashCommandOption{
					"선택": {
						Name:  "선택",
						Type:  disgodiscord.ApplicationCommandOptionTypeString,
						Value: []byte(fmt.Sprintf("%q", tts.VoiceKeyEdgeFemale)),
					},
				},
			},
		},
	})

	invocation, err := parsePoolBotCommandInvocationHandle(handle)
	if err != nil {
		t.Fatalf("parsePoolBotCommandInvocationHandle returned error: %v", err)
	}
	if invocation.PrimaryName != "tts" || invocation.LeafName != "목소리" {
		t.Fatalf("unexpected disgo handle invocation routing: %+v", invocation)
	}
	if len(invocation.Options) != 1 || invocation.Options[0].Name != "선택" {
		t.Fatalf("unexpected disgo handle options: %+v", invocation.Options)
	}
}

func TestParsePoolBotCommandInvocationParsesDeleteDisableLeaf(t *testing.T) {
	i := &discordInteractionCreate{Interaction: &discordInteraction{
		Type: discordInteractionApplicationCommand,
		Data: discordApplicationCommandData{
			Name: "풀봇",
			Options: []*discordApplicationCommandDataOption{
				{
					Name: "삭제",
					Type: discordApplicationCommandOptionSubCommandGroup,
					Options: []*discordApplicationCommandDataOption{
						{
							Name: "끄기",
							Type: discordApplicationCommandOptionSubCommand,
							Options: []*discordApplicationCommandDataOption{
								{Name: "채널", Type: discordApplicationCommandOptionChannel, Value: "channel-1"},
							},
						},
					},
				},
			},
		},
	}}

	invocation, err := parsePoolBotCommandInvocationHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotCommandInvocationHandle returned error: %v", err)
	}
	if invocation.CommandName != "풀봇" || invocation.PrimaryName != "삭제" || invocation.LeafName != "끄기" {
		t.Fatalf("unexpected invocation routing: %+v", invocation)
	}
	if len(invocation.Options) != 1 || invocation.Options[0].Name != "채널" {
		t.Fatalf("expected channel leaf option, got %+v", invocation.Options)
	}
}

func TestParsePoolBotCommandInvocationHandleParsesDisgoDeleteDisableLeaf(t *testing.T) {
	subCommandGroup := "삭제"
	subCommand := "끄기"
	handle := newDisgoCommandInteractionHandle(&disgoevents.ApplicationCommandInteractionCreate{
		ApplicationCommandInteraction: disgodiscord.ApplicationCommandInteraction{
			Data: disgodiscord.SlashCommandInteractionData{
				SubCommandGroupName: &subCommandGroup,
				SubCommandName:      &subCommand,
				Options: map[string]disgodiscord.SlashCommandOption{
					"채널": {
						Name:  "채널",
						Type:  disgodiscord.ApplicationCommandOptionTypeChannel,
						Value: []byte(`"123456789012345678"`),
					},
				},
			},
		},
	})

	invocation, err := parsePoolBotCommandInvocationHandle(handle)
	if err != nil {
		t.Fatalf("parsePoolBotCommandInvocationHandle returned error: %v", err)
	}
	if invocation.PrimaryName != "삭제" || invocation.LeafName != "끄기" {
		t.Fatalf("unexpected disgo handle invocation routing: %+v", invocation)
	}
	if len(invocation.Options) != 1 || invocation.Options[0].Name != "채널" {
		t.Fatalf("unexpected disgo handle options: %+v", invocation.Options)
	}
}

func TestParsePoolBotInteractionContextHandleParsesDisgoOverride(t *testing.T) {
	guildID := snowflake.ID(1001)
	channelID := snowflake.ID(2002)
	userID := snowflake.ID(3003)
	roleID := snowflake.ID(4004)
	handle := newDisgoCommandInteractionHandle(&disgoevents.ApplicationCommandInteractionCreate{
		ApplicationCommandInteraction: disgodiscord.ApplicationCommandInteraction{
			Data: disgodiscord.SlashCommandInteractionData{
				Resolved: disgodiscord.ResolvedData{
					Users: map[snowflake.ID]disgodiscord.User{
						userID: {ID: userID, Username: "voice-user"},
					},
					Members: map[snowflake.ID]disgodiscord.ResolvedMember{
						userID: {Member: disgodiscord.Member{User: disgodiscord.User{ID: userID, Username: "voice-user"}, RoleIDs: []snowflake.ID{roleID}}},
					},
				},
			},
		},
	})
	handle.guildID = guildID.String()
	handle.channelID = channelID.String()
	handle.contextOverride = &poolBotInteractionContext{
		GuildID:           guildID.String(),
		ChannelID:         channelID.String(),
		MemberPermissions: 8,
		MemberRoleIDs:     []string{roleID.String()},
		MemberUserID:      userID.String(),
		ResolvedUsers: map[string]*discordUser{
			userID.String(): {ID: userID.String(), Username: "voice-user"},
		},
		ResolvedMembers: map[string]*discordMember{
			userID.String(): {User: &discordUser{ID: userID.String(), Username: "voice-user"}, Roles: []string{roleID.String()}},
		},
	}

	ctx, err := parsePoolBotInteractionContextHandle(handle)
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}
	if ctx.GuildID != guildID.String() || ctx.ChannelID != channelID.String() || ctx.MemberUserID != userID.String() {
		t.Fatalf("unexpected disgo interaction context ids: %+v", ctx)
	}
	if len(ctx.MemberRoleIDs) != 1 || ctx.MemberRoleIDs[0] != roleID.String() {
		t.Fatalf("unexpected disgo interaction role ids: %+v", ctx.MemberRoleIDs)
	}
	if ctx.ResolvedUsers[userID.String()] == nil || ctx.ResolvedMembers[userID.String()] == nil {
		t.Fatalf("expected resolved user/member to be populated: %+v", ctx)
	}
}

func TestNewDisgoCommandInteractionHandleUsesCachedSelfUserID(t *testing.T) {
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(7001), Username: "PoolBot", Bot: true}})
	client := &disgobot.Client{Caches: caches, ApplicationID: snowflake.ID(9999)}

	handle := newDisgoCommandInteractionHandle(&disgoevents.ApplicationCommandInteractionCreate{
		GenericEvent: disgoevents.NewGenericEvent(client, 0, 0),
	})

	if handle.selfUserID != "7001" {
		t.Fatalf("expected cached self user id to be captured, got %q", handle.selfUserID)
	}
}

func TestNewDisgoCommandInteractionHandleLeavesSelfUserIDEmptyWhenCachedSelfUserMissing(t *testing.T) {
	client := &disgobot.Client{ApplicationID: snowflake.ID(9999)}

	handle := newDisgoCommandInteractionHandle(&disgoevents.ApplicationCommandInteractionCreate{
		GenericEvent: disgoevents.NewGenericEvent(client, 0, 0),
	})

	if handle.selfUserID != "" {
		t.Fatalf("expected missing cached self user to leave self user id empty, got %q", handle.selfUserID)
	}
}

func TestNewDisgoCommandInteractionHandleFollowupRequiresREST(t *testing.T) {
	handle := newDisgoCommandInteractionHandle(&disgoevents.ApplicationCommandInteractionCreate{})
	if handle.followupSpecFn == nil {
		t.Fatal("expected disgo handle to expose followup sender")
	}

	message, err := handle.followupSpecFn(commandMessageSpec{Ephemeral: true})
	if err == nil {
		t.Fatalf("expected missing disgo REST client to fail closed, got message=%+v", message)
	}
	if !strings.Contains(err.Error(), "disgo followup sender is unavailable") {
		t.Fatalf("expected unavailable followup sender error, got %v", err)
	}
}

func TestNewDisgoModalSubmitInteractionHandleDiscordFollowupRequiresREST(t *testing.T) {
	var interaction disgodiscord.ModalSubmitInteraction
	if err := json.Unmarshal([]byte(`{
		"id":"1",
		"type":5,
		"application_id":"999",
		"token":"token-1",
		"version":1,
		"guild_id":"321",
		"channel":{"id":"654","type":0,"name":"music"},
		"member":{"user":{"id":"111","username":"listener"},"roles":[],"permissions":"0"},
		"data":{"custom_id":"music-add","components":[]}
	}`), &interaction); err != nil {
		t.Fatalf("failed to decode disgo modal submit interaction: %v", err)
	}
	handle := newDisgoModalSubmitInteractionHandle(&disgoevents.ModalSubmitInteractionCreate{ModalSubmitInteraction: interaction})
	if handle.followupDiscordSpecFn == nil {
		t.Fatal("expected disgo modal handle to expose rich followup sender")
	}
	message, err := handle.followupDiscordSpecFn(discordMessageSpec{Ephemeral: true})
	if err == nil {
		t.Fatalf("expected missing disgo REST client to fail closed, got message=%+v", message)
	}
	if !strings.Contains(err.Error(), "disgo followup sender is unavailable") {
		t.Fatalf("expected unavailable followup sender error, got %v", err)
	}
}

func TestMusicPanelModalCustomIDAcceptsSearchModalPrefix(t *testing.T) {
	if !isMusicPanelModalCustomID(musicPanelModalCustomID) {
		t.Fatal("expected add modal custom id to route")
	}
	if !isMusicPanelModalCustomID(musicPanelSearchModalPrefix + "session-1") {
		t.Fatal("expected search modal custom id prefix to route")
	}
	if isMusicPanelModalCustomID("music:other_modal") {
		t.Fatal("unexpected modal custom id routed")
	}
}

func TestParsePoolBotCommandInvocationParsesTTSLeafSubcommand(t *testing.T) {
	i := &discordInteractionCreate{Interaction: &discordInteraction{
		Type: discordInteractionApplicationCommand,
		Data: discordApplicationCommandData{
			Name: "풀봇",
			Options: []*discordApplicationCommandDataOption{
				{
					Name: "tts",
					Type: discordApplicationCommandOptionSubCommandGroup,
					Options: []*discordApplicationCommandDataOption{
						{
							Name: "목소리",
							Type: discordApplicationCommandOptionSubCommand,
							Options: []*discordApplicationCommandDataOption{
								{Name: "선택", Type: discordApplicationCommandOptionString, Value: tts.VoiceKeyEdgeFemale},
							},
						},
					},
				},
			},
		},
	}}

	invocation, err := parsePoolBotCommandInvocationHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotCommandInvocation returned error: %v", err)
	}
	if invocation.PrimaryName != "tts" || invocation.LeafName != "목소리" {
		t.Fatalf("unexpected invocation routing: %+v", invocation)
	}
	if len(invocation.Options) != 1 {
		t.Fatalf("expected 1 leaf option, got %+v", invocation.Options)
	}
}

func TestParseDeleteCommandRequest(t *testing.T) {
	req, err := parseDeleteCommandRequest(newCommandInteractionOptionsFromDiscord([]*discordApplicationCommandDataOption{
		{Name: "채널", Type: discordApplicationCommandOptionChannel, Value: "channel-1"},
		{Name: "옵션", Type: discordApplicationCommandOptionString, Value: "타이머 삭제"},
		{Name: "시간", Type: discordApplicationCommandOptionString, Value: "10분"},
	}))
	if err != nil {
		t.Fatalf("parseDeleteCommandRequest returned error: %v", err)
	}
	if req.ChannelID != "channel-1" || req.Option != "타이머 삭제" || req.TimeStr != "10분" {
		t.Fatalf("unexpected request: %+v", req)
	}
}

func TestParseTTSVoiceCommandRequest(t *testing.T) {
	req, err := parseTTSVoiceCommandRequest(newCommandInteractionOptionsFromDiscord([]*discordApplicationCommandDataOption{
		{Name: "선택", Type: discordApplicationCommandOptionString, Value: tts.VoiceKeyEdgeMale},
	}))
	if err != nil {
		t.Fatalf("parseTTSVoiceCommandRequest returned error: %v", err)
	}
	if req.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected voice key %q, got %+v", tts.VoiceKeyEdgeMale, req)
	}
}

func TestParsePoolBotInteractionContextHandle(t *testing.T) {
	i := &discordInteractionCreate{Interaction: &discordInteraction{
		Type:      discordInteractionApplicationCommand,
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Member: &discordMember{
			Permissions: discordPermissionAdministrator,
			Roles:       []string{"role-1"},
			User:        &discordUser{ID: "user-1"},
		},
		Data: discordApplicationCommandData{
			Resolved: &discordApplicationCommandInteractionDataResolved{
				Users: map[string]*discordUser{"bot-1": {ID: "bot-1", Bot: true}},
			},
		},
	}}

	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContextHandle returned error: %v", err)
	}
	if ctx.GuildID != "guild-1" || ctx.ChannelID != "channel-1" || ctx.MemberUserID != "user-1" {
		t.Fatalf("unexpected handle context identity fields: %+v", ctx)
	}
	if ctx.MemberPermissions != discordPermissionAdministrator {
		t.Fatalf("unexpected handle member permissions: %d", ctx.MemberPermissions)
	}
	if ctx.ResolvedUsers["bot-1"] == nil {
		t.Fatalf("expected handle resolved users to be populated: %+v", ctx)
	}
}

func TestParsePoolBotInteractionContext(t *testing.T) {
	i := &discordInteractionCreate{Interaction: &discordInteraction{
		Type:      discordInteractionApplicationCommand,
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Member: &discordMember{
			Permissions: discordPermissionManageMessages,
			Roles:       []string{"role-1", "role-2"},
			User:        &discordUser{ID: "user-1"},
		},
		Data: discordApplicationCommandData{
			Resolved: &discordApplicationCommandInteractionDataResolved{
				Users:   map[string]*discordUser{"bot-1": {ID: "bot-1", Bot: true}},
				Members: map[string]*discordMember{"bot-1": {User: &discordUser{ID: "bot-1"}}},
			},
		},
	}}

	ctx, err := parsePoolBotInteractionContextHandle(newCommandInteractionHandleWithIdentity(i, ""))
	if err != nil {
		t.Fatalf("parsePoolBotInteractionContext returned error: %v", err)
	}
	if ctx.GuildID != "guild-1" || ctx.ChannelID != "channel-1" || ctx.MemberUserID != "user-1" {
		t.Fatalf("unexpected context identity fields: %+v", ctx)
	}
	if ctx.MemberPermissions != discordPermissionManageMessages {
		t.Fatalf("unexpected member permissions: %d", ctx.MemberPermissions)
	}
	if len(ctx.MemberRoleIDs) != 2 || ctx.MemberRoleIDs[0] != "role-1" || ctx.MemberRoleIDs[1] != "role-2" {
		t.Fatalf("unexpected member roles: %+v", ctx.MemberRoleIDs)
	}
	if ctx.ResolvedUsers["bot-1"] == nil || ctx.ResolvedMembers["bot-1"] == nil {
		t.Fatalf("expected resolved entities to be populated: %+v", ctx)
	}
}

func TestCheckUserPermissionsContext(t *testing.T) {
	b := newTestBot()
	b.getRoleFn = func(guildID, roleID string) (*discordRole, error) {
		if guildID != "guild-1" || roleID != "role-1" {
			t.Fatalf("unexpected role lookup %q/%q", guildID, roleID)
		}
		return &discordRole{ID: roleID, Name: "풀봇"}, nil
	}

	if !b.checkUserPermissionsContext(poolBotInteractionContext{GuildID: "guild-1", MemberRoleIDs: []string{"role-1"}}) {
		t.Fatal("expected named role to grant user permissions")
	}
	if b.checkUserPermissionsContext(poolBotInteractionContext{GuildID: "guild-1"}) {
		t.Fatal("expected empty role context to be denied")
	}
}

func TestRegisterCommandsDescriptionLengthsFitDiscordLimits(t *testing.T) {
	if len(commands) == 0 {
		t.Fatal("expected at least one registered command")
	}

	var walk func(path string, options []*discordApplicationCommandOption)
	walk = func(path string, options []*discordApplicationCommandOption) {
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

func TestCommandMessageSpecDiscordInteractionResponse(t *testing.T) {
	spec := newCommandEmbedMessageSpec("제목", "설명", 0x123456, true)
	response := spec.discordInteractionResponse(discordInteractionResponseCreateMessageWithSource)
	if response == nil {
		t.Fatal("expected discord interaction response")
	}
	if response.Type != discordInteractionResponseCreateMessageWithSource {
		t.Fatalf("expected discord response type %v, got %v", discordInteractionResponseCreateMessageWithSource, response.Type)
	}
	if response.Data == nil || response.Data.Flags != discordMessageFlagEphemeral {
		t.Fatalf("expected ephemeral discord response, got %+v", response.Data)
	}
	if len(response.Data.Embeds) != 1 || response.Data.Embeds[0].Title != "제목" || response.Data.Embeds[0].Description != "설명" || response.Data.Embeds[0].Color != 0x123456 {
		t.Fatalf("unexpected discord embed payload: %+v", response.Data.Embeds)
	}
}

func TestCommandMessageSpecDisgoPayloads(t *testing.T) {
	spec := newCommandEmbedMessageSpec("제목", "설명", 0x654321, true)
	interaction := disgodiscord.InteractionResponse{
		Type: disgodiscord.InteractionResponseTypeCreateMessage,
		Data: spec.disgoMessageCreate(),
	}
	if interaction.Type != disgodiscord.InteractionResponseTypeCreateMessage {
		t.Fatalf("expected disgo interaction response type %v, got %v", disgodiscord.InteractionResponseTypeCreateMessage, interaction.Type)
	}
	messageCreate, ok := interaction.Data.(disgodiscord.MessageCreate)
	if !ok {
		t.Fatalf("expected disgo interaction data type MessageCreate, got %T", interaction.Data)
	}
	if messageCreate.Flags != disgodiscord.MessageFlagEphemeral {
		t.Fatalf("expected ephemeral disgo interaction flags, got %v", messageCreate.Flags)
	}
	if len(messageCreate.Embeds) != 1 || messageCreate.Embeds[0].Title != "제목" || messageCreate.Embeds[0].Description != "설명" || messageCreate.Embeds[0].Color != 0x654321 {
		t.Fatalf("unexpected disgo interaction embeds: %+v", messageCreate.Embeds)
	}
	followup := disgodiscord.WebhookMessageCreate{
		Embeds: spec.disgoEmbeds(),
		Flags:  spec.disgoFlags(),
	}
	if followup.Flags != disgodiscord.MessageFlagEphemeral {
		t.Fatalf("expected ephemeral disgo followup flags, got %v", followup.Flags)
	}
	if len(followup.Embeds) != 1 || followup.Embeds[0].Title != "제목" {
		t.Fatalf("unexpected disgo followup embeds: %+v", followup.Embeds)
	}
}

func TestCommandInteractionHandleApplicationCommandDataUsesInnerFallback(t *testing.T) {
	handle := commandInteractionHandle{
		inner: &discordInteraction{
			Type: discordInteractionApplicationCommand,
			Data: discordApplicationCommandData{
				Name: "풀봇",
			},
		},
	}

	data, err := handle.applicationCommandData()
	if err != nil {
		t.Fatalf("applicationCommandData returned error: %v", err)
	}
	if data.Name != "풀봇" {
		t.Fatalf("expected command name 풀봇, got %q", data.Name)
	}
}

func TestNewCommandInteractionHandleIdentityFromSessionUserCapturesSelfUserID(t *testing.T) {
	session := newSessionWithUser("poolbot-user")
	handle := newCommandInteractionHandleWithIdentity(&discordInteractionCreate{
		Interaction: &discordInteraction{Type: discordInteractionApplicationCommand},
	}, session.State.User.ID)
	if handle.selfUserID != "poolbot-user" {
		t.Fatalf("expected self user id to be captured, got %q", handle.selfUserID)
	}
}

func TestNewCommandInteractionHandleWithIdentityCapturesSelfUserID(t *testing.T) {
	handle := newCommandInteractionHandleWithIdentity(&discordInteractionCreate{
		Interaction: &discordInteraction{Type: discordInteractionApplicationCommand},
	}, "poolbot-user")
	if handle.selfUserID != "poolbot-user" {
		t.Fatalf("expected self user id to be captured, got %q", handle.selfUserID)
	}
}

func TestCurrentBotUserIDHandlePrefersHandleSelfUserID(t *testing.T) {
	b := newTestBot()
	handle := commandInteractionHandle{selfUserID: "handle-user"}
	if got := b.currentBotUserIDHandle(handle); got != "handle-user" {
		t.Fatalf("expected handle self user id, got %q", got)
	}
}

func TestCurrentBotUserIDHandleDoesNotFallbackToDiscordSessionWhenHandleIdentityMissing(t *testing.T) {
	b := newTestBot()
	handle := commandInteractionHandle{}
	if got := b.currentBotUserIDHandle(handle); got != "" {
		t.Fatalf("expected empty handle user id without owned/handle identity, got %q", got)
	}
}

func TestCurrentBotUserIDHandleFallsBackToOwnedBotIdentityWhenHandleIdentityMissing(t *testing.T) {
	b := newTestBot()
	b.rememberReadyBotUserID("ready-user")
	handle := commandInteractionHandle{}
	if got := b.currentBotUserIDHandle(handle); got != "ready-user" {
		t.Fatalf("expected owned bot identity fallback, got %q", got)
	}
}

func TestCommandMessageSpecDisgoDeferredResponseEphemeral(t *testing.T) {
	spec := commandMessageSpec{Ephemeral: true}
	response := disgodiscord.InteractionResponse{
		Type: disgodiscord.InteractionResponseTypeDeferredCreateMessage,
		Data: spec.disgoMessageCreate(),
	}
	if response.Type != disgodiscord.InteractionResponseTypeDeferredCreateMessage {
		t.Fatalf("expected deferred disgo response type %v, got %v", disgodiscord.InteractionResponseTypeDeferredCreateMessage, response.Type)
	}
	messageCreate, ok := response.Data.(disgodiscord.MessageCreate)
	if !ok {
		t.Fatalf("expected deferred disgo data type MessageCreate, got %T", response.Data)
	}
	if messageCreate.Flags != disgodiscord.MessageFlagEphemeral {
		t.Fatalf("expected deferred disgo ephemeral flag, got %v", messageCreate.Flags)
	}
	if len(messageCreate.Embeds) != 0 {
		t.Fatalf("expected deferred disgo response to have no embeds, got %+v", messageCreate.Embeds)
	}
}
func TestCommandDefinitionsForCartesiaUseExactLegacyOrExpandedChoices(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		want    int
	}{
		{name: "unavailable", want: 3},
		{name: "available", enabled: true, want: 7},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			definitions := commandDefinitionsForCartesia(test.enabled)
			choices := definitions[0].Options[1].Options[1].Options[0].Choices
			if len(choices) != test.want {
				t.Fatalf("expected %d choices, got %+v", test.want, choices)
			}
			for index, legacy := range ttsVoiceChoices {
				if choices[index] != legacy {
					t.Fatalf("legacy choice %d changed: got %+v want %+v", index, choices[index], legacy)
				}
			}
			if test.enabled {
				wantCartesia := []commandOptionChoiceSpec{
					{Name: "Cartesia Haeun", Value: tts.VoiceKeyCartesiaHaeun},
					{Name: "Cartesia Minji", Value: tts.VoiceKeyCartesiaMinji},
					{Name: "Cartesia Taehyun", Value: tts.VoiceKeyCartesiaTaehyun},
					{Name: "Cartesia Jaewon", Value: tts.VoiceKeyCartesiaJaewon},
				}
				for index, want := range wantCartesia {
					if got := choices[index+len(ttsVoiceChoices)]; got != want {
						t.Fatalf("Cartesia choice %d mismatch: got %+v want %+v", index, got, want)
					}
				}
			}
			choices[0].Name = "mutated"
			freshChoices := commandDefinitionsForCartesia(test.enabled)[0].Options[1].Options[1].Options[0].Choices
			if freshChoices[0] != ttsVoiceChoices[0] {
				t.Fatalf("command snapshot mutation leaked into a later registration snapshot: %+v", freshChoices[0])
			}
		})
	}
}

func TestProbeCartesiaVoiceCommandsUsesSafeCapabilityOutcomes(t *testing.T) {
	valid := `{"status":"ready","cartesia":{"status":"ready","configured":true,"requires_network":true,"voices":["cartesia-haeun","cartesia-minji","cartesia-taehyun","cartesia-jaewon"]}}`
	tests := []struct {
		name       string
		statusCode int
		body       string
		want       string
	}{
		{name: "ready", statusCode: http.StatusOK, body: valid, want: "cartesia_command_capability_ready"},
		{name: "not configured", statusCode: http.StatusOK, body: `{"status":"ready","cartesia":{"status":"not_configured","configured":false,"requires_network":true,"voices":["cartesia-haeun","cartesia-minji","cartesia-taehyun","cartesia-jaewon"]}}`, want: "cartesia_command_capability_not_configured"},
		{name: "malformed", statusCode: http.StatusOK, body: `{`, want: "cartesia_command_capability_unavailable"},
		{name: "non 200", statusCode: http.StatusServiceUnavailable, body: `secret response body`, want: "cartesia_command_capability_unavailable"},
		{name: "oversized", statusCode: http.StatusOK, body: strings.Repeat("x", cartesiaCommandReadyResponseMaxBytes+1), want: "cartesia_command_capability_unavailable"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/readyz" {
					t.Fatalf("expected readyz path, got %q", r.URL.Path)
				}
				if r.URL.Query().Get("refresh") != "1" {
					t.Fatalf("expected forced readiness refresh query, got %q", r.URL.RawQuery)
				}
				w.WriteHeader(test.statusCode)
				_, _ = w.Write([]byte(test.body))
			}))
			defer server.Close()

			bot := &Bot{config: &config.Config{TTSSynthBaseURL: server.URL}}
			if got := string(bot.probeCartesiaVoiceCommands(context.Background())); got != test.want {
				t.Fatalf("expected capability outcome %q, got %q", test.want, got)
			}
		})
	}
}
func TestProbeCartesiaVoiceCommandsReportsNetworkFailureAsUnavailable(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	serverURL := server.URL
	server.Close()

	bot := &Bot{config: &config.Config{TTSSynthBaseURL: serverURL}}
	if got := string(bot.probeCartesiaVoiceCommands(context.Background())); got != "cartesia_command_capability_unavailable" {
		t.Fatalf("expected unavailable network outcome, got %q", got)
	}
}
func TestRegisterCommandsPublishesCartesiaSnapshotOnlyAfterSuccessfulOverwrite(t *testing.T) {
	bot := newTestBot()
	bindTestDiscordSession(bot, newSessionWithUser("app-1"))
	bot.probeCartesiaVoiceCommandsFn = func(context.Context) cartesiaCommandCapabilityOutcome {
		return cartesiaCommandCapabilityReady
	}
	bot.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		return nil, fmt.Errorf("overwrite failed")
	}

	if err := bot.registerCommands(); err == nil {
		t.Fatal("expected command overwrite failure")
	}
	if bot.cartesiaVoiceCommandsAvailable() {
		t.Fatal("expected failed overwrite not to publish Cartesia command snapshot")
	}

	bot.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		return []registeredCommand{{ID: "command-1", Name: "풀봇"}}, nil
	}
	if err := bot.registerCommands(); err != nil {
		t.Fatalf("registerCommands returned error: %v", err)
	}
	if !bot.cartesiaVoiceCommandsAvailable() {
		t.Fatal("expected successful overwrite to publish Cartesia command snapshot")
	}
}

func TestTTSVoiceDisplayNameUsesApprovedCartesiaNames(t *testing.T) {
	tests := []struct {
		voiceKey string
		want     string
	}{
		{voiceKey: tts.VoiceKeyCartesiaHaeun, want: "Cartesia Haeun"},
		{voiceKey: tts.VoiceKeyCartesiaMinji, want: "Cartesia Minji"},
		{voiceKey: tts.VoiceKeyCartesiaTaehyun, want: "Cartesia Taehyun"},
		{voiceKey: tts.VoiceKeyCartesiaJaewon, want: "Cartesia Jaewon"},
	}
	for _, test := range tests {
		if got := ttsVoiceDisplayName(test.voiceKey); got != test.want {
			t.Fatalf("voice display name for %q: got %q want %q", test.voiceKey, got, test.want)
		}
	}
}

func TestCartesiaVoiceCommandSnapshotRejectsDisabledVoice(t *testing.T) {
	bot := &Bot{}
	if bot.cartesiaVoiceCommandsAvailable() {
		t.Fatal("expected Cartesia commands to default disabled")
	}
	for _, voiceKey := range []string{
		tts.VoiceKeyCartesiaHaeun,
		tts.VoiceKeyCartesiaMinji,
		tts.VoiceKeyCartesiaTaehyun,
		tts.VoiceKeyCartesiaJaewon,
	} {
		if !isCartesiaTTSVoiceKey(voiceKey) {
			t.Fatalf("expected Cartesia key %q to require an enabled snapshot", voiceKey)
		}
		if bot.ttsVoiceCommandEnabled(voiceKey) {
			t.Fatalf("expected disabled snapshot to reject Cartesia key %q", voiceKey)
		}
	}
	if !bot.ttsVoiceCommandEnabled(tts.VoiceKeyEdgeFemale) {
		t.Fatal("expected disabled Cartesia snapshot to keep legacy voices available")
	}
	bot.setCartesiaVoiceCommandsEnabled(true)
	if !bot.cartesiaVoiceCommandsAvailable() {
		t.Fatal("expected successful command overwrite snapshot to enable Cartesia voices")
	}
	if !bot.ttsVoiceCommandEnabled(tts.VoiceKeyCartesiaHaeun) {
		t.Fatal("expected enabled snapshot to allow Cartesia voices")
	}
}

func TestRefreshCartesiaVoiceCommandsRejectsStaleReadySnapshot(t *testing.T) {
	bot := &Bot{}
	bot.setCartesiaVoiceCommandsEnabled(true)
	bot.probeCartesiaVoiceCommandsFn = func(context.Context) cartesiaCommandCapabilityOutcome {
		return cartesiaCommandCapabilityUnavailable
	}

	if bot.refreshCartesiaVoiceCommands(context.Background()) {
		t.Fatal("expected refreshed unavailable capability to reject Cartesia voice")
	}
	if bot.cartesiaVoiceCommandsAvailable() {
		t.Fatal("expected stale ready snapshot to be cleared")
	}
}
