package bot

import (
	"strings"
	"testing"
)

func TestCommandSchemaIncludesMusicCommands(t *testing.T) {
	root := commandDefinitions[0]
	var musicGroup *commandOptionSpec
	for index := range root.Options {
		if root.Options[index].Name == "음악" {
			musicGroup = &root.Options[index]
			break
		}
	}
	if musicGroup == nil {
		t.Fatal("expected 음악 command group to exist")
	}
	if musicGroup.Type != commandOptionTypeSubCommandGroup {
		t.Fatalf("expected 음악 to be subcommand group, got %s", musicGroup.Type)
	}

	subcommands := map[string]commandOptionSpec{}
	for _, option := range musicGroup.Options {
		subcommands[option.Name] = option
	}
	for _, name := range []string{"재생", "정지", "건너뛰기", "대기열", "현재곡"} {
		if _, ok := subcommands[name]; !ok {
			t.Fatalf("expected 음악 %s subcommand", name)
		}
	}

	play := subcommands["재생"]
	if len(play.Options) != 1 {
		t.Fatalf("expected 재생 to have one option, got %+v", play.Options)
	}
	query := play.Options[0]
	if query.Type != commandOptionTypeString || query.Name != "검색어" || !query.Required {
		t.Fatalf("unexpected 재생 검색어 option: %+v", query)
	}
}

func TestMusicCommandRejectsEmptyQuery(t *testing.T) {
	b := &Bot{}
	var title string
	var description string
	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, _ commandInteractionResponseType) error {
		if len(spec.Embeds) == 1 {
			title = spec.Embeds[0].Title
			description = spec.Embeds[0].Description
		}
		return nil
	}

	b.handlePoolBotCommandInvocationHandle(commandInteractionHandle{}, poolBotInteractionContext{GuildID: "guild-1"}, poolBotCommandInvocation{
		PrimaryName: "음악",
		LeafName:    "재생",
		Options: newCommandOptions([]*discordApplicationCommandDataOption{
			newStringOption("검색어", "   "),
		}),
	})

	if title != "❌ 오류" {
		t.Fatalf("expected error title, got %q", title)
	}
	if !strings.Contains(description, "검색어") {
		t.Fatalf("expected query validation message, got %q", description)
	}
}
