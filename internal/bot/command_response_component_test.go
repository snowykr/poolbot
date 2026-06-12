package bot

import (
	"context"
	"net/http"
	"testing"

	disgodiscord "github.com/disgoorg/disgo/discord"
)

func TestDiscordMessageSpecMapsRichEmbedComponentsAndModal(t *testing.T) {
	spec := discordMessageSpec{
		Embeds: []discordEmbedSpec{{
			Title:       "Track title",
			Description: "Track description",
			URL:         "https://example.com/watch?v=track",
			Thumbnail:   "https://example.com/thumb.jpg",
			Color:       0x5865F2,
			Fields: []discordEmbedFieldSpec{{
				Name:   "Duration",
				Value:  "3:21",
				Inline: true,
			}},
		}},
		Components: []discordActionRowSpec{
			{Buttons: []discordButtonSpec{
				{CustomID: "music:ctrl:prev", Emoji: "⏮️", Style: discordButtonStyleSecondary},
				{CustomID: "music:ctrl:toggle", Emoji: "▶️", Style: discordButtonStylePrimary},
				{CustomID: "music:ctrl:stop", Emoji: "⏹️", Style: discordButtonStyleDanger},
				{CustomID: "music:ctrl:next", Emoji: "⏭️", Style: discordButtonStyleSecondary, Disabled: true},
			}},
			{Buttons: []discordButtonSpec{{CustomID: "music:add", Label: "음악 추가", Style: discordButtonStyleSuccess}}},
			{StringSelect: &discordStringSelectSpec{
				CustomID:    "music:queue:7",
				Placeholder: "대기열",
				MinValues:   1,
				MaxValues:   1,
				Options: []discordStringSelectOptionSpec{{
					Label:       "Queued track",
					Value:       "7:item-1",
					Description: "3:21 uploader requester",
				}},
			}},
		},
		Ephemeral: true,
	}

	message := spec.disgoMessageCreate()
	if message.Flags != disgodiscord.MessageFlagEphemeral {
		t.Fatalf("message flags = %v, want ephemeral", message.Flags)
	}
	if len(message.Embeds) != 1 || message.Embeds[0].URL != "https://example.com/watch?v=track" {
		t.Fatalf("unexpected embeds: %+v", message.Embeds)
	}
	if message.Embeds[0].Thumbnail == nil || message.Embeds[0].Thumbnail.URL != "https://example.com/thumb.jpg" {
		t.Fatalf("unexpected thumbnail: %+v", message.Embeds[0].Thumbnail)
	}
	if len(message.Embeds[0].Fields) != 1 || message.Embeds[0].Fields[0].Inline == nil || !*message.Embeds[0].Fields[0].Inline {
		t.Fatalf("unexpected embed fields: %+v", message.Embeds[0].Fields)
	}
	if len(message.Components) != 3 {
		t.Fatalf("component rows = %d, want 3", len(message.Components))
	}
	row1, ok := message.Components[0].(disgodiscord.ActionRowComponent)
	if !ok {
		t.Fatalf("row 1 type = %T, want ActionRowComponent", message.Components[0])
	}
	if len(row1.Components) != 4 {
		t.Fatalf("row 1 components = %d, want 4", len(row1.Components))
	}
	button, ok := row1.Components[1].(disgodiscord.ButtonComponent)
	if !ok {
		t.Fatalf("transport component type = %T, want ButtonComponent", row1.Components[1])
	}
	if button.CustomID != "music:ctrl:toggle" || button.Emoji == nil || button.Emoji.Name != "▶️" {
		t.Fatalf("unexpected toggle button: %+v", button)
	}
	row3, ok := message.Components[2].(disgodiscord.ActionRowComponent)
	if !ok || len(row3.Components) != 1 {
		t.Fatalf("unexpected row 3: %#v", message.Components[2])
	}
	selectMenu, ok := row3.Components[0].(disgodiscord.StringSelectMenuComponent)
	if !ok {
		t.Fatalf("queue component type = %T, want StringSelectMenuComponent", row3.Components[0])
	}
	if selectMenu.CustomID != "music:queue:7" || len(selectMenu.Options) != 1 || selectMenu.Options[0].Value != "7:item-1" {
		t.Fatalf("unexpected select menu: %+v", selectMenu)
	}

	modal := discordModalSpec{
		CustomID: "music:add_modal",
		Title:    "음악 추가",
		Components: []discordActionRowSpec{{TextInput: &discordTextInputSpec{
			CustomID:    "query",
			Label:       "검색어 또는 URL",
			Style:       discordTextInputStyleShort,
			Placeholder: "YouTube 검색어 또는 URL",
			Required:    true,
			MaxLength:   200,
		}}},
	}.disgoModalCreate()
	if modal.CustomID != "music:add_modal" || modal.Title != "음악 추가" || len(modal.Components) != 1 {
		t.Fatalf("unexpected modal: %+v", modal)
	}
	label, ok := modal.Components[0].(disgodiscord.LabelComponent)
	if !ok {
		t.Fatalf("modal component type = %T, want LabelComponent", modal.Components[0])
	}
	if label.Label != "검색어 또는 URL" {
		t.Fatalf("modal label = %q, want search label", label.Label)
	}
	if input, ok := label.Component.(disgodiscord.TextInputComponent); !ok || input.CustomID != "query" || input.MaxLength != 200 {
		t.Fatalf("unexpected modal input: %#v", label.Component)
	}
}

func TestDiscordMessageSpecUpdateCanClearContent(t *testing.T) {
	update := discordMessageSpec{
		Embeds: []discordEmbedSpec{{Title: "panel"}},
	}.disgoMessageUpdate()
	if update.Content == nil {
		t.Fatal("expected message update content pointer to be set so edits can clear stale content")
	}
	if *update.Content != "" {
		t.Fatalf("update content = %q, want empty string", *update.Content)
	}
	if update.Embeds == nil || len(*update.Embeds) != 1 {
		t.Fatalf("update embeds = %#v, want one embed", update.Embeds)
	}
	if update.Components == nil || len(*update.Components) != 0 {
		t.Fatalf("update components = %#v, want explicit empty components", update.Components)
	}
}

func TestDiscordStringSelectOmitsEmptyOptionDescription(t *testing.T) {
	selectMenu := discordStringSelectSpec{
		CustomID:    "music:search:select:session-1",
		Placeholder: "검색 결과 선택",
		Options: []discordStringSelectOptionSpec{
			{Label: "Title only", Value: "0"},
			{Label: "With metadata", Value: "1", Description: "3:21 artist"},
		},
		MinValues: 1,
		MaxValues: 1,
	}.disgoStringSelect()

	if len(selectMenu.Options) != 2 {
		t.Fatalf("options = %d, want 2", len(selectMenu.Options))
	}
	if selectMenu.Options[0].Description != "" {
		t.Fatalf("empty description option = %q, want omitted/empty", selectMenu.Options[0].Description)
	}
	if selectMenu.Options[1].Description != "3:21 artist" {
		t.Fatalf("metadata description = %q, want preserved", selectMenu.Options[1].Description)
	}
}

func TestCommandInteractionResponseTypesIncludeComponentsAndModals(t *testing.T) {
	if got := commandInteractionResponseDeferredUpdateMessage.discord(); got != discordInteractionResponseDeferredUpdateMessage {
		t.Fatalf("deferred update discord response type = %d", got)
	}
	if got := commandInteractionResponseUpdateMessage.discord(); got != discordInteractionResponseUpdateMessage {
		t.Fatalf("update discord response type = %d", got)
	}
	if got := commandInteractionResponseModal.discord(); got != discordInteractionResponseModal {
		t.Fatalf("modal discord response type = %d", got)
	}
}

func TestClassifyDiscordMessageRESTError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want discordMessageRESTErrorKind
	}{
		{name: "unknown message", err: terminalChannelLookupError(http.StatusNotFound, discordErrCodeUnknownMessage, "Unknown Message"), want: discordMessageRESTErrorUnknownMessage},
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel"), want: discordMessageRESTErrorUnknownChannel},
		{name: "forbidden", err: terminalChannelLookupError(http.StatusForbidden, discordErrCodeMissingPermissions, "Missing Permissions"), want: discordMessageRESTErrorForbidden},
		{name: "transient", err: terminalChannelLookupError(http.StatusBadGateway, 0, "Bad Gateway"), want: discordMessageRESTErrorTransient},
		{name: "rate limited without retry header", err: terminalChannelLookupError(http.StatusTooManyRequests, 0, "rate limited"), want: discordMessageRESTErrorTransient},
		{name: "network timeout", err: context.DeadlineExceeded, want: discordMessageRESTErrorTransient},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := classifyDiscordMessageRESTError(test.err); got != test.want {
				t.Fatalf("classifyDiscordMessageRESTError() = %q, want %q", got, test.want)
			}
		})
	}
}
