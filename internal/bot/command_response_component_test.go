package bot

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"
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

func TestDisgoRuntimeClassifiesMessageRESTError(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		code   disgorest.JSONErrorCode
		want   discordMessageRESTErrorKind
	}{
		{
			name:   "unknown message",
			status: http.StatusNotFound,
			body:   `{"code":10008,"message":"Unknown Message"}`,
			code:   disgorest.JSONErrorCodeUnknownMessage,
			want:   discordMessageRESTErrorUnknownMessage,
		},
		{
			name:   "unknown channel",
			status: http.StatusNotFound,
			body:   `{"code":10003,"message":"Unknown Channel"}`,
			code:   disgorest.JSONErrorCodeUnknownChannel,
			want:   discordMessageRESTErrorUnknownChannel,
		},
		{
			name:   "not found without a resource code",
			status: http.StatusNotFound,
			body:   `{"code":0,"message":"404: Not Found"}`,
			want:   discordMessageRESTErrorOther,
		},
		{
			name:   "missing permissions",
			status: http.StatusForbidden,
			body:   `{"code":50013,"message":"Missing Permissions"}`,
			code:   disgorest.JSONErrorCodeLackPermissionsToPerformAction,
			want:   discordMessageRESTErrorForbidden,
		},
		{
			name:   "missing access",
			status: http.StatusForbidden,
			body:   `{"code":50001,"message":"Missing Access"}`,
			code:   disgorest.JSONErrorCodeMissingAccess,
			want:   discordMessageRESTErrorForbidden,
		},
		{
			name:   "forbidden without a Discord code",
			status: http.StatusForbidden,
			body:   "Forbidden",
			want:   discordMessageRESTErrorForbidden,
		},
		{
			name:   "bad gateway with a non-JSON body",
			status: http.StatusBadGateway,
			body:   "Bad Gateway",
			want:   discordMessageRESTErrorTransient,
		},
		{
			name:   "rate limited without retry header",
			status: http.StatusTooManyRequests,
			body:   `{"message":"You are being rate limited.","retry_after":0.25,"global":false}`,
			want:   discordMessageRESTErrorTransient,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			transport := messageRESTRoundTripper(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodDelete || req.URL.Path != "/channels/123/messages/456" {
					t.Fatalf("unexpected message request: %s %s", req.Method, req.URL.Path)
				}
				response := httptest.NewRecorder()
				response.WriteHeader(test.status)
				response.WriteString(test.body)
				return response.Result(), nil
			})
			client := disgorest.NewClient("",
				disgorest.WithURL("https://discord.invalid"),
				disgorest.WithHTTPClient(&http.Client{Transport: transport}),
				disgorest.WithRateLimiter(disgorest.NewNoopRateLimiter()),
			)
			runtime := newDisgoRuntime(&disgobot.Client{Rest: disgorest.New(client)})

			err := runtime.ChannelMessageDelete("123", "456")
			var restErr *disgorest.Error
			if !errors.As(err, &restErr) || restErr == nil || restErr.Response == nil {
				t.Fatalf("ChannelMessageDelete() error = %T %v, want a Disgo REST error with an HTTP response", err, err)
			}
			if restErr.Response.StatusCode != test.status || restErr.Code != test.code {
				t.Fatalf("decoded status/code = %d/%d, want %d/%d", restErr.Response.StatusCode, restErr.Code, test.status, test.code)
			}
			if got := runtime.ClassifyMessageRESTError(err); got != test.want {
				t.Errorf("ClassifyMessageRESTError() = %q, want %q", got, test.want)
			}
			if got := runtime.ClassifyMessageRESTError(fmt.Errorf("delete panel message: %w", err)); got != test.want {
				t.Errorf("ClassifyMessageRESTError(wrapped) = %q, want %q", got, test.want)
			}
		})
	}
}

func TestClassifyDiscordMessageRESTErrorDeadlineExceeded(t *testing.T) {
	if got := classifyDiscordMessageRESTError(context.DeadlineExceeded); got != discordMessageRESTErrorTransient {
		t.Fatalf("classifyDiscordMessageRESTError(deadline exceeded) = %q, want %q", got, discordMessageRESTErrorTransient)
	}
}

type messageRESTRoundTripper func(*http.Request) (*http.Response, error)

func (f messageRESTRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}
