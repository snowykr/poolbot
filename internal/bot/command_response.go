package bot

import (
	"context"
	"errors"
	"net"
	"net/http"

	disgodiscord "github.com/disgoorg/disgo/discord"
)

type commandEmbedSpec struct {
	Title       string
	Description string
	Color       int
}

type commandMessageSpec struct {
	Embeds    []commandEmbedSpec
	Ephemeral bool
}

type discordMessageSpec struct {
	Content    string
	Embeds     []discordEmbedSpec
	Components []discordActionRowSpec
	Ephemeral  bool
}

type discordEmbedSpec struct {
	Title       string
	Description string
	URL         string
	Color       int
	Thumbnail   string
	Fields      []discordEmbedFieldSpec
}

type discordEmbedFieldSpec struct {
	Name   string
	Value  string
	Inline bool
}

type discordActionRowSpec struct {
	Buttons      []discordButtonSpec
	StringSelect *discordStringSelectSpec
	TextInput    *discordTextInputSpec
}

type discordButtonStyle int

const (
	discordButtonStylePrimary discordButtonStyle = iota + 1
	discordButtonStyleSecondary
	discordButtonStyleSuccess
	discordButtonStyleDanger
	discordButtonStyleLink
)

type discordButtonSpec struct {
	CustomID string
	Label    string
	Emoji    string
	Style    discordButtonStyle
	URL      string
	Disabled bool
}

type discordStringSelectSpec struct {
	CustomID    string
	Placeholder string
	Options     []discordStringSelectOptionSpec
	MinValues   int
	MaxValues   int
	Disabled    bool
}

type discordStringSelectOptionSpec struct {
	Label       string
	Value       string
	Description string
	Default     bool
}

type discordTextInputStyle int

const (
	discordTextInputStyleShort discordTextInputStyle = iota + 1
	discordTextInputStyleParagraph
)

type discordTextInputSpec struct {
	CustomID    string
	Label       string
	Style       discordTextInputStyle
	Placeholder string
	Required    bool
	MinLength   int
	MaxLength   int
	Value       string
}

type discordModalSpec struct {
	CustomID   string
	Title      string
	Components []discordActionRowSpec
}

type discordMessageRESTErrorKind string

const (
	discordMessageRESTErrorUnknownMessage discordMessageRESTErrorKind = "unknown_message"
	discordMessageRESTErrorUnknownChannel discordMessageRESTErrorKind = "unknown_channel"
	discordMessageRESTErrorForbidden      discordMessageRESTErrorKind = "forbidden"
	discordMessageRESTErrorTransient      discordMessageRESTErrorKind = "transient"
	discordMessageRESTErrorOther          discordMessageRESTErrorKind = "other"
)

func classifyDiscordMessageRESTError(err error) discordMessageRESTErrorKind {
	if err == nil {
		return ""
	}
	info := classifyDiscordAPIError(err)
	if info.hasCode(discordErrCodeUnknownMessage) {
		return discordMessageRESTErrorUnknownMessage
	}
	if info.hasCode(discordErrCodeUnknownChannel) {
		return discordMessageRESTErrorUnknownChannel
	}
	if info.hasCode(discordErrCodeMissingAccess, discordErrCodeMissingPermissions) || info.statusCodeIs(http.StatusForbidden) {
		return discordMessageRESTErrorForbidden
	}
	if info.hasRetryAfter || info.statusCodeIs(http.StatusTooManyRequests) || info.statusCodeAtLeast(http.StatusInternalServerError) {
		return discordMessageRESTErrorTransient
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return discordMessageRESTErrorTransient
	}
	var netErr net.Error
	if errors.As(err, &netErr) && !errors.Is(err, context.Canceled) {
		return discordMessageRESTErrorTransient
	}
	return discordMessageRESTErrorOther
}

func newCommandEmbedMessageSpec(title, description string, color int, ephemeral bool) commandMessageSpec {
	return commandMessageSpec{
		Embeds: []commandEmbedSpec{{
			Title:       title,
			Description: description,
			Color:       color,
		}},
		Ephemeral: ephemeral,
	}
}

func (s commandMessageSpec) toDiscordMessageSpec() discordMessageSpec {
	embeds := make([]discordEmbedSpec, 0, len(s.Embeds))
	for _, embed := range s.Embeds {
		embeds = append(embeds, discordEmbedSpec{Title: embed.Title, Description: embed.Description, Color: embed.Color})
	}
	return discordMessageSpec{Embeds: embeds, Ephemeral: s.Ephemeral}
}

func (s commandMessageSpec) disgoMessageCreate() disgodiscord.MessageCreate {
	return s.toDiscordMessageSpec().disgoMessageCreate()
}

func (s commandMessageSpec) disgoEmbeds() []disgodiscord.Embed {
	return s.toDiscordMessageSpec().disgoEmbeds()
}

func (s commandMessageSpec) disgoFlags() disgodiscord.MessageFlags {
	return s.toDiscordMessageSpec().disgoFlags()
}

func (s discordMessageSpec) toCommandMessageSpec() commandMessageSpec {
	return commandMessageSpec{
		Embeds:    commandEmbedsFromDiscordEmbeds(s.Embeds),
		Ephemeral: s.Ephemeral,
	}
}

func (s discordMessageSpec) disgoMessageCreate() disgodiscord.MessageCreate {
	return disgodiscord.MessageCreate{
		Content:    s.Content,
		Embeds:     s.disgoEmbeds(),
		Components: s.disgoComponents(),
		Flags:      s.disgoFlags(),
	}
}

func (s discordMessageSpec) disgoMessageUpdate() disgodiscord.MessageUpdate {
	embeds := s.disgoEmbeds()
	components := s.disgoComponents()
	if embeds == nil {
		embeds = []disgodiscord.Embed{}
	}
	if components == nil {
		components = []disgodiscord.LayoutComponent{}
	}
	content := s.Content
	return disgodiscord.MessageUpdate{
		Content:    &content,
		Embeds:     &embeds,
		Components: &components,
	}
}

func (s discordMessageSpec) disgoEmbeds() []disgodiscord.Embed {
	if len(s.Embeds) == 0 {
		return nil
	}
	embeds := make([]disgodiscord.Embed, 0, len(s.Embeds))
	for _, embed := range s.Embeds {
		converted := disgodiscord.Embed{
			Title:       embed.Title,
			Description: embed.Description,
			URL:         embed.URL,
			Color:       embed.Color,
		}
		if embed.Thumbnail != "" {
			converted.Thumbnail = &disgodiscord.EmbedResource{URL: embed.Thumbnail}
		}
		for _, field := range embed.Fields {
			inline := field.Inline
			converted.Fields = append(converted.Fields, disgodiscord.EmbedField{Name: field.Name, Value: field.Value, Inline: &inline})
		}
		embeds = append(embeds, converted)
	}
	return embeds
}

func (s discordMessageSpec) disgoFlags() disgodiscord.MessageFlags {
	if s.Ephemeral {
		return disgodiscord.MessageFlagEphemeral
	}
	return 0
}

func (s discordMessageSpec) disgoComponents() []disgodiscord.LayoutComponent {
	if len(s.Components) == 0 {
		return nil
	}
	components := make([]disgodiscord.LayoutComponent, 0, len(s.Components))
	for _, row := range s.Components {
		components = append(components, row.disgoActionRow())
	}
	return components
}

func (s discordModalSpec) disgoModalCreate() disgodiscord.ModalCreate {
	components := make([]disgodiscord.LayoutComponent, 0, len(s.Components))
	for _, row := range s.Components {
		components = append(components, row.disgoModalComponent())
	}
	return disgodiscord.ModalCreate{CustomID: s.CustomID, Title: s.Title, Components: components}
}

func (r discordActionRowSpec) disgoActionRow() disgodiscord.ActionRowComponent {
	interactive := make([]disgodiscord.InteractiveComponent, 0, len(r.Buttons)+1)
	for _, button := range r.Buttons {
		interactive = append(interactive, button.disgoButton())
	}
	if r.StringSelect != nil {
		interactive = append(interactive, r.StringSelect.disgoStringSelect())
	}
	if r.TextInput != nil {
		interactive = append(interactive, r.TextInput.disgoTextInput())
	}
	return disgodiscord.NewActionRow(interactive...)
}

func (r discordActionRowSpec) disgoModalComponent() disgodiscord.LayoutComponent {
	if r.TextInput != nil {
		return disgodiscord.NewLabel(r.TextInput.Label, r.TextInput.disgoTextInput())
	}
	return r.disgoActionRow()
}

func (b discordButtonSpec) disgoButton() disgodiscord.ButtonComponent {
	button := disgodiscord.NewButton(disgodiscord.ButtonStyle(b.Style), b.Label, b.CustomID, b.URL, 0)
	if b.Emoji != "" {
		button = button.WithEmoji(disgodiscord.ComponentEmoji{Name: b.Emoji})
	}
	return button.WithDisabled(b.Disabled)
}

func (s discordStringSelectSpec) disgoStringSelect() disgodiscord.StringSelectMenuComponent {
	options := make([]disgodiscord.StringSelectMenuOption, 0, len(s.Options))
	for _, option := range s.Options {
		converted := disgodiscord.NewStringSelectMenuOption(option.Label, option.Value)
		if option.Description != "" {
			converted = converted.WithDescription(option.Description)
		}
		converted = converted.WithDefault(option.Default)
		options = append(options, converted)
	}
	selectMenu := disgodiscord.NewStringSelectMenu(s.CustomID, s.Placeholder, options...).WithDisabled(s.Disabled)
	if s.MinValues >= 0 {
		selectMenu = selectMenu.WithMinValues(s.MinValues)
	}
	if s.MaxValues > 0 {
		selectMenu = selectMenu.WithMaxValues(s.MaxValues)
	}
	return selectMenu
}

func (t discordTextInputSpec) disgoTextInput() disgodiscord.TextInputComponent {
	input := disgodiscord.NewTextInput(t.CustomID, disgodiscord.TextInputStyle(t.Style)).
		WithPlaceholder(t.Placeholder).
		WithRequired(t.Required).
		WithValue(t.Value)
	if t.MinLength > 0 {
		input = input.WithMinLength(t.MinLength)
	}
	if t.MaxLength > 0 {
		input = input.WithMaxLength(t.MaxLength)
	}
	return input
}
