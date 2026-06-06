package bot

import (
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

func (s commandMessageSpec) disgoMessageCreate() disgodiscord.MessageCreate {
	return disgodiscord.MessageCreate{
		Embeds: s.disgoEmbeds(),
		Flags:  s.disgoFlags(),
	}
}

func (s commandMessageSpec) disgoEmbeds() []disgodiscord.Embed {
	if len(s.Embeds) == 0 {
		return nil
	}
	embeds := make([]disgodiscord.Embed, 0, len(s.Embeds))
	for _, embed := range s.Embeds {
		embeds = append(embeds, disgodiscord.Embed{
			Title:       embed.Title,
			Description: embed.Description,
			Color:       embed.Color,
		})
	}
	return embeds
}

func (s commandMessageSpec) disgoFlags() disgodiscord.MessageFlags {
	if s.Ephemeral {
		return disgodiscord.MessageFlagEphemeral
	}
	return 0
}
