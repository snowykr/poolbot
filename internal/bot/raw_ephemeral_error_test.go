package bot

import (
	"strings"
	"testing"
)

const rawEphemeralSentinel = "upstream https://private.example.test/callback failed token=poolbot-secret path=/home/ubuntu/.env"

func TestRawEphemeralErrorResponseHidesOperationalDetails(t *testing.T) {
	b := &Bot{}
	var descriptions []string
	handle := commandInteractionHandle{
		respondSpecFn: func(spec commandMessageSpec, _ commandInteractionResponseType) error {
			response := spec.discordInteractionResponse(commandInteractionResponseCreateMessage)
			if response.Data != nil && len(response.Data.Embeds) > 0 {
				descriptions = append(descriptions, response.Data.Embeds[0].Description)
			}
			return nil
		},
		followupSpecFn: func(spec commandMessageSpec) (*discordMessage, error) {
			params := spec.discordWebhookParams()
			if params != nil && len(params.Embeds) > 0 {
				descriptions = append(descriptions, params.Embeds[0].Description)
			}
			return &discordMessage{ID: "followup-1"}, nil
		},
	}

	b.respondWithEmbedHandle(handle, "❌ 오류", rawEphemeralSentinel, 0xED4245, true)
	b.followUpWithEmbedHandle(handle, "❌ 오류", rawEphemeralSentinel, 0xED4245)

	if len(descriptions) != 2 {
		t.Fatalf("expected two observable ephemeral descriptions, got %d", len(descriptions))
	}
	for _, description := range descriptions {
		if strings.Contains(description, rawEphemeralSentinel) {
			t.Fatalf("expected raw sentinel to be hidden, got %q", description)
		}
		if strings.Contains(description, "https://private.example.test") ||
			strings.Contains(description, "token=poolbot-secret") ||
			strings.Contains(description, "/home/ubuntu/.env") {
			t.Fatalf("expected private URL/token/path fragments to be hidden, got %q", description)
		}
		if !strings.Contains(description, "명령어 입력을 확인해 주세요.") {
			t.Fatalf("expected safe Korean copy, got %q", description)
		}
	}
}
