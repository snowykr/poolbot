package bot

import (
	"strings"
	"testing"
)

func TestFollowUpWithEmbedPreservesSafeMusicTokenConfigGuidance(t *testing.T) {
	b := &Bot{}
	var descriptions []string
	handle := commandInteractionHandle{
		followupSpecFn: func(spec commandMessageSpec) (*discordMessage, error) {
			params := spec.discordWebhookParams()
			if params != nil && len(params.Embeds) > 0 {
				descriptions = append(descriptions, params.Embeds[0].Description)
			}
			return &discordMessage{ID: "followup-1"}, nil
		},
	}

	b.followUpWithEmbedHandle(handle, "❌ 오류", musicAdmissionErrorMessage(errMusicDiscordTokenUnconfigured), 0xED4245)

	if len(descriptions) != 1 {
		t.Fatalf("expected one observable ephemeral description, got %d", len(descriptions))
	}
	description := descriptions[0]
	if !strings.Contains(description, "MUSIC_DISCORD_TOKEN") {
		t.Fatalf("expected actionable MUSIC_DISCORD_TOKEN guidance to be preserved, got %q", description)
	}
	if strings.Contains(description, "명령어 입력을 확인해 주세요.") {
		t.Fatalf("expected specific config guidance, got generic input error %q", description)
	}
}

func TestEphemeralErrorDescriptionHidesCredentialTokenValues(t *testing.T) {
	for _, description := range []string{
		"invalid token poolbot-secret",
		"discord token abc123",
		"token\tabc123",
		"token\nabc123",
		"token : abc123",
		"token is abc123",
		"token value abc123",
	} {
		t.Run(description, func(t *testing.T) {
			got := sanitizeEphemeralErrorDescription("❌ 오류", description, true)
			if got != commandInputErrorMessage {
				t.Fatalf("sanitizeEphemeralErrorDescription(%q) = %q, want generic input error", description, got)
			}
		})
	}
}

func TestEphemeralErrorDescriptionPreservesSafeTokenIdentifierGuidance(t *testing.T) {
	description := "MUSIC_DISCORD_TOKEN 환경 변수를 설정한 뒤 다시 시도해 주세요."

	got := sanitizeEphemeralErrorDescription("❌ 오류", description, true)
	if got != description {
		t.Fatalf("sanitizeEphemeralErrorDescription() = %q, want %q", got, description)
	}
}
