package bot

import (
	"strings"
	"testing"
)

func TestSanitizeMusicLogStringRedactsDiscordBotSchemeCredentials(t *testing.T) {
	token := strings.Join([]string{"MTIzNDU2Nzg5MDEyMzQ1Njc4", "GabcdE", "abcdefghijklmnopqrstuvwxyz0123456789ab"}, ".")

	tests := []struct {
		name  string
		input string
	}{
		{name: "authorization header", input: "request failed: Authorization: Bot " + token},
		{name: "authorization key value", input: "request failed authorization=Bot " + token + " status 401"},
		{name: "token header", input: "gateway identify rejected token: Bot " + token},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := sanitizeMusicLogString(test.input)
			if strings.Contains(got, token) {
				t.Fatalf("sanitized output still contains the bot token: %q", got)
			}
		})
	}
}
