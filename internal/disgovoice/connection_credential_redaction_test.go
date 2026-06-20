package disgovoice

import (
	"errors"
	"strings"
	"testing"
)

func TestVoiceTransportSafeErrorDetailRedactsCredentialForms(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		want   string
		leaked string
	}{
		{
			name:   "api key key-value",
			raw:    "dial failed api-key=APIKEYSECRET",
			want:   "dial failed api-key=<redacted>",
			leaked: "APIKEYSECRET",
		},
		{
			name:   "api key whitespace",
			raw:    "dial failed api key APIKEYSECRET safe",
			want:   "dial failed api key <redacted> safe",
			leaked: "APIKEYSECRET",
		},
		{
			name:   "api key whitespace basic scheme",
			raw:    "dial failed api key Basic APIKEYSCHEMESECRET safe",
			want:   "dial failed api key Basic <redacted> safe",
			leaked: "APIKEYSCHEMESECRET",
		},
		{
			name:   "api key scheme followed by password label",
			raw:    "dial failed api key Basic password PASSSECRET safe",
			want:   "dial failed api key Basic password <redacted> safe",
			leaked: "PASSSECRET",
		},
		{
			name:   "api key spaced assignment",
			raw:    "dial failed api key = APIKEYSECRET safe",
			want:   "dial failed api key = <redacted> safe",
			leaked: "APIKEYSECRET",
		},
		{
			name:   "access token whitespace",
			raw:    "dial failed access token ACCESSTOKEN safe",
			want:   "dial failed access token <redacted> safe",
			leaked: "ACCESSTOKEN",
		},
		{
			name:   "password whitespace",
			raw:    "dial failed password HUNTER safe",
			want:   "dial failed password <redacted> safe",
			leaked: "HUNTER",
		},
		{
			name:   "token connector",
			raw:    "dial failed token is ALPHAONLY safe",
			want:   "dial failed token is <redacted> safe",
			leaked: "ALPHAONLY",
		},
		{
			name:   "token connector bearer scheme",
			raw:    "dial failed token is Bearer TOKENSCHEMESECRET safe",
			want:   "dial failed token is Bearer <redacted> safe",
			leaked: "TOKENSCHEMESECRET",
		},
		{
			name:   "token connector scheme followed by password label",
			raw:    "dial failed token is Bearer password PASSSECRET safe",
			want:   "dial failed token is Bearer password <redacted> safe",
			leaked: "PASSSECRET",
		},
		{
			name:   "token was connector",
			raw:    "dial failed token was WASSECRET safe",
			want:   "dial failed token was <redacted> safe",
			leaked: "WASSECRET",
		},
		{
			name:   "refresh token connector",
			raw:    "dial failed refresh token value REFRESH safe",
			want:   "dial failed refresh token value <redacted> safe",
			leaked: "REFRESH",
		},
		{
			name:   "adjacent colon credentials",
			raw:    "dial failed token: tok password: PASSSECRET safe",
			want:   "dial failed token: <redacted> password: <redacted> safe",
			leaked: "PASSSECRET",
		},
		{
			name:   "safe credential statuses",
			raw:    "dial failed authorization failed token expired password required safe",
			want:   "dial failed authorization failed token expired password required safe",
			leaked: "impossible-secret-marker",
		},
	}
	assertVoiceTransportRedactionCases(t, tests)
}

func assertVoiceTransportRedactionCases(t *testing.T, tests []struct {
	name   string
	raw    string
	want   string
	leaked string
}) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			detail := voiceTransportSafeErrorDetail(errors.New(tt.raw))
			if detail != tt.want {
				t.Fatalf("expected redacted detail %q, got %q", tt.want, detail)
			}
			if strings.Contains(detail, tt.leaked) {
				t.Fatalf("expected safe detail to avoid raw credential %q, got %q", tt.leaked, detail)
			}
		})
	}
}
