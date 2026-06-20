package bot

import (
	"errors"
	"strings"
	"testing"
)

func TestOperatorErrorDiagnosticRedactsAuthorizationSchemeConnectors(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed",
		"authorization is Basic BASICZ",
		"authorization value Bearer VALUEB",
		"auth Bearer AUTHBEARER",
		"auth: Basic AUTHCOLON",
		"auth=Bearer AUTHEQUALS",
		"auth = Basic AUTHSPACED",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"BASICZ",
		"VALUEB",
		"AUTHBEARER",
		"AUTHCOLON",
		"AUTHEQUALS",
		"AUTHSPACED",
		"Basic BASICZ",
		"Bearer VALUEB",
		"Bearer AUTHBEARER",
		"Basic AUTHCOLON",
		"Bearer AUTHEQUALS",
		"Basic AUTHSPACED",
	})
}

func TestOperatorErrorDiagnosticRedactsCredentialLabelAuthSchemes(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed",
		"token is Bearer TOKENBEARER",
		"api key Basic APIKEYBASIC",
		"password Bearer PASSBEARER",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "token is Bearer <redacted>")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "api key Basic <redacted>")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "password Bearer <redacted>")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"TOKENBEARER",
		"APIKEYBASIC",
		"PASSBEARER",
		"Bearer TOKENBEARER",
		"Basic APIKEYBASIC",
		"Bearer PASSBEARER",
	})
}

func TestOperatorErrorDiagnosticRedactsProxyAuthorizationWhitespaceSchemes(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed",
		"Proxy-Authorization Bearer PROXYBEARER",
		"Proxy-Authenticate Basic PROXYBASIC",
		"WWW-Authenticate Bearer WWWBEARER",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	for _, want := range []string{
		"Proxy-Authorization Bearer <redacted>",
		"Proxy-Authenticate Basic <redacted>",
		"WWW-Authenticate Bearer <redacted>",
	} {
		assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, want)
	}
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"PROXYBEARER",
		"PROXYBASIC",
		"WWWBEARER",
		"Bearer PROXYBEARER",
		"Basic PROXYBASIC",
		"Bearer WWWBEARER",
	})
}

func TestOperatorErrorDiagnosticPreservesSafeAuthenticateProse(t *testing.T) {
	raw := "provider failed unable to authenticate user safe cause preserved"

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	if diagnostic.ErrorDetail != raw {
		t.Fatalf("ErrorDetail = %q, want %q", diagnostic.ErrorDetail, raw)
	}
}

func TestOperatorErrorDiagnosticRedactsDigestAuthorizationChallenges(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		forbidden []string
	}{
		{
			name: "authorization digest header",
			raw:  `provider failed Authorization: Digest username="poolbot", nonce="NONCESECRET", response="RESPONSESECRET"; safe cause preserved`,
			forbidden: []string{
				`username="poolbot"`,
				"NONCESECRET",
				"RESPONSESECRET",
			},
		},
		{
			name: "proxy authorization digest header",
			raw:  `provider failed Proxy-Authorization: Digest username="proxy", nonce="PROXYNONCE", response="PROXYRESPONSE"; safe cause preserved`,
			forbidden: []string{
				`username="proxy"`,
				"PROXYNONCE",
				"PROXYRESPONSE",
			},
		},
		{
			name: "authorization digest assignment",
			raw:  `provider failed authorization=Digest username="poolbot", nonce="KVNONCE", response="KVRESPONSE"; safe cause preserved`,
			forbidden: []string{
				`username="poolbot"`,
				"KVNONCE",
				"KVRESPONSE",
			},
		},
		{
			name: "authorization digest whitespace",
			raw:  `provider failed authorization Digest username="poolbot", nonce="WSPNONCE", response="WSPRESPONSE"; safe cause preserved`,
			forbidden: []string{
				`username="poolbot"`,
				"WSPNONCE",
				"WSPRESPONSE",
			},
		},
		{
			name: "www authenticate digest header",
			raw:  `provider failed WWW-Authenticate: Digest realm="pool", nonce="WWWNONCE", response="WWWRESPONSE"; safe cause preserved`,
			forbidden: []string{
				`realm="pool"`,
				"WWWNONCE",
				"WWWRESPONSE",
			},
		},
		{
			name: "proxy authenticate digest header",
			raw:  `provider failed Proxy-Authenticate: Digest realm="proxy", nonce="PAUTHNONCE", response="PAUTHRESPONSE"; safe cause preserved`,
			forbidden: []string{
				`realm="proxy"`,
				"PAUTHNONCE",
				"PAUTHRESPONSE",
			},
		},
		{
			name: "www authenticate digest whitespace",
			raw:  `provider failed WWW-Authenticate Digest realm="pool", nonce="WWWWSPNONCE", response="WWWWSPRESPONSE"; safe cause preserved`,
			forbidden: []string{
				`realm="pool"`,
				"WWWWSPNONCE",
				"WWWWSPRESPONSE",
			},
		},
		{
			name: "proxy authenticate digest whitespace",
			raw:  `provider failed Proxy-Authenticate Digest realm="proxy", nonce="PAUTHWSPNONCE", response="PAUTHWSPRESPONSE"; safe cause preserved`,
			forbidden: []string{
				`realm="proxy"`,
				"PAUTHWSPNONCE",
				"PAUTHWSPRESPONSE",
			},
		},
		{
			name: "www authenticate basic header",
			raw:  `provider failed WWW-Authenticate: Basic BASICSECRET safe cause preserved`,
			forbidden: []string{
				"BASICSECRET",
				"Basic BASICSECRET",
			},
		},
		{
			name: "proxy authenticate bearer header",
			raw:  `provider failed Proxy-Authenticate: Bearer BEARERSECRET safe cause preserved`,
			forbidden: []string{
				"BEARERSECRET",
				"Bearer BEARERSECRET",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			diagnostic := newOperatorErrorDiagnostic(errors.New(tt.raw), tt.raw)

			assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed")
			assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
			assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, tt.forbidden)
		})
	}
}

func TestOperatorErrorDiagnosticPreservesSafeCredentialStatusesAfterRedaction(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed",
		"password hunter",
		"authorization failed",
		"token expired",
		"password required",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	for _, want := range []string{
		"authorization failed",
		"token expired",
		"password required",
		"safe cause preserved",
	} {
		assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, want)
	}
}

func TestOperatorErrorDiagnosticRedactsAdjacentAndHeaderSecrets(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed status 503",
		"token: tok-123 secret: marker-456",
		"Authorization: Basic not-a-real-basic-token",
		"Cookie: sid=abc123; csrf=def456",
		"authorization authz-789",
		"token was next-987",
		"password was pass-999",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed status 503")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"tok-123",
		"marker-456",
		"not-a-real-basic-token",
		"abc123",
		"def456",
		"authz-789",
		"next-987",
		"pass-999",
	})
}

func TestOperatorErrorDiagnosticPreservesSafeCredentialContext(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed status 503",
		"authentication failed",
		"authorization failed",
		"token expired",
		"password required",
		"authorization failed.",
		"token expired.",
		"password required.",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	if diagnostic.ErrorDetail != raw {
		t.Fatalf("ErrorDetail = %q, want %q", diagnostic.ErrorDetail, raw)
	}
}
