package bot

import (
	"errors"
	"strings"
	"testing"
)

func TestOperatorErrorDiagnosticRedactsWhitespaceSeparatedSecrets(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed status 503",
		"password hunter-42",
		"api-key api-789",
		"token is tok-456",
		"refresh-token value refresh-123",
		"Authorization Bearer authz-789",
		"cookie sid-456",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed status 503")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "<redacted>")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"hunter-42",
		"api-789",
		"tok-456",
		"refresh-123",
		"authz-789",
		"sid-456",
		"Bearer authz-789",
	})
}

func TestOperatorErrorDiagnosticRedactsAllAlphaWhitespaceSecrets(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed status 503",
		"password hunter",
		"token is ALPHAONLY",
		"refresh-token value REFRESHONLY",
		"authorization ALPHAAUTH",
		"cookie SIDONLY",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed status 503")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"hunter",
		"ALPHAONLY",
		"REFRESHONLY",
		"ALPHAAUTH",
		"SIDONLY",
	})
}

func TestOperatorErrorDiagnosticRedactsSpacedAssignmentSecrets(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed status 503",
		"password = hunter",
		"token = ALPHA",
		"api-key = APIKEY",
		"refresh-token = REFRESH",
		"authorization = Bearer AUTHZ",
		"cookie = SID",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed status 503")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"hunter",
		"ALPHA",
		"APIKEY",
		"REFRESH",
		"AUTHZ",
		"Bearer AUTHZ",
		"SID",
	})
}

func TestOperatorErrorDiagnosticRedactsMultiWordCredentialLabels(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed",
		"api key sk-live-123",
		"api key: colon-456",
		"api key = equals-789",
		"access token access-111",
		"refresh token value refresh-222",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"sk-live-123",
		"colon-456",
		"equals-789",
		"access-111",
		"refresh-222",
	})
}

func TestOperatorErrorDiagnosticRedactsNonHTTPProxyUserinfo(t *testing.T) {
	raw := "provider failed socks5://user:PASSSECRET@corp-proxy.local:1080 safe cause preserved"

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"user:PASSSECRET",
		"PASSSECRET",
	})
}

func assertOperatorDiagnosticContains(t *testing.T, detail string, want string) {
	t.Helper()
	if !strings.Contains(detail, want) {
		t.Fatalf("ErrorDetail = %q, want it to contain %q", detail, want)
	}
}

func assertOperatorDiagnosticOmits(t *testing.T, detail string, forbidden []string) {
	t.Helper()
	for _, leak := range forbidden {
		if strings.Contains(detail, leak) {
			t.Fatalf("ErrorDetail leaked %q in %q", leak, detail)
		}
	}
}
