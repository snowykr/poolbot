package bot

import (
	"errors"
	"strings"
	"testing"
)

func TestOperatorErrorDiagnosticRedactsAuthSchemesAfterSafeCredentialStatus(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed",
		"authorization failed Bearer AUTHFAILED",
		"auth expired Basic AUTHEXPIRED",
		"Proxy-Authenticate challenge Basic PROXYCHALLENGE",
		"token required Bearer TOKENREQUIRED",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	for _, want := range []string{
		"provider failed",
		"authorization failed Bearer <redacted>",
		"auth expired Basic <redacted>",
		"Proxy-Authenticate challenge Basic <redacted>",
		"token required Bearer <redacted>",
		"safe cause preserved",
	} {
		assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, want)
	}
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"AUTHFAILED",
		"AUTHEXPIRED",
		"PROXYCHALLENGE",
		"TOKENREQUIRED",
		"Bearer AUTHFAILED",
		"Basic AUTHEXPIRED",
		"Basic PROXYCHALLENGE",
		"Bearer TOKENREQUIRED",
	})
}
