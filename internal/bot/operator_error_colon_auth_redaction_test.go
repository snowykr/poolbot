package bot

import (
	"errors"
	"strings"
	"testing"
)

func TestOperatorErrorDiagnosticRedactsColonCredentialAuthSchemes(t *testing.T) {
	raw := strings.Join([]string{
		"provider failed",
		"token: Bearer COLONBEARER",
		"api-key: Basic COLONBASIC",
		"safe cause preserved",
	}, " ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "provider failed")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "token: <redacted>")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "api-key: <redacted>")
	assertOperatorDiagnosticContains(t, diagnostic.ErrorDetail, "safe cause preserved")
	assertOperatorDiagnosticOmits(t, diagnostic.ErrorDetail, []string{
		"COLONBEARER",
		"COLONBASIC",
		"Bearer COLONBEARER",
		"Basic COLONBASIC",
	})
}
