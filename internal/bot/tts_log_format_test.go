package bot

import (
	stdErrors "errors"
	"strings"
	"testing"
)

func TestTTSProseErrorDiagnosticPreservesQuotedMultiwordFields(t *testing.T) {
	err := stdErrors.New("disconnect failed event=voice_close reason=network https://stream.example/videoplayback?token=SECRET path=/tmp/poolbot/SECRET.sock")

	line := formatTTSProseErrorDiagnostic(err)

	for _, want := range []string{
		`error_class="tts_disconnect_failure"`,
		`error_detail="disconnect failed event=voice_close reason=network http://<redacted_url> path=<path>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected prose diagnostic to preserve %q, got %s", want, line)
		}
	}
	for _, leaked := range []string{"token=SECRET", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("expected prose diagnostic to redact %q, got %s", leaked, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}
