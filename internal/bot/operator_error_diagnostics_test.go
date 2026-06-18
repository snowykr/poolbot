package bot

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func TestOperatorErrorDiagnosticSanitizesDetail(t *testing.T) {
	raw := strings.Join([]string{
		"stream failed: proxy route failed status 400",
		"https://youtu.be/SECRET_VIDEO?token=SECRET",
		"/tmp/poolbot/private-cache/clip.opus",
		"proxy=http://token@proxy.local:8080",
		"Authorization: Bearer SECRET",
		"password: SECRET",
		"title=private song title",
		"tts_text=private TTS text",
		strings.Repeat("x", 260),
	}, " \n ")

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw, "private song title", "private TTS text")

	if diagnostic.ErrorClass != "music_stream_failure" {
		t.Fatalf("ErrorClass = %q, want music_stream_failure", diagnostic.ErrorClass)
	}
	if diagnostic.ErrorDetail == "" {
		t.Fatal("ErrorDetail is empty")
	}
	if strings.ContainsAny(diagnostic.ErrorDetail, "\r\n") {
		t.Fatalf("ErrorDetail is not single-line: %q", diagnostic.ErrorDetail)
	}
	if len([]byte(diagnostic.ErrorDetail)) > 240 {
		t.Fatalf("ErrorDetail length = %d bytes, want <= 240", len([]byte(diagnostic.ErrorDetail)))
	}
	for _, want := range []string{"proxy route failed", "status 400", "http://<redacted_url>", "<path>", "<redacted>"} {
		if !strings.Contains(diagnostic.ErrorDetail, want) {
			t.Fatalf("ErrorDetail = %q, want it to contain %q", diagnostic.ErrorDetail, want)
		}
	}
	for _, forbidden := range []string{
		"SECRET",
		"SECRET_VIDEO",
		"token@proxy",
		"/tmp/poolbot",
		"private song title",
		"private TTS text",
	} {
		if strings.Contains(diagnostic.ErrorDetail, forbidden) {
			t.Fatalf("ErrorDetail leaked %q in %q", forbidden, diagnostic.ErrorDetail)
		}
	}
}

func TestOperatorErrorDiagnosticFingerprintsRawText(t *testing.T) {
	rawA := "stream failed: proxy route failed token=alpha"
	rawB := "stream failed: proxy route failed token=beta"

	diagnosticA := newOperatorErrorDiagnostic(errors.New(rawA), rawA)
	diagnosticB := newOperatorErrorDiagnostic(errors.New(rawB), rawB)

	if diagnosticA.ErrorFingerprint != expectedOperatorErrorFingerprint(rawA) {
		t.Fatalf("ErrorFingerprint = %q, want %q", diagnosticA.ErrorFingerprint, expectedOperatorErrorFingerprint(rawA))
	}
	if diagnosticB.ErrorFingerprint != expectedOperatorErrorFingerprint(rawB) {
		t.Fatalf("ErrorFingerprint = %q, want %q", diagnosticB.ErrorFingerprint, expectedOperatorErrorFingerprint(rawB))
	}
	if diagnosticA.ErrorFingerprint == diagnosticB.ErrorFingerprint {
		t.Fatalf("fingerprints should differ for distinct raw inputs: %q", diagnosticA.ErrorFingerprint)
	}
	if diagnosticA.ErrorDetail != diagnosticB.ErrorDetail {
		t.Fatalf("sanitized details = %q and %q, want equal details for redacted raw-token differences", diagnosticA.ErrorDetail, diagnosticB.ErrorDetail)
	}
}

func TestOperatorErrorDiagnosticClassifiesWithoutDroppingDetail(t *testing.T) {
	raw := "yt-dlp metadata failed: proxy route failed status 400 retry exhausted"

	diagnostic := newOperatorErrorDiagnostic(errors.New(raw), raw)

	if diagnostic.ErrorClass != "youtube_metadata_failure" {
		t.Fatalf("ErrorClass = %q, want youtube_metadata_failure", diagnostic.ErrorClass)
	}
	if diagnostic.ErrorDetail == diagnostic.ErrorClass {
		t.Fatalf("ErrorDetail = %q, want detail beyond the class", diagnostic.ErrorDetail)
	}
	for _, want := range []string{"proxy route failed", "status 400", "retry exhausted"} {
		if !strings.Contains(diagnostic.ErrorDetail, want) {
			t.Fatalf("ErrorDetail = %q, want it to contain %q", diagnostic.ErrorDetail, want)
		}
	}
}

func expectedOperatorErrorFingerprint(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return "sha256:" + hex.EncodeToString(sum[:])[:16]
}
