package bot

import (
	"errors"
	"strings"
	"testing"
)

func TestSanitizeMusicCommandErrorForLogRedactsIndependentRuntimeSecrets(t *testing.T) {
	err := errors.New("stream failed: /tmp/poolbot/SECRET.sock proxy=http://token@proxy.local:8080 https://user:pass@example.com/path?token=abc ffmpeg exited")

	message := sanitizeMusicCommandErrorForLog(err, "")

	for _, forbidden := range []string{
		"/tmp/poolbot/SECRET.sock",
		"token@proxy.local",
		"user:pass@example.com",
		"token=abc",
	} {
		if strings.Contains(message, forbidden) {
			t.Fatalf("sanitized error leaked %q in %q", forbidden, message)
		}
	}
	if message != "music_transcode_failure" {
		t.Fatalf("sanitized error = %q, want bounded transcode failure", message)
	}
}

func TestSanitizeMusicLogStringUsesSharedCredentialRedactor(t *testing.T) {
	message := sanitizeMusicLogString("provider failed api-key=API access-token=ACCESS authorization=AUTH cookie=COOKIE proxy=http://token@proxy.local:8080")

	for _, forbidden := range []string{"API", "ACCESS", "AUTH", "COOKIE", "token@proxy.local"} {
		if strings.Contains(message, forbidden) {
			t.Fatalf("sanitized music log leaked %q in %q", forbidden, message)
		}
	}
	if !strings.Contains(message, "<redacted>") {
		t.Fatalf("sanitized music log = %q, want redaction marker", message)
	}
}

func TestSanitizeMusicCommandErrorForLogClassifiesMetadataFailureWithoutFreeformText(t *testing.T) {
	err := errors.New("yt-dlp metadata: private song title unavailable")

	message := sanitizeMusicCommandErrorForLog(err, "private song title")

	if message != "youtube_metadata_failure" {
		t.Fatalf("sanitized metadata error = %q, want youtube_metadata_failure", message)
	}
	if strings.Contains(message, "private song title") {
		t.Fatalf("sanitized metadata error leaked raw title in %q", message)
	}
}

func TestMusicOperatorErrorDiagnosticHandlesMalformedPrivateText(t *testing.T) {
	privateText := "://%zz private song title"
	err := errors.New("yt-dlp metadata failed: proxy route failed status 400 for ://%zz private song title token=SECRET")

	diagnostic := musicOperatorErrorDiagnostic(err, privateText)

	if diagnostic.ErrorClass != "youtube_metadata_failure" {
		t.Fatalf("ErrorClass = %q, want youtube_metadata_failure", diagnostic.ErrorClass)
	}
	for _, want := range []string{"proxy route failed", "status 400"} {
		if !strings.Contains(diagnostic.ErrorDetail, want) {
			t.Fatalf("ErrorDetail = %q, want %q", diagnostic.ErrorDetail, want)
		}
	}
	for _, forbidden := range []string{privateText, "private song title", "token=SECRET"} {
		if strings.Contains(diagnostic.ErrorDetail, forbidden) {
			t.Fatalf("ErrorDetail leaked %q in %q", forbidden, diagnostic.ErrorDetail)
		}
	}
}

func TestMusicPrivateDiagnosticFragmentsIgnoreShortURLParts(t *testing.T) {
	detail := sanitizeOperatorErrorDetail(
		"status 400 watch retry a path token",
		musicPrivateDiagnosticFragments("https://youtube.test/watch/a?si=1&token=SECRET_TOKEN_VALUE")...,
	)

	for _, want := range []string{"status 400", "watch", "retry", " a ", "path"} {
		if !strings.Contains(detail, want) {
			t.Fatalf("ErrorDetail = %q, want to preserve %q", detail, want)
		}
	}
	if strings.Contains(detail, "SECRET_TOKEN_VALUE") {
		t.Fatalf("ErrorDetail leaked URL token value in %q", detail)
	}
}
