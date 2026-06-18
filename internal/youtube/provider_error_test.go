package youtube

import (
	"errors"
	"regexp"
	"strings"
	"testing"
)

func TestProviderCommandErrorSafeDetailPreservesMultipleSafeCauseTokens(t *testing.T) {
	raw := "ERROR: [youtube] SECRET_VIDEO_ID: proxy route failed while fetching https://music.youtube.com/watch?v=SECRET_VIDEO_ID&token=SECRET_TOKEN; upstream returned status 400 for private song title at /tmp/poolbot/cookies.txt"

	err := newProviderCommandError("metadata", raw)

	detail := err.SafeDetail()
	if !strings.Contains(detail, "proxy route failed") {
		t.Fatalf("SafeDetail = %q, want proxy route failed cause", detail)
	}
	if !strings.Contains(detail, "status 400") {
		t.Fatalf("SafeDetail = %q, want status 400 cause", detail)
	}
	if !regexp.MustCompile(`^sha256:[0-9a-f]{16}$`).MatchString(err.Fingerprint()) {
		t.Fatalf("Fingerprint = %q, want sha256:<16 lowercase hex>", err.Fingerprint())
	}
	if len(detail) > maxProviderSafeDetailBytes {
		t.Fatalf("SafeDetail length = %d, want <= %d", len(detail), maxProviderSafeDetailBytes)
	}
	for _, forbidden := range []string{
		"SECRET_VIDEO_ID",
		"SECRET_TOKEN",
		"private song title",
		"music.youtube.com",
		"https://",
		"/tmp/poolbot",
		"cookies.txt",
	} {
		if strings.Contains(detail, forbidden) {
			t.Fatalf("SafeDetail leaked %q in %q", forbidden, detail)
		}
	}
}

func TestProviderCommandErrorSafeDetailPreservesHTTPErrorStatus(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantDetail string
		wantStatus string
	}{
		{
			name:       "http error forbidden",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: HTTP Error 403: Forbidden while fetching https://music.youtube.com/watch?v=SECRET_VIDEO_ID&token=SECRET_TOKEN",
			wantDetail: "http error 403",
			wantStatus: "403",
		},
		{
			name:       "http error rate limited",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: HTTP Error 429: Too Many Requests for private song title at /tmp/poolbot/cookies.txt",
			wantDetail: "http error 429",
			wantStatus: "429",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := newProviderCommandError("metadata", tt.raw)

			if !strings.Contains(err.SafeDetail(), tt.wantDetail) {
				t.Fatalf("SafeDetail = %q, want %q", err.SafeDetail(), tt.wantDetail)
			}
			if err.StatusCode() != tt.wantStatus {
				t.Fatalf("StatusCode = %q, want %q", err.StatusCode(), tt.wantStatus)
			}
			for _, forbidden := range []string{"SECRET_VIDEO_ID", "SECRET_TOKEN", "private song title", "music.youtube.com", "/tmp/poolbot"} {
				if strings.Contains(err.SafeDetail(), forbidden) {
					t.Fatalf("SafeDetail leaked %q in %q", forbidden, err.SafeDetail())
				}
			}
		})
	}
}

func TestStreamCommandErrorWrapsProviderSentinels(t *testing.T) {
	tests := []struct {
		name          string
		raw           string
		want          error
		wantSafeCause string
		notWant       error
	}{
		{
			name:          "bot verification",
			raw:           "ERROR: [youtube] SECRET_VIDEO_ID: Sign in to confirm you're not a bot. Use --cookies.",
			want:          ErrBotVerificationRequired,
			wantSafeCause: "bot verification required",
			notWant:       ErrCountryRestricted,
		},
		{
			name:          "country restricted",
			raw:           "ERROR: [youtube] SECRET_VIDEO_ID: This video is not available in your country.",
			want:          ErrCountryRestricted,
			wantSafeCause: "country restricted",
			notWant:       ErrBotVerificationRequired,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := newStreamCommandError("read", tt.raw, errors.New("exit status 1"))

			if !errors.Is(err, tt.want) {
				t.Fatalf("newStreamCommandError() = %v, want errors.Is(%v)", err, tt.want)
			}
			if errors.Is(err, tt.notWant) {
				t.Fatalf("newStreamCommandError() = %v, did not want errors.Is(%v)", err, tt.notWant)
			}
			if err.SafeDetail() != tt.wantSafeCause {
				t.Fatalf("SafeDetail = %q, want %q", err.SafeDetail(), tt.wantSafeCause)
			}
		})
	}
}
