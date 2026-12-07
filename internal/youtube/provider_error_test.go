package youtube

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
)

func TestProviderCommandErrorReducesRawOutputToSafeDiagnostics(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantDetail string
		wantStatus string
	}{
		{
			name:       "proxy failure and status",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: proxy route failed while fetching https://music.youtube.com/watch?v=SECRET_VIDEO_ID&token=SECRET_TOKEN; upstream returned status 400 for private song title at /tmp/poolbot/cookies.txt",
			wantDetail: "proxy route failed; status 400",
			wantStatus: "400",
		},
		{
			name:       "HTTP error wording is kept",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: HTTP Error 403: Forbidden while fetching https://music.youtube.com/watch?v=SECRET_VIDEO_ID&token=SECRET_TOKEN",
			wantDetail: "http error 403",
			wantStatus: "403",
		},
		{
			name:       "whitespace inside the status phrase is normalised",
			raw:        "ERROR: HTTP\n  Error 429: Too Many Requests for private song title",
			wantDetail: "http error 429",
			wantStatus: "429",
		},
		{
			name:       "bot verification",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: Sign in to confirm\nyou're not a bot. Use --cookies.",
			wantDetail: "bot verification required",
		},
		{
			name:       "region restriction",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: This video is unavailable in your region",
			wantDetail: "country restricted",
		},
		{
			name:       "unrecognised failure",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: private song title went away",
			wantDetail: "yt-dlp command failed",
		},
		{
			name:       "empty output",
			raw:        " \n ",
			wantDetail: "yt-dlp command failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := newProviderCommandError("metadata", tt.raw)

			if err.SafeDetail() != tt.wantDetail || err.StatusCode() != tt.wantStatus {
				t.Fatalf("SafeDetail = %q, StatusCode = %q; want %q, %q", err.SafeDetail(), err.StatusCode(), tt.wantDetail, tt.wantStatus)
			}
			if sum := sha256.Sum256([]byte(tt.raw)); err.Fingerprint() != fmt.Sprintf("sha256:%x", sum[:8]) {
				t.Fatalf("Fingerprint = %q, want the first 8 bytes of sha256(raw)", err.Fingerprint())
			}
		})
	}
}

func TestStreamCommandErrorWrapsProviderSentinels(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		want       error
		wantDetail string
	}{
		{
			name:       "bot verification",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: Sign in to confirm you're not a bot. Use --cookies.",
			want:       ErrBotVerificationRequired,
			wantDetail: "bot verification required",
		},
		{
			name:       "country restricted",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: This video is not available in your country.",
			want:       ErrCountryRestricted,
			wantDetail: "country restricted",
		},
		{
			name:       "neither",
			raw:        "ERROR: [youtube] SECRET_VIDEO_ID: Video unavailable",
			wantDetail: "yt-dlp command failed",
		},
		{
			name:       "cause text stands in for missing output",
			wantDetail: "status 503",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cause := errors.New("exit status 1")
			if tt.raw == "" {
				cause = errors.New("upstream status 503")
			}

			err := newStreamCommandError("read", tt.raw, cause)

			for _, sentinel := range []error{ErrBotVerificationRequired, ErrCountryRestricted} {
				if got, want := errors.Is(err, sentinel), sentinel == tt.want; got != want {
					t.Fatalf("errors.Is(%v, %v) = %t, want %t", err, sentinel, got, want)
				}
			}
			if !errors.Is(err, cause) {
				t.Fatalf("error %v does not wrap its cause", err)
			}
			var providerErr *ProviderCommandError
			if !errors.As(err, &providerErr) || providerErr.Error() != "yt-dlp stream read command failed" {
				t.Fatalf("provider error = %v, want the stream read operation", providerErr)
			}
			if err.SafeDetail() != tt.wantDetail {
				t.Fatalf("SafeDetail = %q, want %q", err.SafeDetail(), tt.wantDetail)
			}
		})
	}
}
