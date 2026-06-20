package youtube

import (
	"crypto/sha256"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

const maxProviderSafeDetailBytes = 240

var providerStatusPattern = regexp.MustCompile(`(?i)\b(?:status|http\s+error)\s+([0-9]{3})\b`)

// ProviderCommandError carries safe diagnostics for yt-dlp provider failures.
type ProviderCommandError struct {
	operation   string
	safeDetail  string
	fingerprint string
	statusCode  string
}

func newProviderCommandError(operation, raw string) *ProviderCommandError {
	sum := sha256.Sum256([]byte(raw))
	return &ProviderCommandError{
		operation:   strings.TrimSpace(operation),
		safeDetail:  safeProviderDetail(raw),
		fingerprint: fmt.Sprintf("sha256:%x", sum[:8]),
		statusCode:  providerStatusCode(raw),
	}
}

func (e *ProviderCommandError) Error() string {
	if e == nil || e.operation == "" {
		return "yt-dlp command failed"
	}
	return fmt.Sprintf("yt-dlp %s command failed", e.operation)
}

// SafeDetail returns a bounded provider diagnostic safe for operator logs.
func (e *ProviderCommandError) SafeDetail() string {
	if e == nil {
		return ""
	}
	return e.safeDetail
}

// Fingerprint returns a stable hash prefix of the raw provider stderr/body.
func (e *ProviderCommandError) Fingerprint() string {
	if e == nil {
		return ""
	}
	return e.fingerprint
}

// StatusCode returns a provider HTTP status parsed from raw stderr/body, when present.
func (e *ProviderCommandError) StatusCode() string {
	if e == nil {
		return ""
	}
	return e.statusCode
}

type streamCommandError struct {
	operation string
	provider  *ProviderCommandError
	cause     error
	sentinels []error
}

func newStreamCommandError(operation string, raw string, cause error) *streamCommandError {
	if strings.TrimSpace(raw) == "" && cause != nil {
		raw = cause.Error()
	}
	return &streamCommandError{
		operation: strings.TrimSpace(operation),
		provider:  newProviderCommandError("stream "+strings.TrimSpace(operation), raw),
		cause:     cause,
		sentinels: providerSentinels(raw),
	}
}

func (e *streamCommandError) Error() string {
	if e == nil || e.operation == "" {
		return "yt-dlp stream command failed"
	}
	return fmt.Sprintf("yt-dlp stream %s failed", e.operation)
}

func (e *streamCommandError) Unwrap() []error {
	if e == nil {
		return nil
	}
	errs := make([]error, 0, len(e.sentinels)+2)
	errs = append(errs, e.sentinels...)
	if e.provider != nil {
		errs = append(errs, e.provider)
	}
	if e.cause != nil {
		errs = append(errs, e.cause)
	}
	return errs
}

func (e *streamCommandError) SafeDetail() string {
	if e == nil || e.provider == nil {
		return ""
	}
	return e.provider.SafeDetail()
}

func (e *streamCommandError) Fingerprint() string {
	if e == nil || e.provider == nil {
		return ""
	}
	return e.provider.Fingerprint()
}

func (e *streamCommandError) StatusCode() string {
	if e == nil || e.provider == nil {
		return ""
	}
	return e.provider.StatusCode()
}

func providerSentinels(raw string) []error {
	switch {
	case isBotVerificationMessage(raw):
		return []error{ErrBotVerificationRequired}
	case isCountryRestrictionMessage(raw):
		return []error{ErrCountryRestricted}
	default:
		return nil
	}
}

func providerStatusCode(raw string) string {
	match := providerStatusPattern.FindStringSubmatch(raw)
	if len(match) != 2 {
		return ""
	}
	return match[1]
}

func safeProviderDetail(raw string) string {
	normalized := strings.Join(strings.Fields(raw), " ")
	lower := strings.ToLower(normalized)
	switch {
	case normalized == "":
		return "yt-dlp command failed"
	case isBotVerificationMessage(normalized):
		return "bot verification required"
	case isCountryRestrictionMessage(normalized):
		return "country restricted"
	}

	causes := make([]string, 0, 2)
	if strings.Contains(lower, "proxy route failed") {
		causes = append(causes, "proxy route failed")
	}
	if status := providerStatusCode(normalized); status != "" {
		if strings.Contains(lower, "http error "+status) {
			causes = append(causes, "http error "+status)
		} else {
			causes = append(causes, "status "+status)
		}
	}
	if len(causes) > 0 {
		return truncateProviderDetail(strings.Join(causes, "; "))
	}
	return truncateProviderDetail("yt-dlp command failed")
}

func truncateProviderDetail(detail string) string {
	if len(detail) <= maxProviderSafeDetailBytes {
		return detail
	}
	end := maxProviderSafeDetailBytes
	for end > 0 && !utf8.ValidString(detail[:end]) {
		end--
	}
	return detail[:end]
}
