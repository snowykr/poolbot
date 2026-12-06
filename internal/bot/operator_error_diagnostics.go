package bot

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	operatorErrorDetailMaxBytes = 240
)

type operatorErrorDiagnostic struct {
	ErrorClass       string
	ErrorDetail      string
	ErrorFingerprint string
}

var (
	operatorLogURLPattern                 = regexp.MustCompile(`(?i)\bhttps?://[^\s"']+`)
	operatorLogPathPattern                = regexp.MustCompile(`(^|[\s=:])(/(?:dev|etc|home|mnt|opt|private|proc|run|srv|tmp|usr|var)/[^\s"'\]\)>,]+)`)
	operatorLogAuthChallengeKVPattern     = regexp.MustCompile(`(?i)\b(auth|(?:proxy-)?(?:authorization|authenticate)|www-authenticate)\s*=?\s*(?:aws4-hmac-sha256|digest|mac|negotiate|ntlm|oauth)\s+[^;]+;?`)
	operatorLogSecretKVPattern            = regexp.MustCompile(`(?i)\b(access[_-]?token|api[_-]?key|authorization|auth|cookie|password|proxy|refresh[_-]?token|secret|token)\s*=\s*(?:(?:bearer|basic|bot)\s+)?[^\s&;]+`)
	operatorLogAuthChallengeHeaderPattern = regexp.MustCompile(`(?i)\b((?:proxy-)?(?:authorization|authenticate)|www-authenticate|auth)\s*:\s*(?:aws4-hmac-sha256|digest|mac|negotiate|ntlm|oauth)\s+[^;]+;?`)
	operatorLogAuthTokenChallengePattern  = regexp.MustCompile(`(?i)\b((?:proxy-)?authenticate|www-authenticate)\s*:\s*(?:(?:bearer|basic|bot)\s+)?[^\s;]+`)
	operatorLogHeaderColonPattern         = regexp.MustCompile(`(?i)\b((?:proxy-)?authorization|auth)\s*:\s*(?:(?:bearer|basic|bot)\s+)?[^\s;]+`)
	operatorLogCookieColonPattern         = regexp.MustCompile(`(?i)\b(cookie)\s*:\s*[^;\s]+(?:\s*;\s*[^;\s]+)*`)
	operatorLogSecretColonPattern         = regexp.MustCompile(`(?i)\b(access[_-]?token|api[_-]?key|password|proxy|refresh[_-]?token|secret|token)\s*:\s*(?:(?:bearer|basic|bot)\s+)?[^\s;]+`)
	operatorLogURLUserinfoPattern         = regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://)[^\s/@]+(?::[^\s/@]+)?@([^\s"']+)`)
	operatorLogProxyCredsPattern          = regexp.MustCompile(`(?i)\b[[:alnum:]_.%+-]+@proxy[[:alnum:].:-]*`)
)

func newOperatorErrorDiagnostic(err error, rawText string, privateText ...string) operatorErrorDiagnostic {
	rawText = operatorDiagnosticRawText(err, rawText)
	if err == nil && rawText != "" {
		err = errors.New(rawText)
	}

	return operatorErrorDiagnostic{
		ErrorClass:       classifyMusicCommandErrorForLog(err),
		ErrorDetail:      sanitizeOperatorErrorDetail(rawText, privateText...),
		ErrorFingerprint: operatorErrorFingerprint(rawText),
	}
}

func operatorDiagnosticRawText(err error, rawText string) string {
	rawText = strings.TrimSpace(rawText)
	if rawText != "" || err == nil {
		return rawText
	}
	return err.Error()
}

func sanitizeOperatorErrorDetail(rawText string, privateText ...string) string {
	detail := strings.Join(strings.Fields(strings.TrimSpace(rawText)), " ")
	if detail == "" {
		return ""
	}

	for _, fragment := range privateText {
		fragment = strings.Join(strings.Fields(strings.TrimSpace(fragment)), " ")
		if fragment == "" {
			continue
		}
		detail = strings.ReplaceAll(detail, fragment, "<redacted>")
	}

	return truncateOperatorErrorDetail(redactOperatorErrorDetail(detail))
}

func redactOperatorErrorDetail(detail string) string {
	detail = operatorLogURLPattern.ReplaceAllString(detail, "http://<redacted_url>")
	detail = operatorLogPathPattern.ReplaceAllString(detail, "$1<path>")
	detail = operatorLogAuthChallengeKVPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = operatorLogSecretKVPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = operatorLogAuthChallengeHeaderPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = operatorLogAuthTokenChallengePattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = operatorLogHeaderColonPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = operatorLogCookieColonPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = operatorLogSecretColonPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = operatorLogURLUserinfoPattern.ReplaceAllString(detail, "$1<redacted>@$2")
	detail = operatorLogProxyCredsPattern.ReplaceAllString(detail, "<redacted>@proxy")
	return redactOperatorCredentialWords(detail)
}

func redactOperatorCredentialWords(detail string) string {
	fields := strings.Fields(detail)
	if len(fields) == 0 {
		return detail
	}

	out := make([]string, 0, len(fields))
	for index := 0; index < len(fields); {
		labelSpan := operatorCredentialLabelSpan(fields, index)
		if labelSpan == 0 || index+labelSpan >= len(fields) {
			out = append(out, fields[index])
			index++
			continue
		}

		labelFields := fields[index : index+labelSpan]
		nextIndex := index + labelSpan
		next := fields[nextIndex]
		if isOperatorAuthScheme(next) && nextIndex+1 < len(fields) {
			out = append(out, labelFields...)
			out = append(out, next, "<redacted>")
			index = nextIndex + 2
			continue
		}

		if isOperatorCredentialConnector(next) && nextIndex+1 < len(fields) {
			if isOperatorAuthScheme(fields[nextIndex+1]) && nextIndex+2 < len(fields) {
				out = append(out, labelFields...)
				out = append(out, next, fields[nextIndex+1], "<redacted>")
				index = nextIndex + 3
				continue
			}
			out = append(out, labelFields...)
			out = append(out, next, "<redacted>")
			index = nextIndex + 2
			continue
		}

		if isSafeOperatorCredentialStatus(next) {
			if nextIndex+2 < len(fields) && isOperatorAuthScheme(fields[nextIndex+1]) {
				out = append(out, labelFields...)
				out = append(out, next, fields[nextIndex+1], "<redacted>")
				index = nextIndex + 3
				continue
			}
			out = append(out, labelFields...)
			index = nextIndex
			continue
		}

		if operatorCredentialLabelSpan(fields, nextIndex) > 0 {
			out = append(out, labelFields...)
			index = nextIndex
			continue
		}

		out = append(out, labelFields...)
		out = append(out, "<redacted>")
		index = nextIndex + 1
	}
	return strings.Join(out, " ")
}

func operatorCredentialLabelSpan(fields []string, index int) int {
	if index >= len(fields) {
		return 0
	}
	if index+1 < len(fields) {
		first := cleanOperatorCredentialWord(fields[index])
		second := cleanOperatorCredentialWord(fields[index+1])
		switch {
		case first == "api" && second == "key":
			return 2
		case first == "access" && second == "token":
			return 2
		case first == "refresh" && second == "token":
			return 2
		}
	}
	if isOperatorCredentialLabel(fields[index]) {
		return 1
	}
	return 0
}

func isOperatorCredentialLabel(field string) bool {
	switch cleanOperatorCredentialWord(field) {
	case "access_token", "access-token", "api_key", "api-key", "auth", "authorization", "cookie", "password", "proxy-auth", "proxy-authenticate", "proxy-authorization", "refresh_token", "refresh-token", "secret", "token", "www-authenticate":
		return true
	default:
		return false
	}
}

func isOperatorAuthScheme(field string) bool {
	switch cleanOperatorCredentialWord(field) {
	case "bearer", "basic":
		return true
	default:
		return false
	}
}

func isOperatorCredentialConnector(field string) bool {
	switch cleanOperatorCredentialWord(field) {
	case "=", "is", "value", "was":
		return true
	default:
		return false
	}
}

func isSafeOperatorCredentialStatus(field string) bool {
	switch cleanOperatorCredentialWord(field) {
	case "challenge", "failed", "expired", "required":
		return true
	default:
		return false
	}
}

func cleanOperatorCredentialWord(field string) string {
	return strings.ToLower(strings.Trim(field, " \t\r\n.,;:()[]{}<>\"'"))
}

func truncateOperatorErrorDetail(detail string) string {
	if len([]byte(detail)) <= operatorErrorDetailMaxBytes {
		return detail
	}

	limit := operatorErrorDetailMaxBytes
	for limit > 0 && !utf8.ValidString(detail[:limit]) {
		limit--
	}
	return strings.TrimSpace(detail[:limit])
}

func operatorErrorFingerprint(rawText string) string {
	if rawText == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(rawText))
	return "sha256:" + hex.EncodeToString(sum[:])[:16]
}
