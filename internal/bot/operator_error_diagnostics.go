package bot

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"
)

const operatorErrorDetailMaxBytes = 240

type operatorErrorDiagnostic struct {
	ErrorClass       string
	ErrorDetail      string
	ErrorFingerprint string
}

var (
	operatorLogURLPattern         = regexp.MustCompile(`(?i)\bhttps?://[^\s"']+`)
	operatorLogPathPattern        = regexp.MustCompile(`(^|[\s=:])(/(?:dev|etc|home|mnt|opt|private|proc|run|srv|tmp|usr|var)/[^\s"'\]\)>,]+)`)
	operatorLogSecretKVPattern    = regexp.MustCompile(`(?i)\b(access[_-]?token|api[_-]?key|auth|authorization|cookie|password|proxy|refresh[_-]?token|secret|token)=([^\s&]+)`)
	operatorLogSecretColonPattern = regexp.MustCompile(`(?i)\b(access[_-]?token|api[_-]?key|auth|authorization|cookie|password|proxy|refresh[_-]?token|secret|token)\s*:\s*[^\s]+(?:\s+[^\s]+)?`)
	operatorLogHeaderPattern      = regexp.MustCompile(`(?i)\b(authorization|cookie)\s*:\s*[^\s]+(?:\s+[^\s]+)?`)
	operatorLogProxyCredsPattern  = regexp.MustCompile(`(?i)\b[[:alnum:]_.%+-]+@proxy[[:alnum:].:-]*`)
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
	detail = operatorLogSecretKVPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = operatorLogSecretColonPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = operatorLogHeaderPattern.ReplaceAllString(detail, "$1: <redacted>")
	return operatorLogProxyCredsPattern.ReplaceAllString(detail, "<redacted>@proxy")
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
