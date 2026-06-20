package disgovoice

import "strings"

func voiceTransportRedactCredentialWords(detail string) string {
	fields := strings.Fields(detail)
	if len(fields) == 0 {
		return detail
	}

	out := make([]string, 0, len(fields))
	for index := 0; index < len(fields); {
		labelSpan := voiceTransportCredentialLabelSpan(fields, index)
		if labelSpan == 0 || index+labelSpan >= len(fields) {
			out = append(out, fields[index])
			index++
			continue
		}

		labelFields := fields[index : index+labelSpan]
		nextIndex := index + labelSpan
		next := fields[nextIndex]
		if voiceTransportAuthScheme(next) && nextIndex+1 < len(fields) {
			if voiceTransportCredentialLabelSpan(fields, nextIndex+1) > 0 {
				out = append(out, labelFields...)
				out = append(out, next)
				index = nextIndex + 1
				continue
			}
			out = append(out, labelFields...)
			out = append(out, next, "<redacted>")
			index = nextIndex + 2
			continue
		}

		if voiceTransportCredentialConnector(next) && nextIndex+1 < len(fields) {
			if voiceTransportAuthScheme(fields[nextIndex+1]) && nextIndex+2 < len(fields) {
				if voiceTransportCredentialLabelSpan(fields, nextIndex+2) > 0 {
					out = append(out, labelFields...)
					out = append(out, next, fields[nextIndex+1])
					index = nextIndex + 2
					continue
				}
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

		if voiceTransportAuthCredentialLabel(fields[index]) && voiceTransportSafeCredentialStatus(next) && nextIndex+2 < len(fields) && voiceTransportAuthScheme(fields[nextIndex+1]) {
			out = append(out, labelFields...)
			out = append(out, next, fields[nextIndex+1], "<redacted>")
			index = nextIndex + 3
			continue
		}

		if voiceTransportSafeCredentialStatus(next) || voiceTransportCredentialLabelSpan(fields, nextIndex) > 0 {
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

func voiceTransportCredentialLabelSpan(fields []string, index int) int {
	if index >= len(fields) {
		return 0
	}
	if index+1 < len(fields) {
		first := voiceTransportCredentialWord(fields[index])
		second := voiceTransportCredentialWord(fields[index+1])
		switch {
		case first == "api" && second == "key":
			return 2
		case first == "access" && second == "token":
			return 2
		case first == "refresh" && second == "token":
			return 2
		}
	}
	if voiceTransportCredentialLabel(fields[index]) {
		return 1
	}
	return 0
}

func voiceTransportAuthCredentialLabel(field string) bool {
	switch voiceTransportCredentialWord(field) {
	case "auth", "authorization", "proxy-auth", "proxy-authenticate", "proxy-authorization", "www-authenticate":
		return true
	default:
		return false
	}
}

func voiceTransportCredentialLabel(field string) bool {
	switch voiceTransportCredentialWord(field) {
	case "access_token", "access-token", "api_key", "api-key", "auth", "authorization", "cookie", "password", "proxy-auth", "proxy-authenticate", "proxy-authorization", "refresh_token", "refresh-token", "secret", "token", "www-authenticate":
		return true
	default:
		return false
	}
}

func voiceTransportAuthScheme(field string) bool {
	switch voiceTransportCredentialWord(field) {
	case "bearer", "basic":
		return true
	default:
		return false
	}
}

func voiceTransportCredentialConnector(field string) bool {
	switch voiceTransportCredentialWord(field) {
	case "=", "is", "value", "was":
		return true
	default:
		return false
	}
}

func voiceTransportSafeCredentialStatus(field string) bool {
	switch voiceTransportCredentialWord(field) {
	case "challenge", "expired", "failed", "header", "missing", "required":
		return true
	default:
		return false
	}
}

func voiceTransportCredentialWord(field string) string {
	return strings.ToLower(strings.Trim(field, " \t\r\n.,;:()[]{}<>\"'"))
}
