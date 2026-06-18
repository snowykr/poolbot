package bot

import "strings"

func sanitizeEphemeralErrorDescription(title, description string, ephemeral bool) string {
	if !ephemeral || title != "❌ 오류" || !containsOperationalErrorDetail(description) {
		return description
	}
	return commandInputErrorMessage
}

func containsOperationalErrorDetail(description string) bool {
	normalized := strings.ToLower(strings.TrimSpace(description))
	if normalized == "" {
		return true
	}
	if containsCredentialValueDetail(normalized, "token") {
		return true
	}
	unsafeFragments := []string{
		"http://",
		"https://",
		"authorization",
		"bearer ",
		"secret",
		"private",
		"/home/",
		"/tmp/",
		"/var/",
		"c:\\",
		"interaction ",
		"command data",
		"option is ",
		"option value",
		"unavailable",
	}
	for _, fragment := range unsafeFragments {
		if strings.Contains(normalized, fragment) {
			return true
		}
	}
	return false
}

func containsCredentialValueDetail(description, name string) bool {
	start := 0
	for {
		relativeIndex := strings.Index(description[start:], name)
		if relativeIndex < 0 {
			return false
		}
		index := start + relativeIndex
		nextIndex := index + len(name)
		if !hasCredentialNameBoundary(description, index) {
			start = nextIndex
			continue
		}

		tail := description[nextIndex:]
		if strings.HasPrefix(tail, "=") || strings.HasPrefix(tail, ":") {
			return true
		}
		fields := strings.Fields(tail)
		if len(fields) == 0 {
			return false
		}
		if fields[0] == "is" || fields[0] == "value" {
			return len(fields) > 1
		}
		if isCredentialSeparator(tail[0]) {
			return true
		}
		start = nextIndex
	}
}

func hasCredentialNameBoundary(description string, index int) bool {
	if index == 0 {
		return true
	}
	return !isCredentialIdentifierChar(description[index-1])
}

func isCredentialIdentifierChar(char byte) bool {
	return char == '_' ||
		(char >= 'a' && char <= 'z') ||
		(char >= 'A' && char <= 'Z') ||
		(char >= '0' && char <= '9')
}

func isCredentialSeparator(char byte) bool {
	return char == ' ' || char == '\t' || char == '\n' || char == '\r'
}
