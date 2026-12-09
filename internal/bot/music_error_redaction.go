package bot

import (
	"context"
	stdErrors "errors"
	"net/url"
	"regexp"
	"strings"

	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

var (
	musicLogStatusPattern       = regexp.MustCompile(`(?i)\bstatus\s+([0-9]{3})\b`)
	musicLogTitleKVPattern      = regexp.MustCompile(`(?i)\b(track_title|title)=.*?(\s+(?:access[_-]?token|api[_-]?key|auth|authorization|cookie|password|proxy|refresh[_-]?token|secret|token|status)\b|\s+https?://|\s+/|$)`)
	musicLogWideSecretKVPattern = regexp.MustCompile(`(?i)\b(access[_-]?token|api[_-]?key|auth|authorization|cookie|password|proxy|refresh[_-]?token|secret|token)=.*?(\s+(?:status|track_title|title)\b|\s+https?://|\s+/|$)`)
)

func redactGenericMusicErrorDetails(message string) string {
	return redactOperatorErrorDetail(message)
}

func sanitizeMusicLogString(value string) string {
	value = strings.Join(strings.Fields(strings.TrimSpace(value)), " ")
	if value == "" {
		return ""
	}
	return redactGenericMusicErrorDetails(value)
}

func classifyMusicCommandErrorForLog(err error) string {
	switch {
	case err == nil:
		return ""
	case stdErrors.Is(err, music.ErrStopInProgress):
		return "music_stop_in_progress"
	case stdErrors.Is(err, context.Canceled):
		return "context_canceled"
	case stdErrors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	case stdErrors.Is(err, youtube.ErrCountryRestricted):
		return "youtube_country_restricted"
	case stdErrors.Is(err, youtube.ErrBotVerificationRequired):
		return "youtube_bot_verification_required"
	case stdErrors.Is(err, youtube.ErrPlaylistURLUnsupported):
		return "youtube_playlist_url_unsupported"
	case stdErrors.Is(err, errMusicUserVoiceChannelRequired):
		return "music_user_voice_channel_required"
	case stdErrors.Is(err, errMusicLiveTrackUnsupported):
		return "music_live_track_unsupported"
	case stdErrors.Is(err, music.ErrQueueFull):
		return "music_queue_full"
	case stdErrors.Is(err, music.ErrVoiceChannelConflict):
		return "music_voice_channel_conflict"
	case stdErrors.Is(err, errMusicMetadataResolutionPending):
		return "music_metadata_resolution_pending"
	case stdErrors.Is(err, errMusicDiscordTokenUnconfigured):
		return "music_discord_token_unconfigured"
	case stdErrors.Is(err, errMusicDisgoVoiceManagerUnavailable):
		return "music_voice_manager_unavailable"
	}
	message := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case strings.Contains(message, "yt-dlp metadata"):
		return "youtube_metadata_failure"
	case strings.Contains(message, "ffmpeg") || strings.Contains(message, "transcode"):
		return "music_transcode_failure"
	case strings.Contains(message, "stream"):
		return "music_stream_failure"
	case strings.Contains(message, "yt-dlp"):
		return "youtube_command_failure"
	default:
		return "music_error"
	}
}

type musicSafeDetailDiagnostic interface {
	SafeDetail() string
}

type musicFingerprintDiagnostic interface {
	Fingerprint() string
}

type musicStatusDiagnostic interface {
	StatusCode() string
}

func appendMusicOperatorErrorFields(message string, args []interface{}, err error, errorSource, errorOperation string, privateText ...string) (string, []interface{}) {
	diagnostic := musicOperatorErrorDiagnostic(err, privateText...)
	message += " error_class=%q error_source=%q error_operation=%q error_detail=%q"
	args = append(args, diagnostic.ErrorClass, strings.TrimSpace(errorSource), strings.TrimSpace(errorOperation), diagnostic.ErrorDetail)
	if diagnostic.ErrorFingerprint != "" {
		message += " error_fingerprint=%q"
		args = append(args, diagnostic.ErrorFingerprint)
	}
	if status := musicOperatorErrorStatus(err, diagnostic.ErrorDetail); status != "" {
		message += " error_status=%q status_code=%q"
		args = append(args, status, status)
	}
	return message, args
}

func musicOperatorErrorDiagnostic(err error, privateText ...string) operatorErrorDiagnostic {
	rawText := ""
	if stdErrors.Is(err, youtube.ErrBotVerificationRequired) {
		rawText = "bot verification required"
	} else {
		var safeDetail musicSafeDetailDiagnostic
		if stdErrors.As(err, &safeDetail) {
			rawText = safeDetail.SafeDetail()
		}
	}
	rawText = sanitizeMusicOperatorDiagnosticRaw(rawText)
	diagnostic := newOperatorErrorDiagnostic(err, rawText, musicPrivateDiagnosticFragments(privateText...)...)
	var fingerprint musicFingerprintDiagnostic
	if stdErrors.As(err, &fingerprint) && strings.TrimSpace(fingerprint.Fingerprint()) != "" {
		diagnostic.ErrorFingerprint = strings.TrimSpace(fingerprint.Fingerprint())
	}
	return diagnostic
}

func musicPrivateDiagnosticFragments(privateText ...string) []string {
	fragments := make([]string, 0, len(privateText)*4)
	seen := make(map[string]struct{}, len(privateText)*4)
	for _, text := range privateText {
		text = strings.TrimSpace(text)
		if text == "" {
			continue
		}
		appendMusicPrivateDiagnosticFragment(&fragments, seen, text, false)
		parsed, err := url.Parse(text)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			continue
		}
		for _, segment := range strings.Split(strings.Trim(parsed.EscapedPath(), "/"), "/") {
			appendMusicPrivateDiagnosticFragment(&fragments, seen, segment, true)
		}
		for _, rawPart := range strings.Split(parsed.RawQuery, "&") {
			_, rawValue, ok := strings.Cut(rawPart, "=")
			if ok {
				appendMusicPrivateDiagnosticFragment(&fragments, seen, rawValue, true)
			}
		}
		for _, values := range parsed.Query() {
			for _, value := range values {
				appendMusicPrivateDiagnosticFragment(&fragments, seen, value, true)
			}
		}
	}
	return fragments
}

func appendMusicPrivateDiagnosticFragment(fragments *[]string, seen map[string]struct{}, value string, requireURLFragmentEntropy bool) {
	appendMusicPrivateDiagnosticFragmentValue(fragments, seen, value, requireURLFragmentEntropy)
	if unescaped, err := url.QueryUnescape(value); err == nil && unescaped != "" && unescaped != value {
		appendMusicPrivateDiagnosticFragmentValue(fragments, seen, unescaped, requireURLFragmentEntropy)
	}
	if escaped := url.QueryEscape(value); escaped != "" && escaped != value {
		appendMusicPrivateDiagnosticFragmentValue(fragments, seen, escaped, requireURLFragmentEntropy)
		if percentEscaped := strings.ReplaceAll(escaped, "+", "%20"); percentEscaped != escaped {
			appendMusicPrivateDiagnosticFragmentValue(fragments, seen, percentEscaped, requireURLFragmentEntropy)
		}
	}
}

func appendMusicPrivateDiagnosticFragmentValue(fragments *[]string, seen map[string]struct{}, value string, requireURLFragmentEntropy bool) {
	value = strings.TrimSpace(value)
	if value == "" || (requireURLFragmentEntropy && !isRedactableMusicURLFragment(value)) {
		return
	}
	if _, ok := seen[value]; ok {
		return
	}
	seen[value] = struct{}{}
	*fragments = append(*fragments, value)
}

func isRedactableMusicURLFragment(value string) bool {
	return len(value) >= 8
}

func sanitizeMusicOperatorDiagnosticRaw(rawText string) string {
	rawText = strings.Join(strings.Fields(strings.TrimSpace(rawText)), " ")
	if rawText == "" {
		return ""
	}
	rawText = musicLogTitleKVPattern.ReplaceAllString(rawText, "$1=<redacted>$2")
	return musicLogWideSecretKVPattern.ReplaceAllString(rawText, "$1=<redacted>$2")
}

func musicOperatorErrorStatus(err error, detail string) string {
	var statusDiagnostic musicStatusDiagnostic
	if stdErrors.As(err, &statusDiagnostic) && strings.TrimSpace(statusDiagnostic.StatusCode()) != "" {
		return strings.TrimSpace(statusDiagnostic.StatusCode())
	}
	match := musicLogStatusPattern.FindStringSubmatch(detail)
	if len(match) == 2 {
		return match[1]
	}
	return ""
}
