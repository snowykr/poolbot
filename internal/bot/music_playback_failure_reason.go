package bot

import (
	"context"
	"errors"
	"strings"

	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

const (
	musicPlaybackFailureUnknownMessage                 = "알 수 없는 재생 오류가 발생했습니다. 다른 곡으로 다시 시도해 주세요."
	musicPlaybackFailureBotVerificationRequiredMessage = "YouTube가 자동화된 요청으로 판단해 이 영상을 차단했습니다. 다른 영상으로 다시 시도해 주세요."
	musicPlaybackFailurePlaylistURLUnsupportedMessage  = "플레이리스트 링크는 아직 재생할 수 없습니다. 개별 영상 링크로 다시 시도해 주세요."
	musicPlaybackFailureLiveTrackUnsupportedMessage    = "실시간 방송은 현재 재생할 수 없습니다. 일반 영상으로 다시 시도해 주세요."
	musicPlaybackFailureDeadlineExceededMessage        = "노래 정보를 가져오거나 재생을 준비하는 시간이 초과되었습니다. 잠시 후 다시 시도해 주세요."
	musicPlaybackFailureMetadataMessage                = "노래 정보를 가져오지 못했습니다. 링크가 비공개이거나 YouTube에서 접근을 제한했을 수 있습니다."
	musicPlaybackFailureYouTubeCommandMessage          = "YouTube 스트림을 여는 중 오류가 발생했습니다. 다른 영상으로 다시 시도해 주세요."
	musicPlaybackFailureStreamMessage                  = "노래 스트림을 시작하지 못했습니다. 잠시 후 다시 시도해 주세요."
	musicPlaybackFailureTranscodeMessage               = "노래 오디오를 재생 가능한 형식으로 준비하지 못했습니다."
	musicPlaybackFailureVoiceConnectMessage            = "Discord 음성 채널에 연결하지 못했습니다. 봇 권한과 음성 채널 상태를 확인해 주세요."
	musicPlaybackFailureVoiceSendMessage               = "Discord 음성 채널로 오디오를 보내는 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요."
)

func musicPlaybackFailureReasonMessage(err error, trackURL string) string {
	switch musicPlaybackFailureReasonClass(err, trackURL) {
	case "youtube_country_restricted":
		return musicCountryRestrictedMessage
	case "youtube_bot_verification_required":
		return musicPlaybackFailureBotVerificationRequiredMessage
	case "youtube_playlist_url_unsupported":
		return musicPlaybackFailurePlaylistURLUnsupportedMessage
	case "music_live_track_unsupported":
		return musicPlaybackFailureLiveTrackUnsupportedMessage
	case "context_deadline_exceeded":
		return musicPlaybackFailureDeadlineExceededMessage
	case "youtube_metadata_failure":
		return musicPlaybackFailureMetadataMessage
	case "youtube_command_failure":
		return musicPlaybackFailureYouTubeCommandMessage
	case "music_stream_failure":
		return musicPlaybackFailureStreamMessage
	case "music_transcode_failure":
		return musicPlaybackFailureTranscodeMessage
	case "music_voice_connect_failure":
		return musicPlaybackFailureVoiceConnectMessage
	case "music_voice_send_failure":
		return musicPlaybackFailureVoiceSendMessage
	default:
		return musicPlaybackFailureUnknownMessage
	}
}

func musicPlaybackFailureReasonClass(err error, _ string) string {
	if err == nil {
		return "music_playback_unknown"
	}

	switch {
	case errors.Is(err, errMusicVoiceJoin):
		return "music_voice_connect_failure"
	case errors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	case errors.Is(err, youtube.ErrCountryRestricted):
		return "youtube_country_restricted"
	case errors.Is(err, youtube.ErrBotVerificationRequired):
		return "youtube_bot_verification_required"
	case errors.Is(err, youtube.ErrPlaylistURLUnsupported):
		return "youtube_playlist_url_unsupported"
	case errors.Is(err, errMusicLiveTrackUnsupported):
		return "music_live_track_unsupported"
	case errors.Is(err, errMusicDisgoVoiceManagerUnavailable):
		return "music_voice_connect_failure"
	}

	var recoverable *music.RecoverableTransportPlaybackError
	if errors.As(err, &recoverable) {
		return "music_voice_send_failure"
	}

	message := strings.ToLower(strings.TrimSpace(err.Error()))
	if strings.Contains(message, "codec unavailable") &&
		!strings.Contains(message, "ffmpeg") &&
		!strings.Contains(message, "transcode") {
		return "music_playback_unknown"
	}
	switch {
	case strings.Contains(message, "music voice join"),
		strings.Contains(message, "voice adapter is unavailable"):
		return "music_voice_connect_failure"
	case strings.Contains(message, "send music opus packet"),
		strings.Contains(message, "music voice speaking"):
		return "music_voice_send_failure"
	}

	switch classifyMusicCommandErrorForLog(err) {
	case "youtube_metadata_failure":
		return "youtube_metadata_failure"
	case "youtube_command_failure":
		return "youtube_command_failure"
	case "music_stream_failure":
		return "music_stream_failure"
	case "music_transcode_failure":
		return "music_transcode_failure"
	}
	return "music_playback_unknown"
}
