package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

func TestMusicPlaybackFailureReasonMessageUsesKnownKoreanCopy(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "youtube country restricted",
			err:  fmt.Errorf("wrapped playback failure: %w", youtube.ErrCountryRestricted),
			want: "풀봇 서버가 위치한 국가에서 재생 불가능한 영상입니다.",
		},
		{
			name: "youtube bot verification required",
			err:  fmt.Errorf("wrapped playback failure: %w", youtube.ErrBotVerificationRequired),
			want: "YouTube가 자동화된 요청으로 판단해 이 영상을 차단했습니다. 다른 영상으로 다시 시도해 주세요.",
		},
		{
			name: "youtube playlist url unsupported",
			err:  fmt.Errorf("wrapped playback failure: %w", youtube.ErrPlaylistURLUnsupported),
			want: "플레이리스트 링크는 아직 재생할 수 없습니다. 개별 영상 링크로 다시 시도해 주세요.",
		},
		{
			name: "music live track unsupported",
			err:  fmt.Errorf("wrapped playback failure: %w", errMusicLiveTrackUnsupported),
			want: "실시간 방송은 현재 재생할 수 없습니다. 일반 영상으로 다시 시도해 주세요.",
		},
		{
			name: "context deadline exceeded",
			err:  fmt.Errorf("wrapped playback failure: %w", context.DeadlineExceeded),
			want: "노래 정보를 가져오거나 재생을 준비하는 시간이 초과되었습니다. 잠시 후 다시 시도해 주세요.",
		},
		{
			name: "youtube metadata failure",
			err:  errors.New("yt-dlp metadata command failed: private title SECRET_VIDEO"),
			want: "노래 정보를 가져오지 못했습니다. 링크가 비공개이거나 YouTube에서 접근을 제한했을 수 있습니다.",
		},
		{
			name: "youtube command failure",
			err:  errors.New("yt-dlp command failed: provider rejected SECRET_TOKEN"),
			want: "YouTube 스트림을 여는 중 오류가 발생했습니다. 다른 영상으로 다시 시도해 주세요.",
		},
		{
			name: "music stream failure",
			err:  errors.New("stream open failed for https://rr1---sn.example/videoplayback"),
			want: "노래 스트림을 시작하지 못했습니다. 잠시 후 다시 시도해 주세요.",
		},
		{
			name: "music transcode failure",
			err:  errors.New("ffmpeg transcode failed: codec unavailable"),
			want: "노래 오디오를 재생 가능한 형식으로 준비하지 못했습니다.",
		},
		{
			name: "music voice connect failure",
			err:  errors.New("music voice join: missing connect permission"),
			want: "Discord 음성 채널에 연결하지 못했습니다. 봇 권한과 음성 채널 상태를 확인해 주세요.",
		},
		{
			name: "music voice send failure",
			err:  errors.New("send music opus packet 17: udp write failed"),
			want: "Discord 음성 채널로 오디오를 보내는 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요.",
		},
		{
			name: "fallback",
			err:  errors.New("provider returned SECRET_TOKEN and codec unavailable at /tmp/poolbot/socket"),
			want: "알 수 없는 재생 오류가 발생했습니다. 다른 곡으로 다시 시도해 주세요.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trackURL := "https://www.youtube.com/watch?v=SECRET_VIDEO&si=SECRET_TOKEN"

			reason := musicPlaybackFailureReasonMessage(tt.err, trackURL)

			if reason != tt.want {
				t.Fatalf("playback failure reason = %q, want %q", reason, tt.want)
			}
		})
	}
}

func TestMusicPlaybackFailureReasonMessageRejectsRawInternalDetail(t *testing.T) {
	trackURL := "https://www.youtube.com/watch?v=SECRET_VIDEO&si=SECRET_TOKEN"
	err := fmt.Errorf("stream open failed for %s: codec unavailable: /tmp/poolbot/SECRET.sock: proxy=http://token@proxy.local:8080: ffmpeg exited", trackURL)

	reason := musicPlaybackFailureReasonMessage(err, trackURL)

	for _, forbidden := range []string{
		"SECRET_VIDEO",
		"SECRET_TOKEN",
		"codec unavailable",
		"/tmp/poolbot",
		"proxy=http",
		"token@proxy.local",
		"ffmpeg",
		trackURL,
	} {
		if strings.Contains(reason, forbidden) {
			t.Fatalf("playback failure reason leaked internal detail %q in %q", forbidden, reason)
		}
	}
}

func TestMusicPlaybackFailureReasonMessageKeepsCountryRestrictionCopy(t *testing.T) {
	err := fmt.Errorf("wrapped playback failure: %w", youtube.ErrCountryRestricted)

	reason := musicPlaybackFailureReasonMessage(err, "https://www.youtube.com/watch?v=blocked")

	if reason != musicCountryRestrictedMessage {
		t.Fatalf("country-restriction playback failure reason = %q, want %q", reason, musicCountryRestrictedMessage)
	}
}

func TestRenderMusicPlaybackFailureEphemeralHidesTrackTitle(t *testing.T) {
	queryURL := "https://www.youtube.com/watch?v=SECRET_VIDEO&si=SECRET_TOKEN"
	trackURL := "https://rr1---sn.example/videoplayback?id=SECRET_STREAM"
	event := music.SessionLogEvent{
		TrackTitle:  "Private Song " + queryURL,
		TrackURL:    trackURL,
		QueueItemID: "queue-1",
		Error:       fmt.Errorf("playback failed for %s", trackURL),
	}

	spec := renderMusicPlaybackFailureEphemeral(event)

	if !spec.Ephemeral || len(spec.Embeds) != 1 {
		t.Fatalf("playback failure spec = %+v, want one ephemeral embed", spec)
	}
	description := spec.Embeds[0].Description
	if !strings.Contains(description, "재생 실패: 선택한 곡") {
		t.Fatalf("playback failure description = %q, want generic track copy", description)
	}
	for _, forbidden := range []string{"Private Song", "SECRET_VIDEO", "SECRET_TOKEN", "SECRET_STREAM", queryURL, trackURL} {
		if strings.Contains(description, forbidden) {
			t.Fatalf("playback failure description leaked %q in %q", forbidden, description)
		}
	}
}
