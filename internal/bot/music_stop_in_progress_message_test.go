package bot

import (
	"context"
	"fmt"
	"testing"

	"poolbot/internal/music"
)

func TestMusicStopInProgressIsReportedAsRetryLaterOnEveryAddPath(t *testing.T) {
	errs := map[string]error{
		"teardown outlasted the wait": music.ErrStopInProgress,
		"caller gave up waiting":      fmt.Errorf("%w: %w", music.ErrStopInProgress, context.Canceled),
		"wrapped by the add path":     fmt.Errorf("enqueue music track: %w", fmt.Errorf("%w: %w", music.ErrStopInProgress, context.DeadlineExceeded)),
	}
	entryPoints := map[string]struct {
		message func(error) string
		want    string
	}{
		"add track":                {message: musicAddTrackErrorMessage, want: musicStopInProgressMessage},
		"panel URL and search":     {message: musicPanelAdmissionErrorMessage, want: musicStopInProgressMessage},
		"plain URL in the channel": {message: musicURLIngressFailureNoticeDescription, want: "노래를 대기열에 추가하지 못했습니다. 잠시 후 다시 시도해 주세요."},
	}
	for errName, err := range errs {
		for entryName, entry := range entryPoints {
			t.Run(entryName+"/"+errName, func(t *testing.T) {
				if got := entry.message(err); got != entry.want {
					t.Fatalf("message = %q, want %q", got, entry.want)
				}
			})
		}
		t.Run("log class/"+errName, func(t *testing.T) {
			if got := classifyMusicCommandErrorForLog(err); got != "music_stop_in_progress" {
				t.Fatalf("log class = %q, want music_stop_in_progress", got)
			}
		})
	}
}
