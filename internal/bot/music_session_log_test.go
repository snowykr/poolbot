package bot

import (
	"errors"
	"strings"
	"testing"

	"poolbot/internal/music"
)

func TestMusicSessionLogIncludesHiddenPendingDiagnostics(t *testing.T) {
	events := []music.SessionLogEvent{
		{
			Event:                "music_session",
			Action:               "play_track",
			Outcome:              "retrying",
			Reason:               "recoverable_voice_transport",
			GuildID:              "guild-1",
			VoiceChannelID:       "voice-1",
			QueueItemID:          "queue-1",
			TrackTitle:           "first",
			TrackURL:             "https://example.test/first",
			RetryMetadataPresent: true,
			HiddenPending:        true,
			RetryPending:         true,
			ResumeFromMS:         1000,
			SentPackets:          10,
			ResumeAttempt:        1,
			Classification:       "udp_write",
		},
		{
			Event:          "music_session",
			Action:         "terminal_clear",
			Outcome:        "terminal",
			Reason:         "session_terminal",
			GuildID:        "guild-1",
			VoiceChannelID: "voice-1",
			HiddenPending:  false,
			RetryPending:   false,
		},
		{
			Event:          "music_session",
			Action:         "join",
			Outcome:        "failure",
			Reason:         "join_error",
			GuildID:        "guild-1",
			VoiceChannelID: "voice-1",
			Error:          errors.New("join failed"),
			HiddenPending:  true,
			RetryPending:   false,
		},
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		for _, event := range events {
			logMusicSessionEvent(event)
		}
	})

	for _, want := range []string{
		`hidden_pending="true" retry_pending="true"`,
		`hidden_pending="false" retry_pending="false"`,
		`hidden_pending="true" retry_pending="false"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
}

func TestMusicSessionLogOmitsTrackTitle(t *testing.T) {
	event := music.SessionLogEvent{
		Event:          "music_session",
		Action:         "play_track",
		Outcome:        "failure",
		Reason:         "playback_error",
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		QueueItemID:    "queue-1",
		TrackTitle:     "Private Song https://video.example/watch?v=1&token=SECRET",
		TrackURL:       "https://video.example/watch?v=1&token=SECRET",
		Error:          errors.New("playback failed"),
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		logMusicSessionEvent(event)
	})

	for _, leaked := range []string{"Private Song", "token=SECRET", "video.example/watch", "track_title="} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected music session logs to omit track title detail %q, got logs:\n%s", leaked, logs)
		}
	}
}
