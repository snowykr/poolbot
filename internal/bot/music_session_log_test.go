package bot

import (
	"errors"
	"strings"
	"testing"

	"poolbot/internal/music"
)

func TestMusicSessionLogIncludesHiddenPendingDiagnostics(t *testing.T) {
	// Given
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

	// When
	logs := captureBotLogsAtLevel(t, "info", func() {
		for _, event := range events {
			logMusicSessionEvent(event)
		}
	})

	// Then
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
