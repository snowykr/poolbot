package bot

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"poolbot/internal/disgovoice"
)

func TestMusicPlaybackTransportFailureLogsSafeDiagnostic(t *testing.T) {
	rawFailure := "udp write failed for https://stream.example/videoplayback/SECRET_ID?token=SECRET proxy=http://token@proxy.local:8080 path=/tmp/poolbot/SECRET.sock title=private song title"
	sendErr := &disgovoice.RecoverableVoiceTransportError{
		Op:  "udp_write",
		Err: errors.New(rawFailure),
	}
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1", sendErr: sendErr}
	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()
	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11},
	})

	logs := captureBotLogsAtLevel(t, "info", func() {
		_ = sendMusicOggOpus(context.Background(), conn, bytes.NewReader(ogg))
	})

	for _, want := range []string{
		`event="music_playback"`,
		`action="send_opus"`,
		`action="classify_transport_failure"`,
		`error_class="music_stream_failure"`,
		`error_source="music_playback"`,
		`error_operation="send_opus"`,
		`error_operation="classify_transport_failure"`,
		`error_detail="`,
		`udp write failed`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected playback transport logs to contain %q, got logs:\n%s", want, logs)
		}
	}
	for _, forbidden := range []string{
		`error="music_stream_failure"`,
		"SECRET_ID",
		"token=SECRET",
		"token@proxy.local",
		"/tmp/poolbot/SECRET.sock",
		"stream.example/videoplayback",
		"private song title",
		"track_title=",
	} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("playback transport log leaked or used class-only field %q in logs:\n%s", forbidden, logs)
		}
	}
}
