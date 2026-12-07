package disgovoice

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestTransportFailureLogsCarryTheConnectionOwnersEvent(t *testing.T) {
	speakingRejected := errors.New("speaking rejected")
	failures := []struct {
		action  string
		rawConn func() *stubDisgoConn
		trigger func(Connection)
	}{
		{
			action:  "set_speaking",
			rawConn: func() *stubDisgoConn { return &stubDisgoConn{udp: &stubUDPConn{}, setSpeakingErr: speakingRejected} },
			trigger: func(conn Connection) { _ = conn.Speaking(true) },
		},
		{
			action:  "ensure_speaking",
			rawConn: func() *stubDisgoConn { return &stubDisgoConn{udp: &stubUDPConn{}, setSpeakingErr: speakingRejected} },
			trigger: func(conn Connection) { _ = conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02}) },
		},
		{
			action:  "send_opus without udp",
			rawConn: func() *stubDisgoConn { return &stubDisgoConn{} },
			trigger: func(conn Connection) { _ = conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02}) },
		},
		{
			action:  "send_opus write error",
			rawConn: func() *stubDisgoConn { return &stubDisgoConn{udp: &stubUDPConn{writeErr: errors.New("udp closed")}} },
			trigger: func(conn Connection) { _ = conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02}) },
		},
		{
			action:  "send_opus short write",
			rawConn: func() *stubDisgoConn { return &stubDisgoConn{udp: &stubUDPConn{shortWrite: true}} },
			trigger: func(conn Connection) { _ = conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02}) },
		},
	}

	tests := []struct {
		name      string
		options   []ManagerOption
		wantEvent string
	}{
		{name: "tts manager", options: []ManagerOption{WithConnectionOwner(ConnectionOwnerTTS)}, wantEvent: `event="tts_voice_transport"`},
		{name: "music manager", options: []ManagerOption{WithConnectionOwner(ConnectionOwnerMusic)}, wantEvent: `event="music_voice_transport"`},
		{name: "manager without a declared owner", wantEvent: `event="music_voice_transport"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
				for _, failure := range failures {
					manager := &managerImpl{inner: &stubDisgoManager{conn: failure.rawConn()}}
					for _, option := range test.options {
						option(manager)
					}
					conn, err := manager.Join(context.Background(), "11", "22", JoinConfig{})
					if err != nil {
						t.Fatalf("Join for %s returned error: %v", failure.action, err)
					}
					failure.trigger(conn)
				}
			})

			if got := strings.Count(logs, test.wantEvent); got != len(failures) {
				t.Fatalf("transport failure lines with %s = %d, want %d, logs:\n%s", test.wantEvent, got, len(failures), logs)
			}
			if got := strings.Count(logs, `_voice_transport"`); got != len(failures) {
				t.Fatalf("transport failure lines = %d, want %d, logs:\n%s", got, len(failures), logs)
			}
		})
	}
}
