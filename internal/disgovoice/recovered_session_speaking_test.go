package disgovoice

import (
	"context"
	"errors"
	"slices"
	"testing"
)

type speakingAnnouncement struct {
	ssrc                 uint32
	framesAlreadyWritten int
}

func TestFirstFrameOnARecoveredSessionIsPrecededBySpeakingOnThatSession(t *testing.T) {
	tests := []struct {
		name                            string
		recoverWhile                    func(h *gatewayCloseRecoveryHarness, recoverSession func(), sendFrame func() error) error
		wantRacingSendErr               error
		wantFramesOnTheRecoveredSession int
	}{
		{
			name: "frame sent after the fresh key is installed and before the close handler returns",
			recoverWhile: func(h *gatewayCloseRecoveryHarness, recoverSession func(), sendFrame func() error) error {
				var sendErr error
				h.beforeDependencyCloseHandlerReturns = func() { sendErr = sendFrame() }
				recoverSession()
				return sendErr
			},
			wantFramesOnTheRecoveredSession: 2,
		},
		{
			name: "session recovers while a frame is announcing speaking on the previous session",
			recoverWhile: func(h *gatewayCloseRecoveryHarness, recoverSession func(), sendFrame func() error) error {
				if err := h.connection.Speaking(false); err != nil {
					return err
				}
				h.gateway.observeSpeakingAnnouncements(func(uint32) { recoverSession() })
				return sendFrame()
			},
			wantRacingSendErr:               errMediaKeyNotInstalled,
			wantFramesOnTheRecoveredSession: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newGatewayCloseRecoveryHarness(t)
			sendFrame := func() error { return h.connection.SendOpusFrame(context.Background(), []byte{0x01}) }
			if err := sendFrame(); err != nil {
				t.Fatalf("SendOpusFrame before the close returned error: %v", err)
			}
			previousSSRC := h.gateway.SSRC()
			framesOnPreviousSession := len(h.udp.snapshot())

			var announcedOnRecoveredSession []speakingAnnouncement
			recoverSession := func() {
				h.gateway.observeSpeakingAnnouncements(func(ssrc uint32) {
					announcedOnRecoveredSession = append(announcedOnRecoveredSession, speakingAnnouncement{ssrc: ssrc, framesAlreadyWritten: len(h.udp.snapshot())})
				})
				h.gateway.dropConnection(errors.New("voice gateway read failed"))
			}

			if err := test.recoverWhile(h, recoverSession, sendFrame); !errors.Is(err, test.wantRacingSendErr) {
				t.Fatalf("SendOpusFrame racing the recovery = %v, want %v", err, test.wantRacingSendErr)
			}
			recoveredSSRC := h.gateway.SSRC()
			if recoveredSSRC == previousSSRC {
				t.Fatalf("gateway kept ssrc %d, want a fresh session", previousSSRC)
			}
			if err := sendFrame(); err != nil {
				t.Fatalf("SendOpusFrame on the recovered session returned error: %v", err)
			}

			if got := len(h.udp.snapshot()) - framesOnPreviousSession; got != test.wantFramesOnTheRecoveredSession {
				t.Fatalf("frames written on the recovered session = %d, want %d", got, test.wantFramesOnTheRecoveredSession)
			}
			want := []speakingAnnouncement{{ssrc: recoveredSSRC, framesAlreadyWritten: framesOnPreviousSession}}
			if !slices.Equal(announcedOnRecoveredSession, want) {
				t.Fatalf("speaking announcements after the recovery = %+v, want %+v", announcedOnRecoveredSession, want)
			}
		})
	}
}
