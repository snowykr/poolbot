package discorde2e

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"
)

func TestNewDisgoProbeClientCreateConnDoesNotUseNoopDaveSession(t *testing.T) {
	var logs bytes.Buffer
	previousDefault := slog.Default()
	t.Cleanup(func() {
		slog.SetDefault(previousDefault)
	})
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))

	client, err := newDisgoProbeClient("MTIz.x.y")
	if err != nil {
		t.Fatalf("newDisgoProbeClient returned error: %v", err)
	}
	if client == nil || client.VoiceManager == nil {
		t.Fatal("expected probe client to expose a voice manager")
	}

	conn := client.VoiceManager.CreateConn(snowflake.ID(1))
	if conn == nil {
		t.Fatal("expected probe client voice manager to create a conn")
	}
	if strings.Contains(logs.String(), "Using noop dave session") {
		t.Fatalf("expected probe client conn creation to avoid noop dave session, got logs: %s", logs.String())
	}
}

func TestDisgoProbeFrameReceiverReceiveOpusFrameReturnsWhenBufferFull(t *testing.T) {
	dropCount := 0
	receiver := newDisgoProbeFrameReceiver(func(userID string) {
		dropCount++
		if userID != "1" {
			t.Fatalf("expected dropped packet user id 1, got %q", userID)
		}
	})
	t.Cleanup(receiver.Close)

	for i := 0; i < cap(receiver.packets); i++ {
		receiver.packets <- disgoProbePacketSnapshot{ssrc: uint32(i)}
	}

	done := make(chan error, 1)
	go func() {
		done <- receiver.ReceiveOpusFrame(snowflake.ID(1), &voice.Packet{SSRC: 999, Opus: []byte{1, 2, 3}})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ReceiveOpusFrame returned error: %v", err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("expected ReceiveOpusFrame to return promptly when packet buffer is full")
	}

	if got := len(receiver.packets); got != cap(receiver.packets) {
		t.Fatalf("expected full packet buffer to remain capped at %d entries, got %d", cap(receiver.packets), got)
	}
	if dropCount != 1 {
		t.Fatalf("expected one recorded packet drop, got %d", dropCount)
	}
}

func TestDisgoProbeFrameReceiverReceiveOpusFrameReturnsAfterClose(t *testing.T) {
	receiver := newDisgoProbeFrameReceiver(nil)
	receiver.Close()

	done := make(chan error, 1)
	go func() {
		done <- receiver.ReceiveOpusFrame(snowflake.ID(1), &voice.Packet{SSRC: 999, Opus: []byte{1}})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ReceiveOpusFrame returned error: %v", err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("expected ReceiveOpusFrame to return promptly after receiver close")
	}
}
