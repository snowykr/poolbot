package discorde2e

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"
)

func TestNewDisgoProbeClientCreateConnDoesNotUseNoopDaveSession(t *testing.T) {
	var logs bytes.Buffer
	previousDefault := slog.Default()
	t.Cleanup(func() {
		slog.SetDefault(previousDefault)
	})
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))

	client, err := newDisgoProbeClient("MTIz.x.y", nil)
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

func TestDisgoProbeFrameReceiverRetainsRTPMetadataWhenPacketArrives(t *testing.T) {
	receiver := newDisgoProbeFrameReceiver(nil)
	t.Cleanup(receiver.Close)

	if err := receiver.ReceiveOpusFrame(snowflake.ID(1), &voice.Packet{SSRC: 999, Sequence: 7, Timestamp: 960, Opus: []byte{1, 2, 3}}); err != nil {
		t.Fatalf("ReceiveOpusFrame returned error: %v", err)
	}

	packet := <-receiver.packets
	if packet.sequence != 7 || packet.timestamp != 960 || len(packet.opus) != 3 {
		t.Fatalf("unexpected retained packet metadata: %+v", packet)
	}
}

func TestDisgoGuildIDIfChannelKindRequiresProductionChannelTypes(t *testing.T) {
	textChannel := mustUnmarshalDisgoProbeChannel(t, `{"id":"10","guild_id":"100","type":0,"name":"text"}`)
	voiceChannel := mustUnmarshalDisgoProbeChannel(t, `{"id":"20","guild_id":"100","type":2,"name":"voice"}`)
	newsChannel := mustUnmarshalDisgoProbeChannel(t, `{"id":"30","guild_id":"100","type":5,"name":"news"}`)
	stageChannel := mustUnmarshalDisgoProbeChannel(t, `{"id":"40","guild_id":"100","type":13,"name":"stage"}`)

	if guildID, err := disgoGuildIDIfChannelKind(textChannel, "10", disgoProbeGuildChannelKindText); err != nil || guildID.String() != "100" {
		t.Fatalf("expected guild text channel to pass, got guildID=%s err=%v", guildID, err)
	}
	if guildID, err := disgoGuildIDIfChannelKind(voiceChannel, "20", disgoProbeGuildChannelKindVoice); err != nil || guildID.String() != "100" {
		t.Fatalf("expected guild voice channel to pass, got guildID=%s err=%v", guildID, err)
	}

	if _, err := disgoGuildIDIfChannelKind(voiceChannel, "20", disgoProbeGuildChannelKindText); err == nil {
		t.Fatal("expected voice channel to be rejected as text probe channel")
	}
	if _, err := disgoGuildIDIfChannelKind(newsChannel, "30", disgoProbeGuildChannelKindText); err == nil {
		t.Fatal("expected news channel to be rejected as text probe channel")
	}
	if _, err := disgoGuildIDIfChannelKind(stageChannel, "40", disgoProbeGuildChannelKindVoice); err == nil {
		t.Fatal("expected stage channel to be rejected as voice probe channel")
	}
}

func TestDisgoProbeWaitForOpusRecvInstallsReceiverBeforeConsume(t *testing.T) {
	conn := &stubDisgoProbeConn{}
	vc := &disgoProbeVoiceConnection{inner: conn}

	if err := vc.WaitForOpusRecv(context.Background()); err != nil {
		t.Fatalf("WaitForOpusRecv returned error: %v", err)
	}
	if conn.receiver == nil {
		t.Fatal("expected WaitForOpusRecv to install opus receiver before trigger send")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := vc.ConsumeOpusPackets(ctx, &observation{}); err != nil {
		t.Fatalf("ConsumeOpusPackets returned error: %v", err)
	}
	if conn.setReceiverCalls != 1 {
		t.Fatalf("expected ConsumeOpusPackets to reuse preinstalled receiver, got %d receiver installs", conn.setReceiverCalls)
	}
}

func mustUnmarshalDisgoProbeChannel(t *testing.T, payload string) discord.Channel {
	t.Helper()
	var channel discord.UnmarshalChannel
	if err := json.Unmarshal([]byte(payload), &channel); err != nil {
		t.Fatalf("failed to unmarshal disgo channel fixture: %v", err)
	}
	return channel.Channel
}

type stubDisgoProbeConn struct {
	receiver         voice.OpusFrameReceiver
	setReceiverCalls int
}

func (c *stubDisgoProbeConn) Gateway() voice.Gateway { return nil }
func (c *stubDisgoProbeConn) UDP() voice.UDPConn     { return nil }
func (c *stubDisgoProbeConn) DAVE() godave.Session   { return nil }
func (c *stubDisgoProbeConn) ChannelID() *snowflake.ID {
	return nil
}
func (c *stubDisgoProbeConn) GuildID() snowflake.ID                                  { return 0 }
func (c *stubDisgoProbeConn) UserIDBySSRC(uint32) snowflake.ID                       { return 0 }
func (c *stubDisgoProbeConn) SetSpeaking(context.Context, voice.SpeakingFlags) error { return nil }
func (c *stubDisgoProbeConn) SetOpusFrameProvider(voice.OpusFrameProvider)           {}
func (c *stubDisgoProbeConn) SetOpusFrameReceiver(receiver voice.OpusFrameReceiver) {
	c.receiver = receiver
	c.setReceiverCalls++
}
func (c *stubDisgoProbeConn) Open(context.Context, snowflake.ID, bool, bool) error {
	return nil
}
func (c *stubDisgoProbeConn) Close(context.Context)                                  {}
func (c *stubDisgoProbeConn) HandleVoiceStateUpdate(gateway.EventVoiceStateUpdate)   {}
func (c *stubDisgoProbeConn) HandleVoiceServerUpdate(gateway.EventVoiceServerUpdate) {}
