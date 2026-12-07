package discorde2e

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"
)

func TestNewDisgoProbeClientUsesLibdaveSessions(t *testing.T) {
	client, err := newDisgoProbeClient("MTIz.x.y", nil)
	if err != nil {
		t.Fatalf("newDisgoProbeClient returned error: %v", err)
	}

	conn := client.VoiceManager.CreateConn(snowflake.ID(1))

	if version := conn.DAVE().MaxSupportedProtocolVersion(); version < 1 {
		t.Fatalf("DAVE protocol version = %d, want a libdave session rather than the noop one", version)
	}
}

func TestDisgoProbeFrameReceiverDropsFramesItCannotBuffer(t *testing.T) {
	tests := []struct {
		name      string
		closed    bool
		wantDrops []string
	}{
		{name: "open receiver records the drop", wantDrops: []string{"1"}},
		{name: "closed receiver drops silently", closed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var drops []string
			receiver := newDisgoProbeFrameReceiver(func(userID string) { drops = append(drops, userID) })
			for i := range cap(receiver.packets) {
				receiver.packets <- disgoProbePacketSnapshot{ssrc: uint32(i)}
			}
			if tt.closed {
				receiver.Close()
			}

			if err := receiver.ReceiveOpusFrame(snowflake.ID(1), &voice.Packet{SSRC: 999, Opus: []byte{1, 2, 3}}); err != nil {
				t.Fatalf("ReceiveOpusFrame returned error: %v", err)
			}

			if !slices.Equal(drops, tt.wantDrops) || len(receiver.packets) != cap(receiver.packets) {
				t.Fatalf("drops = %q with %d buffered, want %q with the buffer still full", drops, len(receiver.packets), tt.wantDrops)
			}
		})
	}
}

func TestDisgoProbeFrameReceiverCopiesTheFrame(t *testing.T) {
	receiver := newDisgoProbeFrameReceiver(nil)
	t.Cleanup(receiver.Close)
	frame := []byte{1, 2, 3}

	if err := receiver.ReceiveOpusFrame(snowflake.ID(5), &voice.Packet{SSRC: 999, Sequence: 7, Timestamp: 960, Opus: frame}); err != nil {
		t.Fatalf("ReceiveOpusFrame returned error: %v", err)
	}
	frame[0] = 9

	packet := <-receiver.packets
	want := disgoProbePacketSnapshot{userID: "5", ssrc: 999, sequence: 7, timestamp: 960, opus: []byte{1, 2, 3}}
	if !reflect.DeepEqual(packet, want) {
		t.Fatalf("buffered packet = %+v, want %+v", packet, want)
	}
}

func TestDisgoGuildIDIfChannelKindRequiresProductionChannelTypes(t *testing.T) {
	tests := []struct {
		payload string
		kind    disgoProbeGuildChannelKind
		wantOK  bool
	}{
		{payload: `{"id":"10","guild_id":"100","type":0,"name":"text"}`, kind: disgoProbeGuildChannelKindText, wantOK: true},
		{payload: `{"id":"20","guild_id":"100","type":2,"name":"voice"}`, kind: disgoProbeGuildChannelKindVoice, wantOK: true},
		{payload: `{"id":"20","guild_id":"100","type":2,"name":"voice"}`, kind: disgoProbeGuildChannelKindText},
		{payload: `{"id":"10","guild_id":"100","type":0,"name":"text"}`, kind: disgoProbeGuildChannelKindVoice},
		{payload: `{"id":"30","guild_id":"100","type":5,"name":"news"}`, kind: disgoProbeGuildChannelKindText},
		{payload: `{"id":"40","guild_id":"100","type":13,"name":"stage"}`, kind: disgoProbeGuildChannelKindVoice},
		{payload: `{"id":"50","type":1,"recipients":[]}`, kind: disgoProbeGuildChannelKindText},
	}

	for _, tt := range tests {
		var channel discord.UnmarshalChannel
		if err := json.Unmarshal([]byte(tt.payload), &channel); err != nil {
			t.Fatalf("unmarshal %s: %v", tt.payload, err)
		}

		guildID, err := disgoGuildIDIfChannelKind(channel.Channel, "id", tt.kind)

		if ok := err == nil && guildID.String() == "100"; ok != tt.wantOK {
			t.Errorf("%s as %s = %s, %v; want accepted %t", tt.payload, tt.kind, guildID, err, tt.wantOK)
		}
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
