package bot

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/disgovoice"
)

func TestOnVoiceStateUpdateForwardsToDisgoManagerBeforeMembershipGate(t *testing.T) {
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{}
	b.ttsDisgoVoiceManager = manager
	b.onVoiceStateUpdate(nil, &discordgo.VoiceStateUpdate{VoiceState: &discordgo.VoiceState{GuildID: "guild-1"}})
	if manager.voiceStateUpdates != 1 {
		t.Fatalf("expected one forwarded voice state update, got %d", manager.voiceStateUpdates)
	}
}

func TestOnVoiceServerUpdateForwardsToDisgoManager(t *testing.T) {
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{}
	b.ttsDisgoVoiceManager = manager
	b.onVoiceServerUpdate(nil, &discordgo.VoiceServerUpdate{GuildID: "guild-1", Token: "token-1"})
	if manager.voiceServerUpdates != 1 {
		t.Fatalf("expected one forwarded voice server update, got %d", manager.voiceServerUpdates)
	}
}

func TestTTSVoiceAdapterUsesDisgoManagerWhenAvailable(t *testing.T) {
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{joinConn: &recordingDisgoConnection{guildID: "guild-1", channelID: "voice-1", delaySpeaking: true, pendingFrames: 3}}
	b.ttsDisgoVoiceManager = manager
	adapter := b.ttsVoiceAdapter(nil)
	if adapter == nil {
		t.Fatal("expected non-nil voice adapter")
	}
	conn, err := adapter.Join(context.Background(), "guild-1", "voice-1", false, false)
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	if conn == nil {
		t.Fatal("expected non-nil voice connection")
	}
	if manager.joinCalls != 1 {
		t.Fatalf("expected one disgo join call, got %d", manager.joinCalls)
	}
	if manager.joinGuildID != "guild-1" || manager.joinChannelID != "voice-1" {
		t.Fatalf("expected join on guild/channel guild-1/voice-1, got %q/%q", manager.joinGuildID, manager.joinChannelID)
	}
	delayedConn, ok := conn.(interface{ DelaySpeakingUntilFirstOpusSend() bool })
	if !ok || !delayedConn.DelaySpeakingUntilFirstOpusSend() {
		t.Fatal("expected wrapped disgo connection to expose delayed-speaking semantics")
	}
	pendingConn, ok := conn.(interface{ PendingOpusFrames() int })
	if !ok || pendingConn.PendingOpusFrames() != 3 {
		t.Fatalf("expected wrapped disgo connection to expose pending frames, got %#v", pendingConn)
	}
}

func TestTTSVoiceAdapterMapsDisgoPlaybackObservability(t *testing.T) {
	b := newTestBot()
	speakingAt := time.Now().Add(-30 * time.Millisecond)
	firstEgressAt := speakingAt.Add(10 * time.Millisecond)
	lastEgressAt := firstEgressAt.Add(20 * time.Millisecond)
	inner := &recordingDisgoConnection{
		guildID:   "guild-1",
		channelID: "voice-1",
		snapshot: disgovoice.PlaybackObservabilitySnapshot{
			SpeakingSignaledAt:     speakingAt,
			FirstTransportEgressAt: firstEgressAt,
			LastTransportEgressAt:  lastEgressAt,
		},
	}
	b.ttsDisgoVoiceManager = &recordingDisgoVoiceManager{joinConn: inner}
	adapter := b.ttsVoiceAdapter(nil)
	conn, err := adapter.Join(context.Background(), "guild-1", "voice-1", false, false)
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	observableConn, ok := conn.(interface {
		ResetTTSPlaybackObservability()
		TTSTransportTimingSnapshot() ttsTransportTimingSnapshot
	})
	if !ok {
		t.Fatal("expected wrapped disgo connection to expose playback observability")
	}
	snapshot := observableConn.TTSTransportTimingSnapshot()
	if !snapshot.SpeakingSignaledAt.Equal(speakingAt) || !snapshot.FirstTransportEgressAt.Equal(firstEgressAt) || !snapshot.LastTransportEgressAt.Equal(lastEgressAt) {
		t.Fatalf("unexpected mapped transport timing snapshot: %#v", snapshot)
	}
	observableConn.ResetTTSPlaybackObservability()
	if inner.resetCalls != 1 {
		t.Fatalf("expected reset to be forwarded once, got %d", inner.resetCalls)
	}
}

func TestTTSVoiceAdapterFallsBackToLegacyDiscordVoiceAndLogsWhenDisgoManagerUnavailable(t *testing.T) {
	b := newTestBot()
	b.session = &discordgo.Session{}
	var adapter voiceAdapter
	logs := captureBotLogsAtLevel(t, "info", func() {
		adapter = b.ttsVoiceAdapter(nil)
	})
	if adapter == nil {
		t.Fatal("expected legacy discord voice adapter fallback when disgo manager is unavailable")
	}
	if _, ok := adapter.(*discordVoiceAdapter); !ok {
		t.Fatalf("expected legacy discord voice adapter fallback, got %T", adapter)
	}
	for _, want := range []string{
		"TTS disgo voice manager unavailable",
		"legacy discordgo voice adapter",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected fallback log to contain %q, got %q", want, logs)
		}
	}
}

type recordingDisgoVoiceManager struct {
	voiceStateUpdates  int
	voiceServerUpdates int
	joinCalls          int
	joinGuildID        string
	joinChannelID      string
	joinConn           disgovoice.Connection
}

func (m *recordingDisgoVoiceManager) HandleVoiceStateUpdate(_ *discordgo.VoiceStateUpdate) {
	m.voiceStateUpdates++
}

func (m *recordingDisgoVoiceManager) HandleVoiceServerUpdate(_ *discordgo.VoiceServerUpdate) {
	m.voiceServerUpdates++
}

func (m *recordingDisgoVoiceManager) Join(_ context.Context, guildID, channelID string, _ disgovoice.JoinConfig) (disgovoice.Connection, error) {
	m.joinCalls++
	m.joinGuildID = guildID
	m.joinChannelID = channelID
	return m.joinConn, nil
}

func (m *recordingDisgoVoiceManager) Close(context.Context) {}

type recordingDisgoConnection struct {
	guildID       string
	channelID     string
	pendingFrames int
	delaySpeaking bool
	snapshot      disgovoice.PlaybackObservabilitySnapshot
	resetCalls    int
}

func (c *recordingDisgoConnection) GuildID() string {
	if c == nil {
		return ""
	}
	return c.guildID
}

func (c *recordingDisgoConnection) ChannelID() string {
	if c == nil {
		return ""
	}
	return c.channelID
}

func (c *recordingDisgoConnection) Speaking(bool) error { return nil }

func (c *recordingDisgoConnection) SendOpusFrame(context.Context, []byte) error { return nil }

func (c *recordingDisgoConnection) PendingOpusFrames() int {
	if c == nil {
		return 0
	}
	return c.pendingFrames
}

func (c *recordingDisgoConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	return true
}

func (c *recordingDisgoConnection) DelaySpeakingUntilFirstOpusSend() bool {
	if c == nil {
		return false
	}
	return c.delaySpeaking
}

func (c *recordingDisgoConnection) ResetPlaybackObservability() {
	if c == nil {
		return
	}
	c.resetCalls++
	c.snapshot = disgovoice.PlaybackObservabilitySnapshot{}
}

func (c *recordingDisgoConnection) PlaybackObservabilitySnapshot() disgovoice.PlaybackObservabilitySnapshot {
	if c == nil {
		return disgovoice.PlaybackObservabilitySnapshot{}
	}
	return c.snapshot
}

func (c *recordingDisgoConnection) Disconnect() error { return nil }
