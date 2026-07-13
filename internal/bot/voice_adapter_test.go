package bot

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgogateway "github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/disgovoice"
	"poolbot/internal/models"
)

func TestOnVoiceStateUpdateForwardsToDisgoManagerBeforeMembershipGate(t *testing.T) {
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{}
	b.ttsDisgoVoiceManager = manager
	b.onVoiceStateUpdate(&discordVoiceStateUpdate{VoiceState: &discordVoiceState{GuildID: "1", UserID: "2", ChannelID: "3", SessionID: "session-1"}})
	if manager.voiceStateUpdates != 1 {
		t.Fatalf("expected one forwarded voice state update, got %d", manager.voiceStateUpdates)
	}
	if manager.lastVoiceState.GuildID != snowflake.ID(1) || manager.lastVoiceState.UserID != snowflake.ID(2) {
		t.Fatalf("expected forwarded disgo voice state ids 1/2, got %#v", manager.lastVoiceState)
	}
	if manager.lastVoiceState.ChannelID == nil || *manager.lastVoiceState.ChannelID != snowflake.ID(3) {
		t.Fatalf("expected forwarded channel id 3, got %#v", manager.lastVoiceState.ChannelID)
	}
}

func TestOnVoiceServerUpdateForwardsToDisgoManager(t *testing.T) {
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{}
	b.ttsDisgoVoiceManager = manager
	b.onVoiceServerUpdate(&discordVoiceServerUpdate{GuildID: "7", Token: "token-1", Endpoint: "voice.discord.test"})
	if manager.voiceServerUpdates != 1 {
		t.Fatalf("expected one forwarded voice server update, got %d", manager.voiceServerUpdates)
	}
	if manager.lastVoiceServer.GuildID != snowflake.ID(7) || manager.lastVoiceServer.Token != "token-1" {
		t.Fatalf("unexpected forwarded voice server update: %#v", manager.lastVoiceServer)
	}
}

func TestDisgoBinderForwardsVoiceServerUpdateToDisgoManager(t *testing.T) {
	eventManager := &stubDisgoEventManager{}
	client := &disgobot.Client{EventManager: eventManager}
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{}
	b.ttsDisgoVoiceManager = manager

	bindDisgoBotHandlers(client, b)
	if len(eventManager.listeners) != 1 {
		t.Fatalf("expected one disgo listener registration, got %d", len(eventManager.listeners))
	}
	adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok {
		t.Fatalf("expected listener adapter, got %T", eventManager.listeners[0])
	}
	if adapter.OnVoiceServerUpdate == nil {
		t.Fatal("expected voice server update listener to be registered")
	}
	endpoint := "voice.disgo.test"
	adapter.OnVoiceServerUpdate(&disgoevents.VoiceServerUpdate{EventVoiceServerUpdate: disgogateway.EventVoiceServerUpdate{GuildID: snowflake.ID(9), Token: "token-9", Endpoint: &endpoint}})
	if manager.voiceServerUpdates != 1 {
		t.Fatalf("expected one forwarded disgo voice server update, got %d", manager.voiceServerUpdates)
	}
	if manager.lastVoiceServer.GuildID != snowflake.ID(9) || manager.lastVoiceServer.Token != "token-9" {
		t.Fatalf("unexpected forwarded disgo voice server update: %#v", manager.lastVoiceServer)
	}
	if manager.lastVoiceServer.Endpoint == nil || *manager.lastVoiceServer.Endpoint != endpoint {
		t.Fatalf("unexpected forwarded disgo voice endpoint: %#v", manager.lastVoiceServer.Endpoint)
	}
}

func TestDisgoBinderForwardsVoiceStateUpdateToDisgoManager(t *testing.T) {
	eventManager := &stubDisgoEventManager{}
	client := &disgobot.Client{EventManager: eventManager}
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{}
	b.ttsDisgoVoiceManager = manager

	bindDisgoBotHandlers(client, b)
	if len(eventManager.listeners) != 1 {
		t.Fatalf("expected one disgo listener registration, got %d", len(eventManager.listeners))
	}
	adapter, ok := eventManager.listeners[0].(*disgoevents.ListenerAdapter)
	if !ok {
		t.Fatalf("expected listener adapter, got %T", eventManager.listeners[0])
	}
	if adapter.OnGuildVoiceStateUpdate == nil {
		t.Fatal("expected voice state update listener to be registered")
	}
	channelID := snowflake.ID(3)
	adapter.OnGuildVoiceStateUpdate(&disgoevents.GuildVoiceStateUpdate{
		GenericGuildVoiceState: &disgoevents.GenericGuildVoiceState{
			VoiceState: disgodiscord.VoiceState{
				GuildID:   snowflake.ID(1),
				UserID:    snowflake.ID(2),
				ChannelID: &channelID,
				SessionID: "session-1",
			},
			Member: disgodiscord.Member{
				GuildID: snowflake.ID(1),
				User:    disgodiscord.User{ID: snowflake.ID(2), Username: "listener"},
			},
		},
	})
	if manager.voiceStateUpdates != 1 {
		t.Fatalf("expected one forwarded disgo voice state update, got %d", manager.voiceStateUpdates)
	}
	if manager.lastVoiceState.GuildID != snowflake.ID(1) || manager.lastVoiceState.UserID != snowflake.ID(2) {
		t.Fatalf("expected forwarded voice state ids 1/2, got %#v", manager.lastVoiceState)
	}
	if manager.lastVoiceState.ChannelID == nil || *manager.lastVoiceState.ChannelID != channelID {
		t.Fatalf("expected forwarded channel id %v, got %#v", channelID, manager.lastVoiceState.ChannelID)
	}
	if manager.lastVoiceState.SessionID != "session-1" {
		t.Fatalf("expected forwarded session id, got %q", manager.lastVoiceState.SessionID)
	}
}

func TestTTSVoiceAdapterUsesDisgoManagerWhenAvailable(t *testing.T) {
	b := newTestBot()
	manager := &recordingDisgoVoiceManager{joinConn: &recordingDisgoConnection{guildID: "guild-1", channelID: "voice-1", delaySpeaking: true, pendingFrames: 3}}
	b.ttsDisgoVoiceManager = manager
	adapter := b.ttsVoiceAdapter()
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

func TestDisgoWrappedVoiceConnectionPreservesRecoverableTransportError(t *testing.T) {
	sendErr := &disgovoice.RecoverableVoiceTransportError{Op: "udp_write", Err: errors.New("udp closed")}
	conn := &disgoWrappedVoiceConnection{inner: &recordingDisgoConnection{sendErr: sendErr}}

	err := conn.SendOpusFrame(context.Background(), []byte{0x01})
	var recoverable *disgovoice.RecoverableVoiceTransportError
	if !errors.As(err, &recoverable) {
		t.Fatalf("expected recoverable transport wrapper through adapter, got %T %[1]v", err)
	}
	if recoverable.Op != "udp_write" {
		t.Fatalf("recoverable Op = %q, want udp_write", recoverable.Op)
	}
}

func TestHandleReadyEventInitializesDisgoVoiceManager(t *testing.T) {
	b := newTestBot()
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(1), Username: "poolbot", Bot: true}})
	client := &disgobot.Client{Caches: caches}
	b.runtime = newDisgoRuntime(client)
	b.stateCache = newDisgoStateCache(client)
	b.registerGlobalCommandsFn = func(string, []commandSpec) ([]registeredCommand, error) {
		return []registeredCommand{}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) { return nil, nil }

	b.handleReadyEvent("poolbot", "1", 0)

	if b.getTTSDisgoVoiceManager() == nil {
		t.Fatal("expected handleReadyEvent to initialize disgo voice manager")
	}
}

func TestTTSVoiceAdapterMapsDisgoPlaybackObservability(t *testing.T) {
	b := newTestBot()
	speakingAt := time.Now().Add(-30 * time.Millisecond)
	stoppedAt := speakingAt.Add(20 * time.Millisecond)
	firstEgressAt := speakingAt.Add(10 * time.Millisecond)
	lastEgressAt := firstEgressAt.Add(20 * time.Millisecond)
	inner := &recordingDisgoConnection{
		guildID:   "guild-1",
		channelID: "voice-1",
		snapshot: disgovoice.PlaybackObservabilitySnapshot{
			SpeakingSignaledAt:     speakingAt,
			SpeakingStoppedAt:      stoppedAt,
			FirstTransportEgressAt: firstEgressAt,
			LastTransportEgressAt:  lastEgressAt,
		},
	}
	b.ttsDisgoVoiceManager = &recordingDisgoVoiceManager{joinConn: inner}
	adapter := b.ttsVoiceAdapter()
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
	if !snapshot.SpeakingSignaledAt.Equal(speakingAt) || !snapshot.SpeakingStoppedAt.Equal(stoppedAt) || !snapshot.FirstTransportEgressAt.Equal(firstEgressAt) || !snapshot.LastTransportEgressAt.Equal(lastEgressAt) {
		t.Fatalf("unexpected mapped transport timing snapshot: %#v", snapshot)
	}
	observableConn.ResetTTSPlaybackObservability()
	if inner.resetCalls != 1 {
		t.Fatalf("expected reset to be forwarded once, got %d", inner.resetCalls)
	}
}

func TestTTSVoiceAdapterReportsUnavailableWhenDisgoManagerUnavailable(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{})
	var adapter voiceAdapter
	logs := captureBotLogsAtLevel(t, "info", func() {
		adapter = b.ttsVoiceAdapter()
	})
	if adapter == nil {
		t.Fatal("expected non-nil unavailable adapter when disgo manager is unavailable")
	}
	if _, ok := adapter.(*unavailableVoiceAdapter); !ok {
		t.Fatalf("expected unavailable voice adapter, got %T", adapter)
	}
	for _, want := range []string{
		"TTS disgo voice manager unavailable",
		"voice playback disabled",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected unavailable log to contain %q, got %q", want, logs)
		}
	}
	if _, err := adapter.Join(context.Background(), "guild-1", "voice-1", false, false); !errors.Is(err, errTTSDisgoVoiceManagerUnavailable) {
		t.Fatalf("expected typed manager-unavailable error, got %v", err)
	}
}

type recordingDisgoVoiceManager struct {
	voiceStateUpdates  int
	voiceServerUpdates int
	lastVoiceState     disgogateway.EventVoiceStateUpdate
	lastVoiceServer    disgogateway.EventVoiceServerUpdate
	joinCalls          int
	joinGuildID        string
	joinChannelID      string
	joinConn           disgovoice.Connection
}

func (m *recordingDisgoVoiceManager) HandleVoiceStateUpdate(update disgogateway.EventVoiceStateUpdate) {
	m.voiceStateUpdates++
	m.lastVoiceState = update
}

func (m *recordingDisgoVoiceManager) HandleVoiceServerUpdate(update disgogateway.EventVoiceServerUpdate) {
	m.voiceServerUpdates++
	m.lastVoiceServer = update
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
	sendErr       error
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

func (c *recordingDisgoConnection) SendOpusFrame(context.Context, []byte) error { return c.sendErr }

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

func TestInitTTSDisgoVoiceManagerUsesDisgoRuntimeWithoutOwnedSession(t *testing.T) {
	b := newTestBot()
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(1), Username: "poolbot", Bot: true}})
	client := &disgobot.Client{Caches: caches}
	b.runtime = newDisgoRuntime(client)
	b.stateCache = newDisgoStateCache(client)

	if err := b.initTTSDisgoVoiceManager(); err != nil {
		t.Fatalf("initTTSDisgoVoiceManager returned error: %v", err)
	}
	if b.getTTSDisgoVoiceManager() == nil {
		t.Fatal("expected disgo runtime-only bot to initialize disgo voice manager")
	}
}

func TestInitTTSDisgoVoiceManagerUsesDisgoRuntimeAndStateCache(t *testing.T) {
	b := newTestBot()
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: snowflake.ID(1), Username: "poolbot", Bot: true}})
	client := &disgobot.Client{Caches: caches}
	b.runtime = newDisgoRuntime(client)
	b.stateCache = newDisgoStateCache(client)

	if err := b.initTTSDisgoVoiceManager(); err != nil {
		t.Fatalf("initTTSDisgoVoiceManager returned error: %v", err)
	}
	if b.getTTSDisgoVoiceManager() == nil {
		t.Fatal("expected disgo runtime bot to initialize disgo voice manager")
	}
}
