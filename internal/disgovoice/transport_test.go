package disgovoice

import (
	"context"
	"errors"
	"io"
	"iter"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"
)

func TestManagerHandleVoiceStateUpdateForwardsDisgoEvent(t *testing.T) {
	raw := &stubDisgoManager{}
	manager := &managerImpl{inner: raw}
	channelID := snowflake.ID(2)
	manager.HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate{VoiceState: disgodiscord.VoiceState{
		GuildID:   snowflake.ID(1),
		ChannelID: &channelID,
		UserID:    snowflake.ID(3),
		SessionID: "session-1",
	}})
	if raw.voiceStateUpdate.GuildID != snowflake.ID(1) {
		t.Fatalf("expected guild id 1, got %v", raw.voiceStateUpdate.GuildID)
	}
	if raw.voiceStateUpdate.UserID != snowflake.ID(3) {
		t.Fatalf("expected user id 3, got %v", raw.voiceStateUpdate.UserID)
	}
	if raw.voiceStateUpdate.ChannelID == nil || *raw.voiceStateUpdate.ChannelID != snowflake.ID(2) {
		t.Fatalf("expected channel id 2, got %v", raw.voiceStateUpdate.ChannelID)
	}
	if raw.voiceStateUpdate.SessionID != "session-1" {
		t.Fatalf("expected session id to be forwarded, got %q", raw.voiceStateUpdate.SessionID)
	}
}

func TestManagerHandleVoiceServerUpdateForwardsDisgoEvent(t *testing.T) {
	raw := &stubDisgoManager{}
	manager := &managerImpl{inner: raw}
	endpoint := "voice.discord.test"
	manager.HandleVoiceServerUpdate(disgogateway.EventVoiceServerUpdate{GuildID: snowflake.ID(7), Token: "token-1", Endpoint: &endpoint})
	if raw.voiceServerUpdate.GuildID != snowflake.ID(7) {
		t.Fatalf("expected guild id 7, got %v", raw.voiceServerUpdate.GuildID)
	}
	if raw.voiceServerUpdate.Token != "token-1" {
		t.Fatalf("expected token to be forwarded, got %q", raw.voiceServerUpdate.Token)
	}
	if raw.voiceServerUpdate.Endpoint == nil || *raw.voiceServerUpdate.Endpoint != endpoint {
		t.Fatalf("expected endpoint %q, got %v", endpoint, raw.voiceServerUpdate.Endpoint)
	}
}

func TestManagerJoinDoesNotBlockVoiceStateUpdates(t *testing.T) {
	openStarted := make(chan struct{})
	releaseOpen := make(chan struct{})
	raw := &stubDisgoManager{conn: &stubDisgoConn{udp: &stubUDPConn{}, openStarted: openStarted, releaseOpen: releaseOpen}}
	manager := &managerImpl{inner: raw}

	joinDone := make(chan error, 1)
	go func() {
		_, err := manager.Join(context.Background(), "11", "22", JoinConfig{})
		joinDone <- err
	}()

	select {
	case <-openStarted:
	case <-time.After(time.Second):
		t.Fatal("join did not start opening")
	}

	handled := make(chan struct{})
	go func() {
		channelID := snowflake.ID(22)
		manager.HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate{VoiceState: disgodiscord.VoiceState{
			GuildID:   snowflake.ID(11),
			ChannelID: &channelID,
			UserID:    snowflake.ID(33),
		}})
		close(handled)
	}()

	select {
	case <-handled:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("voice state update blocked behind Join")
	}

	close(releaseOpen)
	if err := <-joinDone; err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
}

func TestManagerJoinOpensUnderlyingConnection(t *testing.T) {
	conn := &stubDisgoConn{udp: &stubUDPConn{}}
	raw := &stubDisgoManager{conn: conn}
	manager := &managerImpl{inner: raw}
	joined, err := manager.Join(context.Background(), "11", "22", JoinConfig{Mute: true, Deaf: false})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	if joined == nil {
		t.Fatal("expected joined connection")
	}
	if conn.openGuildID != snowflake.ID(11) || conn.openChannelID != snowflake.ID(22) {
		t.Fatalf("expected open on guild/channel 11/22, got %v/%v", conn.openGuildID, conn.openChannelID)
	}
	if !conn.openMute || conn.openDeaf {
		t.Fatalf("expected mute=true deaf=false, got mute=%t deaf=%t", conn.openMute, conn.openDeaf)
	}
	if joined.GuildID() != "11" || joined.ChannelID() != "22" {
		t.Fatalf("expected wrapped string ids 11/22, got %q/%q", joined.GuildID(), joined.ChannelID())
	}
	if err := joined.Disconnect(); err != nil {
		t.Fatalf("Disconnect returned error: %v", err)
	}
}

func TestTransportConnectionPreSignalsSpeakingAndWritesDirectly(t *testing.T) {
	udp := &stubUDPConn{}
	conn := newTransportConnection(&stubDisgoConn{udp: udp}, "guild-1", "voice-1")
	defer func() {
		_ = conn.Disconnect()
	}()
	if !conn.ForcePreSignalTTSPlaybackSpeaking() {
		t.Fatal("expected direct disgo transport to request playback-layer pre-signal")
	}
	if !conn.DelaySpeakingUntilFirstOpusSend() {
		t.Fatal("expected raw disgo transport to delay speaking until first send")
	}
	if err := conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("SendOpusFrame returned error: %v", err)
	}
	if pending := conn.PendingOpusFrames(); pending != 0 {
		t.Fatalf("expected no pending frames for direct-write transport, got %d", pending)
	}
	flags := conn.conn.(*stubDisgoConn).speakingFlags()
	if len(flags) < 1 || flags[0] != disgovoice.SpeakingFlagMicrophone {
		t.Fatalf("expected speaking start flag, got %v", flags)
	}
	if len(udp.snapshot()) != 1 {
		t.Fatalf("expected one UDP frame write, got %d", len(udp.snapshot()))
	}
	snapshot := conn.PlaybackObservabilitySnapshot()
	if snapshot.SpeakingSignaledAt.IsZero() {
		t.Fatal("expected speaking signal timestamp to be recorded")
	}
	if snapshot.FirstTransportEgressAt.IsZero() || snapshot.LastTransportEgressAt.IsZero() {
		t.Fatalf("expected transport egress timestamps to be recorded, got %#v", snapshot)
	}
	if snapshot.FirstTransportEgressAt.Before(snapshot.SpeakingSignaledAt) {
		t.Fatalf("expected first egress after speaking signal, got %#v", snapshot)
	}
	if err := conn.Speaking(false); err != nil {
		t.Fatalf("Speaking(false) returned error: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		flags = conn.conn.(*stubDisgoConn).speakingFlags()
		if len(flags) >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(flags) < 2 || flags[1] != disgovoice.SpeakingFlagNone {
		t.Fatalf("expected explicit speaking stop flag, got %v", flags)
	}
	if snapshot = conn.PlaybackObservabilitySnapshot(); snapshot.SpeakingStoppedAt.IsZero() {
		t.Fatalf("expected speaking stop timestamp to be recorded, got %#v", snapshot)
	}
}

func TestTransportConnectionResetPlaybackObservabilityClearsTimingSnapshot(t *testing.T) {
	conn := newTransportConnection(&stubDisgoConn{udp: &stubUDPConn{}}, "guild-1", "voice-1")
	defer func() { _ = conn.Disconnect() }()
	if err := conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("SendOpusFrame returned error: %v", err)
	}
	before := conn.PlaybackObservabilitySnapshot()
	if before.SpeakingSignaledAt.IsZero() || before.FirstTransportEgressAt.IsZero() {
		t.Fatalf("expected non-zero observability snapshot before reset, got %#v", before)
	}
	conn.ResetPlaybackObservability()
	after := conn.PlaybackObservabilitySnapshot()
	if !after.SpeakingSignaledAt.IsZero() || !after.SpeakingStoppedAt.IsZero() || !after.FirstTransportEgressAt.IsZero() || !after.LastTransportEgressAt.IsZero() {
		t.Fatalf("expected zeroed observability snapshot after reset, got %#v", after)
	}
}

func TestTransportConnectionPropagatesSpeakingError(t *testing.T) {
	rawConn := &stubDisgoConn{udp: &stubUDPConn{}, setSpeakingErr: context.DeadlineExceeded}
	conn := newTransportConnection(rawConn, "guild-1", "voice-1")
	defer func() { _ = conn.Disconnect() }()
	if err := conn.SendOpusFrame(context.Background(), []byte{0x01}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected speaking error to propagate, got %v", err)
	}
	if len(rawConn.udp.snapshot()) != 0 {
		t.Fatal("expected no UDP writes after speaking failure")
	}
}

func TestTransportConnectionDoesNotClassifySpeakingErrorRecoverable(t *testing.T) {
	rawConn := &stubDisgoConn{udp: &stubUDPConn{}, setSpeakingErr: context.DeadlineExceeded}
	conn := newTransportConnection(rawConn, "guild-1", "voice-1")
	defer func() { _ = conn.Disconnect() }()

	err := conn.SendOpusFrame(context.Background(), []byte{0x01})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error identity, got %v", err)
	}
	if IsRecoverableVoiceTransportSendError(err) {
		t.Fatalf("expected speaking error to remain non-recoverable")
	}
}

func TestTransportConnectionDoesNotClassifySetSpeakingNotReadyRecoverable(t *testing.T) {
	rawConn := &stubDisgoConn{udp: &stubUDPConn{}, setSpeakingErr: ErrVoiceTransportNotReady}
	conn := newTransportConnection(rawConn, "guild-1", "voice-1")
	defer func() { _ = conn.Disconnect() }()

	err := conn.SendOpusFrame(context.Background(), []byte{0x01})
	if !errors.Is(err, ErrVoiceTransportNotReady) {
		t.Fatalf("expected not-ready error identity, got %v", err)
	}
	if IsRecoverableVoiceTransportSendError(err) {
		t.Fatalf("expected SetSpeaking not-ready error to remain non-recoverable")
	}
}

func TestTransportEnsureSpeakingClosedTransportIsRecoverable(t *testing.T) {
	conn := newTransportConnection(&stubDisgoConn{udp: &stubUDPConn{}}, "guild-1", "voice-1")
	close(conn.closedCh)

	err := conn.ensureSpeaking(context.Background(), mediaKeyGeneration{})
	if !errors.Is(err, ErrVoiceTransportNotReady) {
		t.Fatalf("expected not-ready error identity, got %v", err)
	}
	var recoverable *RecoverableVoiceTransportError
	if !errors.As(err, &recoverable) {
		t.Fatalf("expected recoverable wrapper from closed ensureSpeaking path, got %T %[1]v", err)
	}
}

func TestTransportConnectionReturnsRecoverableNotReadyWhenUDPUnavailable(t *testing.T) {
	conn := newTransportConnection(&stubDisgoConn{}, "guild-1", "voice-1")
	defer func() { _ = conn.Disconnect() }()
	err := conn.SendOpusFrame(context.Background(), []byte{0x01})
	if !errors.Is(err, ErrVoiceTransportNotReady) {
		t.Fatalf("expected transport-not-ready error, got %v", err)
	}
	var recoverable *RecoverableVoiceTransportError
	if !errors.As(err, &recoverable) {
		t.Fatalf("expected recoverable transport wrapper, got %T %[1]v", err)
	}
	if !IsRecoverableVoiceTransportSendError(err) {
		t.Fatalf("expected IsRecoverableVoiceTransportSendError true")
	}
}

func TestTransportConnectionWrapsUDPWriteFailureAsRecoverable(t *testing.T) {
	writeErr := errors.New("udp closed")
	conn := newTransportConnection(&stubDisgoConn{udp: &stubUDPConn{writeErr: writeErr}}, "guild-1", "voice-1")
	defer func() { _ = conn.Disconnect() }()

	err := conn.SendOpusFrame(context.Background(), []byte{0x01})
	if !errors.Is(err, writeErr) {
		t.Fatalf("expected write error identity, got %v", err)
	}
	var recoverable *RecoverableVoiceTransportError
	if !errors.As(err, &recoverable) {
		t.Fatalf("expected recoverable transport wrapper, got %T %[1]v", err)
	}
	if recoverable.Op != "udp_write" {
		t.Fatalf("recoverable Op = %q, want udp_write", recoverable.Op)
	}
}

func TestTransportConnectionWrapsShortWriteAsRecoverable(t *testing.T) {
	conn := newTransportConnection(&stubDisgoConn{udp: &stubUDPConn{shortWrite: true}}, "guild-1", "voice-1")
	defer func() { _ = conn.Disconnect() }()

	err := conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02})
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("expected short write identity, got %v", err)
	}
	var recoverable *RecoverableVoiceTransportError
	if !errors.As(err, &recoverable) {
		t.Fatalf("expected recoverable transport wrapper, got %T %[1]v", err)
	}
}

func TestManagerJoinClosesConnectionWhenOpenFails(t *testing.T) {
	conn := &stubDisgoConn{udp: &stubUDPConn{}, openErr: context.Canceled}
	raw := &stubDisgoManager{conn: conn}
	manager := &managerImpl{inner: raw}
	_, err := manager.Join(context.Background(), "11", "22", JoinConfig{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if conn.closeCount() != 1 {
		t.Fatalf("expected failed join to close connection once, got %d", conn.closeCount())
	}
}

func TestTransportConnectionDisconnectIsIdempotent(t *testing.T) {
	rawConn := &stubDisgoConn{udp: &stubUDPConn{}}
	conn := newTransportConnection(rawConn, "guild-1", "voice-1")
	if err := conn.Disconnect(); err != nil {
		t.Fatalf("first Disconnect returned error: %v", err)
	}
	if err := conn.Disconnect(); err != nil {
		t.Fatalf("second Disconnect returned error: %v", err)
	}
	if rawConn.closeCount() != 1 {
		t.Fatalf("expected one underlying close, got %d", rawConn.closeCount())
	}
}

func TestTransportConnectionDisconnectRecoversClosePanic(t *testing.T) {
	conn := newTransportConnection(&stubDisgoConn{panicOnClose: true}, "guild-1", "voice-1")
	err := conn.Disconnect()
	if err == nil || !strings.Contains(err.Error(), "disconnect panic recovered") {
		t.Fatalf("Disconnect error = %v, want bounded recovered panic error", err)
	}
	if strings.Contains(err.Error(), "close panic") {
		t.Fatalf("Disconnect error leaked panic payload: %v", err)
	}
}

func TestManagerJoinRecoversPanicWithoutPayload(t *testing.T) {
	raw := &stubDisgoManager{panicOnCreateConn: "join payload https://voice.example/connect?token=SECRET path=/tmp/poolbot/voice.sock"}
	manager := &managerImpl{inner: raw}

	_, err := manager.Join(context.Background(), "11", "22", JoinConfig{})
	if err == nil || !strings.Contains(err.Error(), "join panic recovered") {
		t.Fatalf("Join error = %v, want bounded recovered panic error", err)
	}
	for _, leaked := range []string{"token=SECRET", "voice.example/connect", "/tmp/poolbot/voice.sock", "join payload"} {
		if strings.Contains(err.Error(), leaked) {
			t.Fatalf("Join error leaked panic payload %q: %v", leaked, err)
		}
	}
}

type stubDisgoManager struct {
	conn              *stubDisgoConn
	voiceStateUpdate  disgogateway.EventVoiceStateUpdate
	voiceServerUpdate disgogateway.EventVoiceServerUpdate
	panicOnCreateConn any
}

func (m *stubDisgoManager) HandleVoiceStateUpdate(update disgogateway.EventVoiceStateUpdate) {
	m.voiceStateUpdate = update
}

func (m *stubDisgoManager) HandleVoiceServerUpdate(update disgogateway.EventVoiceServerUpdate) {
	m.voiceServerUpdate = update
}

func (m *stubDisgoManager) CreateConn(guildID snowflake.ID) disgovoice.Conn {
	if m.panicOnCreateConn != nil {
		panic(m.panicOnCreateConn)
	}
	if m.conn == nil {
		m.conn = &stubDisgoConn{udp: &stubUDPConn{}}
	}
	m.conn.openGuildID = guildID
	return m.conn
}

func (m *stubDisgoManager) GetConn(guildID snowflake.ID) disgovoice.Conn {
	if m.conn != nil && m.conn.openGuildID == guildID {
		return m.conn
	}
	return nil
}

func (m *stubDisgoManager) Conns() iter.Seq[disgovoice.Conn] {
	return func(yield func(disgovoice.Conn) bool) {
		if m.conn != nil {
			yield(m.conn)
		}
	}
}

func (m *stubDisgoManager) RemoveConn(guildID snowflake.ID) {
	if m.conn != nil && m.conn.openGuildID == guildID {
		m.conn = nil
	}
}

func (m *stubDisgoManager) Close(_ context.Context) {}

type stubDisgoConn struct {
	mu sync.Mutex

	udp            *stubUDPConn
	gateway        disgovoice.Gateway
	openGuildID    snowflake.ID
	openChannelID  snowflake.ID
	openMute       bool
	openDeaf       bool
	setSpeaking    []disgovoice.SpeakingFlags
	setSpeakingErr error
	openErr        error
	closeCalls     int
	panicOnClose   bool
	openStarted    chan struct{}
	releaseOpen    chan struct{}
	providerCancel context.CancelFunc
}

func (c *stubDisgoConn) Gateway() disgovoice.Gateway { return c.gateway }

func (c *stubDisgoConn) DAVE() godave.Session { return nil }

func (c *stubDisgoConn) ChannelID() *snowflake.ID {
	if c == nil || c.openChannelID == 0 {
		return nil
	}
	id := c.openChannelID
	return &id
}

func (c *stubDisgoConn) GuildID() snowflake.ID {
	if c == nil {
		return 0
	}
	return c.openGuildID
}

func (c *stubDisgoConn) UserIDBySSRC(uint32) snowflake.ID { return 0 }

func (c *stubDisgoConn) SetSpeaking(_ context.Context, flags disgovoice.SpeakingFlags) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.setSpeakingErr != nil {
		return c.setSpeakingErr
	}
	c.setSpeaking = append(c.setSpeaking, flags)
	return nil
}

func (c *stubDisgoConn) SetOpusFrameProvider(provider disgovoice.OpusFrameProvider) {
	c.mu.Lock()
	if c.providerCancel != nil {
		c.providerCancel()
		c.providerCancel = nil
	}
	c.mu.Unlock()
	if provider == nil {
		return
	}
	var observer *transportConnection
	if observableProvider, ok := provider.(interface{ transportConnection() *transportConnection }); ok {
		observer = observableProvider.transportConnection()
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.providerCancel = cancel
	c.mu.Unlock()
	go func() {
		silentFrames := 5
		sentSpeakingStart := false
		providerWithAck, _ := provider.(interface{ complete(error) })
		for {
			select {
			case <-ctx.Done():
				provider.Close()
				return
			default:
			}
			opus, err := provider.ProvideOpusFrame()
			if err != nil && err != io.EOF {
				if providerWithAck != nil {
					providerWithAck.complete(err)
				}
				continue
			}
			if len(opus) == 0 {
				if silentFrames > 0 {
					if c.udp != nil {
						_, _ = c.udp.Write(disgovoice.SilenceAudioFrame)
					}
					if observer != nil {
						observer.recordTransportEgress(time.Now())
					}
					silentFrames--
					continue
				}
				_ = c.SetSpeaking(context.Background(), disgovoice.SpeakingFlagNone)
				if observer != nil {
					observer.stateMu.Lock()
					observer.speaking = false
					observer.stateMu.Unlock()
				}
				provider.Close()
				return
			}
			if !sentSpeakingStart {
				if err := c.SetSpeaking(context.Background(), disgovoice.SpeakingFlagMicrophone); err != nil {
					if providerWithAck != nil {
						providerWithAck.complete(err)
					}
					return
				}
				if observer != nil {
					observer.stateMu.Lock()
					observer.speaking = true
					observer.recordSpeakingSignalLocked(time.Now())
					observer.stateMu.Unlock()
				}
				sentSpeakingStart = true
				silentFrames = 5
			}
			if c.udp == nil {
				if providerWithAck != nil {
					providerWithAck.complete(ErrVoiceTransportNotReady)
				}
				return
			}
			if _, err := c.udp.Write(opus); err != nil {
				if providerWithAck != nil {
					providerWithAck.complete(err)
				}
				return
			}
			if providerWithAck != nil {
				providerWithAck.complete(nil)
			}
			if observer != nil {
				observer.recordTransportEgress(time.Now())
			}
		}
	}()
}

func (c *stubDisgoConn) SetOpusFrameReceiver(disgovoice.OpusFrameReceiver) {}

func (c *stubDisgoConn) HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate) {}

func (c *stubDisgoConn) HandleVoiceServerUpdate(disgogateway.EventVoiceServerUpdate) {}

func (c *stubDisgoConn) UDP() disgovoice.UDPConn {
	if c == nil || c.udp == nil {
		return nil
	}
	return c.udp
}

func (c *stubDisgoConn) Open(_ context.Context, channelID snowflake.ID, selfMute bool, selfDeaf bool) error {
	c.mu.Lock()
	if c.openErr != nil {
		c.mu.Unlock()
		return c.openErr
	}
	c.openChannelID = channelID
	c.openMute = selfMute
	c.openDeaf = selfDeaf
	openStarted := c.openStarted
	releaseOpen := c.releaseOpen
	c.mu.Unlock()
	if openStarted != nil {
		close(openStarted)
	}
	if releaseOpen != nil {
		<-releaseOpen
	}
	return nil
}

func (c *stubDisgoConn) Close(_ context.Context) {
	if c.panicOnClose {
		panic("close panic")
	}
	c.mu.Lock()
	if c.providerCancel != nil {
		c.providerCancel()
		c.providerCancel = nil
	}
	c.closeCalls++
	c.mu.Unlock()
}

func (c *stubDisgoConn) speakingFlags() []disgovoice.SpeakingFlags {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]disgovoice.SpeakingFlags(nil), c.setSpeaking...)
}

func (c *stubDisgoConn) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeCalls
}

type stubUDPConn struct {
	mu           sync.Mutex
	writes       [][]byte
	writeErr     error
	shortWrite   bool
	secretKeyErr error
}

func (c *stubUDPConn) rejectSecretKeys(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.secretKeyErr = err
}

func (c *stubUDPConn) LocalAddr() net.Addr { return nil }

func (c *stubUDPConn) RemoteAddr() net.Addr { return nil }

func (c *stubUDPConn) SetSecretKey(disgovoice.EncryptionMode, []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.secretKeyErr
}

func (c *stubUDPConn) SetDeadline(time.Time) error { return nil }

func (c *stubUDPConn) SetReadDeadline(time.Time) error { return nil }

func (c *stubUDPConn) SetWriteDeadline(time.Time) error { return nil }

func (c *stubUDPConn) Open(context.Context, string, int, uint32) (string, int, error) {
	return "", 0, nil
}

func (c *stubUDPConn) Close() error { return nil }

func (c *stubUDPConn) Read([]byte) (int, error) { return 0, io.EOF }

func (c *stubUDPConn) ReadPacket() (*disgovoice.Packet, error) { return nil, io.EOF }

func (c *stubUDPConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	c.writes = append(c.writes, append([]byte(nil), p...))
	if c.shortWrite {
		return len(p) - 1, nil
	}
	return len(p), nil
}

func (c *stubUDPConn) snapshot() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	cloned := make([][]byte, 0, len(c.writes))
	for _, write := range c.writes {
		cloned = append(cloned, append([]byte(nil), write...))
	}
	return cloned
}
