package discordvoice

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/gorilla/websocket"
	"golang.org/x/crypto/chacha20poly1305"
)

func TestNormalizeVoiceGatewayURLAddsModernVersionQuery(t *testing.T) {
	got := normalizeVoiceGatewayURL("us-east123.discord.media:80")
	const want = "wss://us-east123.discord.media/?v=8&encoding=json"
	if got != want {
		t.Fatalf("normalizeVoiceGatewayURL() = %q, want %q", got, want)
	}
}

func TestSelectEncryptionModePrefersModernOfferedModes(t *testing.T) {
	offered := []string{encryptionModeAEADXChaCha20Poly1305RTPSize, encryptionModeAEADAES256GCMRTPSize}
	if got := selectEncryptionMode(offered, ""); got != encryptionModeAEADAES256GCMRTPSize {
		t.Fatalf("selectEncryptionMode() = %q, want %q", got, encryptionModeAEADAES256GCMRTPSize)
	}
}

func TestJoinCreatesRepoLocalTransportAndSendsOpusOverUDP(t *testing.T) {
	secretKey := make([]byte, 32)
	for i := range secretKey {
		secretKey[i] = byte(i + 1)
	}

	ws := newFakeVoiceWebsocket()
	ws.enqueueVoiceEvent(t, voiceGatewayOpHello, voiceGatewayHelloData{HeartbeatInterval: 60000})
	ws.onWriteJSON = func(payload []byte) {
		event := decodeGatewayWrite(t, payload)
		switch event.Op {
		case voiceGatewayOpIdentify:
			ws.enqueueVoiceEvent(t, voiceGatewayOpReady, voiceGatewayReadyData{
				SSRC: 42,
				IP:   "127.0.0.1",
				Port: 5000,
				Modes: []string{
					encryptionModeAEADXChaCha20Poly1305RTPSize,
					encryptionModeAEADAES256GCMRTPSize,
				},
			})
		case voiceGatewayOpSelectProtocol:
			var op voiceGatewaySelectProtocolOp
			if err := json.Unmarshal(payload, &op); err != nil {
				t.Fatalf("unmarshal select protocol payload: %v", err)
			}
			if got, want := op.Data.Data.Mode, encryptionModeAEADAES256GCMRTPSize; got != want {
				t.Fatalf("selected mode = %q, want %q", got, want)
			}
			if got, want := op.Data.Data.Address, "203.0.113.7"; got != want {
				t.Fatalf("discovery address = %q, want %q", got, want)
			}
			if got, want := op.Data.Data.Port, uint16(65000); got != want {
				t.Fatalf("discovery port = %d, want %d", got, want)
			}
			ws.enqueueVoiceEvent(t, voiceGatewayOpSessionDescription, voiceGatewaySessionDescriptionData{
				Mode:      op.Data.Data.Mode,
				SecretKey: append([]byte(nil), secretKey...),
			})
		}
	}

	udp := &fakeVoiceUDPConn{discoveryResponse: buildUDPDiscoveryResponse(t, "203.0.113.7", 65000)}
	oldDialVoiceGateway := dialVoiceGateway
	oldOpenVoiceUDPConnection := openVoiceUDPConnection
	t.Cleanup(func() {
		dialVoiceGateway = oldDialVoiceGateway
		openVoiceUDPConnection = oldOpenVoiceUDPConnection
	})

	var dialedGatewayURL string
	dialVoiceGateway = func(ctx context.Context, gatewayURL string, dialer *websocket.Dialer) (voiceWebsocketConn, error) {
		dialedGatewayURL = gatewayURL
		return ws, nil
	}
	openVoiceUDPConnection = func(host string, port int) (voiceUDPConn, error) {
		if host != "127.0.0.1" || port != 5000 {
			t.Fatalf("openVoiceUDPConnection(%q, %d) unexpected", host, port)
		}
		return udp, nil
	}

	session := &fakeJoinSession{}
	session.joinManualFunc = func(guildID, channelID string, mute, deaf bool) error {
		session.emitVoiceState(&discordgo.VoiceStateUpdate{VoiceState: &discordgo.VoiceState{
			GuildID:   guildID,
			UserID:    "bot-1",
			ChannelID: channelID,
			SessionID: "session-1",
		}})
		session.emitVoiceServer(&discordgo.VoiceServerUpdate{GuildID: guildID, Endpoint: "us-west456.discord.media:80", Token: "voice-token"})
		return nil
	}

	conn, err := Join(context.Background(), session, "guild-1", "voice-1", JoinConfig{})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}

	transport, ok := conn.(*transportConnection)
	if !ok {
		t.Fatalf("Join returned %T, want *transportConnection", conn)
	}
	if got, want := dialedGatewayURL, "wss://us-west456.discord.media/?v=8&encoding=json"; got != want {
		t.Fatalf("gateway URL = %q, want %q", got, want)
	}
	if got, want := transport.state.GatewayURL, dialedGatewayURL; got != want {
		t.Fatalf("transport.state.GatewayURL = %q, want %q", got, want)
	}
	if got, want := transport.state.PreferredMode, encryptionModeAEADAES256GCMRTPSize; got != want {
		t.Fatalf("transport.state.PreferredMode = %q, want %q", got, want)
	}
	if got, want := transport.state.NegotiatedMode, encryptionModeAEADAES256GCMRTPSize; got != want {
		t.Fatalf("transport.state.NegotiatedMode = %q, want %q", got, want)
	}

	if err := conn.Speaking(true); err != nil {
		t.Fatalf("Speaking(true) returned error: %v", err)
	}

	frame := []byte{0x01, 0x02, 0x03, 0x04}
	if err := conn.SendOpusFrame(context.Background(), frame); err != nil {
		t.Fatalf("SendOpusFrame returned error: %v", err)
	}

	udpWrites := udp.snapshotWrites()
	if len(udpWrites) < 2 {
		t.Fatalf("expected discovery + audio UDP writes, got %d", len(udpWrites))
	}
	if got, want := binary.BigEndian.Uint16(udpWrites[0][:2]), uint16(1); got != want {
		t.Fatalf("discovery packet type = %d, want %d", got, want)
	}
	audioPacket := udpWrites[len(udpWrites)-1]
	if got, want := audioPacket[1], byte(rtpPayloadTypeAudio); got != want {
		t.Fatalf("RTP payload type = %#x, want %#x", got, want)
	}
	if got, want := decryptVoicePacket(t, encryptionModeAEADAES256GCMRTPSize, secretKey, audioPacket), frame; !bytes.Equal(got, want) {
		t.Fatalf("decrypted audio packet = %x, want %x", got, want)
	}

	if err := conn.Disconnect(); err != nil {
		t.Fatalf("Disconnect returned error: %v", err)
	}

	joinCalls := session.snapshotJoinCalls()
	if len(joinCalls) != 2 {
		t.Fatalf("expected join + leave calls, got %d", len(joinCalls))
	}
	if got := joinCalls[1].channelID; got != "" {
		t.Fatalf("disconnect channelID = %q, want empty", got)
	}
	if ws.closeCount() == 0 {
		t.Fatal("expected voice websocket close")
	}
	if udp.closeCount() == 0 {
		t.Fatal("expected voice UDP close")
	}

	writes := ws.snapshotWrites()
	if len(writes) < 3 {
		t.Fatalf("expected identify/select-protocol/speaking writes, got %d", len(writes))
	}
	var speaking voiceGatewaySpeakingOp
	if err := json.Unmarshal(writes[len(writes)-1], &speaking); err != nil {
		t.Fatalf("unmarshal speaking payload: %v", err)
	}
	if got, want := speaking.Data.Speaking, speakingFlagMic; got != want {
		t.Fatalf("speaking flag = %d, want %d", got, want)
	}
	if got, want := speaking.Data.SSRC, uint32(42); got != want {
		t.Fatalf("speaking SSRC = %d, want %d", got, want)
	}
}

func TestJoinSendsLeaveAfterContextCancellation(t *testing.T) {
	oldDialVoiceGateway := dialVoiceGateway
	oldOpenVoiceUDPConnection := openVoiceUDPConnection
	t.Cleanup(func() {
		dialVoiceGateway = oldDialVoiceGateway
		openVoiceUDPConnection = oldOpenVoiceUDPConnection
	})
	dialVoiceGateway = func(ctx context.Context, gatewayURL string, dialer *websocket.Dialer) (voiceWebsocketConn, error) {
		t.Fatal("dialVoiceGateway should not run after cancellation")
		return nil, nil
	}
	openVoiceUDPConnection = func(host string, port int) (voiceUDPConn, error) {
		t.Fatal("openVoiceUDPConnection should not run after cancellation")
		return nil, nil
	}

	started := make(chan struct{})
	release := make(chan struct{})
	left := make(chan struct{})
	session := &fakeJoinSession{}
	session.joinManualFunc = func(guildID, channelID string, mute, deaf bool) error {
		if channelID == "" {
			close(left)
			return nil
		}
		close(started)
		<-release
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan struct{})
	var gotConn Connection
	var gotErr error
	go func() {
		gotConn, gotErr = Join(ctx, session, "guild-1", "voice-1", JoinConfig{})
		close(done)
	}()

	<-started
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("join did not return after cancellation")
	}
	if gotConn != nil {
		t.Fatalf("expected no connection on cancellation, got %#v", gotConn)
	}
	if gotErr != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", gotErr)
	}

	close(release)
	select {
	case <-left:
	case <-time.After(time.Second):
		t.Fatal("expected cancellation cleanup to send a leave voice state update")
	}
}

func TestJoinCancellationWithHungJoinLeavesOnlyJoinWorkerActive(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
	})

	session := &fakeJoinSession{}
	session.joinManualFunc = func(guildID, channelID string, mute, deaf bool) error {
		if channelID != "" {
			close(started)
		}
		<-release
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan error, 1)
	go func() {
		_, err := Join(ctx, session, "guild-1", "voice-1", JoinConfig{})
		done <- err
	}()

	<-started
	cancel()
	releaseOnce.Do(func() { close(release) })

	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("join did not return after cancellation")
	}

	deadline := time.Now().Add(time.Second)
	for {
		dump := goroutineDump()
		count := strings.Count(dump, "poolbot/internal/discordvoice.runJoinCall")
		if count == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected no active join workers after cancellation, got %d\n%s", count, dump)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func goroutineDump() string {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return string(buf[:n])
}

type manualJoinCall struct {
	guildID   string
	channelID string
	mute      bool
	deaf      bool
}

type fakeJoinSession struct {
	mu               sync.Mutex
	joinCalls        []manualJoinCall
	joinManualFunc   func(guildID, channelID string, mute, deaf bool) error
	voiceStateHooks  map[int]func(*discordgo.Session, *discordgo.VoiceStateUpdate)
	voiceServerHooks map[int]func(*discordgo.Session, *discordgo.VoiceServerUpdate)
	nextHookID       int
}

func (s *fakeJoinSession) AddHandler(handler interface{}) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.nextHookID
	s.nextHookID++
	s.ensureHookMaps()

	switch h := handler.(type) {
	case func(*discordgo.Session, *discordgo.VoiceStateUpdate):
		s.voiceStateHooks[id] = h
	case func(*discordgo.Session, *discordgo.VoiceServerUpdate):
		s.voiceServerHooks[id] = h
	default:
		return func() {}
	}

	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.voiceStateHooks, id)
		delete(s.voiceServerHooks, id)
	}
}

func (s *fakeJoinSession) ChannelVoiceJoinManual(guildID, channelID string, mute, deaf bool) error {
	s.mu.Lock()
	s.joinCalls = append(s.joinCalls, manualJoinCall{guildID: guildID, channelID: channelID, mute: mute, deaf: deaf})
	joinManualFunc := s.joinManualFunc
	s.mu.Unlock()
	if joinManualFunc != nil {
		return joinManualFunc(guildID, channelID, mute, deaf)
	}
	return nil
}

func (s *fakeJoinSession) emitVoiceState(update *discordgo.VoiceStateUpdate) {
	for _, hook := range s.snapshotVoiceStateHooks() {
		hook(nil, update)
	}
}

func (s *fakeJoinSession) emitVoiceServer(update *discordgo.VoiceServerUpdate) {
	for _, hook := range s.snapshotVoiceServerHooks() {
		hook(nil, update)
	}
}

func (s *fakeJoinSession) snapshotJoinCalls() []manualJoinCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]manualJoinCall(nil), s.joinCalls...)
}

func (s *fakeJoinSession) snapshotVoiceStateHooks() []func(*discordgo.Session, *discordgo.VoiceStateUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values := make([]func(*discordgo.Session, *discordgo.VoiceStateUpdate), 0, len(s.voiceStateHooks))
	for _, hook := range s.voiceStateHooks {
		values = append(values, hook)
	}
	return values
}

func (s *fakeJoinSession) snapshotVoiceServerHooks() []func(*discordgo.Session, *discordgo.VoiceServerUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values := make([]func(*discordgo.Session, *discordgo.VoiceServerUpdate), 0, len(s.voiceServerHooks))
	for _, hook := range s.voiceServerHooks {
		values = append(values, hook)
	}
	return values
}

func (s *fakeJoinSession) ensureHookMaps() {
	if s.voiceStateHooks == nil {
		s.voiceStateHooks = make(map[int]func(*discordgo.Session, *discordgo.VoiceStateUpdate))
	}
	if s.voiceServerHooks == nil {
		s.voiceServerHooks = make(map[int]func(*discordgo.Session, *discordgo.VoiceServerUpdate))
	}
}

type fakeVoiceWebsocket struct {
	mu          sync.Mutex
	incoming    chan fakeVoiceMessage
	writeJSONs  [][]byte
	writeFrames [][]byte
	onWriteJSON func(payload []byte)
	closed      bool
	closeCalls  int
}

type fakeVoiceMessage struct {
	messageType int
	payload     []byte
}

func newFakeVoiceWebsocket() *fakeVoiceWebsocket {
	return &fakeVoiceWebsocket{incoming: make(chan fakeVoiceMessage, 16)}
}

func (w *fakeVoiceWebsocket) enqueueVoiceEvent(t *testing.T, op int, data interface{}) {
	t.Helper()
	payload, err := json.Marshal(struct {
		Op   int         `json:"op"`
		Data interface{} `json:"d"`
	}{Op: op, Data: data})
	if err != nil {
		t.Fatalf("marshal voice event: %v", err)
	}
	w.incoming <- fakeVoiceMessage{messageType: websocket.TextMessage, payload: payload}
}

func (w *fakeVoiceWebsocket) ReadMessage() (int, []byte, error) {
	message, ok := <-w.incoming
	if !ok {
		return 0, nil, io.EOF
	}
	return message.messageType, append([]byte(nil), message.payload...), nil
}

func (w *fakeVoiceWebsocket) WriteJSON(v interface{}) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.mu.Lock()
	w.writeJSONs = append(w.writeJSONs, append([]byte(nil), payload...))
	onWriteJSON := w.onWriteJSON
	w.mu.Unlock()
	if onWriteJSON != nil {
		onWriteJSON(payload)
	}
	return nil
}

func (w *fakeVoiceWebsocket) WriteMessage(messageType int, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writeFrames = append(w.writeFrames, append([]byte(nil), data...))
	_ = messageType
	return nil
}

func (w *fakeVoiceWebsocket) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.closeCalls++
	close(w.incoming)
	w.mu.Unlock()
	return nil
}

func (w *fakeVoiceWebsocket) snapshotWrites() [][]byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([][]byte, 0, len(w.writeJSONs))
	for _, payload := range w.writeJSONs {
		out = append(out, append([]byte(nil), payload...))
	}
	return out
}

func (w *fakeVoiceWebsocket) closeCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closeCalls
}

type fakeVoiceUDPConn struct {
	mu                sync.Mutex
	discoveryResponse []byte
	writes            [][]byte
	closeCalls        int
}

func (c *fakeVoiceUDPConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes = append(c.writes, append([]byte(nil), p...))
	return len(p), nil
}

func (c *fakeVoiceUDPConn) ReadFromUDP(p []byte) (int, *net.UDPAddr, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	copy(p, c.discoveryResponse)
	return len(c.discoveryResponse), &net.UDPAddr{}, nil
}

func (c *fakeVoiceUDPConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeCalls++
	return nil
}

func (c *fakeVoiceUDPConn) SetWriteDeadline(time.Time) error {
	return nil
}

func (c *fakeVoiceUDPConn) snapshotWrites() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, 0, len(c.writes))
	for _, payload := range c.writes {
		out = append(out, append([]byte(nil), payload...))
	}
	return out
}

func (c *fakeVoiceUDPConn) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeCalls
}

func buildUDPDiscoveryResponse(t *testing.T, address string, port uint16) []byte {
	t.Helper()
	packet := make([]byte, 74)
	copy(packet[8:], []byte(address))
	binary.BigEndian.PutUint16(packet[len(packet)-2:], port)
	return packet
}

func decodeGatewayWrite(t *testing.T, payload []byte) voiceGatewayEvent {
	t.Helper()
	var event voiceGatewayEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatalf("unmarshal gateway write: %v", err)
	}
	return event
}

func decryptVoicePacket(t *testing.T, mode string, secretKey, packet []byte) []byte {
	t.Helper()
	if len(packet) < rtpHeaderSize+4 {
		t.Fatalf("voice packet too short: %d", len(packet))
	}
	header := packet[:rtpHeaderSize]
	encrypted := packet[rtpHeaderSize : len(packet)-4]
	var aead cipher.AEAD
	var err error
	switch mode {
	case encryptionModeAEADAES256GCMRTPSize:
		block, err := aes.NewCipher(secretKey)
		if err != nil {
			t.Fatalf("aes.NewCipher: %v", err)
		}
		aead, err = cipher.NewGCM(block)
		if err != nil {
			t.Fatalf("cipher.NewGCM: %v", err)
		}
	case encryptionModeAEADXChaCha20Poly1305RTPSize:
		aead, err = chacha20poly1305.NewX(secretKey)
		if err != nil {
			t.Fatalf("chacha20poly1305.NewX: %v", err)
		}
	default:
		t.Fatalf("unsupported mode %q", mode)
	}
	nonce := make([]byte, aead.NonceSize())
	copy(nonce, packet[len(packet)-4:])
	decrypted, err := aead.Open(nil, nonce, encrypted, header)
	if err != nil {
		t.Fatalf("aead.Open: %v", err)
	}
	return decrypted
}
