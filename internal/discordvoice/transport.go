package discordvoice

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/gorilla/websocket"
	"golang.org/x/crypto/chacha20poly1305"
)

const (
	voiceGatewayOpIdentify           = 0
	voiceGatewayOpSelectProtocol     = 1
	voiceGatewayOpReady              = 2
	voiceGatewayOpHeartbeat          = 3
	voiceGatewayOpSessionDescription = 4
	voiceGatewayOpSpeaking           = 5
	voiceGatewayOpHeartbeatACK       = 6
	voiceGatewayOpHello              = 8

	rtpHeaderSize       = 12
	rtpPayloadTypeAudio = 0x78
	opusSampleRate      = 48000
	opusFrameSize       = 960
	speakingFlagMic     = 1 << 0
)

var (
	// ErrNilSession reports that the transport was invoked without a Discord session.
	ErrNilSession = errors.New("discord voice session is nil")
	// ErrNilConnection reports that a required local voice connection is missing.
	ErrNilConnection = errors.New("discord voice connection is nil")
	// ErrVoiceTransportNotReady reports that the local voice transport has not completed its handshake.
	ErrVoiceTransportNotReady = errors.New("discord voice transport is not ready")
	// ErrNoSupportedEncryptionMode reports that the voice gateway offered only unsupported encryption modes.
	ErrNoSupportedEncryptionMode = errors.New("discord voice gateway did not offer a supported encryption mode")

	dialVoiceGateway = func(ctx context.Context, gatewayURL string, dialer *websocket.Dialer) (voiceWebsocketConn, error) {
		if dialer == nil {
			dialer = websocket.DefaultDialer
		}
		ws, _, err := dialer.DialContext(ctx, gatewayURL, nil)
		return ws, err
	}
	openVoiceUDPConnection = func(host string, port int) (voiceUDPConn, error) {
		addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			return nil, err
		}
		return net.DialUDP("udp", nil, addr)
	}
	voiceUDPKeepAliveInterval = 5 * time.Second
)

// Session is the minimal Discord session interface required for voice joins.
type Session interface {
	AddHandler(handler interface{}) func()
	ChannelVoiceJoinManual(guildID, channelID string, mute, deaf bool) error
}

// Connection is the minimal voice transport interface used by the bot playback layer.
type Connection interface {
	GuildID() string
	ChannelID() string
	Speaking(bool) error
	SendOpusFrame(context.Context, []byte) error
	Disconnect() error
}

// JoinConfig contains the initial mute/deaf flags for a voice join attempt.
type JoinConfig struct {
	Mute bool
	Deaf bool
}

type voiceWebsocketConn interface {
	ReadMessage() (int, []byte, error)
	WriteJSON(v interface{}) error
	WriteMessage(messageType int, data []byte) error
	Close() error
}

type voiceUDPConn interface {
	Write(p []byte) (int, error)
	ReadFromUDP(p []byte) (int, *net.UDPAddr, error)
	Close() error
}

// TestingVoiceWebsocketConn exposes the websocket seam to sibling-package tests.
type TestingVoiceWebsocketConn = voiceWebsocketConn

// TestingVoiceUDPConn exposes the UDP seam to sibling-package tests.
type TestingVoiceUDPConn = voiceUDPConn

// TestingDialVoiceGateway returns the current voice-gateway dial seam for tests.
func TestingDialVoiceGateway() func(context.Context, string, *websocket.Dialer) (TestingVoiceWebsocketConn, error) {
	return dialVoiceGateway
}

// SetTestingDialVoiceGateway overrides the voice-gateway dial seam for tests.
func SetTestingDialVoiceGateway(fn func(context.Context, string, *websocket.Dialer) (TestingVoiceWebsocketConn, error)) {
	if fn == nil {
		return
	}
	dialVoiceGateway = fn
}

// TestingOpenVoiceUDPConnection returns the current UDP-open seam for tests.
func TestingOpenVoiceUDPConnection() func(string, int) (TestingVoiceUDPConn, error) {
	return openVoiceUDPConnection
}

// SetTestingOpenVoiceUDPConnection overrides the UDP-open seam for tests.
func SetTestingOpenVoiceUDPConnection(fn func(string, int) (TestingVoiceUDPConn, error)) {
	if fn == nil {
		return
	}
	openVoiceUDPConnection = fn
}

type joinResult struct {
	conn *transportConnection
	err  error
}

type joinCall struct {
	done   chan struct{}
	cancel chan struct{}

	mu        sync.Mutex
	result    joinResult
	ready     bool
	abandoned bool
}

// Join performs a context-aware voice join and returns a repo-local send-only transport.
func Join(ctx context.Context, session Session, guildID, channelID string, cfg JoinConfig) (Connection, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if session == nil {
		return nil, ErrNilSession
	}

	call := &joinCall{done: make(chan struct{}), cancel: make(chan struct{})}
	go runJoinCall(call, session, guildID, channelID, cfg)

	select {
	case <-call.done:
		return finalizeJoinResult(call.result)
	case <-ctx.Done():
		if result, ready := call.abandon(); ready {
			return finalizeJoinResult(result)
		}
		return nil, ctx.Err()
	}
}

func runJoinCall(call *joinCall, session Session, guildID, channelID string, cfg JoinConfig) {
	result := joinResult{}
	if session != nil {
		result.conn, result.err = openTransportConnection(call.cancel, session, guildID, channelID, cfg)
	}

	shouldDisconnect := call.complete(result)
	if shouldDisconnect {
		_ = result.conn.Disconnect()
	}
}

func (c *joinCall) complete(result joinResult) bool {
	if c == nil {
		return result.err == nil && result.conn != nil
	}

	c.mu.Lock()
	c.result = result
	c.ready = true
	shouldDisconnect := c.abandoned && result.err == nil && result.conn != nil
	c.mu.Unlock()
	close(c.done)

	return shouldDisconnect
}

func (c *joinCall) abandon() (joinResult, bool) {
	if c == nil {
		return joinResult{}, false
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ready {
		return c.result, true
	}
	if !c.abandoned {
		c.abandoned = true
		close(c.cancel)
	}
	return joinResult{}, false
}

func finalizeJoinResult(result joinResult) (Connection, error) {
	if result.err != nil {
		return nil, result.err
	}
	if result.conn == nil {
		return nil, ErrNilConnection
	}
	return result.conn, nil
}

func openTransportConnection(cancel <-chan struct{}, session Session, guildID, channelID string, cfg JoinConfig) (_ *transportConnection, err error) {
	observer := newVoiceJoinObserver(session, guildID, channelID, sessionUserID(session))
	defer observer.Close()

	if err := session.ChannelVoiceJoinManual(guildID, channelID, cfg.Mute, cfg.Deaf); err != nil {
		return nil, err
	}
	if joinCanceled(cancel) {
		_ = leaveVoiceChannel(session, guildID)
		return nil, context.Canceled
	}

	joinState, server, err := observer.wait(cancel)
	if err != nil {
		_ = leaveVoiceChannel(session, guildID)
		return nil, err
	}
	if joinCanceled(cancel) {
		_ = leaveVoiceChannel(session, guildID)
		return nil, context.Canceled
	}

	conn := &transportConnection{
		session:         session,
		guildID:         guildID,
		channelID:       channelID,
		closeCh:         make(chan struct{}),
		lastSequenceAck: -1,
	}
	joinCtx, stopJoin := context.WithCancel(context.Background())
	defer stopJoin()
	joinDone := make(chan struct{})
	defer close(joinDone)
	go func() {
		select {
		case <-cancel:
			stopJoin()
			conn.kill()
			_ = leaveVoiceChannel(session, guildID)
		case <-joinDone:
		}
	}()
	if err := conn.establish(joinCtx, joinState, server); err != nil {
		conn.kill()
		_ = leaveVoiceChannel(session, guildID)
		if joinCanceled(cancel) {
			return nil, context.Canceled
		}
		return nil, err
	}
	if joinCanceled(cancel) {
		conn.kill()
		_ = leaveVoiceChannel(session, guildID)
		return nil, context.Canceled
	}
	return conn, nil
}

func joinCanceled(cancel <-chan struct{}) bool {
	if cancel == nil {
		return false
	}
	select {
	case <-cancel:
		return true
	default:
		return false
	}
}

func leaveVoiceChannel(session Session, guildID string) error {
	if session == nil {
		return ErrNilSession
	}
	return session.ChannelVoiceJoinManual(guildID, "", true, true)
}

type voiceJoinState struct {
	UserID    string
	SessionID string
}

type voiceJoinServer struct {
	Endpoint string
	Token    string
}

type voiceJoinObserver struct {
	guildID        string
	channelID      string
	selfUserID     string
	stateUpdates   chan voiceJoinState
	serverUpdates  chan voiceJoinServer
	removeHandlers []func()
}

func newVoiceJoinObserver(session Session, guildID, channelID, selfUserID string) *voiceJoinObserver {
	observer := &voiceJoinObserver{
		guildID:       guildID,
		channelID:     channelID,
		selfUserID:    strings.TrimSpace(selfUserID),
		stateUpdates:  make(chan voiceJoinState, 1),
		serverUpdates: make(chan voiceJoinServer, 1),
	}
	if session == nil {
		return observer
	}
	observer.removeHandlers = append(observer.removeHandlers,
		session.AddHandler(func(_ *discordgo.Session, update *discordgo.VoiceStateUpdate) {
			observer.handleVoiceState(update)
		}),
		session.AddHandler(func(_ *discordgo.Session, update *discordgo.VoiceServerUpdate) {
			observer.handleVoiceServer(update)
		}),
	)
	return observer
}

func (o *voiceJoinObserver) Close() {
	if o == nil {
		return
	}
	for _, remove := range o.removeHandlers {
		if remove != nil {
			remove()
		}
	}
	o.removeHandlers = nil
}

func (o *voiceJoinObserver) handleVoiceState(update *discordgo.VoiceStateUpdate) {
	if o == nil || update == nil || update.VoiceState == nil {
		return
	}
	if strings.TrimSpace(update.GuildID) != o.guildID {
		return
	}
	if o.selfUserID != "" && strings.TrimSpace(update.UserID) != o.selfUserID {
		return
	}
	if strings.TrimSpace(update.ChannelID) != o.channelID {
		return
	}
	state := voiceJoinState{
		UserID:    strings.TrimSpace(update.UserID),
		SessionID: strings.TrimSpace(update.SessionID),
	}
	if state.UserID == "" || state.SessionID == "" {
		return
	}
	select {
	case o.stateUpdates <- state:
	default:
	}
}

func (o *voiceJoinObserver) handleVoiceServer(update *discordgo.VoiceServerUpdate) {
	if o == nil || update == nil {
		return
	}
	if strings.TrimSpace(update.GuildID) != o.guildID {
		return
	}
	server := voiceJoinServer{
		Endpoint: strings.TrimSpace(update.Endpoint),
		Token:    strings.TrimSpace(update.Token),
	}
	if server.Endpoint == "" || server.Token == "" {
		return
	}
	select {
	case o.serverUpdates <- server:
	default:
	}
}

func (o *voiceJoinObserver) wait(cancel <-chan struct{}) (voiceJoinState, voiceJoinServer, error) {
	var state voiceJoinState
	var server voiceJoinServer
	for state.SessionID == "" || server.Endpoint == "" {
		select {
		case state = <-o.stateUpdates:
		case server = <-o.serverUpdates:
		case <-cancel:
			return voiceJoinState{}, voiceJoinServer{}, context.Canceled
		}
	}
	return state, server, nil
}

type transportConnection struct {
	session   Session
	guildID   string
	channelID string
	state     transportState

	ws      voiceWebsocketConn
	udp     voiceUDPConn
	wsMutex sync.Mutex
	sendMu  sync.Mutex
	seqMu   sync.Mutex

	closeCh   chan struct{}
	closeOnce sync.Once

	ssrc      uint32
	sequence  uint16
	timestamp uint32
	nonce     uint32
	aead      cipher.AEAD
	mode      string

	lastSequenceAck int64
}

func (c *transportConnection) GuildID() string {
	if c == nil {
		return ""
	}
	return c.guildID
}

func (c *transportConnection) ChannelID() string {
	if c == nil {
		return ""
	}
	return c.channelID
}

func (c *transportConnection) Speaking(state bool) error {
	if c == nil {
		return ErrNilConnection
	}
	if c.ws == nil || c.ssrc == 0 {
		return ErrVoiceTransportNotReady
	}
	speaking := 0
	if state {
		speaking = speakingFlagMic
	}
	return c.writeVoiceJSON(voiceGatewaySpeakingOp{
		Op: voiceGatewayOpSpeaking,
		Data: voiceGatewaySpeakingData{
			Speaking: speaking,
			Delay:    0,
			SSRC:     c.ssrc,
		},
	})
}

func (c *transportConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c == nil {
		return ErrNilConnection
	}
	if c.udp == nil || c.aead == nil || c.ssrc == 0 {
		return ErrVoiceTransportNotReady
	}

	c.sendMu.Lock()
	packet := c.buildAudioPacket(frame)
	udp := c.udp
	c.sendMu.Unlock()

	if setter, ok := udp.(interface{ SetWriteDeadline(time.Time) error }); ok {
		if deadline, ok := ctx.Deadline(); ok {
			_ = setter.SetWriteDeadline(deadline)
			defer func() {
				_ = setter.SetWriteDeadline(time.Time{})
			}()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := udp.Write(packet)
	return err
}

func (c *transportConnection) Disconnect() error {
	if c == nil {
		return ErrNilConnection
	}
	c.closeOnce.Do(func() {
		close(c.closeCh)
		c.closeWebsocket()
		c.closeUDP()
		_ = leaveVoiceChannel(c.session, c.guildID)
	})
	return nil
}

func (c *transportConnection) kill() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		close(c.closeCh)
		c.closeWebsocket()
		c.closeUDP()
	})
}

func (c *transportConnection) establish(ctx context.Context, joinState voiceJoinState, server voiceJoinServer) error {
	if c == nil {
		return ErrNilConnection
	}
	c.state = buildTransportState(server.Endpoint, nil, "")
	if c.state.GatewayURL == "" {
		return fmt.Errorf("voice gateway endpoint is empty")
	}

	ws, err := dialVoiceGateway(ctx, c.state.GatewayURL, voiceGatewayDialer(c.session))
	if err != nil {
		return err
	}
	c.ws = ws

	hello, err := c.awaitHello(ctx)
	if err != nil {
		return err
	}
	go c.runHeartbeat(time.Duration(hello.HeartbeatInterval) * time.Millisecond)

	if err := c.writeVoiceJSON(voiceGatewayIdentifyOp{
		Op: voiceGatewayOpIdentify,
		Data: voiceGatewayIdentifyData{
			ServerID:  c.guildID,
			UserID:    joinState.UserID,
			SessionID: joinState.SessionID,
			Token:     server.Token,
		},
	}); err != nil {
		return err
	}

	ready, err := c.awaitReady(ctx)
	if err != nil {
		return err
	}
	state := buildTransportState(server.Endpoint, ready.Modes, "")
	if state.PreferredMode == "" {
		return ErrNoSupportedEncryptionMode
	}
	udp, address, port, err := c.openUDP(ctx, ready)
	if err != nil {
		return err
	}
	c.udp = udp
	c.ssrc = ready.SSRC
	c.state = state

	if err := c.writeVoiceJSON(voiceGatewaySelectProtocolOp{
		Op: voiceGatewayOpSelectProtocol,
		Data: voiceGatewaySelectProtocolData{
			Protocol: "udp",
			Data: voiceGatewayUDPData{
				Address: address,
				Port:    port,
				Mode:    state.PreferredMode,
			},
		},
	}); err != nil {
		return err
	}

	description, err := c.awaitSessionDescription(ctx)
	if err != nil {
		return err
	}
	state = buildTransportState(server.Endpoint, ready.Modes, description.Mode)
	if state.PreferredMode == "" {
		return ErrNoSupportedEncryptionMode
	}
	c.aead, err = newVoicePacketCipher(description.Mode, description.SecretKey)
	if err != nil {
		return err
	}
	c.mode = description.Mode
	c.state = state

	go c.runUDPKeepAlive(udp)
	go c.listenVoiceGateway()
	return nil
}

func (c *transportConnection) buildAudioPacket(frame []byte) []byte {
	header := make([]byte, rtpHeaderSize)
	header[0] = 0x80
	header[1] = rtpPayloadTypeAudio
	binary.BigEndian.PutUint16(header[2:], c.sequence)
	binary.BigEndian.PutUint32(header[4:], c.timestamp)
	binary.BigEndian.PutUint32(header[8:], c.ssrc)

	nonce := c.nonce
	packet := sealVoicePacket(c.aead, header, frame, nonce)

	c.sequence++
	c.timestamp += opusFrameSize
	c.nonce++
	return packet
}

func sealVoicePacket(aead cipher.AEAD, header []byte, frame []byte, nonce uint32) []byte {
	nonceBytes := make([]byte, aead.NonceSize())
	binary.LittleEndian.PutUint32(nonceBytes, nonce)
	packet := append([]byte(nil), header...)
	packet = aead.Seal(packet, nonceBytes, frame, header)
	return append(packet, nonceBytes[:4]...)
}

func newVoicePacketCipher(mode string, secretKey []byte) (cipher.AEAD, error) {
	if !isSupportedEncryptionMode(mode) {
		return nil, fmt.Errorf("%w: %s", ErrNoSupportedEncryptionMode, mode)
	}
	if len(secretKey) != 32 {
		return nil, fmt.Errorf("voice secret key must be 32 bytes, got %d", len(secretKey))
	}
	switch mode {
	case encryptionModeAEADAES256GCMRTPSize:
		block, err := aes.NewCipher(secretKey)
		if err != nil {
			return nil, err
		}
		return cipher.NewGCM(block)
	case encryptionModeAEADXChaCha20Poly1305RTPSize:
		return chacha20poly1305.NewX(secretKey)
	default:
		return nil, fmt.Errorf("%w: %s", ErrNoSupportedEncryptionMode, mode)
	}
}

func (c *transportConnection) awaitHello(ctx context.Context) (voiceGatewayHelloData, error) {
	for {
		event, err := c.readGatewayEvent(ctx)
		if err != nil {
			return voiceGatewayHelloData{}, err
		}
		if event.Op != voiceGatewayOpHello {
			continue
		}
		var hello voiceGatewayHelloData
		if err := json.Unmarshal(event.Data, &hello); err != nil {
			return voiceGatewayHelloData{}, err
		}
		return hello, nil
	}
}

func (c *transportConnection) awaitReady(ctx context.Context) (voiceGatewayReadyData, error) {
	for {
		event, err := c.readGatewayEvent(ctx)
		if err != nil {
			return voiceGatewayReadyData{}, err
		}
		if event.Op != voiceGatewayOpReady {
			continue
		}
		var ready voiceGatewayReadyData
		if err := json.Unmarshal(event.Data, &ready); err != nil {
			return voiceGatewayReadyData{}, err
		}
		return ready, nil
	}
}

func (c *transportConnection) awaitSessionDescription(ctx context.Context) (voiceGatewaySessionDescriptionData, error) {
	for {
		event, err := c.readGatewayEvent(ctx)
		if err != nil {
			return voiceGatewaySessionDescriptionData{}, err
		}
		if event.Op != voiceGatewayOpSessionDescription {
			continue
		}
		var description voiceGatewaySessionDescriptionData
		if err := json.Unmarshal(event.Data, &description); err != nil {
			return voiceGatewaySessionDescriptionData{}, err
		}
		return description, nil
	}
}

func (c *transportConnection) readGatewayEvent(ctx context.Context) (voiceGatewayEvent, error) {
	if c == nil {
		return voiceGatewayEvent{}, ErrVoiceTransportNotReady
	}
	for {
		ws := c.currentWebsocket()
		if ws == nil {
			return voiceGatewayEvent{}, ErrVoiceTransportNotReady
		}
		if setter, ok := ws.(interface{ SetReadDeadline(time.Time) error }); ok {
			_ = setter.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			defer func() { _ = setter.SetReadDeadline(time.Time{}) }()
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return voiceGatewayEvent{}, err
			}
		}
		messageType, message, err := ws.ReadMessage()
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return voiceGatewayEvent{}, ctx.Err()
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			return voiceGatewayEvent{}, err
		}
		if messageType != websocket.TextMessage {
			return voiceGatewayEvent{}, fmt.Errorf("unsupported voice websocket message type %d", messageType)
		}
		var event voiceGatewayEvent
		if err := json.Unmarshal(message, &event); err != nil {
			return voiceGatewayEvent{}, err
		}
		if event.Sequence != nil {
			c.seqMu.Lock()
			c.lastSequenceAck = *event.Sequence
			c.seqMu.Unlock()
		}
		return event, nil
	}
}

func (c *transportConnection) openUDP(ctx context.Context, ready voiceGatewayReadyData) (voiceUDPConn, string, uint16, error) {
	udp, err := openVoiceUDPConnection(ready.IP, ready.Port)
	if err != nil {
		return nil, "", 0, err
	}

	discoveryPacket := make([]byte, 74)
	binary.BigEndian.PutUint16(discoveryPacket, 1)
	binary.BigEndian.PutUint16(discoveryPacket[2:], 70)
	binary.BigEndian.PutUint32(discoveryPacket[4:], ready.SSRC)
	if _, err := udp.Write(discoveryPacket); err != nil {
		_ = udp.Close()
		return nil, "", 0, err
	}

	response := make([]byte, 74)
	if setter, ok := udp.(interface{ SetReadDeadline(time.Time) error }); ok {
		if deadline, ok := ctx.Deadline(); ok {
			_ = setter.SetReadDeadline(deadline)
		} else {
			_ = setter.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		}
		defer func() { _ = setter.SetReadDeadline(time.Time{}) }()
	}
	n, _, err := udp.ReadFromUDP(response)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			_ = udp.Close()
			return nil, "", 0, ctx.Err()
		}
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			_ = udp.Close()
			return nil, "", 0, context.DeadlineExceeded
		}
		_ = udp.Close()
		return nil, "", 0, err
	}
	if n < 74 {
		_ = udp.Close()
		return nil, "", 0, fmt.Errorf("received udp discovery packet too small")
	}

	address := readUDPDiscoveryAddress(response)
	port := binary.BigEndian.Uint16(response[len(response)-2:])
	return udp, address, port, nil
}

func readUDPDiscoveryAddress(packet []byte) string {
	if len(packet) < 74 {
		return ""
	}
	var builder strings.Builder
	for i := 8; i < len(packet)-2; i++ {
		if packet[i] == 0 {
			break
		}
		builder.WriteByte(packet[i])
	}
	return builder.String()
}

func (c *transportConnection) runHeartbeat(interval time.Duration) {
	if c == nil || interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := c.writeVoiceJSON(c.newHeartbeatPayload()); err != nil {
			c.kill()
			return
		}
		select {
		case <-ticker.C:
		case <-c.closeCh:
			return
		}
	}
}

func (c *transportConnection) newHeartbeatPayload() voiceGatewayHeartbeatOp {
	c.seqMu.Lock()
	seqAck := c.lastSequenceAck
	c.seqMu.Unlock()
	payload := voiceGatewayHeartbeatData{Timestamp: time.Now().UnixMilli()}
	if seqAck >= 0 {
		payload.SequenceAck = &seqAck
	}
	return voiceGatewayHeartbeatOp{Op: voiceGatewayOpHeartbeat, Data: payload}
}

func (c *transportConnection) runUDPKeepAlive(udp voiceUDPConn) {
	if c == nil || udp == nil {
		return
	}
	ticker := time.NewTicker(voiceUDPKeepAliveInterval)
	defer ticker.Stop()
	packet := make([]byte, 8)
	var sequence uint64
	for {
		binary.LittleEndian.PutUint64(packet, sequence)
		sequence++
		if _, err := udp.Write(packet); err != nil {
			c.kill()
			return
		}
		select {
		case <-ticker.C:
		case <-c.closeCh:
			return
		}
	}
}

func (c *transportConnection) listenVoiceGateway() {
	if c == nil {
		return
	}
	for {
		if _, err := c.readGatewayEvent(context.Background()); err != nil {
			select {
			case <-c.closeCh:
				return
			default:
			}
			c.kill()
			return
		}
	}
}

func (c *transportConnection) writeVoiceJSON(v interface{}) error {
	if c == nil {
		return ErrVoiceTransportNotReady
	}
	c.wsMutex.Lock()
	if c.ws == nil {
		c.wsMutex.Unlock()
		return ErrVoiceTransportNotReady
	}
	defer c.wsMutex.Unlock()
	return c.ws.WriteJSON(v)
}

func (c *transportConnection) closeWebsocket() {
	if c == nil {
		return
	}
	c.wsMutex.Lock()
	if c.ws == nil {
		c.wsMutex.Unlock()
		return
	}
	ws := c.ws
	c.ws = nil
	c.wsMutex.Unlock()
	_ = ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	_ = ws.Close()
}

func (c *transportConnection) closeUDP() {
	if c == nil || c.udp == nil {
		return
	}
	_ = c.udp.Close()
	c.udp = nil
}

func voiceGatewayDialer(session Session) *websocket.Dialer {
	if actual, ok := session.(*discordgo.Session); ok && actual != nil && actual.Dialer != nil {
		return actual.Dialer
	}
	return websocket.DefaultDialer
}

func (c *transportConnection) currentWebsocket() voiceWebsocketConn {
	if c == nil {
		return nil
	}
	c.wsMutex.Lock()
	defer c.wsMutex.Unlock()
	return c.ws
}

func sessionUserID(session Session) string {
	actual, ok := session.(*discordgo.Session)
	if !ok || actual == nil || actual.State == nil || actual.State.User == nil {
		return ""
	}
	return strings.TrimSpace(actual.State.User.ID)
}

type voiceGatewayEvent struct {
	Op       int             `json:"op"`
	Data     json.RawMessage `json:"d"`
	Sequence *int64          `json:"seq,omitempty"`
}

type voiceGatewayHelloData struct {
	HeartbeatInterval int64 `json:"heartbeat_interval"`
}

type voiceGatewayIdentifyOp struct {
	Op   int                      `json:"op"`
	Data voiceGatewayIdentifyData `json:"d"`
}

type voiceGatewayIdentifyData struct {
	ServerID  string `json:"server_id"`
	UserID    string `json:"user_id"`
	SessionID string `json:"session_id"`
	Token     string `json:"token"`
}

type voiceGatewayReadyData struct {
	SSRC  uint32   `json:"ssrc"`
	Port  int      `json:"port"`
	Modes []string `json:"modes"`
	IP    string   `json:"ip"`
}

type voiceGatewaySelectProtocolOp struct {
	Op   int                            `json:"op"`
	Data voiceGatewaySelectProtocolData `json:"d"`
}

type voiceGatewaySelectProtocolData struct {
	Protocol string              `json:"protocol"`
	Data     voiceGatewayUDPData `json:"data"`
}

type voiceGatewayUDPData struct {
	Address string `json:"address"`
	Port    uint16 `json:"port"`
	Mode    string `json:"mode"`
}

type voiceGatewaySessionDescriptionData struct {
	Mode      string `json:"mode"`
	SecretKey []byte `json:"secret_key"`
}

type voiceGatewayHeartbeatOp struct {
	Op   int                       `json:"op"`
	Data voiceGatewayHeartbeatData `json:"d"`
}

type voiceGatewayHeartbeatData struct {
	Timestamp   int64  `json:"t"`
	SequenceAck *int64 `json:"seq_ack,omitempty"`
}

type voiceGatewaySpeakingOp struct {
	Op   int                      `json:"op"`
	Data voiceGatewaySpeakingData `json:"d"`
}

type voiceGatewaySpeakingData struct {
	Speaking int    `json:"speaking"`
	Delay    int    `json:"delay"`
	SSRC     uint32 `json:"ssrc"`
}
