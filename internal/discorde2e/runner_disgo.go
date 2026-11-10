package discorde2e

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/disgoorg/disgo"
	"github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave/golibdave"
	"github.com/disgoorg/snowflake/v2"
)

type disgoProbeSession struct {
	inner *bot.Client

	voiceMu          sync.RWMutex
	voiceConnections map[voice.Gateway]*disgoProbeVoiceConnection
}

type disgoProbeVoiceConnection struct {
	inner                    voice.Conn
	session                  *disgoProbeSession
	speakingHandlers         []func(userID string, ssrc uint32, speaking bool)
	listenerSpeakingHandlers []func(speaking bool, at time.Time)
	speakingMu               sync.RWMutex
	receiverMu               sync.Mutex
	receiver                 *disgoProbeFrameReceiver
}

type disgoProbeGuildChannelKind string

type disgoProbePacketSnapshot struct {
	userID    string
	ssrc      uint32
	sequence  uint16
	timestamp uint32
	opus      []byte
}

type disgoProbeFrameReceiver struct {
	packets      chan disgoProbePacketSnapshot
	done         chan struct{}
	once         sync.Once
	dropMu       sync.RWMutex
	recordDropFn func(userID string)
}

const (
	disgoProbeGuildChannelKindVoice disgoProbeGuildChannelKind = "voice"
	disgoProbeGuildChannelKindText  disgoProbeGuildChannelKind = "text"
)

func newDisgoProbeSessionAdapter(token string) (probeSession, error) {
	session := &disgoProbeSession{voiceConnections: map[voice.Gateway]*disgoProbeVoiceConnection{}}
	client, err := newDisgoProbeClient(token, session.handleVoiceGatewayEvent)
	if err != nil {
		return nil, err
	}
	session.inner = client
	return session, nil
}

func newDisgoProbeClient(token string, eventHandler voice.EventHandlerFunc) (*bot.Client, error) {
	if eventHandler == nil {
		eventHandler = func(voice.Gateway, voice.Opcode, int, voice.GatewayMessageData) {}
	}
	client, err := disgo.New(strings.TrimSpace(token),
		bot.WithGatewayConfigOpts(gateway.WithIntents(disgoProbeSessionIntents())),
		bot.WithVoiceManagerConfigOpts(
			voice.WithDaveSessionCreateFunc(golibdave.NewSession),
			voice.WithConnConfigOpts(voice.WithConnEventHandlerFunc(eventHandler)),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("create disgo client: %w", err)
	}
	return client, nil
}

func (s *disgoProbeSession) rememberVoiceConnection(gateway voice.Gateway, vc *disgoProbeVoiceConnection) {
	if s == nil || gateway == nil || vc == nil {
		return
	}
	s.voiceMu.Lock()
	defer s.voiceMu.Unlock()
	if s.voiceConnections == nil {
		s.voiceConnections = map[voice.Gateway]*disgoProbeVoiceConnection{}
	}
	s.voiceConnections[gateway] = vc
}

func (s *disgoProbeSession) forgetVoiceConnection(gateway voice.Gateway) {
	if s == nil || gateway == nil {
		return
	}
	s.voiceMu.Lock()
	defer s.voiceMu.Unlock()
	delete(s.voiceConnections, gateway)
}

func (s *disgoProbeSession) handleVoiceGatewayEvent(gateway voice.Gateway, _ voice.Opcode, _ int, data voice.GatewayMessageData) {
	if s == nil || gateway == nil {
		return
	}
	s.voiceMu.RLock()
	vc := s.voiceConnections[gateway]
	s.voiceMu.RUnlock()
	if vc == nil {
		return
	}
	speakingData, ok := data.(voice.GatewayMessageDataSpeaking)
	if !ok {
		return
	}
	vc.dispatchSpeakingEvent(speakingData)
}

func disgoProbeSessionIntents() gateway.Intents {
	return gateway.IntentGuilds | gateway.IntentGuildVoiceStates
}

func (s *disgoProbeSession) Open() error {
	if s == nil || s.inner == nil {
		return fmt.Errorf("disgo probe session is nil")
	}
	return s.inner.OpenGateway(context.Background())
}

func (s *disgoProbeSession) Close() error {
	if s == nil || s.inner == nil {
		return nil
	}
	s.inner.Close(context.Background())
	return nil
}

func (s *disgoProbeSession) WaitForUserID(ctx context.Context) (string, error) {
	for {
		if userID := s.currentUserID(); userID != "" {
			return userID, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (s *disgoProbeSession) VoiceChannelGuildID(channelID string) (string, error) {
	return s.guildIDForChannelKind(channelID, disgoProbeGuildChannelKindVoice)
}

func (s *disgoProbeSession) TextChannelGuildID(channelID string) (string, error) {
	return s.guildIDForChannelKind(channelID, disgoProbeGuildChannelKindText)
}

func (s *disgoProbeSession) SendMessage(channelID, content string) (string, error) {
	if s == nil || s.inner == nil {
		return "", fmt.Errorf("disgo probe session is nil")
	}
	channelSnowflake, err := parseDisgoSnowflakeID(channelID)
	if err != nil {
		return "", fmt.Errorf("parse message channel id: %w", err)
	}
	message, err := s.inner.Rest.CreateMessage(channelSnowflake, discord.MessageCreate{Content: content})
	if err != nil {
		return "", err
	}
	if message == nil {
		return "", nil
	}
	return message.ID.String(), nil
}

func (s *disgoProbeSession) JoinVoice(ctx context.Context, guildID, channelID string, cfg probeVoiceJoinConfig) (probeVoiceConnection, error) {
	if s == nil || s.inner == nil {
		return nil, fmt.Errorf("disgo probe session is nil")
	}
	guildSnowflake, err := parseDisgoSnowflakeID(guildID)
	if err != nil {
		return nil, fmt.Errorf("parse voice guild id: %w", err)
	}
	channelSnowflake, err := parseDisgoSnowflakeID(channelID)
	if err != nil {
		return nil, fmt.Errorf("parse voice channel id: %w", err)
	}
	conn := s.inner.VoiceManager.CreateConn(guildSnowflake)
	if conn == nil {
		return nil, fmt.Errorf("create disgo voice connection: voice manager returned nil")
	}
	vc := &disgoProbeVoiceConnection{inner: conn, session: s}
	s.rememberVoiceConnection(conn.Gateway(), vc)
	if err := conn.Open(ctx, channelSnowflake, cfg.Mute, cfg.Deaf); err != nil {
		s.forgetVoiceConnection(conn.Gateway())
		return nil, err
	}
	return vc, nil
}

func (s *disgoProbeSession) currentUserID() string {
	if s == nil || s.inner == nil {
		return ""
	}
	if userID := s.inner.ID(); userID != 0 {
		return userID.String()
	}
	if selfUser, ok := s.inner.Caches.SelfUser(); ok {
		return selfUser.ID.String()
	}
	return ""
}

func (s *disgoProbeSession) guildIDForChannelKind(channelID string, kind disgoProbeGuildChannelKind) (string, error) {
	channel, err := s.loadChannel(channelID)
	if err != nil {
		return "", err
	}
	guildID, err := disgoGuildIDIfChannelKind(channel, channelID, kind)
	if err != nil {
		return "", err
	}
	return guildID.String(), nil
}

func (s *disgoProbeSession) loadChannel(channelID string) (discord.Channel, error) {
	if s == nil || s.inner == nil {
		return nil, fmt.Errorf("disgo probe session is nil")
	}
	channelSnowflake, err := parseDisgoSnowflakeID(channelID)
	if err != nil {
		return nil, fmt.Errorf("parse channel id: %w", err)
	}
	if channel, ok := s.inner.Caches.Channel(channelSnowflake); ok {
		return channel, nil
	}
	return s.inner.Rest.GetChannel(channelSnowflake)
}

func disgoGuildIDIfChannelKind(channel discord.Channel, channelID string, kind disgoProbeGuildChannelKind) (snowflake.ID, error) {
	guildChannel, ok := channel.(discord.GuildChannel)
	if !ok {
		return 0, fmt.Errorf("%s channel %s is unavailable or not a guild %s channel", kind, channelID, kind)
	}
	switch kind {
	case disgoProbeGuildChannelKindVoice:
		if channel.Type() == discord.ChannelTypeGuildVoice {
			return guildChannel.GuildID(), nil
		}
	case disgoProbeGuildChannelKindText:
		if channel.Type() == discord.ChannelTypeGuildText {
			return guildChannel.GuildID(), nil
		}
	default:
		return 0, fmt.Errorf("unsupported disgo guild channel kind %q", kind)
	}
	return 0, fmt.Errorf("%s channel %s is unavailable or not a guild %s channel", kind, channelID, kind)
}

func parseDisgoSnowflakeID(id string) (snowflake.ID, error) {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return 0, fmt.Errorf("id is empty")
	}
	parsed, err := snowflake.Parse(trimmed)
	if err != nil {
		return 0, err
	}
	return parsed, nil
}

func (vc *disgoProbeVoiceConnection) Disconnect(ctx context.Context) error {
	if vc == nil || vc.inner == nil {
		return nil
	}
	gateway := vc.inner.Gateway()
	vc.inner.Close(ctx)
	if vc.session != nil {
		vc.session.forgetVoiceConnection(gateway)
	}
	return nil
}

func (vc *disgoProbeVoiceConnection) WaitForOpusRecv(ctx context.Context) error {
	if vc == nil || vc.inner == nil {
		return fmt.Errorf("disgo probe voice connection is nil")
	}
	if _, err := vc.ensureOpusReceiver(nil); err != nil {
		return fmt.Errorf("wait for listener opus receiver: %w", err)
	}
	return nil
}

func (vc *disgoProbeVoiceConnection) AddSpeakingHandler(handler func(userID string, ssrc uint32, speaking bool)) {
	if vc == nil || vc.inner == nil || handler == nil {
		return
	}
	vc.speakingMu.Lock()
	vc.speakingHandlers = append(vc.speakingHandlers, handler)
	vc.speakingMu.Unlock()
}

func (vc *disgoProbeVoiceConnection) AddListenerSpeakingHandler(handler func(speaking bool, at time.Time)) {
	if vc == nil || vc.inner == nil || handler == nil {
		return
	}
	vc.speakingMu.Lock()
	vc.listenerSpeakingHandlers = append(vc.listenerSpeakingHandlers, handler)
	vc.speakingMu.Unlock()
}

func (vc *disgoProbeVoiceConnection) ConsumeOpusPackets(ctx context.Context, obs *observation) error {
	if vc == nil || vc.inner == nil {
		return fmt.Errorf("disgo probe voice connection is nil")
	}
	receiver, err := vc.ensureOpusReceiver(func(userID string) {
		obs.recordDroppedPacket(userID)
	})
	if err != nil {
		return err
	}
	defer receiver.Close()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-receiver.done:
			return nil
		case packet := <-receiver.packets:
			obs.recordOpusPacket(packet.ssrc, packet.opus, time.Now())
		}
	}
}

func (vc *disgoProbeVoiceConnection) ConsumeListenerMetadata(ctx context.Context, observation *listenerObservation) error {
	if vc == nil || vc.inner == nil {
		return fmt.Errorf("disgo probe voice connection is nil")
	}
	if observation == nil {
		return fmt.Errorf("listener observation is nil")
	}
	receiver, err := vc.ensureOpusReceiver(func(string) {
		observation.recordDrop()
	})
	if err != nil {
		return err
	}
	defer receiver.Close()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-receiver.done:
			return nil
		case packet := <-receiver.packets:
			observation.recordPacket(listenerPacketMetadata{
				sequence:  packet.sequence,
				timestamp: packet.timestamp,
				sizeBytes: len(packet.opus),
			}, time.Now())
		}
	}
}

func (vc *disgoProbeVoiceConnection) ensureOpusReceiver(recordDropFn func(userID string)) (*disgoProbeFrameReceiver, error) {
	if vc == nil || vc.inner == nil {
		return nil, fmt.Errorf("disgo probe voice connection is nil")
	}
	vc.receiverMu.Lock()
	defer vc.receiverMu.Unlock()
	if vc.receiver == nil {
		vc.receiver = newDisgoProbeFrameReceiver(recordDropFn)
		vc.inner.SetOpusFrameReceiver(vc.receiver)
		return vc.receiver, nil
	}
	vc.receiver.SetRecordDropFunc(recordDropFn)
	return vc.receiver, nil
}

func (vc *disgoProbeVoiceConnection) dispatchSpeakingEvent(data voice.GatewayMessageDataSpeaking) {
	userID := data.UserID.String()
	speaking := data.Speaking != voice.SpeakingFlagNone
	vc.speakingMu.RLock()
	handlers := append([]func(string, uint32, bool){}, vc.speakingHandlers...)
	listenerHandlers := append([]func(bool, time.Time){}, vc.listenerSpeakingHandlers...)
	vc.speakingMu.RUnlock()
	for _, handler := range handlers {
		handler(userID, data.SSRC, speaking)
	}
	at := time.Now()
	for _, handler := range listenerHandlers {
		handler(speaking, at)
	}
}

func newDisgoProbeFrameReceiver(recordDropFn func(userID string)) *disgoProbeFrameReceiver {
	return &disgoProbeFrameReceiver{
		packets:      make(chan disgoProbePacketSnapshot, 256),
		done:         make(chan struct{}),
		recordDropFn: recordDropFn,
	}
}

func (r *disgoProbeFrameReceiver) ReceiveOpusFrame(userID snowflake.ID, packet *voice.Packet) error {
	if r == nil || packet == nil {
		return nil
	}
	opus := make([]byte, len(packet.Opus))
	copy(opus, packet.Opus)
	select {
	case <-r.done:
		return nil
	case r.packets <- disgoProbePacketSnapshot{userID: userID.String(), ssrc: packet.SSRC, sequence: packet.Sequence, timestamp: packet.Timestamp, opus: opus}:
		return nil
	default:
		r.recordDrop(userID.String())
		return nil
	}
}

func (r *disgoProbeFrameReceiver) CleanupUser(userID snowflake.ID) {
	_ = userID
}

func (r *disgoProbeFrameReceiver) Close() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		close(r.done)
	})
}

func (r *disgoProbeFrameReceiver) SetRecordDropFunc(recordDropFn func(userID string)) {
	if r == nil {
		return
	}
	r.dropMu.Lock()
	defer r.dropMu.Unlock()
	r.recordDropFn = recordDropFn
}

func (r *disgoProbeFrameReceiver) recordDrop(userID string) {
	if r == nil {
		return
	}
	r.dropMu.RLock()
	recordDropFn := r.recordDropFn
	r.dropMu.RUnlock()
	if recordDropFn != nil {
		recordDropFn(userID)
	}
}
