// Package disgovoice wraps disgo voice connections for PoolBot's TTS transport.
package disgovoice

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	disgogateway "github.com/disgoorg/disgo/gateway"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave/golibdave"
	"github.com/disgoorg/snowflake/v2"

	"poolbot/internal/logger"
)

var (
	// ErrNilSession reports that the gateway session dependency is missing.
	ErrNilSession = errors.New("disgo voice session is nil")
	// ErrInvalidSelfUserID reports that the bot user ID could not be parsed.
	ErrInvalidSelfUserID = errors.New("disgo voice self user id is invalid")
	// ErrNilConnection reports that the underlying voice connection is unavailable.
	ErrNilConnection = errors.New("disgo voice connection is nil")
	// ErrVoiceTransportNotReady reports that the voice transport is closed or not initialized.
	ErrVoiceTransportNotReady = errors.New("disgo voice transport is not ready")
)

// RecoverableVoiceTransportError wraps voice transport send failures that are
// safe for music playback to recover by reconnecting and retrying once.
type RecoverableVoiceTransportError struct {
	Op  string
	Err error
}

func (e *RecoverableVoiceTransportError) Error() string {
	if e == nil {
		return "recoverable voice transport error"
	}
	if e.Err == nil {
		return fmt.Sprintf("recoverable voice transport error: %s", e.Op)
	}
	return fmt.Sprintf("recoverable voice transport error: %s: %v", e.Op, e.Err)
}

func (e *RecoverableVoiceTransportError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func wrapRecoverableVoiceTransportError(op string, err error) error {
	return &RecoverableVoiceTransportError{Op: op, Err: err}
}

// IsRecoverableVoiceTransportSendError reports whether err was typed at the
// SendOpusFrame boundary as recoverable by reconnecting voice transport.
func IsRecoverableVoiceTransportSendError(err error) bool {
	var recoverable *RecoverableVoiceTransportError
	return errors.As(err, &recoverable)
}

const defaultSpeakingTimeout = 5 * time.Second

// Session is the minimal Discord gateway contract required for voice state updates.
type Session interface {
	VoiceStateUpdate(guildID, channelID string, mute, deaf bool) error
}

// JoinConfig configures how the bot joins a Discord voice channel.
type JoinConfig struct {
	Mute bool
	Deaf bool
}

// Connection is the TTS-facing abstraction over a disgo voice connection.
type Connection interface {
	GuildID() string
	ChannelID() string
	Speaking(bool) error
	SendOpusFrame(context.Context, []byte) error
	// ForcePreSignalTTSPlaybackSpeaking reports whether playback must call
	// Speaking(true) before handing packets to the transport.
	ForcePreSignalTTSPlaybackSpeaking() bool
	PendingOpusFrames() int
	// DelaySpeakingUntilFirstOpusSend reports whether the transport owns the
	// first Speaking(true) transition immediately before initial Opus egress.
	DelaySpeakingUntilFirstOpusSend() bool
	ResetPlaybackObservability()
	PlaybackObservabilitySnapshot() PlaybackObservabilitySnapshot
	Disconnect() error
}

// PlaybackObservabilitySnapshot captures transport-level speaking and egress timestamps.
type PlaybackObservabilitySnapshot struct {
	SpeakingSignaledAt     time.Time
	FirstTransportEgressAt time.Time
	LastTransportEgressAt  time.Time
}

// Manager owns disgo voice connections and bridges Discord voice gateway updates.
type Manager interface {
	HandleVoiceStateUpdate(update disgogateway.EventVoiceStateUpdate)
	HandleVoiceServerUpdate(update disgogateway.EventVoiceServerUpdate)
	Join(ctx context.Context, guildID, channelID string, cfg JoinConfig) (Connection, error)
	Close(ctx context.Context)
}

type managerImpl struct {
	session Session
	inner   disgovoice.Manager
	opMu    sync.Mutex
}

func recoverVoiceManagerPanic(action string) {
	if recovered := recover(); recovered != nil {
		logger.Error("event=%q action=%q outcome=%q error=%q", "music_voice_manager", action, "panic_recovered", fmt.Sprint(recovered))
	}
}

type transportConnection struct {
	conn      disgovoice.Conn
	guildID   string
	channelID string
	closedCh  chan struct{}

	closeOnce sync.Once
	stateMu   sync.Mutex
	speaking  bool

	speakingSignaledAt     time.Time
	firstTransportEgressAt time.Time
	lastTransportEgressAt  time.Time
}

// NewManager constructs a disgo-backed voice manager for PoolBot's TTS path.
func NewManager(session Session, selfUserID string) (Manager, error) {
	if session == nil {
		return nil, ErrNilSession
	}
	userID, err := snowflake.Parse(strings.TrimSpace(selfUserID))
	if err != nil || userID == 0 {
		return nil, fmt.Errorf("%w: %q", ErrInvalidSelfUserID, strings.TrimSpace(selfUserID))
	}
	stateUpdate := func(ctx context.Context, guildID snowflake.ID, channelID *snowflake.ID, selfMute bool, selfDeaf bool) error {
		if session == nil {
			return ErrNilSession
		}
		channel := ""
		if channelID != nil {
			channel = channelID.String()
		}
		return session.VoiceStateUpdate(guildID.String(), channel, selfMute, selfDeaf)
	}
	return &managerImpl{
		session: session,
		inner: disgovoice.NewManager(
			stateUpdate,
			userID,
			disgovoice.WithDaveSessionCreateFunc(golibdave.NewSession),
		),
	}, nil
}

func (m *managerImpl) HandleVoiceStateUpdate(update disgogateway.EventVoiceStateUpdate) {
	if m == nil || m.inner == nil {
		return
	}
	defer recoverVoiceManagerPanic("voice_state_update")
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.inner.HandleVoiceStateUpdate(update)
}

func (m *managerImpl) HandleVoiceServerUpdate(update disgogateway.EventVoiceServerUpdate) {
	if m == nil || m.inner == nil {
		return
	}
	defer recoverVoiceManagerPanic("voice_server_update")
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.inner.HandleVoiceServerUpdate(update)
}

func (m *managerImpl) Join(ctx context.Context, guildID, channelID string, cfg JoinConfig) (conn Connection, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil || m.inner == nil {
		return nil, ErrNilSession
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("disgo voice join panic: %v", recovered)
			conn = nil
		}
	}()
	parsedGuildID, err := parseSnowflakeID("guild", guildID)
	if err != nil {
		return nil, err
	}
	parsedChannelID, err := parseSnowflakeID("channel", channelID)
	if err != nil {
		return nil, err
	}
	rawConn := m.inner.CreateConn(parsedGuildID)
	if rawConn == nil {
		return nil, ErrNilConnection
	}
	if err := rawConn.Open(ctx, parsedChannelID, cfg.Mute, cfg.Deaf); err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultSpeakingTimeout)
		defer cancel()
		rawConn.Close(closeCtx)
		return nil, err
	}
	return newTransportConnection(rawConn, parsedGuildID.String(), parsedChannelID.String()), nil
}

func (m *managerImpl) Close(ctx context.Context) {
	if m == nil || m.inner == nil {
		return
	}
	defer recoverVoiceManagerPanic("close")
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.inner.Close(ctx)
}

func newTransportConnection(conn disgovoice.Conn, guildID, channelID string) *transportConnection {
	return &transportConnection{
		conn:      conn,
		guildID:   strings.TrimSpace(guildID),
		channelID: strings.TrimSpace(channelID),
		closedCh:  make(chan struct{}),
	}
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
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	select {
	case <-c.closedCh:
		return ErrVoiceTransportNotReady
	default:
	}
	flags := disgovoice.SpeakingFlagNone
	if state {
		flags = disgovoice.SpeakingFlagMicrophone
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultSpeakingTimeout)
	defer cancel()
	if err := c.conn.SetSpeaking(ctx, flags); err != nil {
		return err
	}
	c.stateMu.Lock()
	if state {
		c.recordSpeakingSignalLocked(time.Now())
	}
	c.speaking = state
	c.stateMu.Unlock()
	return nil
}

func (c *transportConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	if len(frame) == 0 {
		return nil
	}
	select {
	case <-c.closedCh:
		return wrapRecoverableVoiceTransportError("closed_transport", ErrVoiceTransportNotReady)
	default:
	}
	if err := c.ensureSpeaking(ctx); err != nil {
		return err
	}
	udp := c.conn.UDP()
	if udp == nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q reason=%q", "music_voice_transport", "send_opus", "failure", c.guildID, c.channelID, "udp_unavailable")
		return wrapRecoverableVoiceTransportError("udp_unavailable", ErrVoiceTransportNotReady)
	}
	written, err := udp.Write(append([]byte(nil), frame...))
	if err != nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q error=%q", "music_voice_transport", "send_opus", "failure", c.guildID, c.channelID, err.Error())
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return wrapRecoverableVoiceTransportError("udp_write", err)
	}
	if written != len(frame) {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q reason=%q written=%q expected=%q", "music_voice_transport", "send_opus", "failure", c.guildID, c.channelID, "short_write", fmt.Sprintf("%d", written), fmt.Sprintf("%d", len(frame)))
		return wrapRecoverableVoiceTransportError("short_write", io.ErrShortWrite)
	}
	c.recordTransportEgress(time.Now())
	return nil
}

func (c *transportConnection) Disconnect() (err error) {
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("disgo voice disconnect panic: %v", recovered)
		}
	}()
	c.closeOnce.Do(func() {
		close(c.closedCh)
		ctx, cancel := context.WithTimeout(context.Background(), defaultSpeakingTimeout)
		defer cancel()
		if c.isSpeaking() {
			_ = c.conn.SetSpeaking(ctx, disgovoice.SpeakingFlagNone)
		}
		c.conn.Close(ctx)
	})
	return nil
}

func (c *transportConnection) PendingOpusFrames() int {
	return 0
}

func (c *transportConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	return false
}

func (c *transportConnection) DelaySpeakingUntilFirstOpusSend() bool {
	return true
}

func (c *transportConnection) ResetPlaybackObservability() {
	if c == nil {
		return
	}
	c.stateMu.Lock()
	c.speakingSignaledAt = time.Time{}
	c.firstTransportEgressAt = time.Time{}
	c.lastTransportEgressAt = time.Time{}
	c.stateMu.Unlock()
}

func (c *transportConnection) PlaybackObservabilitySnapshot() PlaybackObservabilitySnapshot {
	if c == nil {
		return PlaybackObservabilitySnapshot{}
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return PlaybackObservabilitySnapshot{
		SpeakingSignaledAt:     c.speakingSignaledAt,
		FirstTransportEgressAt: c.firstTransportEgressAt,
		LastTransportEgressAt:  c.lastTransportEgressAt,
	}
}

func (c *transportConnection) ensureSpeaking(ctx context.Context) error {
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	select {
	case <-c.closedCh:
		return wrapRecoverableVoiceTransportError("speaking_transport_not_ready", ErrVoiceTransportNotReady)
	default:
	}
	c.stateMu.Lock()
	alreadySpeaking := c.speaking
	c.stateMu.Unlock()
	if alreadySpeaking {
		return nil
	}
	speakCtx, cancel := speakingContext(ctx)
	defer cancel()
	if err := c.conn.SetSpeaking(speakCtx, disgovoice.SpeakingFlagMicrophone); err != nil {
		return err
	}
	c.stateMu.Lock()
	c.recordSpeakingSignalLocked(time.Now())
	c.speaking = true
	c.stateMu.Unlock()
	return nil
}

func (c *transportConnection) recordTransportEgress(at time.Time) {
	if c == nil || at.IsZero() {
		return
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.firstTransportEgressAt.IsZero() {
		c.firstTransportEgressAt = at
	}
	c.lastTransportEgressAt = at
}

func (c *transportConnection) recordSpeakingSignalLocked(at time.Time) {
	if c == nil || at.IsZero() || !c.speakingSignaledAt.IsZero() {
		return
	}
	c.speakingSignaledAt = at
}

func (c *transportConnection) isSpeaking() bool {
	if c == nil {
		return false
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.speaking
}

func parseSnowflakeID(label, value string) (snowflake.ID, error) {
	trimmed := strings.TrimSpace(value)
	parsed, err := snowflake.Parse(trimmed)
	if err != nil || parsed == 0 {
		return 0, fmt.Errorf("invalid %s id %q", strings.TrimSpace(label), trimmed)
	}
	return parsed, nil
}

func speakingContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), defaultSpeakingTimeout)
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultSpeakingTimeout)
}
