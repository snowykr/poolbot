// Package disgovoice wraps disgo voice connections for PoolBot's TTS transport.
package disgovoice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

const (
	defaultSpeakingTimeout = 5 * time.Second
	joinTeardownReserve    = 2 * time.Second
)

// Session is the minimal Discord gateway contract required for voice state updates.
type Session interface {
	VoiceStateUpdate(ctx context.Context, guildID, channelID string, mute, deaf bool) error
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
	SpeakingStoppedAt      time.Time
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
	session       Session
	inner         disgovoice.Manager
	log           *slog.Logger
	closeObserver GatewayCloseDiagnosticsObserver
	owner         ConnectionOwner
	opMu          sync.Mutex
	targetMu      sync.Mutex
	targets       map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget
}

func recoverVoiceManagerPanic(action string) {
	if recovered := recover(); recovered != nil {
		logger.Error("event=%q action=%q outcome=%q panic_present=%q", "music_voice_manager", action, "panic_recovered", "true")
	}
}

func recoveredVoiceManagerPanicError(action string) error {
	action = strings.TrimSpace(action)
	if action == "" {
		action = "unknown"
	}
	return fmt.Errorf("disgo voice %s panic recovered", action)
}

// ManagerOption configures a disgo voice manager.
type ManagerOption func(*managerImpl)

// WithLogger registers the logger used by the underlying disgo voice manager.
func WithLogger(log *slog.Logger) ManagerOption {
	return func(m *managerImpl) {
		m.log = log
	}
}

// WithConnectionOwner labels the manager's transport logs with the feature
// that owns its connections.
func WithConnectionOwner(owner ConnectionOwner) ManagerOption {
	return func(m *managerImpl) {
		m.owner = owner
	}
}

// NewManager constructs a disgo-backed voice manager for PoolBot's TTS path.
func NewManager(session Session, selfUserID string, options ...ManagerOption) (Manager, error) {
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
		return session.VoiceStateUpdate(ctx, guildID.String(), channel, selfMute, selfDeaf)
	}
	manager := &managerImpl{
		session: session,
		targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{},
	}
	for _, option := range options {
		if option != nil {
			option(manager)
		}
	}
	disgoOptions := []disgovoice.ManagerConfigOpt{
		disgovoice.WithDaveSessionCreateFunc(golibdave.NewSession),
		disgovoice.WithConnConfigOpts(
			disgovoice.WithConnGatewayCreateFunc(manager.newObservedGateway),
			disgovoice.WithUDPConnCreateFunc(newMediaKeyTrackingUDPConn),
		),
	}
	if manager.log != nil {
		disgoOptions = append(disgoOptions, disgovoice.WithLogger(manager.log))
	}
	manager.inner = disgovoice.NewManager(recordJoinCleanupLeaveSend(stateUpdate), userID, disgoOptions...)
	return manager, nil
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
			err = recoveredVoiceManagerPanicError("join")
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
	gateway := rawConn.Gateway()
	m.rememberGatewayTarget(gateway, parsedGuildID.String(), parsedChannelID.String())
	m.attachGatewayTargetMediaKey(gateway, rawConn.UDP())
	openCtx, cancelOpen := withJoinTeardownReserve(ctx)
	defer cancelOpen()
	if err := rawConn.Open(openCtx, parsedChannelID, cfg.Mute, cfg.Deaf); err != nil {
		m.forgetGatewayTarget(gateway)
		enteredChannelID := rawConn.ChannelID()
		closeCtx, cancel := joinTeardownContext(ctx)
		defer cancel()
		cleanupLeaveDelivered := closeFailedJoin(closeCtx, rawConn)
		if enteredChannelID != nil && cleanupLeaveDelivered {
			return nil, &JoinCleanupLeaveError{ChannelID: enteredChannelID.String(), Err: err}
		}
		return nil, err
	}
	connection := newTransportConnection(rawConn, parsedGuildID.String(), parsedChannelID.String(), func() {
		m.forgetGatewayTarget(gateway)
	})
	connection.owner = m.owner
	m.attachGatewayTargetConnection(gateway, connection)
	return connection, nil
}

func withJoinTeardownReserve(joinCtx context.Context) (context.Context, context.CancelFunc) {
	joinDeadline, ok := joinCtx.Deadline()
	if !ok {
		return context.WithCancel(joinCtx)
	}
	reserve := min(joinTeardownReserve, time.Until(joinDeadline)/4)
	return context.WithDeadline(joinCtx, joinDeadline.Add(-reserve))
}

func joinTeardownContext(joinCtx context.Context) (context.Context, context.CancelFunc) {
	teardownDeadline := time.Now().Add(defaultSpeakingTimeout)
	if joinDeadline, ok := joinCtx.Deadline(); ok && joinDeadline.Before(teardownDeadline) {
		teardownDeadline = joinDeadline
	}
	return context.WithDeadline(context.Background(), teardownDeadline)
}

func (m *managerImpl) Close(ctx context.Context) {
	if m == nil || m.inner == nil {
		return
	}
	defer recoverVoiceManagerPanic("close")
	m.opMu.Lock()
	defer m.opMu.Unlock()
	defer m.clearGatewayTargets()
	m.inner.Close(ctx)
}

func parseSnowflakeID(label, value string) (snowflake.ID, error) {
	trimmed := strings.TrimSpace(value)
	parsed, err := snowflake.Parse(trimmed)
	if err != nil || parsed == 0 {
		return 0, fmt.Errorf("invalid %s id %q", strings.TrimSpace(label), trimmed)
	}
	return parsed, nil
}
