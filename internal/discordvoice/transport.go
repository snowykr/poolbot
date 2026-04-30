package discordvoice

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	"github.com/bwmarrin/discordgo"
)

var (
	// ErrNilSession reports that Join was called without a Discord session.
	ErrNilSession = errors.New("discord voice session is nil")
	// ErrNilConnection reports that a delegated Discord voice connection was missing.
	ErrNilConnection = errors.New("discord voice connection is nil")
	// ErrVoiceTransportNotReady reports that the delegated Discord voice connection is not ready.
	ErrVoiceTransportNotReady = errors.New("discord voice transport is not ready")

	channelVoiceJoin = func(ctx context.Context, session Session, guildID, channelID string, cfg JoinConfig) (*discordgo.VoiceConnection, error) {
		if session == nil {
			return nil, ErrNilSession
		}
		return session.ChannelVoiceJoin(ctx, guildID, channelID, cfg.Mute, cfg.Deaf)
	}
	voiceConnectionSpeaking = func(conn *discordgo.VoiceConnection, state bool) error {
		if conn == nil {
			return ErrNilConnection
		}
		return conn.Speaking(state)
	}
	voiceConnectionDisconnect = func(ctx context.Context, conn *discordgo.VoiceConnection) (err error) {
		if conn == nil {
			return ErrNilConnection
		}
		defer func() {
			if recover() != nil {
				err = ErrVoiceTransportNotReady
			}
		}()
		if disconnector, ok := any(conn).(interface{ Disconnect(context.Context) error }); ok {
			return disconnector.Disconnect(ctx)
		}
		if disconnector, ok := any(conn).(interface{ Disconnect() error }); ok {
			return disconnector.Disconnect()
		}
		return ErrVoiceTransportNotReady
	}
)

var voiceTransportHookMu sync.RWMutex

// Session is the minimal Discord session seam required for voice joins.
type Session interface {
	ChannelVoiceJoin(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error)
}

// Connection is the bot-facing voice connection contract used by playback.
type Connection interface {
	GuildID() string
	ChannelID() string
	Speaking(bool) error
	SendOpusFrame(context.Context, []byte) error
	Disconnect() error
}

// JoinConfig contains the initial mute and deaf flags for a voice join.
type JoinConfig struct {
	Mute bool
	Deaf bool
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

type transportConnection struct {
	voice     *discordgo.VoiceConnection
	guildID   string
	channelID string
	dead      <-chan struct{}

	closeOnce sync.Once
}

// Join delegates a voice join to discordgo and returns the bot-facing wrapper.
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
		if err := ctx.Err(); err != nil {
			if call.result.conn != nil {
				_ = call.result.conn.Disconnect()
			}
			return nil, err
		}
		return finalizeJoinResult(call.result)
	case <-ctx.Done():
		if result, ready := call.abandon(); ready {
			if result.conn != nil {
				_ = result.conn.Disconnect()
			}
			return nil, ctx.Err()
		}
		return nil, ctx.Err()
	}
}

func runJoinCall(call *joinCall, session Session, guildID, channelID string, cfg JoinConfig) {
	result := joinResult{}
	if session != nil {
		result.conn, result.err = openTransportConnection(call.cancel, session, guildID, channelID, cfg)
	}

	if call.complete(result) {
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

func openTransportConnection(cancel <-chan struct{}, session Session, guildID, channelID string, cfg JoinConfig) (*transportConnection, error) {
	joinCtx, stopJoin := context.WithCancel(context.Background())
	joinDone := make(chan struct{})
	defer func() {
		close(joinDone)
		stopJoin()
	}()
	go func() {
		select {
		case <-cancel:
			stopJoin()
		case <-joinDone:
		}
	}()

	voice, err := channelVoiceJoin(joinCtx, session, guildID, channelID, cfg)
	if err != nil {
		if joinCanceled(cancel) || errors.Is(err, context.Canceled) || errors.Is(joinCtx.Err(), context.Canceled) {
			return nil, context.Canceled
		}
		return nil, err
	}
	if voice == nil {
		return nil, ErrNilConnection
	}
	if actualSession, ok := any(session).(*discordgo.Session); ok && actualSession != nil {
		voice.LogLevel = actualSession.LogLevel
	}
	if joinCanceled(cancel) {
		_ = currentVoiceConnectionDisconnect(context.Background(), voice)
		return nil, context.Canceled
	}

	return &transportConnection{voice: voice, guildID: guildID, channelID: channelID, dead: voiceConnectionDead(voice)}, nil
}

func currentVoiceConnectionDisconnect(ctx context.Context, conn *discordgo.VoiceConnection) error {
	voiceTransportHookMu.RLock()
	fn := voiceConnectionDisconnect
	voiceTransportHookMu.RUnlock()
	return fn(ctx, conn)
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
	if c.voice == nil {
		return ErrVoiceTransportNotReady
	}
	if dead := c.deadChannel(); dead != nil {
		select {
		case <-dead:
			return ErrVoiceTransportNotReady
		default:
		}
	}

	return voiceConnectionSpeaking(c.voice, state)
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
	if c.voice == nil || c.voice.OpusSend == nil {
		return ErrVoiceTransportNotReady
	}

	return sendOpusFrame(ctx, c.voice, c.deadChannel(), frame)
}

func (c *transportConnection) deadChannel() <-chan struct{} {
	if c == nil {
		return nil
	}
	if c.dead != nil {
		return c.dead
	}
	return voiceConnectionDead(c.voice)
}

func (c *transportConnection) Disconnect() error {
	if c == nil {
		return ErrNilConnection
	}
	var err error
	c.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = currentVoiceConnectionDisconnect(ctx, c.voice)
	})
	return err
}

func (c *transportConnection) PendingOpusFrames() int {
	if c == nil || c.voice == nil || c.voice.OpusSend == nil {
		return 0
	}

	return len(c.voice.OpusSend)
}

func (c *transportConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	return true
}

func (c *transportConnection) DelaySpeakingUntilFirstOpusSend() bool {
	return false
}

func sendOpusFrame(ctx context.Context, conn *discordgo.VoiceConnection, dead <-chan struct{}, frame []byte) (err error) {
	if conn == nil || conn.OpusSend == nil {
		return ErrVoiceTransportNotReady
	}
	defer func() {
		if recover() != nil {
			err = ErrVoiceTransportNotReady
		}
	}()

	packet := append([]byte(nil), frame...)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-dead:
		return ErrVoiceTransportNotReady
	case conn.OpusSend <- packet:
		return nil
	}
}

func voiceConnectionDead(conn *discordgo.VoiceConnection) <-chan struct{} {
	if conn == nil {
		return nil
	}
	if provider, ok := any(conn).(interface{ DeadChannel() <-chan struct{} }); ok {
		return provider.DeadChannel()
	}
	value := reflect.ValueOf(conn)
	if !value.IsValid() || value.Kind() != reflect.Pointer || value.IsNil() {
		return nil
	}
	field := value.Elem().FieldByName("Dead")
	if !field.IsValid() || field.Kind() != reflect.Chan || field.IsNil() {
		return nil
	}
	if !field.CanInterface() {
		return nil
	}
	if dead, ok := field.Interface().(<-chan struct{}); ok {
		return dead
	}
	if dead, ok := field.Interface().(chan struct{}); ok {
		return (<-chan struct{})(dead)
	}
	return nil
}
