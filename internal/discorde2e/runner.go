package discorde2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	internalbot "poolbot/internal/bot"
	baseconfig "poolbot/internal/config"
	"poolbot/internal/database"
	"poolbot/internal/logger"
	"poolbot/internal/models"
)

var errSenderPacketsDropped = errors.New("listener dropped sender-attributed opus packets")

// Result captures the sender-local and listener-observed timings from a live probe run.
type Result struct {
	GuildID                            string               `json:"guild_id"`
	VoiceChannelID                     string               `json:"voice_channel_id"`
	TextChannelID                      string               `json:"text_channel_id"`
	SenderBotUserID                    string               `json:"sender_bot_user_id"`
	ListenerBotUserID                  string               `json:"listener_bot_user_id"`
	TriggerMessageID                   string               `json:"trigger_message_id"`
	TriggerSentAt                      time.Time            `json:"trigger_sent_at"`
	VoiceKey                           string               `json:"voice_key"`
	Text                               string               `json:"text"`
	ListenerSpeakingStartedAt          time.Time            `json:"listener_speaking_started_at"`
	ListenerSpeakingStoppedAt          time.Time            `json:"listener_speaking_stopped_at"`
	ListenerSpeakingTransitionCount    int                  `json:"listener_speaking_transition_count"`
	ListenerSpeakingTransitions        []SpeakingTransition `json:"listener_speaking_transitions,omitempty"`
	ListenerFirstPacketAt              time.Time            `json:"listener_first_packet_at"`
	ListenerFirstNonDTXPacketAt        time.Time            `json:"listener_first_non_dtx_packet_at"`
	ListenerLastPacketAt               time.Time            `json:"listener_last_packet_at"`
	PacketsReceived                    int                  `json:"packets_received"`
	SenderPacketsDropped               int                  `json:"sender_packets_dropped"`
	FirstPacketWasDTX                  bool                 `json:"first_packet_was_dtx"`
	InitialDTXPacketCount              int                  `json:"initial_dtx_packet_count"`
	ListenerSpeakingToFirstPacketMS    int64                `json:"listener_speaking_to_first_packet_ms"`
	ListenerSpeakingToFirstNonDTXMS    int64                `json:"listener_speaking_to_first_non_dtx_ms"`
	ListenerSpeakingDurationMS         int64                `json:"listener_speaking_duration_ms"`
	ListenerAudioDurationMS            int64                `json:"listener_audio_duration_ms"`
	ListenerSpeakingToAudioGapExceeded bool                 `json:"listener_speaking_to_audio_gap_exceeded"`
	MaxSpeakingToFirstAudioGapMS       int64                `json:"max_speaking_to_first_audio_gap_ms"`
}

// SpeakingTransition captures an ordered speaking state transition observed from Discord.
type SpeakingTransition struct {
	At       time.Time `json:"at"`
	Speaking bool      `json:"speaking"`
}

type observation struct {
	mu                    sync.Mutex
	senderUserID          string
	listenerUserID        string
	senderSSRC            uint32
	speakingStartAt       time.Time
	speakingStopAt        time.Time
	speakingTransitions   []SpeakingTransition
	speakingStateKnown    bool
	speakingState         bool
	firstPacketAt         time.Time
	firstNonDTXPacketAt   time.Time
	lastPacketAt          time.Time
	packetsReceived       int
	senderPacketsDropped  int
	firstPacketWasDTX     bool
	initialDTXPacketCount int
}

type observationSnapshot struct {
	senderUserID          string
	senderSSRC            uint32
	speakingStartAt       time.Time
	speakingStopAt        time.Time
	speakingTransitions   []SpeakingTransition
	firstPacketAt         time.Time
	firstNonDTXPacketAt   time.Time
	lastPacketAt          time.Time
	packetsReceived       int
	senderPacketsDropped  int
	firstPacketWasDTX     bool
	initialDTXPacketCount int
}

type probeTTSStateStore interface {
	GetTTSChannelConfig(guildID string) (*models.TTSChannel, error)
	GetTTSUserVoice(guildID, userID string) (*models.TTSUserVoice, error)
	ProvisionProbeTTSStateIfUnchanged(previousChannelConfig *models.TTSChannel, previousUserVoice *models.TTSUserVoice, probeChannelConfig *models.TTSChannelConfig, guildID, listenerUserID, voiceKey string) (*models.TTSChannel, *models.TTSUserVoice, error)
	RestoreProbeTTSStateIfUnchanged(previousChannelConfig, probeChannelConfig *models.TTSChannel, previousUserVoice, probeUserVoice *models.TTSUserVoice, guildID, listenerUserID string) error
}

type probeTTSStateSnapshot struct {
	guildID               string
	listenerUserID        string
	previousChannelConfig *models.TTSChannel
	probeChannelConfig    *models.TTSChannel
	previousUserVoice     *models.TTSUserVoice
	probeUserVoice        *models.TTSUserVoice
}

type probeSession interface {
	Open() error
	Close() error
	WaitForUserID(context.Context) (string, error)
	VoiceChannelGuildID(channelID string) (string, error)
	TextChannelGuildID(channelID string) (string, error)
	SendMessage(channelID, content string) (string, error)
	JoinVoice(ctx context.Context, guildID, channelID string, cfg probeVoiceJoinConfig) (probeVoiceConnection, error)
}

type probeVoiceJoinConfig struct {
	Mute bool
	Deaf bool
}

type probeVoiceConnection interface {
	Disconnect(context.Context) error
	WaitForOpusRecv(context.Context) error
	AddSpeakingHandler(func(userID string, ssrc uint32, speaking bool))
	ConsumeOpusPackets(context.Context, *observation) error
}

// Run executes the live Discord voice E2E probe.
func Run(ctx context.Context, cfg *Config) (result *Result, err error) {
	if cfg == nil {
		return nil, fmt.Errorf("discord e2e config is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.ProbeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.ProbeTimeout)
		defer cancel()
	}

	listenerSession, err := newProbeSessionForBackend(cfg.ProbeBackend, cfg.ListenerToken)
	if err != nil {
		return nil, err
	}
	defer func() { _ = listenerSession.Close() }()

	if err := listenerSession.Open(); err != nil {
		return nil, fmt.Errorf("open listener Discord session: %w", err)
	}

	listenerUserID, err := listenerSession.WaitForUserID(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolve listener bot user id: %w", err)
	}

	guildID, err := listenerSession.VoiceChannelGuildID(cfg.VoiceChannelID)
	if err != nil {
		return nil, fmt.Errorf("load target voice channel: %w", err)
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return nil, fmt.Errorf("voice channel %s is missing guild id", cfg.VoiceChannelID)
	}
	textGuildID, err := listenerSession.TextChannelGuildID(cfg.TextChannelID)
	if err != nil {
		return nil, fmt.Errorf("load target text channel: %w", err)
	}
	if strings.TrimSpace(textGuildID) != guildID {
		return nil, fmt.Errorf("voice channel %s and text channel %s are not in the same guild", cfg.VoiceChannelID, cfg.TextChannelID)
	}

	senderUserID, err := resolveBotUserID(ctx, cfg.ProbeBackend, cfg.SenderToken)
	if err != nil {
		return nil, fmt.Errorf("resolve sender bot user id: %w", err)
	}
	poolBot, db, ttsState, err := startPoolBot(cfg, listenerUserID, senderUserID, guildID)
	if err != nil {
		return nil, err
	}
	var listenerVC probeVoiceConnection
	defer func() {
		poolBot.Stop()
		if restoreErr := restoreProbeTTSState(db, ttsState); restoreErr != nil {
			if err != nil {
				err = errors.Join(err, restoreErr)
			} else {
				err = restoreErr
			}
		}
		if listenerVC != nil {
			_ = listenerVC.Disconnect(context.Background())
		}
		if db != nil {
			_ = db.Close()
		}
		_ = logger.Close()
	}()

	joinCtx, cancelJoin := context.WithTimeout(ctx, cfg.JoinTimeout)
	defer cancelJoin()
	listenerVC, err = listenerSession.JoinVoice(joinCtx, guildID, cfg.VoiceChannelID, probeVoiceJoinConfig{})
	if err != nil {
		return nil, fmt.Errorf("join listener voice channel: %w", err)
	}
	if err := listenerVC.WaitForOpusRecv(ctx); err != nil {
		return nil, err
	}

	result = &Result{
		GuildID:                      guildID,
		VoiceChannelID:               cfg.VoiceChannelID,
		TextChannelID:                cfg.TextChannelID,
		SenderBotUserID:              senderUserID,
		ListenerBotUserID:            listenerUserID,
		VoiceKey:                     cfg.VoiceKey,
		Text:                         cfg.Text,
		MaxSpeakingToFirstAudioGapMS: millis(cfg.MaxSpeakingToFirstAudioGap),
	}
	obs := &observation{senderUserID: senderUserID, listenerUserID: listenerUserID}
	listenerVC.AddSpeakingHandler(func(userID string, ssrc uint32, speaking bool) {
		obs.recordSpeakingState(userID, ssrc, speaking, time.Now())
	})
	recvDone := make(chan error, 1)
	go func() {
		recvDone <- listenerVC.ConsumeOpusPackets(ctx, obs)
	}()

	if err := waitForVoiceStatePropagation(ctx, 500*time.Millisecond); err != nil {
		return result, err
	}
	messageID, err := listenerSession.SendMessage(cfg.TextChannelID, cfg.Text)
	if err != nil {
		return result, fmt.Errorf("send listener trigger message: %w", err)
	}
	result.TriggerSentAt = time.Now()
	result.TriggerMessageID = strings.TrimSpace(messageID)
	finalizeResult := func(baseErr error) (*Result, error) {
		applyObservationResult(result, obs)
		if validationErr := validateResult(result); validationErr != nil {
			if baseErr != nil {
				return result, errors.Join(baseErr, validationErr)
			}
			return result, validationErr
		}
		return result, baseErr
	}
	if err := waitForObservation(ctx, obs, cfg.IdleReceiveTimeout); err != nil {
		return finalizeResult(err)
	}
	select {
	case recvErr := <-recvDone:
		if recvErr != nil && ctx.Err() == nil {
			return finalizeResult(recvErr)
		}
	default:
	}
	return finalizeResult(nil)
}

func resolveBotUserID(ctx context.Context, backend, token string) (string, error) {
	session, err := newProbeSessionForBackend(backend, token)
	if err != nil {
		return "", err
	}
	defer func() { _ = session.Close() }()
	if err := session.Open(); err != nil {
		return "", fmt.Errorf("open Discord session for bot identity: %w", err)
	}
	return session.WaitForUserID(ctx)
}

func loadPoolBotBaseConfig(cfg *Config, listenerUserID string) (*baseconfig.Config, error) {
	overlay := map[string]string{}
	if cfg != nil {
		if senderToken := strings.TrimSpace(cfg.SenderToken); senderToken != "" {
			overlay["DISCORD_TOKEN"] = senderToken
		}
	}

	baseCfg, err := loadBaseConfigWithEnvOverlay(overlay)
	if err != nil {
		return nil, fmt.Errorf("load PoolBot config: %w", err)
	}
	applyE2EConfigToPoolBotBaseConfig(baseCfg, cfg, listenerUserID)
	return baseCfg, nil
}

type envOverlaySnapshot struct {
	value string
	set   bool
}

func loadBaseConfigWithEnvOverlay(overlay map[string]string) (*baseconfig.Config, error) {
	previous := make(map[string]envOverlaySnapshot, len(overlay))
	for key, value := range overlay {
		previous[key] = envOverlaySnapshot{}
		if current, ok := os.LookupEnv(key); ok {
			previous[key] = envOverlaySnapshot{value: current, set: true}
		}
		if err := os.Setenv(key, value); err != nil {
			restoreEnvOverlay(previous)
			return nil, fmt.Errorf("apply %s override before loading PoolBot config: %w", key, err)
		}
	}
	defer restoreEnvOverlay(previous)

	return baseconfig.Load()
}

func restoreEnvOverlay(previous map[string]envOverlaySnapshot) {
	for key, prior := range previous {
		if prior.set {
			_ = os.Setenv(key, prior.value)
		} else {
			_ = os.Unsetenv(key)
		}
	}
}

func applyE2EConfigToPoolBotBaseConfig(baseCfg *baseconfig.Config, cfg *Config, listenerUserID string) {
	if baseCfg == nil {
		return
	}
	if cfg != nil {
		if senderToken := strings.TrimSpace(cfg.SenderToken); senderToken != "" {
			baseCfg.DiscordToken = senderToken
		}
		if synthBaseURL := strings.TrimSpace(cfg.SynthBaseURL); synthBaseURL != "" {
			baseCfg.TTSSynthBaseURL = synthBaseURL
		}
		if cfg.ReadyTimeout > 0 {
			baseCfg.TTSReadyTimeout = cfg.ReadyTimeout
		}
		if cfg.SynthTimeout > 0 {
			baseCfg.TTSSynthTimeout = cfg.SynthTimeout
		}
	}
	baseCfg.TTSE2EAllowedBotAuthorID = strings.TrimSpace(listenerUserID)
	baseCfg.DisableTTSAccessStartupReconcile = true
}

func startPoolBot(cfg *Config, listenerUserID, senderUserID, guildID string) (*internalbot.Bot, *database.Database, *probeTTSStateSnapshot, error) {
	baseCfg, err := loadPoolBotBaseConfig(cfg, listenerUserID)
	if err != nil {
		return nil, nil, nil, err
	}
	logger.Init(baseCfg.LogLevel)
	db, err := database.New(baseCfg.DatabaseDSN())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("initialize PoolBot database: %w", err)
	}
	if err := db.Migrate(); err != nil {
		_ = db.Close()
		return nil, nil, nil, fmt.Errorf("run PoolBot migrations: %w", err)
	}
	ttsState, err := provisionProbeTTSState(db, cfg, listenerUserID, senderUserID, guildID)
	if err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	poolBot, err := internalbot.New(baseCfg, db)
	if err != nil {
		if restoreErr := restoreProbeTTSState(db, ttsState); restoreErr != nil {
			err = fmt.Errorf("%w; additionally failed to restore probe TTS state: %v", err, restoreErr)
		}
		_ = db.Close()
		return nil, nil, nil, fmt.Errorf("create PoolBot runtime: %w", err)
	}
	if err := poolBot.Start(); err != nil {
		if restoreErr := restoreProbeTTSState(db, ttsState); restoreErr != nil {
			err = fmt.Errorf("%w; additionally failed to restore probe TTS state: %v", err, restoreErr)
		}
		_ = db.Close()
		return nil, nil, nil, fmt.Errorf("start PoolBot runtime: %w", err)
	}
	return poolBot, db, ttsState, nil
}

func provisionProbeTTSState(store probeTTSStateStore, cfg *Config, listenerUserID, senderUserID, guildID string) (*probeTTSStateSnapshot, error) {
	ttsState, err := snapshotProbeTTSState(store, guildID, listenerUserID)
	if err != nil {
		return nil, err
	}
	textChannelID := strings.TrimSpace(cfg.TextChannelID)
	probeChannelConfig, probeUserVoice, err := store.ProvisionProbeTTSStateIfUnchanged(
		ttsState.previousChannelConfig,
		ttsState.previousUserVoice,
		&models.TTSChannelConfig{
			GuildID:           guildID,
			ChannelID:         &textChannelID,
			ExternalBotUserID: &senderUserID,
			Enabled:           true,
		},
		guildID,
		listenerUserID,
		cfg.VoiceKey,
	)
	if err != nil {
		if errors.Is(err, database.ErrProbeTTSStateChanged) {
			return nil, fmt.Errorf("probe TTS setup aborted because live TTS state changed concurrently: %w", err)
		}
		return nil, fmt.Errorf("provision probe TTS state: %w", err)
	}
	if probeChannelConfig == nil {
		return nil, fmt.Errorf("provision PoolBot TTS config: persisted probe TTS config is nil")
	}
	ttsState.probeChannelConfig = cloneProbeTTSChannel(probeChannelConfig)
	if probeUserVoice == nil {
		return nil, fmt.Errorf("provision listener bot TTS voice: persisted probe TTS user voice is nil")
	}
	ttsState.probeUserVoice = cloneProbeTTSUserVoice(probeUserVoice)

	return ttsState, nil
}

func snapshotProbeTTSState(store probeTTSStateStore, guildID, listenerUserID string) (*probeTTSStateSnapshot, error) {
	channelConfig, err := store.GetTTSChannelConfig(guildID)
	if err != nil {
		return nil, fmt.Errorf("snapshot PoolBot TTS config: %w", err)
	}
	userVoice, err := store.GetTTSUserVoice(guildID, listenerUserID)
	if err != nil {
		return nil, fmt.Errorf("snapshot listener bot TTS voice: %w", err)
	}

	state := &probeTTSStateSnapshot{
		guildID:        guildID,
		listenerUserID: listenerUserID,
	}
	if userVoice != nil {
		state.previousUserVoice = cloneProbeTTSUserVoice(userVoice)
	}
	if channelConfig != nil {
		state.previousChannelConfig = cloneProbeTTSChannel(channelConfig)
	}

	return state, nil
}

func restoreProbeTTSState(store probeTTSStateStore, state *probeTTSStateSnapshot) error {
	if store == nil || state == nil {
		return nil
	}
	if err := store.RestoreProbeTTSStateIfUnchanged(
		state.previousChannelConfig,
		state.probeChannelConfig,
		state.previousUserVoice,
		state.probeUserVoice,
		state.guildID,
		state.listenerUserID,
	); err != nil {
		return fmt.Errorf("restore probe TTS state: %w", err)
	}

	return nil
}

func cloneProbeTTSChannel(channel *models.TTSChannel) *models.TTSChannel {
	if channel == nil {
		return nil
	}
	clone := *channel
	return &clone
}

func cloneProbeTTSUserVoice(voice *models.TTSUserVoice) *models.TTSUserVoice {
	if voice == nil {
		return nil
	}
	clone := *voice
	return &clone
}

func waitForVoiceStatePropagation(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func waitForObservation(ctx context.Context, obs *observation, idleTimeout time.Duration) error {
	if idleTimeout <= 0 {
		idleTimeout = defaultIdleReceiveTimeout
	}
	for {
		state := obs.snapshot()
		if !state.speakingStartAt.IsZero() && !state.firstNonDTXPacketAt.IsZero() {
			if !state.speakingStopAt.IsZero() {
				return nil
			}
			if !state.lastPacketAt.IsZero() && time.Since(state.lastPacketAt) >= idleTimeout {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			if state.speakingStartAt.IsZero() {
				return fmt.Errorf("wait for listener speaking start: %w", ctx.Err())
			}
			if state.firstNonDTXPacketAt.IsZero() {
				return fmt.Errorf("wait for listener first non-DTX packet: %w", ctx.Err())
			}
			return nil
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (o *observation) recordSpeakingState(userID string, ssrc uint32, speaking bool, at time.Time) {
	if o == nil {
		return
	}
	userID = strings.TrimSpace(userID)
	if userID == "" || userID == o.listenerUserID {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.senderUserID == "" {
		o.senderUserID = userID
	}
	if userID != o.senderUserID {
		return
	}
	if ssrc > 0 {
		if o.senderSSRC == 0 || o.senderSSRC != ssrc {
			o.senderSSRC = ssrc
			o.firstPacketAt = time.Time{}
			o.firstNonDTXPacketAt = time.Time{}
			o.lastPacketAt = time.Time{}
			o.packetsReceived = 0
			o.firstPacketWasDTX = false
			o.initialDTXPacketCount = 0
		}
	}
	if !o.speakingStateKnown || o.speakingState != speaking {
		o.speakingTransitions = append(o.speakingTransitions, SpeakingTransition{At: at, Speaking: speaking})
		o.speakingStateKnown = true
		o.speakingState = speaking
	}
	if speaking {
		if o.speakingStartAt.IsZero() {
			o.speakingStartAt = at
		}
		return
	}
	if o.speakingStopAt.IsZero() {
		o.speakingStopAt = at
	}
}

func (o *observation) recordOpusPacket(ssrc uint32, opus []byte, at time.Time) {
	if o == nil || at.IsZero() {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.senderSSRC == 0 || ssrc != o.senderSSRC {
		return
	}
	o.packetsReceived++
	if o.firstPacketAt.IsZero() {
		isDTX := isDTXOpusPacket(opus)
		o.firstPacketAt = at
		o.firstPacketWasDTX = isDTX
	}
	o.lastPacketAt = at
	if !o.firstNonDTXPacketAt.IsZero() {
		return
	}
	if isDTXOpusPacket(opus) {
		o.initialDTXPacketCount++
		return
	}
	o.firstNonDTXPacketAt = at
}

func (o *observation) recordDroppedPacket(userID string) {
	if o == nil {
		return
	}
	userID = strings.TrimSpace(userID)
	if userID == "" || userID == o.listenerUserID {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if userID != o.senderUserID {
		return
	}
	o.senderPacketsDropped++
}

func (o *observation) snapshot() observationSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	return observationSnapshot{
		senderUserID:          o.senderUserID,
		senderSSRC:            o.senderSSRC,
		speakingStartAt:       o.speakingStartAt,
		speakingStopAt:        o.speakingStopAt,
		speakingTransitions:   append([]SpeakingTransition(nil), o.speakingTransitions...),
		firstPacketAt:         o.firstPacketAt,
		firstNonDTXPacketAt:   o.firstNonDTXPacketAt,
		lastPacketAt:          o.lastPacketAt,
		packetsReceived:       o.packetsReceived,
		senderPacketsDropped:  o.senderPacketsDropped,
		firstPacketWasDTX:     o.firstPacketWasDTX,
		initialDTXPacketCount: o.initialDTXPacketCount,
	}
}

func (o *observation) apply(result *Result) {
	if o == nil || result == nil {
		return
	}
	state := o.snapshot()
	result.SenderBotUserID = state.senderUserID
	result.ListenerSpeakingStartedAt = state.speakingStartAt
	result.ListenerSpeakingStoppedAt = state.speakingStopAt
	result.ListenerSpeakingTransitionCount = len(state.speakingTransitions)
	result.ListenerSpeakingTransitions = append([]SpeakingTransition(nil), state.speakingTransitions...)
	result.ListenerFirstPacketAt = state.firstPacketAt
	result.ListenerFirstNonDTXPacketAt = state.firstNonDTXPacketAt
	result.ListenerLastPacketAt = state.lastPacketAt
	result.PacketsReceived = state.packetsReceived
	result.SenderPacketsDropped = state.senderPacketsDropped
	result.FirstPacketWasDTX = state.firstPacketWasDTX
	result.InitialDTXPacketCount = state.initialDTXPacketCount
}

func applyObservationResult(result *Result, obs *observation) {
	if result == nil || obs == nil {
		return
	}
	obs.apply(result)
	computeResult(result)
}

func computeResult(result *Result) {
	if result == nil {
		return
	}
	result.ListenerSpeakingToFirstPacketMS = diffMillis(result.ListenerSpeakingStartedAt, result.ListenerFirstPacketAt)
	result.ListenerSpeakingToFirstNonDTXMS = diffMillis(result.ListenerSpeakingStartedAt, result.ListenerFirstNonDTXPacketAt)
	result.ListenerSpeakingDurationMS = diffMillis(result.ListenerSpeakingStartedAt, result.ListenerSpeakingStoppedAt)
	result.ListenerAudioDurationMS = diffMillis(result.ListenerFirstNonDTXPacketAt, result.ListenerLastPacketAt)
	if result.MaxSpeakingToFirstAudioGapMS > 0 && result.ListenerSpeakingToFirstNonDTXMS > result.MaxSpeakingToFirstAudioGapMS {
		result.ListenerSpeakingToAudioGapExceeded = true
	}
}

func validateResult(result *Result) error {
	if result == nil {
		return nil
	}
	var errs []error
	if result.SenderPacketsDropped > 0 {
		errs = append(errs, fmt.Errorf("%w: %d", errSenderPacketsDropped, result.SenderPacketsDropped))
	}
	if result.ListenerSpeakingToAudioGapExceeded {
		errs = append(errs, fmt.Errorf("listener speaking-to-first-audio gap %dms exceeded threshold %dms", result.ListenerSpeakingToFirstNonDTXMS, result.MaxSpeakingToFirstAudioGapMS))
	}
	return errors.Join(errs...)
}

func diffMillis(start, end time.Time) int64 {
	if start.IsZero() || end.IsZero() || end.Before(start) {
		return 0
	}
	return int64(end.Sub(start) / time.Millisecond)
}

func millis(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64(d / time.Millisecond)
}

// MarshalResult renders a probe result as indented JSON.
func MarshalResult(result *Result) ([]byte, error) {
	if result == nil {
		return nil, fmt.Errorf("discord e2e result is nil")
	}
	return json.MarshalIndent(result, "", "  ")
}

func isDTXOpusPacket(packet []byte) bool {
	return len(packet) > 0 && len(packet) <= 2
}

// WriteResult writes a probe result as JSON to the target writer.
func WriteResult(w io.Writer, result *Result) error {
	if w == nil {
		w = os.Stdout
	}
	encoded, err := MarshalResult(result)
	if err != nil {
		return err
	}
	if _, err := w.Write(append(encoded, '\n')); err != nil {
		return fmt.Errorf("write discord e2e result: %w", err)
	}
	return nil
}
